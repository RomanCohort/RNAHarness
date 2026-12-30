"""Offline HTTP contract against a real Gateway, core and independent synthetic workers."""

import hashlib
import json
import math
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from threading import Barrier

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("uvicorn")
httpx = pytest.importorskip("httpx")

ROOT = Path(__file__).resolve().parents[1]
TASKS = "/v1/projects/A/tasks"
EVENTS = "/v1/projects/A/events"
REF = "art_demo_001@1"
BODY = {"tool": "demo.checksum", "input_refs": [REF]}


def local_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


class Stack:
    def __init__(self, directory):
        self.db = directory / "demo.sqlite3"
        self.command = [sys.executable, "-m", "rnaharness.core", "--db", str(self.db)]
        self.credentials = directory / "tokens.json"
        self.run("init-demo", "--tokens-file", str(self.credentials))
        self.tokens = json.loads(self.credentials.read_text(encoding="utf-8"))
        self.children = []
        self.core_port = local_port()
        self.port = local_port()
        while self.port == self.core_port:
            self.port = local_port()
        self.legacy_dir = directory / "chat"
        self.http = httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=6, trust_env=False)

    def close(self):
        self.http.close()
        for process in reversed(self.children):
            stop(process)

    def start(self, command, *, env=None, port=None, cwd=ROOT):
        process = subprocess.Popen(command, env=env, cwd=cwd)
        self.children.append(process)
        if port is not None:
            deadline = time.monotonic() + 10
            while process.poll() is None and time.monotonic() < deadline:
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        return process
                except OSError:
                    time.sleep(0.03)
            pytest.fail(f"server did not start on port {port}")
        return process

    def serve(self):
        self.core = self.start([*self.command, "serve", "--port", str(self.core_port)], port=self.core_port)

    def gateway(self, *, project=True):
        env = {
            **os.environ,
            "GATEWAY_PORT": str(self.port),
            "GATEWAY_HOST": "127.0.0.1",
            "GATEWAY_DATA_DIR": str(self.legacy_dir),
        }
        if project:
            env["RNAHARNESS_CORE_URL"] = f"http://127.0.0.1:{self.core_port}"
            # Project traffic must reach the local core even when Node's global proxy is enabled.
            env["NODE_USE_ENV_PROXY"] = "1"
            env["http_proxy"] = env["HTTP_PROXY"] = f"http://127.0.0.1:{self.port}"
            env["no_proxy"] = env["NO_PROXY"] = ""
        else:
            env.pop("RNAHARNESS_CORE_URL", None)
            env["OPENHARNESS_CMD"] = shutil.which("node")
            env["OPENHARNESS_ARGS"] = json.dumps([str(ROOT / "gateway/test/fake-oh.mjs")])
        self.node = self.start(["node", "--experimental-strip-types", "gateway/src/index.ts"], env=env, port=self.port)

    def run(self, *args):
        subprocess.run([*self.command, *args], cwd=ROOT, check=True, timeout=10)

    def register(self, node, project="A", cost=100, ttl=3):
        self.run(
            "register-node",
            node,
            "--project",
            project,
            "--cpu-cores",
            "4",
            "--gpu-count",
            "1",
            "--cost-ms",
            str(cost),
            "--ttl-seconds",
            str(ttl),
        )

    def start_rpc(self, *nodes, lease_seconds=5):
        pytest.importorskip("grpc", minversion="1.86.1")
        pytest.importorskip("cryptography", minversion="44")
        pytest.importorskip("google.protobuf", minversion="7.35.1")
        self.rpc = [sys.executable, "-m", "rnaharness.worker_rpc"]
        self.tls = self.db.parent / "tls"
        init = [*self.rpc, "init-demo-tls", "--out", str(self.tls)]
        for node in nodes:
            init.extend(["--node", node])
        subprocess.run(init, check=True, timeout=10, cwd=ROOT)
        for node in nodes:
            cert = self.tls / f"node-{node}" / "cert.pem"
            subprocess.run(
                [*self.rpc, "enroll", "--db", str(self.db), "--cert", str(cert)], check=True, timeout=10, cwd=ROOT
            )
        port = local_port()
        self.target = f"127.0.0.1:{port}"
        self.start(
            [
                *self.rpc,
                "serve",
                "--db",
                str(self.db),
                "--bind",
                self.target,
                "--tls-dir",
                str(self.tls / "server"),
                "--lease-seconds",
                str(lease_seconds),
            ],
            port=port,
        )

    def rpc_worker(self, node, *args):
        # Use only the worker's own credentials, with no application environment or SQLite access.
        run_worker = """
import runpy, sys
def audit(event, args):
    if event == "sqlite3.connect":
        raise RuntimeError("worker attempted to open SQLite")
    if event in ("open", "os.listdir", "os.mkdir") and ".artifacts" in str(args[0]):
        raise RuntimeError("worker attempted to access core artifact storage")
sys.addaudithook(audit)
sys.path.insert(0, sys.argv.pop(1))
runpy.run_module("rnaharness.worker_rpc", run_name="__main__")
"""
        return self.start(
            [
                sys.executable,
                "-I",
                "-c",
                run_worker,
                str(ROOT),
                "worker",
                "--target",
                self.target,
                "--tls-dir",
                ".",
                *args,
            ],
            cwd=self.tls / f"node-{node}",
            env={key: os.environ[key] for key in ("PATH", "SYSTEMROOT") if key in os.environ},
        )

    def wait_node(self, name, state):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            rows = json.loads(subprocess.check_output([*self.command, "nodes"], cwd=ROOT, timeout=5))
            node = next(row for row in rows if row["node_id"] == name)
            if node["state"] == state:
                return node
            time.sleep(0.05)
        pytest.fail(f"expected {name} {state}, last state {node['state']}")

    def headers(self, actor="alice", **extra):
        return {"Authorization": "Bearer " + self.tokens[actor], **extra}

    def submit(self, key="request-1", actor="alice", project="A", status=202, **overrides):
        response = self.http.post(
            f"/v1/projects/{project}/tasks",
            json={**BODY, **overrides},
            headers=self.headers(actor, **{"Idempotency-Key": key}),
        )
        assert response.status_code == status, response.text
        if status == 202:
            return "/v1/tasks/" + response.json()["task_id"]
        return response.json()

    def get(self, path, actor="alice", status=200):
        response = self.http.get(path, headers=self.headers(actor))
        assert response.status_code == status, response.text
        assert "no-store" in response.headers["cache-control"]
        return response.json()

    def wait(self, task, state, actor="alice"):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            row = self.get(task, actor)
            if row["state"] == state and (state != "running" or row["attempt"]):
                return row
            time.sleep(0.03)
        pytest.fail(f"expected {state}, last state {row['state']}")

    @contextmanager
    def events(self, cursor="0"):
        headers = self.headers(**{"Last-Event-ID": cursor})
        with self.http.stream("GET", EVENTS, headers=headers) as response:
            assert response.status_code == 200
            assert response.headers["content-type"].startswith("text/event-stream")
            lines = response.iter_lines()
            assert next(lines) == ": connected"
            assert next(lines) == ""
            yield lines


@pytest.fixture
def stack(tmp_path):
    if not shutil.which("node"):
        pytest.skip("requires Node.js 22.6+")
    version = subprocess.check_output(["node", "--version"], text=True)
    if tuple(map(int, version.lstrip("v").split(".")[:2])) < (22, 6):
        pytest.skip("gateway source tests require Node.js 22.6+")
    services = Stack(tmp_path)
    try:
        services.serve()
        services.gateway()
        yield services
    finally:
        services.close()


def read_event(lines, kind, task):
    cursor = next(lines).removeprefix("id: ")
    assert len(cursor) == 32
    assert next(lines) == "event: " + kind
    data = json.loads(next(lines).removeprefix("data: "))
    assert set(data) == {"task_id", "created_at"}
    assert task == "/v1/tasks/" + data["task_id"]
    assert next(lines) == ""
    return cursor


def test_submission_and_project_switch(stack):
    assert stack.http.get("/health").json() == {"ok": True, "mode": "project"}
    assert stack.http.post("/messages", json={}).status_code == 404
    assert not stack.legacy_dir.exists()
    assert stack.http.get(TASKS).status_code == 401
    assert stack.http.get(TASKS, headers={"Authorization": "Bearer invalid"}).status_code == 401
    assert stack.http.post(TASKS, headers=stack.headers(), json=BODY).status_code == 422
    for invalid in (
        {"actor_id": "bob"},
        {"project_id": "B"},
        {"tool": "other"},
        {"resources": {"gpu_count": 1}},
        {"input_refs": ["local/path"]},
        {"timeout_seconds": 30},
        {"priority": "P0"},
    ):
        assert stack.submit(status=422, **invalid) == {"error": "invalid_request"}
    stack.submit(input_refs=["art_demo_999@1"], status=404)
    stack.submit(actor="bob", status=404)
    stack.submit(actor="carol", status=404)
    assert stack.get(TASKS) == {"tasks": [], "last_event_id": "0"}
    task = stack.submit()
    assert stack.submit(resources={"cpu_cores": 1, "gpu_count": 0}, timeout_seconds=300, priority="P2") == task
    assert stack.submit(status=409, input_refs=["art_demo_002@1"]) == {"error": "idempotency_conflict"}
    assert stack.get(task)["wait_reason"] == "waiting_for_worker"
    assert stack.get(task)["can_cancel"]
    assert not stack.get(task, "carol")["can_cancel"]
    assert stack.get(task, "bob", 404) == {"error": "not_found"}
    assert stack.http.post(task + "/cancel", headers=stack.headers("carol")).status_code == 404
    task_b = stack.submit(actor="bob", project="B")
    stack.get(task_b, status=404)
    stack.get("/v1/projects/B/tasks", status=404)
    stack.run("grant", "B", "alice", "member")
    also_b = stack.submit(project="B")
    assert len({task, task_b, also_b}) == 3
    assert stack.get(TASKS)["tasks"] == [stack.get(task)]
    assert stack.get("/v1/projects/B/tasks")["tasks"] == [stack.get(task_b), stack.get(also_b)]
    for bad_cursor in ("invalid", stack.get("/v1/projects/B/tasks")["last_event_id"]):
        headers = stack.headers(**{"Last-Event-ID": bad_cursor})
        response = stack.http.get(EVENTS, headers=headers)
        assert response.status_code == 409
        assert response.json() == {"error": "snapshot_required"}


def test_restart_and_replay_to_verified_receipt(stack):
    task = stack.submit()
    with stack.events() as lines:
        cursor = read_event(lines, "task.created", task)
    assert stack.get(TASKS)["last_event_id"] == cursor
    stop(stack.core)
    assert stack.get(task, status=503) == {"error": "core_unavailable"}
    stop(stack.node)
    stack.serve()
    stack.gateway()
    assert stack.submit() == task
    assert stack.get(task)["state"] == "queued"
    stack.run("worker", "--once", "--worker-id", "test-worker")
    with stack.events(cursor) as lines:
        cursors = [read_event(lines, kind, task) for kind in ("tool.started", "tool.completed", "task.completed")]
    assert len({cursor, *cursors}) == 4
    assert stack.get(TASKS)["last_event_id"] == cursors[-1]
    completed = stack.get(task)
    assert completed["state"] == "done" and not completed["can_cancel"]
    path = "/v1/artifacts/" + completed["artifact_id"]
    response = stack.http.get(path, headers=stack.headers())
    assert hashlib.sha256(response.content).hexdigest() == completed["digest"]
    expected = hashlib.sha256(f"synthetic A {REF}\n".encode()).hexdigest()
    assert response.json() == {"input_ref": REF, "sha256": expected}
    lineage = stack.get(path + "/lineage")
    assert lineage["digest"] == completed["digest"]
    assert lineage["input_sha256"] == expected
    assert lineage["worker_id"] == "test-worker"
    assert lineage["actor_id"] == "alice"
    assert lineage["project_id"] == "A"
    assert lineage["tool_version"] == "1"
    assert stack.submit() == task
    assert stack.get(TASKS)["last_event_id"] == cursors[-1]


@pytest.mark.parametrize("managed", [False, True], ids=["local", "managed"])
def test_revocation_during_execution_stops_stream_and_protects_result(stack, managed):
    command = [*stack.command, "worker", "--once", "--delay", "2"]
    if managed:
        stack.register("member-node")
        command.extend(["--node-id", "member-node"])
    task = stack.submit()
    worker = stack.start(command)
    with stack.events() as lines:
        read_event(lines, "task.created", task)
        if managed:
            read_event(lines, "task.assigned", task)
        read_event(lines, "tool.started", task)
        stack.run("revoke", "A", "alice")
        assert stack.get(task, "carol")["state"] == "running"
        assert list(lines) == []  # EOF on the original connection, even on an idle project.
    stack.get(TASKS, status=404)
    stack.get(EVENTS, status=404)
    stack.get(task, status=404)
    stack.submit(status=404)
    assert stack.http.post(task + "/cancel", headers=stack.headers()).status_code == 404
    assert worker.wait(timeout=8) == 0
    completed = stack.get(task, "carol")
    assert completed["state"] == "done"
    artifact = "/v1/artifacts/" + completed["artifact_id"]
    for path in (task, artifact, artifact + "/lineage"):
        for actor in ("alice", "bob"):
            assert stack.get(path, actor, 404) == {"error": "not_found"}
    assert stack.get(artifact, "carol")["input_ref"] == REF
    assert stack.get(artifact + "/lineage", "carol")["project_id"] == "A"
    with closing(sqlite3.connect(stack.db)) as db:
        audit = db.execute(
            "SELECT action,task_id FROM project_audit WHERE actor_id='alice' AND project_id='A' ORDER BY rowid"
        ).fetchall()
    assert audit == [
        ("member", None),
        ("revoked", None),
        ("stream_blocked", None),
        ("published_to_project", completed["task_id"]),
    ]


def test_cancellation_waits_for_ack_and_never_publishes(stack):
    queued = stack.submit()
    for _ in range(2):
        response = stack.http.post(queued + "/cancel", headers=stack.headers())
        assert response.status_code == 200
        assert response.json()["state"] == "cancelled"
    task = stack.submit(key="running")
    worker = stack.start([*stack.command, "worker", "--once", "--delay", "20"])
    stack.wait(task, "running")
    response = stack.http.post(task + "/cancel", headers=stack.headers())
    assert response.status_code == 202
    assert response.json()["state"] == "cancel_requested"
    assert worker.wait(timeout=8) == 0
    for path in (task, queued):
        row = stack.get(path)
        assert row["state"] == "cancelled"
        assert row["cancel_reason"] == "cancelled by submitter"
        assert row["artifact_id"] is None and not row["can_cancel"]


def test_worker_process_loss_is_recovered_once(stack):
    task = stack.submit()
    lost = stack.start([*stack.command, "worker", "--worker-id", "lost", "--lease-seconds", "0.8", "--delay", "20"])
    assert stack.wait(task, "running")["attempt"] == 1
    stop(lost)
    stack.start([*stack.command, "worker", "--worker-id", "recovered"])
    completed = stack.wait(task, "done")
    assert completed["attempt"] == 2
    lineage = stack.get("/v1/artifacts/" + completed["artifact_id"] + "/lineage")
    assert lineage["worker_id"] == "recovered"
    assert lineage["epoch"] == lineage["publication_epoch"] == 2
    with stack.events() as lines:
        for kind in ("task.created", "tool.started", "tool.started", "tool.completed", "task.completed"):
            cursor = read_event(lines, kind, task)
    assert stack.get(TASKS)["last_event_id"] == cursor


@pytest.mark.parametrize("transport", ["local", "managed", "rpc"])
def test_concurrent_replays_with_two_workers(stack, transport):
    """Single-machine exercise. Latency is diagnostic only, with no CI hardware target."""
    body = dict(BODY)
    managed = transport != "local"
    workers = ("one", "two")
    if managed:
        body["resources"] = {"cpu_cores": 2, "gpu_count": 1}
        for worker in workers:
            stack.register(worker)
    if transport == "rpc":
        stack.start_rpc(*workers)
    for worker in workers:
        if transport == "rpc":
            stack.rpc_worker(worker, "--delay", "0.01")
        else:
            command = [*stack.command, "worker", "--worker-id", worker]
            if managed:
                command.extend(["--node-id", worker, "--delay", "0.01"])
            stack.start(command)
        if managed:
            stack.wait_node(worker, "available")
    gate = Barrier(20, timeout=15)

    def client(index):
        samples = []
        with httpx.Client(base_url=stack.http.base_url, headers=stack.headers(), trust_env=False, timeout=10) as http:
            gate.wait()
            # Each client repeats one of its neighbour's keys.
            for key in [*range(index, 200, 20), (index + 1) % 20]:
                started = time.monotonic()
                response = http.post(TASKS, json=body, headers={"Idempotency-Key": f"load-{key}"})
                elapsed = time.monotonic() - started
                assert response.status_code == 202
                samples.append((key, response.json()["task_id"], elapsed))
        return samples

    with ThreadPoolExecutor(max_workers=20) as pool:
        results = [sample for batch in pool.map(client, range(20)) for sample in batch]
    tasks = {key: task for key, task, _ in results}
    assert len(results) == 220 and len(set(tasks.values())) == 200
    assert all(tasks[key] == task for key, task, _ in results)
    p95 = sorted(t for _, _, t in results)[math.ceil(0.95 * len(results)) - 1]
    print(f"220 submissions, {transport=}, p95 {p95 * 1000:.1f} ms")
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        rows = stack.get(TASKS)["tasks"]
        if all(row["state"] == "done" for row in rows):
            break
        time.sleep(0.1)
    assert {row["task_id"] for row in rows} == set(tasks.values())
    assert all(row["state"] == "done" and row["attempt"] == 1 and row["artifact_id"] for row in rows)
    assert len({row["artifact_id"] for row in rows}) == 200
    with closing(sqlite3.connect(stack.db)) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.execute("SELECT count(DISTINCT storage_ref),sum(length(content)) FROM artifacts").fetchone() == (
            200,
            0,
        )
        directory = stack.db.with_name(stack.db.name + ".artifacts")
        assert len(list(directory.glob("*.blob"))) == 200 and not list(directory.glob("*.tmp"))
        counts = db.execute("SELECT event_type,count(*),count(DISTINCT task_id) FROM events GROUP BY event_type")
        expected = ["task.completed", "task.created", "tool.completed", "tool.started"]
        if managed:
            expected.append("task.assigned")
            assert db.execute(
                "SELECT count(*),count(DISTINCT node_id),count(released_at) FROM node_assignments"
            ).fetchone() == (200, 2, 200)
            assert not db.execute(
                """SELECT 1 FROM node_assignments a JOIN node_assignments b USING(node_id)
                   WHERE a.rowid<b.rowid AND a.released_at>b.assigned_at LIMIT 1"""
            ).fetchone()
        if transport == "rpc":
            assert db.execute(
                """SELECT count(*),count(DISTINCT report_id),count(DISTINCT session_id)
                   FROM worker_jobs WHERE final_state='done'"""
            ).fetchone() == (200, 200, 2)
            counts = [entry for entry in counts if entry[0] != "tool.progress"]
        assert sorted(counts) == [(name, 200, 200) for name in sorted(expected)]


def test_switch_back_to_legacy_chat_uses_only_the_fake_kernel(stack):
    stop(stack.node)
    stack.gateway(project=False)
    assert stack.http.get(TASKS).status_code == 404
    assert stack.http.get("/health").json()["channel_connected"]
    reply = stack.http.post("/messages", json={"chat_jid": "http:test", "content": "test"})
    assert reply.status_code == 202
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        events = stack.http.get("/tasks/" + reply.json()["task_id"]).json()["events"]
        if any(event["type"] == "answer.completed" for event in events):
            return
        time.sleep(0.05)
    pytest.fail("legacy fake kernel did not respond")


def test_init_never_overwrites_local_credentials(stack):
    if os.name == "posix":
        assert stack.credentials.stat().st_mode & 0o077 == 0
        assert stack.db.stat().st_mode & 0o077 == 0
    attempt = subprocess.run(
        [*stack.command, "init-demo", "--tokens-file", str(stack.credentials)],
        capture_output=True,
        check=False,
        cwd=ROOT,
        timeout=10,
    )
    assert attempt.returncode and not attempt.stdout
    assert json.loads(stack.credentials.read_text(encoding="utf-8")) == stack.tokens
    assert stack.get(TASKS)["tasks"] == []


def test_managed_selection_waits_for_an_authorized_idle_gpu(stack):
    stack.register("fast", "B", cost=1)
    stack.start([*stack.command, "worker", "--node-id", "fast"])
    stack.wait_node("fast", "available")
    gpu = {"cpu_cores": 2, "gpu_count": 1}
    for invalid in ({"gpu_count": 2}, {"gpu_count": True}, {"cpu_cores": 0}, {"cpu_cores": 65}, {"node": "fast"}):
        stack.submit(resources=invalid, status=422)
    stack.submit(node_id="fast", status=422)
    task = stack.submit(resources=gpu)
    assert stack.get(task)["wait_reason"] == "no_authorized_node"
    assert "fast" not in json.dumps(stack.get(TASKS))
    stack.register("slow", cost=400)
    assert stack.get(task)["wait_reason"] == "node_offline"
    assert stack.submit(resources=gpu) == task
    stack.submit(status=409, resources={"cpu_cores": 1, "gpu_count": 1})
    stack.run("node-control", "slow", "gpu-busy")
    stack.start([*stack.command, "worker", "--node-id", "slow"])
    assert stack.wait_node("slow", "available")["gpu_busy"]
    assert stack.get(task)["wait_reason"] == "gpu_busy"
    assert stack.get(task)["attempt"] == 0
    cpu = stack.submit("cpu-only")
    assert stack.wait(cpu, "done")["node_id"] == "slow"
    stack.run("node-control", "slow", "gpu-idle")
    completed = stack.wait(task, "done")
    assert completed["node_id"] == "slow"
    lineage = stack.get("/v1/artifacts/" + completed["artifact_id"] + "/lineage")
    assert lineage["node_id"] == lineage["publication_node_id"] == "slow"
    assert lineage["resources"] == gpu
    assert stack.http.get("/v1/nodes", headers=stack.headers()).status_code == 404


def test_drain_blocks_new_claims_but_keeps_heartbeats_alive(stack):
    stack.register("gpu", ttl=0.9)
    stack.start([*stack.command, "worker", "--node-id", "gpu", "--delay", "2.5", "--lease-seconds", "0.9"])
    task = stack.submit(resources={"gpu_count": 1})
    stack.wait(task, "running")
    pending = stack.submit("pending", resources={"gpu_count": 1})
    assert stack.get(pending)["wait_reason"] == "node_busy"
    stack.run("node-control", "gpu", "drain")
    draining = stack.wait_node("gpu", "draining")
    assert draining["task_id"] == task.split("/")[-1]
    assert stack.wait(task, "done")["attempt"] == 1
    assert stack.get(pending)["wait_reason"] == "node_draining"
    assert stack.wait_node("gpu", "draining")["heartbeat_at"] > draining["heartbeat_at"]
    stack.run("node-control", "gpu", "resume")
    stack.wait(pending, "running")
    assert stack.http.post(pending + "/cancel", headers=stack.headers()).status_code == 202
    assert stack.wait(pending, "cancelled")["artifact_id"] is None
    assert stack.wait_node("gpu", "available")["task_id"] is None


def test_managed_worker_loss_reassigns_only_the_task(stack):
    stack.register("old", cost=1, ttl=0.8)
    stack.register("new", cost=10)
    old = stack.start([*stack.command, "worker", "--node-id", "old", "--delay", "20", "--lease-seconds", "1.4"])
    stack.wait_node("old", "available")
    task = stack.submit(resources={"gpu_count": 1})
    assert stack.wait(task, "running")["node_id"] == "old"
    stop(old)
    stack.start([*stack.command, "worker", "--node-id", "new"])
    assert stack.wait_node("old", "quarantined")["task_id"] == task.split("/")[-1]
    completed = stack.wait(task, "done")
    assert completed["attempt"] == 2 and completed["node_id"] == "new"
    assert not stack.wait_node("old", "quarantined")["online"]
    with closing(sqlite3.connect(stack.db)) as db:
        assert db.execute("SELECT node_id,epoch,release_reason FROM node_assignments ORDER BY epoch").fetchall() == [
            ("old", 1, None),
            ("new", 2, "done"),
        ]
    stack.run("node-control", "old", "confirm-idle")
    assert stack.wait_node("old", "offline")["task_id"] is None
    with stack.events() as lines:
        for kind in (
            "task.created",
            "task.assigned",
            "tool.started",
            "task.assigned",
            "tool.started",
            "tool.completed",
            "task.completed",
        ):
            cursor = read_event(lines, kind, task)
    assert stack.get(TASKS)["last_event_id"] == cursor


def test_rpc_worker_renews_without_ledger_access_and_acknowledges_cancellation(stack):
    stack.register("remote", ttl=0.9)
    stack.start_rpc("remote", lease_seconds=0.9)
    assert stack.http.post("/rnaharness.worker.v1.WorkerControl/Register", headers=stack.headers()).status_code == 404
    task = stack.submit(resources={"gpu_count": 1})
    first = stack.rpc_worker("remote", "--once", "--delay", "2")
    with stack.events() as lines:
        for event in ("task.created", "task.assigned", "tool.started", "tool.progress"):
            read_event(lines, event, task)
    assert 0 < stack.get(task, "carol")["progress_percent"] < 100
    stack.get(task, "bob", status=404)
    assert first.wait(timeout=8) == 0
    row = stack.get(task)
    assert row["state"] == "done" and row["progress_percent"] == 100 and row["attempt"] == 1
    artifact = "/v1/artifacts/" + row["artifact_id"]
    assert stack.get(artifact)["sha256"] == hashlib.sha256(f"synthetic A {REF}\n".encode()).hexdigest()
    trace = stack.get(artifact + "/lineage")
    assert trace["node_id"] == trace["publication_node_id"] == "remote"
    assert trace["worker_id"] == "rpc/remote"
    assert stack.wait_node("remote", "offline")["task_id"] is None
    cancelled = stack.submit("cancel")
    second = stack.rpc_worker("remote", "--once", "--delay", "20")
    stack.wait(cancelled, "running")
    assert stack.http.post(cancelled + "/cancel", headers=stack.headers()).status_code == 202
    assert second.wait(timeout=8) == 0
    assert stack.wait(cancelled, "cancelled")["artifact_id"] is None
    assert stack.wait_node("remote", "offline")["task_id"] is None


@pytest.mark.parametrize("failure", ["terminate", "revoke"])
def test_rpc_failover_keeps_the_original_slot_quarantined(stack, failure):
    stack.register("old", cost=1, ttl=0.9)
    stack.register("backup", cost=2)
    stack.start_rpc("old", "backup", lease_seconds=1.4)
    old = stack.rpc_worker("old", "--delay", "20")
    stack.wait_node("old", "available")
    task = stack.submit(resources={"gpu_count": 1})
    assert stack.wait(task, "running")["node_id"] == "old"
    if failure == "terminate":
        stop(old)
    else:
        subprocess.run([*stack.rpc, "revoke", "--db", str(stack.db), "old"], check=True, timeout=10, cwd=ROOT)
        assert old.wait(timeout=5) == 2
    stack.rpc_worker("backup")
    assert stack.wait_node("old", "quarantined")["task_id"] == task.split("/")[-1]
    completed = stack.wait(task, "done")
    assert completed["attempt"] == 2 and completed["node_id"] == "backup"
    lineage = stack.get("/v1/artifacts/" + completed["artifact_id"] + "/lineage")
    assert lineage["worker_id"] == "rpc/backup" and lineage["epoch"] == 2
    with closing(sqlite3.connect(stack.db)) as db:
        assert db.execute("SELECT epoch,final_state FROM worker_jobs ORDER BY epoch").fetchall() == [
            (1, None),
            (2, "done"),
        ]
        assert db.execute("SELECT COUNT(*) FROM artifacts").fetchone() == (1,)
    stack.run("node-control", "old", "confirm-idle")
    assert stack.wait_node("old", "offline")["task_id"] is None


def test_artifact_grants_hide_references_and_block_saved_links_without_hiding_tasks(stack):
    path = stack.submit()
    stack.run("worker", "--once")
    task = stack.get(path)
    artifact = "/v1/artifacts/" + task["artifact_id"]
    trace = stack.get(artifact + "/lineage", "carol")
    assert trace["size_bytes"] == len(stack.http.get(artifact, headers=stack.headers()).content)
    assert trace["version"] == 1 and trace["classification"] == "project"
    assert not {"content", "storage_ref", "artifact_grant_id"} & trace.keys()
    with closing(sqlite3.connect(stack.db)) as db:
        ref, inline = db.execute("SELECT storage_ref,content FROM artifacts").fetchone()
    assert inline == b""
    stack.get("/v1/artifacts/" + ref, status=404)
    stack.run("artifact-access", "A", "carol", "deny")
    for row in (stack.get(path, "carol"), stack.get(TASKS, "carol")["tasks"][0]):
        assert row["state"] == "done"
        assert row["artifact_id"] is row["digest"] is None
    for resource in (artifact, artifact + "/lineage"):
        assert stack.get(resource, "carol", 404) == stack.get(resource, "bob", 404) == {"error": "not_found"}
    assert stack.get(artifact)["input_ref"] == REF
    stack.run("artifact-access", "A", "carol", "allow")
    assert stack.get(artifact + "/lineage", "carol") == trace
    stack.run("revoke", "A", "carol")
    stack.run("grant", "A", "carol", "reader")
    assert stack.get(path, "carol")["artifact_id"] is None
    assert stack.get(artifact, "carol", 404) == {"error": "not_found"}
    with closing(sqlite3.connect(stack.db)) as db:
        assert db.execute(
            "SELECT operation,outcome FROM artifact_audit WHERE actor_id='carol' ORDER BY rowid"
        ).fetchall() == [
            ("lineage", "allowed"),
            ("download", "denied"),
            ("lineage", "denied"),
            ("lineage", "allowed"),
            ("download", "denied"),
        ]


def test_missing_object_and_cleanup_are_visible_only_to_authorized_callers(stack):
    task = stack.submit()
    stack.run("worker", "--once")
    artifact = "/v1/artifacts/" + stack.get(task)["artifact_id"]
    directory = stack.db.with_name(stack.db.name + ".artifacts")
    obj = next(directory.glob("*.blob"))
    abandoned = obj.with_name(obj.name.split("-")[0] + "-" + "f" * 32 + ".tmp")
    abandoned.touch(mode=0o600)

    def check(*options, expected=0):
        proc = subprocess.run(
            [*stack.command, "check-artifacts", *options],
            cwd=ROOT,
            timeout=8,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == expected and not proc.stderr
        return json.loads(proc.stdout)

    assert check()["orphans"] == 1 and abandoned.exists()
    original = obj.read_bytes()
    obj.unlink()
    assert check("--remove-orphans", expected=1)["damaged"] == 1 and abandoned.exists()
    for resource in (artifact, artifact + "/lineage"):
        assert stack.get(resource, status=500) == {"error": "artifact_integrity_failed"}
        assert stack.get(resource, "bob", 404) == {"error": "not_found"}
    obj.touch(mode=0o600)
    obj.write_bytes(original)
    assert check("--remove-orphans")["removed"] == 1 and not abandoned.exists()
    assert check() == {"checked": 1, "legacy": 0, "damaged": 0, "orphans": 0, "removed": 0}
    assert stack.get(artifact, "carol")["input_ref"] == REF


def test_artifact_release_requires_durable_access_audit(stack):
    task = stack.submit()
    stack.run("worker", "--once")
    artifact = "/v1/artifacts/" + stack.get(task)["artifact_id"]
    with closing(sqlite3.connect(stack.db)) as db:
        db.execute("""CREATE TRIGGER abort_audit BEFORE INSERT ON artifact_audit
                      BEGIN SELECT RAISE(ABORT, 'private database error'); END""")
        for resource in (artifact, artifact + "/lineage"):
            assert stack.get(resource, status=503) == {"error": "ledger_unavailable"}
        assert db.execute("SELECT count(*) FROM artifact_audit").fetchone() == (0,)
        db.execute("DROP TRIGGER abort_audit")
    assert stack.get(artifact)["input_ref"] == REF


def test_scoped_handover_across_accounts_restarts_and_revocation(stack):
    def operator(*args):
        return json.loads(subprocess.check_output([*stack.command, *args], cwd=ROOT, timeout=10))

    def client(actor, *args):
        token_file = stack.db.parent / f"{actor}.json"
        command = [
            sys.executable,
            "examples/project_handover.py",
            "--port",
            str(stack.port),
            "--token-file",
            str(token_file),
        ]
        result = subprocess.run([*command, *args], cwd=ROOT, capture_output=True, check=True, timeout=10)
        assert not any(token.encode() in result.stdout + result.stderr for token in stack.tokens.values())
        return json.loads(result.stdout)

    def post(route, actor, payload, status=200):
        response = stack.http.post(route, json=payload, headers=stack.headers(actor, **{"X-Actor-ID": "reviewer2"}))
        assert response.status_code == status, response.text
        assert "no-store" in response.headers["cache-control"]
        return response.json()

    for actor in ("coordinator", "reviewer1", "reviewer2", "delegate"):
        path = stack.db.parent / f"{actor}.json"
        stack.run("new-actor", actor, "--token-file", str(path))
        stack.tokens.update(json.loads(path.read_text(encoding="utf-8")))
    first, other = stack.submit("scoped"), stack.submit("out-of-scope")
    stack.run("worker", "--once", "--worker-id", "archive-worker")
    task = stack.get(first)
    aid = task["artifact_id"]
    hidden = stack.get(other)["artifact_id"]
    queued = stack.submit("later")
    authorization = operator(
        "prepare-transfer",
        "A",
        "--owner",
        "alice",
        "--requester",
        "coordinator",
        "--reviewer",
        "reviewer1",
        "--reviewer",
        "reviewer2",
        "--delegate",
        "delegate",
        "--basis-ref",
        "CASE-TEST",
        "--ttl-seconds",
        "300",
        "--task",
        task["task_id"],
        "--task",
        stack.get(queued)["task_id"],
    )
    case = authorization["authorization_id"]
    path = "/v1/transfers/" + case
    create = "/v1/projects/A/transfers"
    assert post(create, "coordinator", authorization, 409) == {"error": "transfer_conflict"}
    with stack.events(stack.get(TASKS)["last_event_id"]) as lines:
        stack.run("disable-actor", "alice")
        assert list(lines) == []
    for route in (first, EVENTS, TASKS, "/v1/artifacts/" + aid):
        assert stack.get(route, status=401) == {"error": "unauthorized"}
    for extra in ({"delegate": "bob"}, {"valid_until": 9999999999}, {"scope": ["all"]}, {"actor_id": "reviewer1"}):
        assert post(create, "coordinator", {**authorization, **extra}, 422) == {"error": "invalid_request"}
    post(create, "reviewer1", authorization, 404)
    post("/v1/projects/B/transfers", "coordinator", authorization, 404)
    status = client("coordinator", "request", "A", case)
    assert status == post(create, "coordinator", authorization)
    assert status["state"] == "pending"
    decision = {"manifest_digest": status["manifest_digest"]}
    evidence = path + "/artifacts/" + aid
    for route in (path, evidence, evidence + "/lineage"):
        stack.get(route, "delegate", 404)
    post(path + "/approve", "reviewer1", decision, 409)
    post(path + "/approve", "coordinator", decision, 404)
    for actor, state in (("reviewer1", "pending"), ("reviewer2", "active")):
        assert client(actor, "show", case)["manifest"]["owner"] == "alice"
        post(path + "/approve", actor, {**decision, "reviewer": "reviewer2"}, 422)
        assert client(actor, "approve", case, status["manifest_digest"])["state"] == state
        if state == "pending":
            assert post(path + "/approve", actor, decision)["state"] == state
            stack.get(path, "delegate", 404)
            stop(stack.core)
            stack.serve()
    frozen = stack.get(path, "delegate")["manifest"]["inventory"]
    assert frozen["todo"][0]["task_id"] == queued.rsplit("/", 1)[1]
    assert [r["artifact_id"] for r in frozen["results"]] == [aid]
    for route in (TASKS, EVENTS, first, "/v1/artifacts/" + aid, path + "/artifacts/" + hidden):
        stack.get(route, "delegate", 404)
    stack.submit("forbidden", "delegate", status=404)
    for actor in ("coordinator", "reviewer1", "bob", "carol"):
        stack.get(evidence, actor, 404)
    receipt = {**decision, "artifact_id": aid, "artifact_digest": task["digest"]}
    post(path + "/receipt", "delegate", receipt, 409)
    response = stack.http.get(evidence, headers=stack.headers("delegate"))
    assert hashlib.sha256(response.content).hexdigest() == task["digest"]
    lineage = stack.get(evidence + "/lineage", "delegate")
    assert lineage == stack.get("/v1/artifacts/" + aid + "/lineage", "carol")
    assert lineage["worker_id"] == "archive-worker" and lineage["actor_id"] == "alice"
    assert client("delegate", "review", case, aid) == {**receipt, "lineage": lineage, "verified": True}
    signed = client("delegate", "accept", case, status["manifest_digest"], aid, task["digest"])
    assert signed == post(path + "/receipt", "delegate", receipt)
    assert stack.get(path, "coordinator")["receipt"] == signed
    assert client("reviewer2", "revoke", case, status["manifest_digest"])["state"] == "revoked"
    for route in (path, evidence, evidence + "/lineage"):
        stack.get(route, "delegate", 404)
    post(path + "/receipt", "delegate", receipt, 404)
    assert "manifest" not in stack.get(path, "coordinator")
    assert stack.get("/v1/artifacts/" + aid, "carol")["input_ref"] == REF
    history = operator("transfer-history", case)
    assert history["receipt"] == signed and history["state"] == "revoked"
    assert [(e["actor_id"], e["action"]) for e in history["events"]][-4:] == [
        ("delegate", "lineage"),
        ("delegate", "accepted"),
        ("coordinator", "manifest_viewed"),
        ("reviewer2", "revoked"),
    ]
    assert all(token not in json.dumps(history) for token in stack.tokens.values())


def test_knowledge_revocation_before_reindex_through_gateway(stack):
    root = "/v1/projects/A/knowledge/"
    foreign = "/v1/projects/B/knowledge/"

    def admin(*args):
        return json.loads(subprocess.check_output([*stack.command, *args], cwd=ROOT, timeout=10))

    def publish(project, body):
        path = stack.db.parent / "do-not-disclose.txt"
        path.write_text(body, encoding="utf-8")
        return admin("publish-document", project, "--title", "Weekly note", "--file", str(path))["document_id"]

    def post(route, actor, payload, status=200):
        response = stack.http.post(route, headers=stack.headers(actor, **{"X-Actor-ID": "alice"}), json=payload)
        assert response.status_code == status, response.text
        assert "no-store" in response.headers["cache-control"]
        assert "do-not-disclose.txt" not in response.text
        if status == 404:
            assert response.json() == {"error": "not_found"}
        if status == 422:
            assert response.json() == {"error": "invalid_request"}
        return response.json()

    first = publish("A", "合成报告 North-only")
    second = publish("A", "合成报告 South-only")
    other = publish("B", "合成报告 East-only")
    for project, doc, actor, permission in (
        ("A", first, "alice", "read-export"),
        ("A", second, "alice", "read"),
        ("A", second, "carol", "read"),
        ("B", other, "bob", "read"),
    ):
        stack.run("document-access", project, doc, actor, permission)
    query = {"query": "合成报告"}
    original = root + "documents/" + first
    search = root + "search"
    assert stack.http.post(search, json=query).status_code == 401
    assert post(search, "alice", query) == {"results": []}
    assert admin("index-knowledge") == {"processed": 3, "pending": 0, "damaged": 0}
    for invalid in [
        {"actor_id": "alice"},
        {"project_id": "A"},
        {"limit": True},
        {"limit": 21},
        {"query": " "},
        {"grant_id": first},
    ]:
        post(search, "carol", {**query, **invalid}, 422)
    post(search, "bob", query, 404)
    stack.get(original, "carol", 404)
    stack.get(original, "bob", 404)
    stack.get(root + "documents/" + other, "alice", 404)
    post(original + "/export", "alice", {"path": "local.txt"}, 422)
    post(root + "documents/" + second + "/export", "carol", {}, 404)
    post(root + "summaries", "alice", {"document_ids": [first, other]}, 404)
    post(root + "summaries", "alice", {"document_ids": [first, first]}, 422)
    post(root + "summaries", "alice", {"document_ids": [first], "summary": "invented"}, 422)
    hits = post(search, "alice", query)
    assert hits == post(search, "alice", query)
    assert {r["document_id"] for r in hits["results"]} == {first, second}
    assert "East-only" not in json.dumps(hits)
    assert [r["document_id"] for r in post(search, "carol", query)["results"]] == [second]
    assert [r["document_id"] for r in post(foreign + "search", "bob", query)["results"]] == [other]
    exported = post(original + "/export", "alice", {})
    assert stack.get(original)["text"] == exported["text"] == "合成报告 North-only"
    result = post(root + "summaries", "alice", {"document_ids": [first, second]})
    session = root + "sessions/" + result["session_id"]
    summary = root + "summaries/" + result["summary_id"]
    citation = root + "citations/" + result["citations"][1]["citation_id"]
    assert stack.get(session)["summaries"] == [result]
    assert stack.get(citation) == result["citations"][1]
    assert stack.get(summary) == result
    stack.get(session, "carol", 404)
    stack.get(citation, "carol", 404)
    stack.run("document-access", "A", first, "alice", "deny")
    # Keep exactly the same index and running core, including its hot cache.
    with closing(sqlite3.connect(stack.db)) as db:
        assert db.execute("SELECT 1 FROM knowledge_terms WHERE document_id=?", (first,)).fetchone()
        assert not db.execute("SELECT 1 FROM knowledge_outbox").fetchone()
    assert [r["document_id"] for r in post(search, "alice", query)["results"]] == [second]
    assert post(search, "alice", {"query": "North-only"}) == {"results": []}
    for route in (original, session, summary, citation):
        assert stack.get(route, "alice", 404) == {"error": "not_found"}
    post(original + "/export", "alice", {}, 404)
    post(root + "summaries", "alice", {"document_ids": [first, second]}, 404)
    post(root + "summaries", "alice", {"document_ids": [second], "session_id": result["session_id"]}, 404)
    (record,) = admin("knowledge-exports", "A")
    assert record["export_id"] == exported["export_id"] and record["disposition"] == "review"
    assert admin("check-knowledge") == {"checked": 3, "damaged": 0, "orphans": 0, "removed": 0}
    stop(stack.core)
    stack.serve()
    assert stack.get(root + "documents/" + second)["text"] == "合成报告 South-only"
    stack.get(summary, "alice", 404)
    assert admin("index-knowledge", "--rebuild")["processed"] == 3
    assert post(search, "alice", query) == post(search, "carol", query)
    assert not stack.legacy_dir.exists()


def test_knowledge_missing_original_and_audit_failure_return_generic_errors(stack):
    path = stack.db.parent / "private.txt"
    path.write_text("unique marker for cache tests", encoding="utf-8")
    doc = json.loads(
        subprocess.check_output(
            [*stack.command, "publish-document", "A", "--title", "Synthetic", "--file", str(path)], cwd=ROOT, timeout=10
        )
    )["document_id"]
    stack.run("document-access", "A", doc, "alice", "read-export")
    stack.run("index-knowledge")
    root = "/v1/projects/A/knowledge/"

    def search():
        return stack.http.post(root + "search", headers=stack.headers(), json={"query": "unique marker"})

    assert search().json()["results"][0]["document_id"] == doc
    with closing(sqlite3.connect(stack.db)) as db:
        db.execute("""CREATE TRIGGER stop_delivery BEFORE INSERT ON knowledge_audit
                     BEGIN SELECT RAISE(ABORT,'private audit failure'); END""")
        assert stack.get(root + "documents/" + doc, status=503) == {"error": "ledger_unavailable"}
        response = stack.http.post(root + "documents/" + doc + "/export", headers=stack.headers(), json={})
        assert response.status_code == 503 and response.json() == {"error": "ledger_unavailable"}
        assert not db.execute("SELECT 1 FROM knowledge_exports").fetchone()
        db.execute("DROP TRIGGER stop_delivery")
    (path,) = stack.db.with_name(stack.db.name + ".knowledge.artifacts").glob("*.blob")
    path.write_bytes(b"changed")
    reply = search()
    assert reply.status_code == 500 and reply.json() == {"error": "artifact_integrity_failed"}
    stack.get(root + "documents/" + doc, "carol", 404)
    stack.run("document-access", "A", doc, "alice", "deny")
    assert search().json() == {"results": []}


def test_knowledge_example_verifies_unicode_citations_and_private_export(stack):
    directory = stack.db.parent
    credentials = directory / "visitor.json"
    stack.run("new-actor", "visitor", "--token-file", str(credentials))
    stack.run("grant", "A", "visitor", "reader")
    text = "  资料记录\nExample fixture 中文测试.\n"
    sample = directory / "source.txt"
    sample.write_bytes(text.encode())
    doc = json.loads(
        subprocess.check_output(
            [*stack.command, "publish-document", "A", "--title", "Example", "--file", str(sample)], cwd=ROOT, timeout=10
        )
    )["document_id"]
    stack.run("document-access", "A", doc, "visitor", "read-export")
    stack.run("index-knowledge")
    command = [
        sys.executable,
        "examples/project_knowledge.py",
        "--project",
        "A",
        "--port",
        str(stack.port),
        "--token-file",
        str(credentials),
    ]
    token = json.loads(credentials.read_text())["visitor"]

    def client(*args, query="", error=None):
        result = subprocess.run(
            [*command, *args], input=query.encode(), capture_output=True, cwd=ROOT, timeout=10, check=False
        )
        assert token.encode() not in result.stdout + result.stderr
        if error:
            assert result.returncode != 0 and error.encode() in result.stderr and not result.stdout
            return None
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    assert client("search", query="中文测试")["results"][0]["document_id"] == doc
    assert client("read", doc)["text"] == text
    summary = client("summarize", doc)
    assert client("summary", summary["summary_id"]) == summary
    assert client("session", summary["session_id"])["summaries"] == [summary]
    citation = summary["citations"][0]["citation_id"]
    assert client("citation", citation)["verified"] is True
    path = directory / "copy.txt"
    assert client("export", doc, "--output", str(path))["digest"] == hashlib.sha256(text.encode()).hexdigest()
    assert path.read_bytes() == text.encode()
    if os.name == "posix":
        assert path.stat().st_mode & 0o077 == 0
    client("export", doc, "--output", str(path), error="new output file")
    stack.run("document-access", "A", doc, "visitor", "deny")
    client("citation", citation, error="HTTP 404")
    client("export", doc, "--output", str(directory / "blocked.txt"), error="HTTP 404")
    assert not (directory / "blocked.txt").exists()
    assert path.read_bytes() == text.encode()
