"""Exercise the private endpoint with real certificates, gRPC and an independent ledger reader."""

import hashlib
import os
import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timedelta
from threading import Event
from types import SimpleNamespace

import pytest

from rnaharness.compute.scheduler import Resources
from rnaharness.core.store import ProjectStore

grpc = pytest.importorskip("grpc", minversion="1.86.1")
pytest.importorskip("cryptography", minversion="44")
pytest.importorskip("google.protobuf", minversion="7.35.1")

from rnaharness.worker_rpc import client, server, tls
from rnaharness.worker_rpc import worker_pb2 as wire
from rnaharness.worker_rpc import worker_pb2_grpc as service
from rnaharness.worker_rpc.ledger import STEP, Conflict, WorkerLedger

CODE = grpc.StatusCode
REF = "art_demo_001@1"


def registration():
    return wire.Registration(event_id=uuid.uuid4().hex)


def call(session):
    return wire.Call(session_id=session.session_id, policy_version=session.policy_version, event_id=uuid.uuid4().hex)


def success(session, job):
    return wire.Result(call=call(session), lease=job.lease, sha256=hashlib.sha256(job.synthetic_input).digest())


def rejected(method, request, code):
    with pytest.raises(grpc.RpcError) as error:
        method(request, timeout=3)
    assert error.value.code() == code


def identity(directory, node):
    return tls.client_identity((directory / f"node-{node}" / "cert.pem").read_bytes())


@contextmanager
def endpoint(path, directory):
    with ExitStack() as stack:
        ledger = stack.enter_context(closing(WorkerLedger(path, lease_seconds=6)))
        _, port = stack.enter_context(server.listening(ledger, directory / "server", "127.0.0.1:0"))
        address = f"127.0.0.1:{port}"
        peers = {}
        for node in ("a", "b", "other"):
            channel = stack.enter_context(client.channel(address, directory / f"node-{node}"))
            peers[node] = service.WorkerControlStub(channel)
        yield SimpleNamespace(address=address, ledger=ledger, **peers)


@pytest.fixture
def demo(tmp_path):
    path = tmp_path / "demo.db"
    directory = tmp_path / "credentials"
    tls.demo_tls(directory, ["a", "b", "other"])
    with closing(WorkerLedger(path)) as admin:
        users = admin.bootstrap()
        for node, project in (("a", "A"), ("b", "B")):
            admin.nodes.register(node, [project], capacity=Resources(4, 1), ttl_seconds=9)
            admin.enroll(identity(directory, node))

        def submit(key="job"):
            return admin.submit(users["alice"], "A", key, REF, resources=Resources(2, 1))

        yield SimpleNamespace(
            path=path,
            directory=directory,
            admin=admin,
            alice=users["alice"],
            bob=users["bob"],
            submit=submit,
        )


@pytest.fixture
def rpc(demo):
    with endpoint(demo.path, demo.directory) as connection:
        yield connection


def test_demo_credentials_are_distinct_and_never_overwritten(demo):
    root = demo.directory
    assert {p.name for p in root.iterdir()} == {"server", "node-a", "node-b", "node-other"}
    assert len({(p / "key.pem").read_bytes() for p in root.iterdir()}) == 4
    for subdir in root.iterdir():
        assert {f.name for f in subdir.iterdir()} == {"key.pem", "cert.pem", "ca.pem"}
        if os.name == "posix":
            assert not subdir.stat().st_mode & 0o077
            assert not (subdir / "key.pem").stat().st_mode & 0o077
    with pytest.raises(ValueError):
        tls.client_identity((root / "server/cert.pem").read_bytes())
    with pytest.raises(FileExistsError):
        tls.demo_tls(root, ["a"])
    for invalid in ([], ["a", "a"], ["a/../other"]):
        with pytest.raises(ValueError):
            tls.demo_tls(root / "new", invalid)
    assert not (root / "new").exists()


def test_tls_requires_trust_in_both_directions_and_exact_enrollment(rpc, demo, tmp_path):
    another = tmp_path / "another"
    tls.demo_tls(another, ["a"])
    trusted = (demo.directory / "server/ca.pem").read_bytes()
    other = another / "node-a"
    for credentials in (
        grpc.ssl_channel_credentials(root_certificates=trusted),
        grpc.ssl_channel_credentials(
            root_certificates=trusted,
            private_key=(other / "key.pem").read_bytes(),
            certificate_chain=(other / "cert.pem").read_bytes(),
        ),
        tls.client_credentials(other),
    ):
        with grpc.secure_channel(rpc.address, credentials, options=(("grpc.enable_http_proxy", 0),)) as channel:
            rejected(service.WorkerControlStub(channel).Register, registration(), CODE.UNAVAILABLE)
    # A trusted certificate with a registered name still needs an exact fingerprint binding.
    demo.admin.nodes.register("other", ["A"], capacity=Resources())
    rejected(rpc.other.Register, registration(), CODE.PERMISSION_DENIED)
    with pytest.raises(PermissionError):
        demo.admin.register(identity(another, "a"), registration())
    assert all(not node["online"] for node in demo.admin.nodes.status())


def test_registration_session_replacement_and_disconnect_replay(rpc, demo):
    request = registration()
    session = rpc.a.Register(request)
    assert session == rpc.a.Register(request)
    assert session.heartbeat_ms == 2000 and session.policy_version == 1
    rejected(rpc.a.Register, registration(), CODE.ALREADY_EXISTS)
    rejected(rpc.a.Register, wire.Registration(event_id="bad"), CODE.INVALID_ARGUMENT)
    rejected(rpc.a.Register, wire.Registration(event_id="a" * 9000), CODE.RESOURCE_EXHAUSTED)
    assert rpc.a.Heartbeat(wire.Pulse(call=call(session))).state == "idle"
    old = call(session)
    assert rpc.a.Disconnect(old).state == "disconnected"
    new_session = rpc.a.Register(registration())
    assert session.session_id != new_session.session_id
    assert rpc.a.Disconnect(old).state == "disconnected"
    rejected(rpc.a.Disconnect, call(session), CODE.FAILED_PRECONDITION)
    rejected(rpc.a.Register, request, CODE.FAILED_PRECONDITION)
    rejected(rpc.a.Claim, call(session), CODE.FAILED_PRECONDITION)
    assert not rpc.a.Claim(call(new_session)).HasField("lease")
    assert demo.admin.nodes.status()[0]["state"] == "available"


def test_node_cannot_use_another_session_project_or_assignment(rpc, demo):
    a = rpc.a.Register(registration())
    b = rpc.b.Register(registration())
    task = demo.submit()
    assert rpc.b.Claim(call(b)) == wire.Job()
    rejected(rpc.b.Claim, call(a), CODE.FAILED_PRECONDITION)
    outdated = call(a)
    outdated.policy_version += 1
    rejected(rpc.a.Claim, outdated, CODE.FAILED_PRECONDITION)
    demo.admin.nodes.control("a", "drain")
    assert rpc.a.Claim(call(a)) == wire.Job()
    demo.admin.nodes.control("a", "resume")
    job = rpc.a.Claim(call(a))
    assert job.lease == wire.Lease(task_id=task, attempt_id=1, epoch=1)
    assert job.synthetic_input == f"synthetic A {REF}\n".encode()
    assert (job.cpu_cores, job.gpu_count) == (2, 1)
    rejected(rpc.a.Claim, call(a), CODE.ALREADY_EXISTS)
    rejected(rpc.a.Disconnect, call(a), CODE.ALREADY_EXISTS)
    rejected(rpc.a.Heartbeat, wire.Pulse(call=call(a)), CODE.FAILED_PRECONDITION)
    rejected(rpc.b.Heartbeat, wire.Pulse(call=call(b), lease=job.lease), CODE.FAILED_PRECONDITION)
    rejected(rpc.b.Report, success(b, job), CODE.FAILED_PRECONDITION)
    rejected(rpc.b.Report, success(a, job), CODE.FAILED_PRECONDITION)
    for field, value in (("epoch", 2), ("attempt_id", 2), ("task_id", "a" * 32)):
        result = success(a, job)
        setattr(result.lease, field, value)
        rejected(rpc.a.Report, result, CODE.FAILED_PRECONDITION)
    assert demo.admin.task(demo.alice, task)["state"] == "running"
    assert rpc.a.Report(success(a, job)).state == "done"
    task_b = demo.admin.submit(demo.bob, "B", "b", REF)
    assert rpc.a.Claim(call(a)) == wire.Job()
    assert rpc.b.Claim(call(b)).lease.task_id == task_b


def test_concurrent_retries_and_progress_are_fenced(rpc, demo):
    task = demo.submit()

    def repeat(method, request):
        with ThreadPoolExecutor(max_workers=5) as pool:
            replies = list(pool.map(lambda _: method(request, timeout=4), range(5)))
        assert all(reply == replies[0] for reply in replies)
        return replies[0]

    a = repeat(rpc.a.Register, registration())
    grant = call(a)
    job = repeat(rpc.a.Claim, grant)
    for percent in (20, 10, 20, 99):
        pulse = wire.Pulse(call=call(a), lease=job.lease, progress=percent)
        assert repeat(rpc.a.Heartbeat, pulse).state == "running"
    assert demo.admin.task(demo.alice, task)["progress_percent"] == 99
    assert demo.admin.snapshot(demo.alice, "A")["tasks"][0]["progress_percent"] == 99
    result = success(a, job)
    assert repeat(rpc.a.Report, result).state == "done"
    row = demo.admin.task(demo.alice, task)
    assert row["progress_percent"] == 100 and row["attempt"] == 1
    assert demo.admin.artifact(demo.alice, row["artifact_id"])[1]["worker_id"] == "rpc/a"
    assert rpc.a.Claim(grant) == wire.Job()
    rejected(rpc.a.Report, success(a, job), CODE.FAILED_PRECONDITION)
    result.failed = True
    rejected(rpc.a.Report, result, CODE.ALREADY_EXISTS)
    events = list(reversed(demo.admin.list_events(task)))
    assert [e["event_type"] for e in events] == [
        "task.created",
        "task.assigned",
        "tool.started",
        "tool.progress",
        "tool.progress",
        "tool.completed",
        "task.completed",
    ]
    assert [e["payload"]["progress"] for e in events if e["event_type"] == "tool.progress"] == [20, 99]


def test_retries_survive_listener_and_store_restart(demo):
    task = demo.submit()
    request = registration()
    with endpoint(demo.path, demo.directory) as first:
        session = first.a.Register(request)
        claim = call(session)
        job = first.a.Claim(claim)
    with endpoint(demo.path, demo.directory) as second:
        assert second.a.Register(request) == session
        assert second.a.Claim(claim) == job
        result = success(session, job)
        assert second.a.Report(result).state == "done"
        artifact = demo.admin.task(demo.alice, task)["artifact_id"]
    with endpoint(demo.path, demo.directory) as third:
        assert third.a.Report(result).state == "done"
        assert demo.admin.task(demo.alice, task)["artifact_id"] == artifact
        assert not third.a.Claim(claim).HasField("lease")


def test_cancellation_during_grant_retry_or_report_requires_stop_ack(rpc, demo):
    session = rpc.a.Register(registration())
    task = demo.submit()
    claim = call(session)
    job = rpc.a.Claim(claim)
    rejected(rpc.a.Report, wire.Result(call=call(session), lease=job.lease, stopped=True), CODE.ALREADY_EXISTS)
    assert demo.admin.cancel(demo.alice, task) == "cancel_requested"
    replay = rpc.a.Claim(claim)
    assert replay == wire.Job(lease=job.lease, cancel_requested=True)
    response = rpc.a.Heartbeat(wire.Pulse(call=call(session), lease=job.lease, progress=99))
    assert response.state == "cancel_requested"
    assert rpc.a.Report(success(session, job)).state == "cancel_requested"
    assert demo.admin.nodes.status()[0]["task_id"] == task
    stopped = wire.Result(call=call(session), lease=job.lease, stopped=True)
    assert rpc.a.Report(stopped).state == rpc.a.Report(stopped).state == "cancelled"
    assert demo.admin.nodes.status()[0]["task_id"] is None
    assert demo.admin.task(demo.alice, task)["artifact_id"] is None


@pytest.mark.parametrize("outcome", [{"failed": True}, {"sha256": b"X" * 32}], ids=["worker", "checksum"])
def test_rejected_or_failed_computation_never_publishes(rpc, demo, outcome):
    a = rpc.a.Register(registration())
    task = demo.submit()
    job = rpc.a.Claim(call(a))
    result = wire.Result(call=call(a), lease=job.lease, **outcome)
    assert rpc.a.Report(result).state == rpc.a.Report(result).state == "failed"
    row = demo.admin.task(demo.alice, task)
    assert row["state"] == "failed" and row["artifact_id"] is None
    assert demo.admin.nodes.status()[0]["state"] == "available"


def test_invalid_message_never_changes_assignment(rpc, demo):
    a = rpc.a.Register(registration())
    rejected(rpc.a.Heartbeat, wire.Pulse(call=call(a), progress=1), CODE.INVALID_ARGUMENT)
    task = demo.submit()
    job = rpc.a.Claim(call(a))
    rejected(rpc.a.Heartbeat, wire.Pulse(call=call(a), lease=job.lease, progress=100), CODE.INVALID_ARGUMENT)
    for kwargs in ({}, {"sha256": b"short"}, {"failed": False}, {"stopped": False}):
        rejected(rpc.a.Report, wire.Result(call=call(a), lease=job.lease, **kwargs), CODE.INVALID_ARGUMENT)
    invalid = success(a, job)
    invalid.lease.epoch = 2**64 - 1
    rejected(rpc.a.Report, invalid, CODE.INVALID_ARGUMENT)
    assert demo.admin.task(demo.alice, task)["progress_percent"] == 0
    assert rpc.a.Report(success(a, job)).state == "done"


def test_publication_and_acknowledgement_rollback_together(rpc, demo):
    session = rpc.a.Register(registration())
    task = demo.submit()
    job = rpc.a.Claim(call(session))
    report = success(session, job)
    with closing(sqlite3.connect(demo.path)) as db:
        db.execute("""CREATE TRIGGER fail_ack BEFORE UPDATE OF report_id ON worker_jobs
                      BEGIN SELECT RAISE(ABORT, 'injected failure'); END""")
        rejected(rpc.a.Report, report, CODE.UNAVAILABLE)
        assert db.execute("SELECT COUNT(*) FROM artifacts").fetchone() == (0,)
        assert db.execute("SELECT state FROM steps").fetchone() == ("running",)
        assert db.execute("SELECT released_at FROM node_assignments").fetchone() == (None,)
        assert db.execute("SELECT report_id FROM worker_jobs").fetchone() == (None,)
        assert demo.admin.task(demo.alice, task)["state"] == "running"
        assert demo.admin.list_events(task)[0]["event_type"] == "tool.started"
        db.execute("DROP TRIGGER fail_ack")
        assert rpc.a.Report(report).state == "done"
        assert db.execute("SELECT COUNT(*) FROM artifacts").fetchone() == (1,)
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_non_demo_content_is_never_sent_and_claim_rolls_back(rpc, demo):
    session = rpc.a.Register(registration())
    task = demo.submit()
    with closing(sqlite3.connect(demo.path)) as db, db:
        db.execute("UPDATE project_inputs SET content=? WHERE project_id='A'", (b"not a demo input",))
    rejected(rpc.a.Claim, call(session), CODE.PERMISSION_DENIED)
    assert demo.admin.task(demo.alice, task)["state"] == "queued"
    assert demo.admin.nodes.status()[0]["state"] == "available"
    assert len(demo.admin.list_events(task)) == 1


def test_revoked_channel_is_fenced_and_slot_stays_quarantined(rpc, demo):
    session = rpc.a.Register(registration())
    task = demo.submit()
    grant = call(session)
    job = rpc.a.Claim(grant)
    demo.admin.revoke("a")
    for method, message in (
        (rpc.a.Register, registration()),
        (rpc.a.Claim, grant),
        (rpc.a.Heartbeat, wire.Pulse(call=call(session), lease=job.lease)),
        (rpc.a.Report, success(session, job)),
        (rpc.a.Disconnect, call(session)),
    ):
        rejected(method, message, CODE.PERMISSION_DENIED)
    with closing(ProjectStore(demo.path)) as local:
        with pytest.raises(ValueError, match="authenticated"):
            local.nodes.connect("a")
        with pytest.raises(ValueError):
            local.nodes.control("a", "confirm-idle")
        with pytest.raises(sqlite3.IntegrityError, match="authenticated"), local._db:
            local._db.execute("UPDATE compute_nodes SET session_id='legacy' WHERE node_id='a'")
    assert demo.admin.task(demo.alice, task)["artifact_id"] is None
    assert demo.admin.nodes.status()[0]["state"] == "quarantined"
    with closing(sqlite3.connect(demo.path)) as db, db:
        db.execute("UPDATE tasks SET lease_until=0")
    demo.admin.nodes.control("a", "confirm-idle")
    with pytest.raises(Conflict):
        demo.admin.enroll(identity(demo.directory, "a"))


def test_new_certificate_cannot_resume_previous_policy_version(rpc, demo, tmp_path):
    request = registration()
    old = rpc.a.Register(request)
    new_root = tmp_path / "renewed"
    tls.demo_tls(new_root, ["a", "b", "other"])
    with pytest.raises(Conflict):
        demo.admin.enroll(identity(new_root, "a"))
    demo.admin.revoke("a")
    demo.admin.enroll(identity(new_root, "a"))
    rejected(rpc.a.Register, registration(), CODE.PERMISSION_DENIED)
    with endpoint(demo.path, new_root) as new:
        rejected(new.a.Register, request, CODE.FAILED_PRECONDITION)
        current = new.a.Register(registration())
        assert current.policy_version == old.policy_version + 1
        rejected(new.a.Claim, call(old), CODE.FAILED_PRECONDITION)
        outdated = call(current)
        outdated.policy_version = old.policy_version
        rejected(new.a.Claim, outdated, CODE.FAILED_PRECONDITION)
        assert new.a.Claim(call(current)) == wire.Job()


@pytest.mark.parametrize("expired", ["node", "task"])
def test_expired_lease_or_session_cannot_be_renewed_by_replay(rpc, demo, expired):
    session = rpc.a.Register(registration())
    task = demo.submit()
    grant = call(session)
    job = rpc.a.Claim(grant)
    with closing(sqlite3.connect(demo.path)) as db, db:
        if expired == "node":
            db.execute("UPDATE compute_nodes SET expires_at=0 WHERE node_id='a'")
        else:
            db.execute("UPDATE tasks SET lease_until=0")
    rejected(rpc.a.Claim, grant, CODE.FAILED_PRECONDITION)
    rejected(rpc.a.Heartbeat, wire.Pulse(call=call(session), lease=job.lease), CODE.FAILED_PRECONDITION)
    rejected(rpc.a.Report, success(session, job), CODE.FAILED_PRECONDITION)
    assert demo.admin.task(demo.alice, task)["wait_reason"] == "waiting_for_recovery"
    assert demo.admin.nodes.status()[0]["state"] == "quarantined"


def test_remote_claim_finalizes_existing_local_checkpoint_without_reexecuting(rpc, demo):
    demo.admin.nodes.register("local", ["A"], capacity=Resources(2, 1))
    task = demo.submit()
    with closing(ProjectStore(demo.path)) as local:
        local.nodes.connect("local")
        lease = local.claim_task(task, "original")
        local.start_step(lease, STEP)
        local.complete_step(lease, STEP, local.checksum(STEP.tool, {"project": "A", "ref": REF}))
    with closing(sqlite3.connect(demo.path)) as db, db:
        db.execute("UPDATE tasks SET lease_until=0")
        db.execute("UPDATE compute_nodes SET expires_at=0 WHERE node_id='local'")
    current = rpc.a.Register(registration())
    assert rpc.a.Claim(call(current)) == wire.Job()
    row = demo.admin.task(demo.alice, task)
    assert row["attempt"] == 1 and row["state"] == "done"
    _, lineage = demo.admin.artifact(demo.alice, row["artifact_id"])
    assert (lineage["node_id"], lineage["worker_id"], lineage["epoch"]) == ("local", "original", 1)
    assert (lineage["publication_node_id"], lineage["published_by"], lineage["publication_epoch"]) == ("a", "rpc/a", 2)


def test_revocation_between_transport_auth_and_transaction_rejects_inflight_report(rpc, demo, monkeypatch):
    a = rpc.a.Register(registration())
    task = demo.submit()
    job = rpc.a.Claim(call(a))
    entered, proceed = Event(), Event()
    original = rpc.ledger._write

    @contextmanager
    def pause_before_begin():
        entered.set()
        assert proceed.wait(timeout=5)
        with original() as now:
            yield now

    monkeypatch.setattr(rpc.ledger, "_write", pause_before_begin)
    pending = rpc.a.Report.future(success(a, job), timeout=6)
    try:
        assert entered.wait(timeout=3)
        demo.admin.revoke("a")
    finally:
        proceed.set()
    assert pending.code() == CODE.PERMISSION_DENIED
    assert demo.admin.task(demo.alice, task)["artifact_id"] is None
    assert demo.admin.nodes.status()[0]["state"] == "quarantined"


def test_client_recovers_lost_responses_using_original_requests(demo, monkeypatch):
    task = demo.submit()
    received = {}

    def lose_first_reply(method):
        def wrapper(self, request, context):
            response = method(self, request, context)
            attempts = received.setdefault(method.__name__, [])
            attempts.append(request)
            if len(attempts) == 1:
                context.abort(CODE.UNAVAILABLE, "injected loss after commit")
            return response

        return wrapper

    for name in ("Register", "Claim", "Heartbeat", "Report", "Disconnect"):
        method = getattr(server.WorkerControl, name)
        monkeypatch.setattr(server.WorkerControl, name, lose_first_reply(method))
    with endpoint(demo.path, demo.directory) as rpc:
        client.run(rpc.address, demo.directory / "node-a", delay=0.05, once=True)
    assert set(received) == {"Register", "Claim", "Heartbeat", "Report", "Disconnect"}
    for attempts in received.values():
        assert len(attempts) == 2 and attempts[0] == attempts[1]
    assert demo.admin.task(demo.alice, task)["attempt"] == 1
    assert demo.admin.task(demo.alice, task)["state"] == "done"
    assert demo.admin.nodes.status()[0]["state"] == "offline"
    assert len(demo.admin.list_events(task)) == 6


def test_certificate_expiry_is_checked_again_on_an_open_channel(rpc, demo, monkeypatch):
    a = rpc.a.Register(registration())
    task = demo.submit()
    job = rpc.a.Claim(call(a))

    class FutureClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return super().now(tz) + timedelta(days=8)

    monkeypatch.setattr(tls, "datetime", FutureClock)
    rejected(rpc.a.Heartbeat, wire.Pulse(call=call(a), lease=job.lease), CODE.UNAUTHENTICATED)
    rejected(rpc.a.Report, success(a, job), CODE.UNAUTHENTICATED)
    assert demo.admin.task(demo.alice, task)["artifact_id"] is None


def test_storage_failure_does_not_ack_a_result_or_free_the_node(rpc, demo, monkeypatch):
    from rnaharness.core.artifacts import StorageUnavailable

    task = demo.submit()
    session = rpc.a.Register(registration())
    job = rpc.a.Claim(call(session))
    report = success(session, job)

    def fail(*args, **kwargs):
        raise StorageUnavailable

    with monkeypatch.context() as m:
        m.setattr(rpc.ledger.files, "put", fail)
        rejected(rpc.a.Report, report, CODE.UNAVAILABLE)
        assert demo.admin.nodes.status()[0]["task_id"] == task
        assert demo.admin.task(demo.alice, task)["artifact_id"] is None
        assert demo.admin.list_events(task)[0]["event_type"] == "tool.started"
    assert rpc.a.Report(report).state == rpc.a.Report(report).state == "done"
    assert demo.admin.check_artifacts() == {"checked": 1, "legacy": 0, "damaged": 0, "orphans": 0, "removed": 0}
