"""Run the operator CLI, local API, or synthetic worker as separate processes."""

from __future__ import annotations

import argparse
import json
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Event

from ..compute.scheduler import Resources
from ..orchestration import LeaseLost, TaskRunner, check_cancelled
from .artifacts import CorruptArtifact, StorageUnavailable
from .store import ProjectStore


def worker(
    store: ProjectStore, *, worker_id: str, delay: float, lease_seconds: float, once: bool, node_id: str | None = None
) -> None:
    stop = Event()

    def execute(tool: str, params: dict) -> dict:
        # Operator-only delay lets tests stop the process or cancel an active step.
        until = time.monotonic() + delay
        while (remaining := until - time.monotonic()) > 0:
            check_cancelled()
            time.sleep(min(0.05, remaining))
        return store.checksum(tool, params)

    def consume() -> None:
        runner = TaskRunner(store, execute)
        while not stop.is_set():
            pending = store.ready()
            for task_id in pending:
                if stop.is_set():
                    return
                runner.run_task(task_id, worker_id, lease_seconds=lease_seconds)
            if once:
                return
            if not pending:
                stop.wait(0.2)

    if node_id is None:
        consume()
        return

    # Node liveness is independent of the per-task lease. Renew even when idle.
    ttl = store.nodes.connect(node_id)

    def renew_node() -> None:
        try:
            while not stop.wait(ttl / 3):
                store.nodes.pulse()
        finally:
            stop.set()

    try:
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="node-heartbeat") as pool:
            heartbeat = pool.submit(renew_node)
            try:
                consume()
            finally:
                stop.set()
                heartbeat.result()
    finally:
        store.nodes.disconnect()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path(".rnaharness-demo/tasks.sqlite3"))
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init-demo", help="generate one-time bearer tokens for three synthetic accounts")
    init.add_argument("--tokens-file", type=Path, help="write tokens to a new local file instead of stdout")
    for command in ("grant", "revoke"):
        op = commands.add_parser(command)
        op.add_argument("project")
        op.add_argument("actor")
        if command == "grant":
            op.add_argument("role", choices=("member", "reader"))
    access = commands.add_parser("artifact-access", help="control receipt and lineage access separately from tasks")
    access.add_argument("project")
    access.add_argument("actor")
    access.add_argument("access", choices=("allow", "deny"))
    migrate = commands.add_parser("migrate-artifacts", help="move a batch of old inline receipts to private files")
    migrate.add_argument("--limit", type=int, default=100)
    check = commands.add_parser("check-artifacts", help="verify published receipts and count unreferenced objects")
    check.add_argument("--remove-orphans", action="store_true", help="remove only this ledger's unreferenced files")
    api = commands.add_parser("serve")
    api.add_argument("--port", type=int, default=8765)
    register = commands.add_parser("register-node", help="enable managed admission on this local ledger")
    register.add_argument("node_id")
    register.add_argument("--project", action="append", required=True, help="allowed project, repeat for each")
    register.add_argument("--cpu-cores", type=int, default=1)
    register.add_argument("--gpu-count", type=int, default=0, choices=(0, 1), help="simulated GPUs")
    register.add_argument("--cost-ms", type=int, default=100, help="operator estimate, lower is faster")
    register.add_argument("--ttl-seconds", type=float, default=6)
    control = commands.add_parser("node-control", help="change local availability or confirm a stranded slot is idle")
    control.add_argument("node_id")
    control.add_argument("action", choices=("drain", "resume", "gpu-busy", "gpu-idle", "confirm-idle"))
    commands.add_parser("nodes", help="print local node status and active reservations")
    run = commands.add_parser("worker")
    run.add_argument("--node-id", help="required once a node has been registered")
    run.add_argument("--worker-id", default="demo-local")
    run.add_argument("--delay", type=float, default=0)
    run.add_argument("--lease-seconds", type=float, default=30)
    run.add_argument("--once", action="store_true", help="process one batch and exit")
    args = parser.parse_args()

    os.umask(0o077)
    if args.command != "init-demo" and not args.db.is_file():
        parser.error("run init-demo first")
    with closing(ProjectStore(args.db)) as store:
        if args.command == "serve":
            import uvicorn

            from .api import create_app

            uvicorn.run(
                create_app(store),
                host="127.0.0.1",
                port=args.port,
                access_log=False,
                proxy_headers=False,
                timeout_graceful_shutdown=2,
            )
        elif args.command == "worker":
            if not (0 <= args.delay < 300 and math.isfinite(args.lease_seconds) and args.lease_seconds > 0):
                parser.error("invalid worker timing")
            try:
                worker(
                    store,
                    worker_id=args.worker_id,
                    node_id=args.node_id,
                    delay=args.delay,
                    lease_seconds=args.lease_seconds,
                    once=args.once,
                )
            except StorageUnavailable:
                parser.error("artifact storage unavailable, publication was not committed")
            except (ValueError, LeaseLost) as exc:
                parser.error(str(exc))
        else:
            try:
                if args.command == "artifact-access":
                    store.set_artifact_access(args.project, args.actor, allow=args.access == "allow")
                elif args.command == "migrate-artifacts":
                    print(json.dumps({"migrated": store.migrate_artifacts(args.limit)}))
                elif args.command == "check-artifacts":
                    result = store.check_artifacts(remove_orphans=args.remove_orphans)
                    print(json.dumps(result))
                    if result["damaged"]:
                        raise SystemExit(1)
                elif args.command == "register-node":
                    store.nodes.register(
                        args.node_id,
                        args.project,
                        capacity=Resources(args.cpu_cores, args.gpu_count),
                        cost_ms=args.cost_ms,
                        ttl_seconds=args.ttl_seconds,
                    )
                elif args.command == "node-control":
                    store.nodes.control(args.node_id, args.action)
                elif args.command == "nodes":
                    print(json.dumps(store.nodes.status()))
                elif args.command == "init-demo":
                    if args.tokens_file is None:
                        print(json.dumps(store.bootstrap()))
                    else:
                        with args.tokens_file.open("x", encoding="utf-8") as out:
                            json.dump(store.bootstrap(), out)
                else:
                    store.set_role(args.project, args.actor, getattr(args, "role", None))
            except (CorruptArtifact, StorageUnavailable):
                parser.error("artifact storage or integrity check failed")
            except (OSError, ValueError) as exc:
                parser.error(str(exc))


if __name__ == "__main__":
    main()
