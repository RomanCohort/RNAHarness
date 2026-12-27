"""Run the operator CLI, local API, or synthetic worker as separate processes."""

from __future__ import annotations

import argparse
import json
import math
import os
import time
from contextlib import closing
from pathlib import Path

from ..orchestration import TaskRunner, check_cancelled
from .store import ProjectStore


def worker(store: ProjectStore, *, worker_id: str, delay: float, lease_seconds: float, once: bool) -> None:
    def execute(tool: str, params: dict) -> dict:
        # Operator-only delay lets tests stop the process or cancel an active step.
        until = time.monotonic() + delay
        while (remaining := until - time.monotonic()) > 0:
            check_cancelled()
            time.sleep(min(0.05, remaining))
        return store.checksum(tool, params)

    runner = TaskRunner(store, execute)
    while True:
        pending = store.ready()
        for task_id in pending:
            runner.run_task(task_id, worker_id, lease_seconds=lease_seconds)
        if once:
            return
        if not pending:
            time.sleep(0.2)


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
    api = commands.add_parser("serve")
    api.add_argument("--port", type=int, default=8765)
    run = commands.add_parser("worker")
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
            worker(store, worker_id=args.worker_id, delay=args.delay, lease_seconds=args.lease_seconds, once=args.once)
        else:
            try:
                if args.command == "init-demo":
                    if args.tokens_file is None:
                        print(json.dumps(store.bootstrap()))
                    else:
                        with args.tokens_file.open("x", encoding="utf-8") as out:
                            json.dump(store.bootstrap(), out)
                else:
                    store.set_role(args.project, args.actor, getattr(args, "role", None))
            except (OSError, ValueError) as exc:
                parser.error(str(exc))


if __name__ == "__main__":
    main()
