"""Manage node identities, serve the private gRPC endpoint, or run an independent checksum worker."""

from __future__ import annotations

import argparse
import os
from contextlib import closing
from pathlib import Path

import grpc

from .tls import client_identity, demo_tls

ADDRESS = "127.0.0.1:8767"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    init = sub.add_parser("init-demo-tls", help="issue disposable loopback credentials in a new directory")
    init.add_argument("--out", type=Path, default=Path(".rnaharness-demo/tls"))
    init.add_argument("--node", action="append", required=True)
    worker = sub.add_parser("worker", help="poll a mutually authenticated endpoint without opening the database")
    worker.add_argument("--target", default=ADDRESS)
    worker.add_argument("--tls-dir", type=Path, required=True)
    worker.add_argument("--delay", type=float, default=0, help="synthetic delay for cancellation tests")
    worker.add_argument("--once", action="store_true", help="poll for one task and exit")
    enroll = sub.add_parser("enroll", help="bind a registered node to its public client certificate")
    enroll.add_argument("--cert", type=Path, required=True)
    revoke = sub.add_parser("revoke", help="invalidate the node certificate and current session")
    revoke.add_argument("node_id")
    serve = sub.add_parser("serve", help="run the private worker control endpoint")
    serve.add_argument("--bind", default=ADDRESS)
    serve.add_argument("--tls-dir", type=Path, required=True)
    serve.add_argument("--lease-seconds", type=float, default=30)
    for command in (enroll, revoke, serve):
        command.add_argument("--db", type=Path, default=Path(".rnaharness-demo/tasks.sqlite3"))
    args = parser.parse_args()

    os.umask(0o077)
    try:
        if args.command == "init-demo-tls":
            demo_tls(args.out, args.node)
            return
        if args.command == "worker":
            from .client import run

            if not 0 <= args.delay < 300:
                parser.error("delay must be between 0 and 300 seconds")
            run(args.target, args.tls_dir, delay=args.delay, once=args.once)
            return

        from .ledger import Conflict, WorkerLedger

        if not args.db.is_file():
            parser.error("initialize the project ledger and register nodes first")
        with closing(WorkerLedger(args.db, getattr(args, "lease_seconds", 30))) as ledger:
            if args.command == "enroll":
                try:
                    ledger.enroll(client_identity(args.cert.read_bytes()))
                except Conflict as exc:
                    parser.error(str(exc))
            elif args.command == "revoke":
                ledger.revoke(args.node_id)
            else:
                from .server import listening

                with listening(ledger, args.tls_dir, args.bind) as (server, _):
                    server.wait_for_termination()
    except grpc.RpcError as exc:
        parser.error(f"worker RPC failed ({exc.code().name})")
    except (ValueError, RuntimeError, OSError) as exc:
        parser.error(str(exc))
    except KeyboardInterrupt:
        return


if __name__ == "__main__":
    main()
