"""Private gRPC listener. No worker methods are exposed through the user gateway."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import grpc

from ..core.artifacts import StorageUnavailable
from ..orchestration import LeaseLost
from . import worker_pb2_grpc as service
from .ledger import Conflict, WorkerLedger
from .tls import client_identity, server_credentials


class WorkerControl(service.WorkerControlServicer):
    def __init__(self, ledger: WorkerLedger):
        self.ledger = ledger

    @staticmethod
    def _dispatch(method, request, context: grpc.ServicerContext):
        certs = context.auth_context().get("x509_pem_cert", ())
        if len(certs) != 1:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "client certificate required")
        try:
            peer = client_identity(certs[0])
        except ValueError:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid client identity")
        try:
            return method(peer, request)
        except PermissionError:
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "worker not authorized")
        except LeaseLost:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, "session or lease no longer valid")
        except Conflict:
            context.abort(grpc.StatusCode.ALREADY_EXISTS, "conflicting registration or event")
        except ValueError:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid worker message")
        except StorageUnavailable:
            context.abort(grpc.StatusCode.UNAVAILABLE, "artifact storage unavailable")
        except sqlite3.Error:
            context.abort(grpc.StatusCode.UNAVAILABLE, "ledger unavailable")

    def Register(self, request, context):
        return self._dispatch(self.ledger.register, request, context)

    def Claim(self, request, context):
        return self._dispatch(self.ledger.claim, request, context)

    def Heartbeat(self, request, context):
        return self._dispatch(self.ledger.worker_heartbeat, request, context)

    def Report(self, request, context):
        return self._dispatch(self.ledger.report, request, context)

    def Disconnect(self, request, context):
        return self._dispatch(self.ledger.disconnect, request, context)


@contextmanager
def listening(
    ledger: WorkerLedger, tls_dir: Path, address: str = "127.0.0.1:8767"
) -> Iterator[tuple[grpc.Server, int]]:
    with ThreadPoolExecutor(max_workers=8, thread_name_prefix="worker-rpc") as pool:
        server = grpc.server(
            pool,
            maximum_concurrent_rpcs=32,
            options=(
                ("grpc.so_reuseport", 0),
                ("grpc.max_receive_message_length", 8192),
                ("grpc.max_send_message_length", 8192),
            ),
        )
        service.add_WorkerControlServicer_to_server(WorkerControl(ledger), server)
        port = server.add_secure_port(address, server_credentials(tls_dir))
        if not port:
            raise RuntimeError("cannot bind worker listener")
        server.start()
        try:
            yield server, port
        finally:
            server.stop(grace=1).wait()
