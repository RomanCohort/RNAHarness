"""Worker-side checksum client. It needs only the service address and its own TLS directory."""

from __future__ import annotations

import hashlib
import time
import uuid
from pathlib import Path

import grpc

from . import worker_pb2 as wire
from . import worker_pb2_grpc as service
from .tls import client_credentials


def channel(address: str, tls_dir: Path) -> grpc.Channel:
    return grpc.secure_channel(
        address,
        client_credentials(tls_dir),
        options=(
            ("grpc.enable_http_proxy", 0),
            ("grpc.enable_retries", 0),
            ("grpc.max_send_message_length", 8192),
            ("grpc.max_receive_message_length", 8192),
        ),
    )


def send(method, message):
    """Retry the same serialized intent after transient loss, never a new event ID."""
    for attempt in range(3):
        try:
            return method(message, timeout=3, wait_for_ready=attempt > 0)
        except grpc.RpcError as exc:
            if attempt == 2 or exc.code() not in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                raise
            time.sleep(0.1 * (attempt + 1))


def run(address: str, tls_dir: Path, *, delay: float = 0, once: bool = False) -> None:
    with channel(address, tls_dir) as conn:
        stub = service.WorkerControlStub(conn)
        session = send(stub.Register, wire.Registration(event_id=uuid.uuid4().hex))
        interval = session.heartbeat_ms / 1000

        def call() -> wire.Call:
            return wire.Call(
                session_id=session.session_id, policy_version=session.policy_version, event_id=uuid.uuid4().hex
            )

        def acknowledge_stop(job: wire.Job) -> None:
            response = send(stub.Report, wire.Result(call=call(), lease=job.lease, stopped=True))
            if response.state != "cancelled":
                raise RuntimeError("cancellation not confirmed")

        def execute(job: wire.Job) -> None:
            if job.cancel_requested:
                acknowledge_stop(job)
                return
            started = time.monotonic()
            while (elapsed := time.monotonic() - started) < delay:
                progress = min(99, 1 + int(elapsed / delay * 98))
                status = send(stub.Heartbeat, wire.Pulse(call=call(), lease=job.lease, progress=progress))
                if status.state == "cancel_requested":
                    break
                if status.state != "running":
                    raise RuntimeError("unknown heartbeat response")
                time.sleep(min(interval, delay - elapsed))
            else:
                digest = hashlib.sha256(job.synthetic_input).digest()
                status = send(stub.Report, wire.Result(call=call(), lease=job.lease, sha256=digest))
                if status.state == "done":
                    return
                if status.state != "cancel_requested":
                    raise RuntimeError("core rejected checksum")
            acknowledge_stop(job)

        while True:
            job = send(stub.Claim, call())
            if job.HasField("lease"):
                execute(job)
            if once:
                send(stub.Disconnect, call())
                return
            if not job.HasField("lease"):
                time.sleep(min(0.2, interval))
