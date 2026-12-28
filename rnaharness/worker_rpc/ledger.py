"""Short, fenced transactions for the checksum worker protocol. Only the server opens SQLite."""

from __future__ import annotations

import hashlib
import math
import re
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from ..core.nodes import DEMAND
from ..core.store import TOOL, ProjectStore
from ..orchestration import LeaseLost, StepSpec, TaskLease
from . import worker_pb2 as wire

Peer = tuple[str, bytes]
STEP = StepSpec("checksum", TOOL, {})


class Conflict(Exception):
    """A live registration or an existing event prevents this operation."""


def check_id(value: str) -> None:
    if not re.fullmatch("[a-f0-9]{32}", value):
        raise ValueError("invalid identifier")


class WorkerLedger(ProjectStore):
    def __init__(self, path: Path | str, lease_seconds: float = 30):
        if not math.isfinite(lease_seconds) or not 0.5 <= lease_seconds <= 300:
            raise ValueError("worker lease must be between 0.5 and 300 seconds")
        super().__init__(path)
        self.lease_seconds = lease_seconds

    def enroll(self, peer: Peer) -> None:
        node, fingerprint = peer
        with self._write() as now:
            row = self.nodes._lookup(node)
            if row["task_id"] or (row["expires_at"] or 0) > now:
                raise Conflict("drain and stop the old node before enrollment")
            if self._db.execute(
                "SELECT 1 FROM worker_identities WHERE fingerprint=? OR (node_id=? AND revoked_at IS NULL)",
                (fingerprint, node),
            ).fetchone():
                raise Conflict("use a fresh certificate after revoking the previous identity")
            self._db.execute(
                """INSERT INTO worker_identities(fingerprint,node_id,policy_version)
                   SELECT ?,?,COALESCE(MAX(policy_version),0)+1 FROM worker_identities WHERE node_id=?""",
                (fingerprint, node, node),
            )
            self.nodes._audit(node, "certificate_enrolled", now)

    def revoke(self, node: str) -> None:
        with self._write() as now:
            changed = self._db.execute(
                "UPDATE worker_identities SET revoked_at=? WHERE node_id=? AND revoked_at IS NULL", (now, node)
            )
            if not changed.rowcount:
                raise ValueError("node has no live certificate")
            # Do not release an outstanding reservation. The operator must confirm idle.
            self._db.execute("UPDATE compute_nodes SET session_id=NULL,expires_at=NULL WHERE node_id=?", (node,))
            self.nodes._audit(node, "certificate_revoked", now)

    def _version(self, peer: Peer) -> int:
        row = self._db.execute(
            "SELECT policy_version FROM worker_identities WHERE node_id=? AND fingerprint=? AND revoked_at IS NULL",
            peer,
        ).fetchone()
        if not row:
            raise PermissionError
        return row[0]

    def register(self, peer: Peer, request: wire.Registration) -> wire.Session:
        check_id(request.event_id)
        node = peer[0]
        with self._write() as now:
            version = self._version(peer)
            prior = self._db.execute(
                "SELECT session_id,policy_version FROM worker_sessions WHERE node_id=? AND registration_id=?",
                (node, request.event_id),
            ).fetchone()
            if prior:
                if prior["policy_version"] != version:
                    raise LeaseLost
                session = prior["session_id"]
                with self.nodes.bound(node, session, now):
                    ttl = self.nodes._lookup(node)["ttl_seconds"]
            else:
                session = uuid.uuid4().hex
                self._db.execute(
                    "INSERT INTO worker_sessions(session_id,node_id,policy_version,registration_id) VALUES (?,?,?,?)",
                    (session, node, version, request.event_id),
                )
                try:
                    ttl = self.nodes._connect(node, session, now)
                except ValueError as exc:
                    raise Conflict from exc
            return wire.Session(
                session_id=session,
                policy_version=version,
                heartbeat_ms=int(min(ttl, self.lease_seconds) * 1000 / 3),
            )

    @contextmanager
    def _authorized(self, peer: Peer, call: wire.Call) -> Iterator[float]:
        check_id(call.event_id)
        check_id(call.session_id)
        # The binding exists only while the store lock is held. Reauthorize every RPC,
        # including retried acknowledgements on an already established mTLS connection.
        with self._write() as now:
            if self._version(peer) != call.policy_version:
                raise LeaseLost
            yield now

    @contextmanager
    def _call(self, peer: Peer, call: wire.Call) -> Iterator[float]:
        with self._authorized(peer, call) as now, self.nodes.bound(peer[0], call.session_id, now):
            yield now

    @staticmethod
    def _lease(node: str, task_id: str, epoch: int) -> TaskLease:
        return TaskLease(task_id, f"rpc/{node}", epoch)

    def _current(self, call: wire.Call, lease: wire.Lease) -> sqlite3.Row:
        check_id(lease.task_id)
        if not 1 <= lease.epoch < 2**63 or not lease.attempt_id:
            raise ValueError("invalid lease")
        job = self._db.execute(
            """SELECT j.*,t.state,t.cancel_reason FROM worker_jobs j JOIN tasks t USING(task_id)
               WHERE j.session_id=? AND j.task_id=? AND j.epoch=? AND j.attempt_id=?""",
            (call.session_id, lease.task_id, lease.epoch, lease.attempt_id),
        ).fetchone()
        if not job:
            raise LeaseLost
        return job

    def _input(self, task_id: str) -> sqlite3.Row:
        row = self._db.execute(
            f"""SELECT p.project_id,p.input_ref,i.content,{DEMAND} FROM project_tasks p
                JOIN project_inputs i USING(project_id,input_ref) LEFT JOIN task_resources r USING(task_id)
                WHERE p.task_id=?""",
            (task_id,),
        ).fetchone()
        # This protocol has no arbitrary plan, filesystem or user-content transport.
        if not row or row["content"] != f"synthetic {row['project_id']} {row['input_ref']}\n".encode():
            raise PermissionError
        return row

    def claim(self, peer: Peer, call: wire.Call) -> wire.Job:
        with self._call(peer, call) as now:
            self.nodes._pulse(now)
            prior = self._db.execute(
                """SELECT j.*,t.state FROM worker_jobs j JOIN tasks t USING(task_id)
                   WHERE j.session_id=? AND j.claim_id=?""",
                (call.session_id, call.event_id),
            ).fetchone()
            if prior:
                if prior["final_state"]:
                    return wire.Job()
                lease = self._lease(peer[0], prior["task_id"], prior["epoch"])
                self._require_lease(lease, now, allow_cancel=True)
                attempt = prior["attempt_id"]
                if prior["state"] == "cancel_requested":
                    # The first grant may have been lost in transit. Allow an acknowledgement
                    # without redisclosing input or asking the worker to start cancelled work.
                    return wire.Job(
                        lease=wire.Lease(task_id=lease.task_id, epoch=lease.epoch, attempt_id=attempt),
                        cancel_requested=True,
                    )
            else:
                if self.nodes._lookup(peer[0])["task_id"]:
                    raise Conflict("a grant is already active")
                self._reconcile_expired(now)
                for task_id in self._ready(now):
                    lease = self._claim_task(task_id, f"rpc/{peer[0]}", self.lease_seconds, now)
                    if lease:
                        break
                else:
                    return wire.Job()
                step = self._db.execute(
                    "SELECT state,attempt FROM steps WHERE task_id=? AND step_id=? AND tool=?",
                    (lease.task_id, STEP.id, TOOL),
                ).fetchone()
                if not step:
                    raise PermissionError
                # A previously committed checkpoint needs publication only.
                checkpoint = step["state"] == "done"
                attempt = step["attempt"] if checkpoint else self._start_step(lease, STEP, self.lease_seconds, now)
                self._db.execute(
                    """INSERT INTO worker_jobs(session_id,claim_id,task_id,epoch,attempt_id,final_state)
                       VALUES (?,?,?,?,?,?)""",
                    (
                        call.session_id,
                        call.event_id,
                        lease.task_id,
                        lease.epoch,
                        attempt,
                        "checkpoint" if checkpoint else None,
                    ),
                )
                if checkpoint:
                    self._finish_task(lease, {"task_id": lease.task_id, "steps": 1}, now)
                    return wire.Job()
            row = self._input(lease.task_id)
            return wire.Job(
                lease=wire.Lease(task_id=lease.task_id, epoch=lease.epoch, attempt_id=attempt),
                synthetic_input=row["content"],
                cpu_cores=row["cpu_cores"],
                gpu_count=row["gpu_count"],
            )

    def worker_heartbeat(self, peer: Peer, request: wire.Pulse) -> wire.Control:
        with self._call(peer, request.call) as now:
            self.nodes._pulse(now)
            if not request.HasField("lease"):
                if request.progress:
                    raise ValueError("progress requires a task")
                if self.nodes._lookup(peer[0])["task_id"]:
                    raise LeaseLost
                return wire.Control(state="idle")
            if request.progress > 99:
                raise ValueError("completion requires a report")
            job = self._current(request.call, request.lease)
            lease = self._lease(peer[0], job["task_id"], job["epoch"])
            self._require_lease(lease, now, allow_cancel=True)
            if job["state"] == "cancel_requested":
                return wire.Control(state="cancel_requested")
            self._heartbeat(lease, self.lease_seconds, now)
            if request.progress > job["progress"]:
                self._db.execute(
                    "UPDATE worker_jobs SET progress=? WHERE task_id=? AND epoch=?",
                    (request.progress, lease.task_id, lease.epoch),
                )
                self._event(lease, "tool.progress", {"progress": request.progress}, now)
            return wire.Control(state="running")

    def report(self, peer: Peer, request: wire.Result) -> wire.Control:
        outcome = request.WhichOneof("outcome")
        if not outcome or not getattr(request, outcome) or (outcome == "sha256" and len(request.sha256) != 32):
            raise ValueError("invalid outcome")
        call = request.call
        fingerprint = hashlib.sha256(request.SerializeToString(deterministic=True)).digest()
        with self._call(peer, call) as now:
            job = self._current(call, request.lease)
            prior = self._db.execute(
                "SELECT report_digest,final_state FROM worker_jobs WHERE session_id=? AND report_id=?",
                (call.session_id, call.event_id),
            ).fetchone()
            if prior:
                if prior["report_digest"] != fingerprint:
                    raise Conflict
                return wire.Control(state=prior["final_state"])
            lease = self._lease(peer[0], job["task_id"], job["epoch"])
            self._require_lease(lease, now, allow_cancel=True)
            if job["state"] == "cancel_requested":
                if outcome != "stopped":
                    return wire.Control(state="cancel_requested")
                self._cancel(lease.task_id, job["cancel_reason"], now, lease)
            elif outcome == "stopped":
                raise Conflict
            elif outcome == "failed":
                self._reject_step(lease, STEP, "WORKER_FAILED", "remote checksum failed", None, now)
            else:
                row = self._input(lease.task_id)
                if request.sha256 != hashlib.sha256(row["content"]).digest():
                    self._reject_step(lease, STEP, "INVALID_RECEIPT", "checksum mismatch", None, now)
                else:
                    receipt = {"input_ref": row["input_ref"], "sha256": request.sha256.hex()}
                    self._complete_step(lease, STEP, {"ok": True, "tool_version": "1", "data": receipt}, now)
                    self._finish_task(lease, {"task_id": lease.task_id, "steps": 1}, now)

            state = self._db.execute("SELECT state FROM tasks WHERE task_id=?", (lease.task_id,)).fetchone()[0]
            # The acknowledgement and publication commit together, including cancellation.
            self._db.execute(
                """UPDATE worker_jobs SET report_id=?,report_digest=?,final_state=?
                   WHERE task_id=? AND epoch=?""",
                (call.event_id, fingerprint, state, lease.task_id, lease.epoch),
            )
            return wire.Control(state=state)

    def disconnect(self, peer: Peer, call: wire.Call) -> wire.Control:
        with self._authorized(peer, call) as now:
            # A lost Disconnect acknowledgement must never close a replacement session.
            if not self._db.execute(
                """SELECT 1 FROM worker_sessions WHERE session_id=? AND node_id=?
                   AND policy_version=? AND disconnect_id=?""",
                (call.session_id, peer[0], call.policy_version, call.event_id),
            ).fetchone():
                with self.nodes.bound(peer[0], call.session_id, now):
                    if self.nodes._lookup(peer[0])["task_id"]:
                        raise Conflict("finish the active assignment first")
                    self.nodes._disconnect(now)
                    self._db.execute(
                        "UPDATE worker_sessions SET disconnect_id=? WHERE session_id=?",
                        (call.event_id, call.session_id),
                    )
            return wire.Control(state="disconnected")
