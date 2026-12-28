"""SQLite-backed durable ledger for RNA tasks and events."""
from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import threading
import time
import uuid
from collections.abc import Collection, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .models import StepSpec, TaskPlan, TaskState

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    task_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    request_hash TEXT,
    cancel_reason TEXT,
    session_id TEXT NOT NULL,
    goal TEXT NOT NULL,
    state TEXT NOT NULL,
    plan_json TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    lease_epoch INTEGER NOT NULL DEFAULT 0,
    lease_until REAL,
    worker_id TEXT,
    result_json TEXT,
    error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS steps (
    task_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    state TEXT NOT NULL,
    tool TEXT NOT NULL,
    params_json TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 2,
    result_json TEXT,
    error TEXT,
    next_attempt_at REAL NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL,
    PRIMARY KEY (task_id, step_id)
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS tasks_state_idx ON tasks(state, updated_at);
CREATE INDEX IF NOT EXISTS events_task_seq_idx ON events(task_id, seq);
CREATE INDEX IF NOT EXISTS steps_due_idx ON steps(state, next_attempt_at);
"""


DUE_TASKS = """
SELECT task_id,updated_at FROM tasks
WHERE (state IN ('running','cancel_requested') AND lease_until<=?)
   OR (state='retry_wait' AND EXISTS (
       SELECT 1 FROM steps WHERE task_id=tasks.task_id
       AND state='queued' AND attempt>0 AND next_attempt_at<=?))
"""


@dataclass(frozen=True)
class TaskLease:
    """The grant returned by one successful claim, even when worker IDs are reused."""

    task_id: str
    worker_id: str
    epoch: int


class LeaseLost(RuntimeError):
    """The caller no longer owns a running task. Stop without recording a failure."""


class CancelRequested(LeaseLost):
    """A live worker must acknowledge cancellation instead of publishing a result."""


class IdempotencyConflict(ValueError):
    """The key already belongs to a different submission."""


def _request_hash(session: str, plan: dict[str, Any], max_attempts: int) -> str:
    request = {"session_id": session, "plan": plan, "max_attempts": max_attempts}
    encoded = json.dumps(request, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _validate_lease(seconds: float) -> None:
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError("lease_seconds must be finite and positive")


class TaskStore:
    def __init__(self, db_path: str | Path, *, replay_safe_tools: Collection[str] = ()) -> None:
        # Replay permission comes from the host, never from the submitted plan.
        if isinstance(replay_safe_tools, str):
            raise TypeError("replay_safe_tools must be a collection of tool names")
        self._replay_safe_tools = frozenset(replay_safe_tools)
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        # A shared connection must never expose or commit another thread's transaction.
        self._lock = threading.Lock()
        self._db = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.executescript(SCHEMA)
        with self._write():
            columns = {row["name"] for row in self._db.execute("PRAGMA table_info(tasks)")}
            if "lease_epoch" not in columns:
                self._db.execute("ALTER TABLE tasks ADD COLUMN lease_epoch INTEGER NOT NULL DEFAULT 0")
            if "request_hash" not in columns:
                self._db.execute("ALTER TABLE tasks ADD COLUMN request_hash TEXT")
            if "cancel_reason" not in columns:
                self._db.execute("ALTER TABLE tasks ADD COLUMN cancel_reason TEXT")
                # Old versions used waiting_external for both hand-offs and timed retries.
                self._db.execute(
                    """UPDATE tasks SET state='retry_wait' WHERE state='waiting_external'
                       AND (SELECT event_type FROM events WHERE task_id=tasks.task_id
                            ORDER BY seq DESC LIMIT 1)='tool.retry'
                       AND EXISTS (SELECT 1 FROM steps WHERE task_id=tasks.task_id
                                   AND state='queued' AND attempt>0)"""
                )

    def close(self) -> None:
        with self._lock:
            self._db.close()

    @contextmanager
    def _write(self, lease: TaskLease | None = None, *, allow_cancel: bool = False) -> Iterator[float]:
        """Serialize writers before sampling the clock and checking the lease."""
        with self._lock, self._db:
            self._db.execute("BEGIN IMMEDIATE")
            now = time.time()
            if lease is not None:
                self._require_lease(lease, now, allow_cancel=allow_cancel)
            yield now

    def check_lease(self, lease: TaskLease) -> None:
        """Read-only check for cooperative executors. Writes still re-check inside their transaction."""
        with self._lock:
            self._require_lease(lease, time.time())

    def _require_lease(self, lease: TaskLease, now: float, *, allow_cancel: bool = False) -> None:
        owner = self._db.execute(
            """SELECT state FROM tasks WHERE task_id=? AND state IN ('running','cancel_requested')
               AND worker_id=? AND lease_epoch=? AND lease_until>?""",
            (lease.task_id, lease.worker_id, lease.epoch, now),
        ).fetchone()
        if owner is None:
            raise LeaseLost(lease.task_id)
        if owner["state"] == "cancel_requested" and not allow_cancel:
            raise CancelRequested(lease.task_id)

    def create_task(
        self,
        session_id: str,
        plan: TaskPlan,
        *,
        idempotency_key: str | None = None,
        max_attempts: int = 3,
    ) -> str:
        if idempotency_key is not None and not idempotency_key.strip():
            raise ValueError("idempotency_key must not be blank")
        key = idempotency_key or uuid.uuid4().hex
        # Freeze mutable nested parameters before waiting for another writer.
        plan_json = json.dumps(plan.to_dict(), ensure_ascii=False, allow_nan=False)
        with self._write() as now:
            return self._create_task(session_id, plan_json, key, max_attempts, now)

    def _create_task(self, session_id: str, plan_json: str, key: str, max_attempts: int, now: float) -> str:
        """Insert or reuse a task inside the caller's write transaction."""
        plan_data = json.loads(plan_json)
        digest = _request_hash(session_id, plan_data, max_attempts)
        existing = self._db.execute(
            """SELECT task_id,request_hash,session_id,plan_json,max_attempts
               FROM tasks WHERE idempotency_key=?""", (key,)
        ).fetchone()
        if existing:
            previous = existing["request_hash"] or _request_hash(
                existing["session_id"], json.loads(existing["plan_json"]), existing["max_attempts"]
            )
            if previous != digest:
                raise IdempotencyConflict("idempotency key already used for another request")
            if existing["request_hash"] is None:
                self._db.execute("UPDATE tasks SET request_hash=? WHERE task_id=?", (digest, existing["task_id"]))
            return str(existing["task_id"])
        task_id = uuid.uuid4().hex
        self._db.execute(
            """INSERT INTO tasks
               (task_id,idempotency_key,request_hash,session_id,goal,state,plan_json,
                attempt,max_attempts,created_at,updated_at)
               VALUES (?,?,?,?,?,?,?,0,?,?,?)""",
            (
                task_id,
                key,
                digest,
                session_id,
                plan_data["goal"],
                TaskState.QUEUED.value,
                plan_json,
                max_attempts,
                now,
                now,
            ),
        )
        for step in plan_data["steps"]:
            self._db.execute(
                """INSERT INTO steps
                   (task_id,step_id,state,tool,params_json,max_attempts,
                    next_attempt_at,updated_at)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (
                    task_id,
                    step["id"],
                    TaskState.QUEUED.value,
                    step["tool"],
                    json.dumps(step["params"], ensure_ascii=False),
                    step["max_attempts"],
                    now,
                    now,
                ),
            )
        self._event(task_id, "task.created", {"goal": plan_data["goal"], "steps": len(plan_data["steps"])}, now)
        return task_id

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        # Read the task and its checkpoints from one snapshot across connections.
        with self._lock, self._db:
            self._db.execute("BEGIN")
            row = self._db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if not row:
                return None
            steps = self._db.execute(
                "SELECT * FROM steps WHERE task_id=? ORDER BY rowid", (task_id,)
            ).fetchall()
        payload = dict(row)
        payload["plan"] = json.loads(payload.pop("plan_json"))
        payload["result"] = json.loads(payload["result_json"]) if payload.get("result_json") else None
        payload["steps"] = [dict(s) for s in steps]
        for step in payload["steps"]:
            step["params"] = json.loads(step.pop("params_json"))
            step["result"] = json.loads(step["result_json"]) if step.get("result_json") else None
        return payload

    def due_task_ids(self, *, limit: int = 100) -> list[str]:
        """Find recovery candidates. Each claim checks eligibility again under the write lock."""
        if limit < 1:
            raise ValueError("limit must be positive")
        with self._lock:
            now = time.time()
            rows = self._db.execute(
                f"SELECT task_id FROM ({DUE_TASKS}) ORDER BY updated_at,task_id LIMIT ?", (now, now, limit)
            ).fetchall()
        return [row["task_id"] for row in rows]

    def claim_task(
        self, task_id: str, worker_id: str, *, lease_seconds: float = 120
    ) -> TaskLease | None:
        """Return a fresh grant or None. Keep this exact grant for all worker writes."""
        _validate_lease(lease_seconds)
        with self._write() as now:
            return self._claim_task(task_id, worker_id, lease_seconds, now)

    def _claim_task(self, task_id: str, worker_id: str, lease_seconds: float, now: float) -> TaskLease | None:
        """Claim inside a writer transaction shared with any transport-specific bookkeeping."""
        row = self._db.execute(
            "SELECT state,lease_until,lease_epoch FROM tasks WHERE task_id=?", (task_id,)
        ).fetchone()
        if not row or row["state"] not in ("queued", "running", "retry_wait", "cancel_requested"):
            return None
        if row["lease_until"] is not None and row["lease_until"] > now:
            return None
        if row["state"] == "cancel_requested":
            self._unknown(task_id, "worker did not confirm cancellation before expiry", now)
            return None
        step = self._db.execute(
            """SELECT step_id,state,tool,attempt,max_attempts,next_attempt_at FROM steps
               WHERE task_id=? AND state!='done' ORDER BY rowid LIMIT 1""", (task_id,)
        ).fetchone()
        if row["state"] == "retry_wait" and (not step or step["next_attempt_at"] > now):
            return None
        if step and step["state"] in ("running", "queued") and step["attempt"] > 0:
            if step["tool"] not in self._replay_safe_tools:
                self._unknown(task_id, "check external effects before replay", now)
                return None
            if step["attempt"] >= step["max_attempts"]:
                self._unknown(task_id, "last attempt expired at its retry limit", now)
                return None
        epoch = row["lease_epoch"] + 1
        lease = TaskLease(task_id, worker_id, epoch)
        if not self._admit(lease, now):
            return None
        if step and step["state"] == "running" and step["attempt"] > 0:
            # Only a new grant may restart a previously running step.
            self._db.execute(
                "UPDATE steps SET state='queued',updated_at=? WHERE task_id=? AND step_id=?",
                (now, task_id, step["step_id"]),
            )
        self._db.execute(
            """UPDATE tasks SET state='running', worker_id=?, lease_until=?,
                      lease_epoch=?, updated_at=? WHERE task_id=?""",
            (worker_id, now + lease_seconds, epoch, now, task_id),
        )
        return lease

    def _admit(self, lease: TaskLease, now: float) -> bool:
        """Reserve any required resources in the claim transaction before changing state."""
        return True

    def heartbeat(self, lease: TaskLease, *, lease_seconds: float = 120) -> None:
        _validate_lease(lease_seconds)
        with self._write(lease, allow_cancel=True) as now:
            self._heartbeat(lease, lease_seconds, now)

    def _heartbeat(self, lease: TaskLease, lease_seconds: float, now: float) -> None:
        self._db.execute(
            "UPDATE tasks SET lease_until=?, updated_at=? WHERE task_id=?",
            (now + lease_seconds, now, lease.task_id),
        )

    def start_step(self, lease: TaskLease, step: StepSpec, *, lease_seconds: float = 120) -> int:
        _validate_lease(lease_seconds)
        with self._write(lease) as now:
            return self._start_step(lease, step, lease_seconds, now)

    def _start_step(self, lease: TaskLease, step: StepSpec, lease_seconds: float, now: float) -> int:
        self._db.execute(
            "UPDATE tasks SET lease_until=?, attempt=attempt+1, updated_at=? WHERE task_id=?",
            (now + lease_seconds, now, lease.task_id),
        )
        changed = self._db.execute(
            """UPDATE steps SET state='running', attempt=attempt+1, error=NULL,
                      next_attempt_at=0, updated_at=?
               WHERE task_id=? AND step_id=? AND tool=? AND state='queued' AND attempt<max_attempts""",
            (now, lease.task_id, step.id, step.tool),
        )
        if changed.rowcount != 1:
            raise ValueError(f"step cannot be started: {step.id}")
        row = self._db.execute(
            "SELECT attempt FROM steps WHERE task_id=? AND step_id=?", (lease.task_id, step.id)
        ).fetchone()
        self._event(lease, "tool.started", {"step": step.id, "tool": step.tool}, now)
        return int(row["attempt"])

    def complete_step(self, lease: TaskLease, step: StepSpec, result: Any) -> None:
        with self._write(lease) as now:
            self._complete_step(lease, step, result, now)

    def _complete_step(self, lease: TaskLease, step: StepSpec, result: Any, now: float) -> None:
        changed = self._db.execute(
            """UPDATE steps SET state='done', result_json=?, error=NULL, updated_at=?
               WHERE task_id=? AND step_id=? AND state='running'""",
            (json.dumps(result, ensure_ascii=False, default=str), now, lease.task_id, step.id),
        )
        if changed.rowcount != 1:
            raise ValueError(f"step is not running: {step.id}")
        self._event(lease, "tool.completed", {"step": step.id, "tool": step.tool}, now)

    def reject_step(
        self, lease: TaskLease, step: StepSpec, code: str, error: str, *, retry_at: float | None = None
    ) -> None:
        """Persist the failed attempt and its task disposition together."""
        if retry_at is not None and not math.isfinite(retry_at):
            raise ValueError("retry_at must be finite")
        with self._write(lease, allow_cancel=True) as now:
            self._reject_step(lease, step, code, error, retry_at, now)

    def _reject_step(
        self, lease: TaskLease, step: StepSpec, code: str, error: str, retry_at: float | None, now: float
    ) -> None:
        active = self._db.execute(
            """SELECT s.tool,s.attempt,s.max_attempts,t.state AS task_state
               FROM steps s JOIN tasks t ON t.task_id=s.task_id
               WHERE s.task_id=? AND s.step_id=? AND s.state='running'""",
            (lease.task_id, step.id),
        ).fetchone()
        if not active:
            raise ValueError(f"step is not running: {step.id}")
        # An ambiguous external result cannot serve as a cancellation acknowledgement.
        if retry_at is not None and active["tool"] not in self._replay_safe_tools:
            self._unknown(lease.task_id, f"{code}: check external effects before replay", now, lease)
            return
        if active["task_state"] == "cancel_requested":
            raise CancelRequested(lease.task_id)
        retry = retry_at is not None and active["attempt"] < active["max_attempts"]
        self._db.execute(
            """UPDATE steps SET state=?, error=?, next_attempt_at=?, updated_at=?
               WHERE task_id=? AND step_id=? AND state='running'""",
            ("queued" if retry else "failed", error[:2000], retry_at if retry else 0, now, lease.task_id, step.id),
        )
        payload = {"step": step.id, "code": code, "attempt": active["attempt"]}
        if retry:
            payload["next_attempt_at"] = retry_at
        self._event(lease, "tool.retry" if retry else "tool.failed", payload, now)
        if retry:
            self._release(lease.task_id, TaskState.RETRY_WAIT, now)
        else:
            self._fail(lease, f"step failed: {step.id}", now)

    def finish_task(self, lease: TaskLease, result: Any) -> None:
        with self._write(lease) as now:
            self._finish_task(lease, result, now)

    def _finish_task(self, lease: TaskLease, result: Any, now: float) -> None:
        if self._db.execute(
            "SELECT 1 FROM steps WHERE task_id=? AND state!='done' LIMIT 1", (lease.task_id,)
        ).fetchone():
            raise ValueError("cannot finish a task with incomplete steps")
        self._publish(lease, result, now)

    def _publish(self, lease: TaskLease, result: Any, now: float) -> None:
        """Publish inside the fenced transaction, together with any domain-specific records."""
        self._db.execute(
            """UPDATE tasks SET state='done', result_json=?, error=NULL,
               lease_until=NULL, worker_id=NULL, updated_at=? WHERE task_id=?""",
            (json.dumps(result, ensure_ascii=False, default=str), now, lease.task_id),
        )
        self._event(lease, "task.completed", {"result": result}, now)

    def fail_task(self, lease: TaskLease, error: str) -> None:
        with self._write(lease) as now:
            self._fail(lease, error, now)

    def _fail(self, lease: TaskLease, error: str, now: float) -> None:
        self._db.execute(
            """UPDATE tasks SET state='failed', error=?, lease_until=NULL,
               worker_id=NULL, updated_at=? WHERE task_id=?""",
            (error[:2000], now, lease.task_id),
        )
        self._event(lease, "task.failed", {"error": error[:2000]}, now)

    def release_task(self, lease: TaskLease, *, waiting_external: bool = False) -> None:
        with self._write(lease) as now:
            if not waiting_external and self._db.execute(
                "SELECT 1 FROM steps WHERE task_id=? AND state='running'", (lease.task_id,)
            ).fetchone():
                raise ValueError("cannot release an in-flight step into the queue")
            state = TaskState.WAITING_EXTERNAL if waiting_external else TaskState.QUEUED
            self._release(lease.task_id, state, now)

    def _release(self, task_id: str, state: TaskState, now: float) -> None:
        self._db.execute(
            "UPDATE tasks SET state=?, lease_until=NULL, worker_id=NULL, updated_at=? WHERE task_id=?",
            (state.value, now, task_id),
        )

    def _unknown(self, task_id: str, reason: str, now: float, lease: TaskLease | None = None) -> None:
        """Keep evidence of an unconfirmed attempt and require manual reconciliation."""
        self._db.execute(
            """UPDATE tasks SET state='unknown', error=?, worker_id=NULL, lease_until=NULL,
               updated_at=? WHERE task_id=?""", (reason, now, task_id)
        )
        self._db.execute(
            """UPDATE steps SET state='unknown', error=?, updated_at=?
               WHERE task_id=? AND (state='running' OR (state='queued' AND attempt>0))""",
            (reason, now, task_id),
        )
        self._event(lease or task_id, "task.unknown", {"reason": reason}, now)

    def request_cancel(self, task_id: str, *, reason: str = "cancelled by caller") -> str:
        """Request cooperative stop. Only work with no outstanding execution can stop immediately."""
        with self._write() as now:
            return self._request_cancel(task_id, reason, now)

    def _request_cancel(self, task_id: str, reason: str, now: float) -> str:
        """Request a stop inside the caller's write transaction."""
        task = self._db.execute(
            "SELECT state,lease_until FROM tasks WHERE task_id=?", (task_id,)
        ).fetchone()
        if task is None:
            raise KeyError(task_id)
        if task["state"] in ("cancel_requested", "cancelled", "done", "failed", "unknown"):
            return task["state"]
        reason = reason[:2000]
        self._db.execute("UPDATE tasks SET cancel_reason=? WHERE task_id=?", (reason, task_id))
        if task["state"] in ("queued", "retry_wait"):
            self._cancel(task_id, reason, now)
            return TaskState.CANCELLED.value
        if task["state"] == "waiting_external" or (task["lease_until"] or 0) <= now:
            self._unknown(task_id, "cannot confirm that execution stopped", now)
            return TaskState.UNKNOWN.value
        self._db.execute(
            "UPDATE tasks SET state='cancel_requested',updated_at=? WHERE task_id=?", (now, task_id)
        )
        self._event(task_id, "task.cancel_requested", {"reason": reason}, now)
        return TaskState.CANCEL_REQUESTED.value

    def acknowledge_cancel(self, lease: TaskLease) -> None:
        """Called by the still-current worker once its executor has returned."""
        with self._write(lease, allow_cancel=True) as now:
            row = self._db.execute(
                "SELECT cancel_reason FROM tasks WHERE task_id=? AND state='cancel_requested'",
                (lease.task_id,),
            ).fetchone()
            if not row:
                raise ValueError("cancellation was not requested")
            self._cancel(lease.task_id, row["cancel_reason"], now, lease)

    def _cancel(self, task_id: str, reason: str, now: float, lease: TaskLease | None = None) -> None:
        self._release(task_id, TaskState.CANCELLED, now)
        self._db.execute(
            """UPDATE steps SET state='cancelled',next_attempt_at=0,updated_at=?
               WHERE task_id=? AND state IN ('queued','running')""", (now, task_id)
        )
        self._event(lease or task_id, "task.cancelled", {"reason": reason}, now)

    def list_tasks(self, *, state: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            if state:
                rows = self._db.execute(
                    "SELECT task_id,session_id,state,goal,attempt,updated_at FROM tasks WHERE state=? ORDER BY updated_at LIMIT ?",
                    (state, limit),
                ).fetchall()
            else:
                rows = self._db.execute(
                    "SELECT task_id,session_id,state,goal,attempt,updated_at FROM tasks ORDER BY updated_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [dict(r) for r in rows]

    def _event(
        self, source: str | TaskLease, event_type: str, payload: dict[str, Any], now: float
    ) -> None:
        # The caller owns the transaction that records the corresponding state.
        if isinstance(source, TaskLease):
            task_id = source.task_id
            payload = {**payload, "worker_id": source.worker_id, "epoch": source.epoch}
        else:
            task_id = source  # Submission, cancellation or reconciliation outside a worker grant.
        self._db.execute(
            "INSERT INTO events(task_id,event_type,payload_json,created_at) VALUES (?,?,?,?)",
            (task_id, event_type, json.dumps(payload, ensure_ascii=False, default=str), now),
        )

    def list_events(self, task_id: str, *, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM events WHERE task_id=? ORDER BY seq DESC LIMIT ?", (task_id, limit)
            ).fetchall()
        out = []
        for row in rows:
            item = dict(row)
            item["payload"] = json.loads(item.pop("payload_json"))
            out.append(item)
        return out
