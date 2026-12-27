"""SQLite-backed durable ledger for RNA tasks and events."""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .models import StepSpec, TaskPlan, TaskState

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    task_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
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
CREATE INDEX IF NOT EXISTS steps_due_idx ON steps(state, next_attempt_at);
"""


@dataclass(frozen=True)
class TaskLease:
    """The grant returned by one successful claim, even when worker IDs are reused."""

    task_id: str
    worker_id: str
    epoch: int


class LeaseLost(RuntimeError):
    """The caller no longer owns a running task. Stop without recording a failure."""


class TaskStore:
    def __init__(self, db_path: str | Path) -> None:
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

    def close(self) -> None:
        with self._lock:
            self._db.close()

    @contextmanager
    def _write(self, lease: TaskLease | None = None) -> Iterator[float]:
        """Serialize writers before sampling the clock and checking the lease."""
        with self._lock, self._db:
            self._db.execute("BEGIN IMMEDIATE")
            now = time.time()
            if lease is not None:
                owner = self._db.execute(
                    """SELECT 1 FROM tasks WHERE task_id=? AND state='running'
                       AND worker_id=? AND lease_epoch=? AND lease_until>?""",
                    (lease.task_id, lease.worker_id, lease.epoch, now),
                ).fetchone()
                if owner is None:
                    raise LeaseLost(lease.task_id)
            yield now

    def create_task(
        self,
        session_id: str,
        plan: TaskPlan,
        *,
        idempotency_key: str | None = None,
        max_attempts: int = 3,
    ) -> str:
        key = idempotency_key or uuid.uuid4().hex
        with self._write() as now:
            existing = self._db.execute(
                "SELECT task_id FROM tasks WHERE idempotency_key=?", (key,)
            ).fetchone()
            if existing:
                return str(existing["task_id"])
            task_id = uuid.uuid4().hex
            self._db.execute(
                """INSERT INTO tasks
                   (task_id,idempotency_key,session_id,goal,state,plan_json,
                    attempt,max_attempts,created_at,updated_at)
                   VALUES (?,?,?,?,?,?,0,?,?,?)""",
                (
                    task_id,
                    key,
                    session_id,
                    plan.goal,
                    TaskState.QUEUED.value,
                    json.dumps(plan.to_dict(), ensure_ascii=False),
                    max_attempts,
                    now,
                    now,
                ),
            )
            for step in plan.steps:
                self._db.execute(
                    """INSERT INTO steps
                       (task_id,step_id,state,tool,params_json,max_attempts,
                        next_attempt_at,updated_at)
                       VALUES (?,?,?,?,?,?,?,?)""",
                    (
                        task_id,
                        step.id,
                        TaskState.QUEUED.value,
                        step.tool,
                        json.dumps(step.params, ensure_ascii=False),
                        step.max_attempts,
                        now,
                        now,
                    ),
                )
            self._event(task_id, "task.created", {"goal": plan.goal, "steps": len(plan.steps)}, now)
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

    def claim_task(
        self, task_id: str, worker_id: str, *, lease_seconds: int = 120
    ) -> TaskLease | None:
        """Return a fresh grant or None. Keep this exact grant for all worker writes."""
        with self._write() as now:
            cursor = self._db.execute(
                """UPDATE tasks SET state='running', worker_id=?, lease_until=?,
                          lease_epoch=lease_epoch+1, updated_at=?
                   WHERE task_id=? AND state IN ('queued','running')
                     AND (lease_until IS NULL OR lease_until<=?)""",
                (worker_id, now + lease_seconds, now, task_id, now),
            )
            if cursor.rowcount != 1:
                return None
            row = self._db.execute("SELECT lease_epoch FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            return TaskLease(task_id, worker_id, row["lease_epoch"])

    def heartbeat(self, lease: TaskLease, *, lease_seconds: int = 120) -> None:
        with self._write(lease) as now:
            self._db.execute(
                "UPDATE tasks SET lease_until=?, updated_at=? WHERE task_id=?",
                (now + lease_seconds, now, lease.task_id),
            )

    def start_step(self, lease: TaskLease, step: StepSpec, *, lease_seconds: int = 120) -> int:
        with self._write(lease) as now:
            self._db.execute(
                "UPDATE tasks SET lease_until=?, attempt=attempt+1, updated_at=? WHERE task_id=?",
                (now + lease_seconds, now, lease.task_id),
            )
            changed = self._db.execute(
                """UPDATE steps SET state='running', attempt=attempt+1, updated_at=?
                   WHERE task_id=? AND step_id=? AND state IN ('queued','running')""",
                (now, lease.task_id, step.id),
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
        with self._write(lease) as now:
            retry = retry_at is not None
            changed = self._db.execute(
                """UPDATE steps SET state=?, error=?, next_attempt_at=?, updated_at=?
                   WHERE task_id=? AND step_id=? AND state='running'""",
                ("queued" if retry else "failed", error[:2000], retry_at or 0, now, lease.task_id, step.id),
            )
            if changed.rowcount != 1:
                raise ValueError(f"step is not running: {step.id}")
            event = "tool.retry" if retry else "tool.failed"
            self._event(lease, event, {"step": step.id, "code": code}, now)
            if retry:
                self._release(lease.task_id, TaskState.WAITING_EXTERNAL, now)
            else:
                self._fail(lease, f"step failed: {step.id}", now)

    def finish_task(self, lease: TaskLease, result: Any) -> None:
        with self._write(lease) as now:
            if self._db.execute(
                "SELECT 1 FROM steps WHERE task_id=? AND state!='done' LIMIT 1", (lease.task_id,)
            ).fetchone():
                raise ValueError("cannot finish a task with incomplete steps")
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
            state = TaskState.WAITING_EXTERNAL if waiting_external else TaskState.QUEUED
            self._release(lease.task_id, state, now)

    def _release(self, task_id: str, state: TaskState, now: float) -> None:
        self._db.execute(
            "UPDATE tasks SET state=?, lease_until=NULL, worker_id=NULL, updated_at=? WHERE task_id=?",
            (state.value, now, task_id),
        )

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
            task_id = source  # task.created precedes the first claim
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
