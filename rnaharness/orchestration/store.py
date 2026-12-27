"""SQLite-backed durable ledger for RNA tasks and events."""
from __future__ import annotations

import json
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any

from .models import TaskPlan, TaskState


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


class TaskStore:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.executescript(SCHEMA)
        self._db.commit()

    def close(self) -> None:
        self._db.close()

    def create_task(
        self,
        session_id: str,
        plan: TaskPlan,
        *,
        idempotency_key: str | None = None,
        max_attempts: int = 3,
    ) -> str:
        key = idempotency_key or uuid.uuid4().hex
        existing = self._db.execute(
            "SELECT task_id FROM tasks WHERE idempotency_key=?", (key,)
        ).fetchone()
        if existing:
            return str(existing["task_id"])
        task_id = uuid.uuid4().hex
        now = time.time()
        with self._db:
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
        self.append_event(task_id, "task.created", {"goal": plan.goal, "steps": len(plan.steps)})
        return task_id

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        row = self._db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if not row:
            return None
        payload = dict(row)
        payload["plan"] = json.loads(payload.pop("plan_json"))
        payload["result"] = json.loads(payload["result_json"]) if payload.get("result_json") else None
        payload["steps"] = [dict(s) for s in self._db.execute(
            "SELECT * FROM steps WHERE task_id=? ORDER BY rowid", (task_id,)
        ).fetchall()]
        for step in payload["steps"]:
            step["params"] = json.loads(step.pop("params_json"))
            step["result"] = json.loads(step["result_json"]) if step.get("result_json") else None
        return payload

    def claim_task(self, task_id: str, worker_id: str, *, lease_seconds: int = 120) -> bool:
        now = time.time()
        with self._db:
            cursor = self._db.execute(
                """UPDATE tasks SET state=?, worker_id=?, lease_until=?, updated_at=?
                   WHERE task_id=? AND state IN (?,?)
                     AND (lease_until IS NULL OR lease_until<=?)""",
                (
                    TaskState.RUNNING.value,
                    worker_id,
                    now + lease_seconds,
                    now,
                    task_id,
                    TaskState.QUEUED.value,
                    TaskState.RUNNING.value,
                    now,
                ),
            )
        return cursor.rowcount == 1

    def heartbeat(self, task_id: str, worker_id: str, *, lease_seconds: int = 120) -> None:
        now = time.time()
        with self._db:
            self._db.execute(
                "UPDATE tasks SET lease_until=?, updated_at=? WHERE task_id=? AND worker_id=?",
                (now + lease_seconds, now, task_id, worker_id),
            )

    def set_step_state(
        self,
        task_id: str,
        step_id: str,
        state: str,
        *,
        result: Any = None,
        error: str | None = None,
        attempt: int | None = None,
        next_attempt_at: float | None = None,
    ) -> None:
        fields = ["state=?", "updated_at=?"]
        values: list[Any] = [state, time.time()]
        if result is not None:
            fields.append("result_json=?")
            values.append(json.dumps(result, ensure_ascii=False, default=str))
        if error is not None:
            fields.append("error=?")
            values.append(error[:2000])
        if attempt is not None:
            fields.append("attempt=?")
            values.append(attempt)
        if next_attempt_at is not None:
            fields.append("next_attempt_at=?")
            values.append(next_attempt_at)
        values.extend([task_id, step_id])
        with self._db:
            self._db.execute(
                f"UPDATE steps SET {','.join(fields)} WHERE task_id=? AND step_id=?",
                values,
            )

    def increment_task_attempt(self, task_id: str) -> int:
        with self._db:
            self._db.execute(
                "UPDATE tasks SET attempt=attempt+1, updated_at=? WHERE task_id=?",
                (time.time(), task_id),
            )
        row = self._db.execute("SELECT attempt FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        return int(row["attempt"]) if row else 0

    def finish_task(self, task_id: str, result: Any) -> None:
        now = time.time()
        with self._db:
            self._db.execute(
                """UPDATE tasks SET state=?, result_json=?, error=NULL,
                   lease_until=NULL, worker_id=NULL, updated_at=? WHERE task_id=?""",
                (TaskState.DONE.value, json.dumps(result, ensure_ascii=False, default=str), now, task_id),
            )
        self.append_event(task_id, "task.completed", {"result": result})

    def fail_task(self, task_id: str, error: str) -> None:
        now = time.time()
        with self._db:
            self._db.execute(
                """UPDATE tasks SET state=?, error=?, lease_until=NULL,
                   worker_id=NULL, updated_at=? WHERE task_id=?""",
                (TaskState.FAILED.value, error[:2000], now, task_id),
            )
        self.append_event(task_id, "task.failed", {"error": error[:2000]})

    def release_task(self, task_id: str, worker_id: str, *, waiting_external: bool = False) -> None:
        state = TaskState.WAITING_EXTERNAL.value if waiting_external else TaskState.QUEUED.value
        with self._db:
            self._db.execute(
                """UPDATE tasks SET state=?, lease_until=NULL, worker_id=NULL, updated_at=?
                   WHERE task_id=? AND worker_id=? AND state=?""",
                (state, time.time(), task_id, worker_id, TaskState.RUNNING.value),
            )

    def list_tasks(self, *, state: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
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

    def append_event(self, task_id: str, event_type: str, payload: dict[str, Any] | None = None) -> None:
        with self._db:
            self._db.execute(
                "INSERT INTO events(task_id,event_type,payload_json,created_at) VALUES (?,?,?,?)",
                (
                    task_id,
                    event_type,
                    json.dumps(payload or {}, ensure_ascii=False, default=str),
                    time.time(),
                ),
            )

    def list_events(self, task_id: str, *, limit: int = 100) -> list[dict[str, Any]]:
        rows = self._db.execute(
            "SELECT * FROM events WHERE task_id=? ORDER BY seq DESC LIMIT ?", (task_id, limit)
        ).fetchall()
        out = []
        for row in rows:
            item = dict(row)
            item["payload"] = json.loads(item.pop("payload_json"))
            out.append(item)
        return out
