"""Local operator registry and resource reservations for the synthetic project ledger."""

from __future__ import annotations

import json
import math
import re
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING

from ..compute.scheduler import Node, Resources, choose
from ..orchestration import LeaseLost, TaskLease

if TYPE_CHECKING:
    from .store import ProjectStore

SCHEMA = """
CREATE TABLE IF NOT EXISTS compute_nodes (
    node_id TEXT PRIMARY KEY,
    projects_json TEXT NOT NULL,
    cpu_cores INTEGER NOT NULL, gpu_count INTEGER NOT NULL,
    cost_ms INTEGER NOT NULL, ttl_seconds REAL NOT NULL,
    draining INTEGER NOT NULL DEFAULT 0, gpu_busy INTEGER NOT NULL DEFAULT 0,
    session_id TEXT, heartbeat_at REAL, expires_at REAL
);
CREATE TABLE IF NOT EXISTS task_resources (
    task_id TEXT PRIMARY KEY REFERENCES project_tasks,
    cpu_cores INTEGER NOT NULL, gpu_count INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS node_assignments (
    task_id TEXT NOT NULL REFERENCES project_tasks, epoch INTEGER NOT NULL,
    node_id TEXT NOT NULL REFERENCES compute_nodes, session_id TEXT NOT NULL,
    assigned_at REAL NOT NULL, released_at REAL, release_reason TEXT,
    PRIMARY KEY(task_id,epoch)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_slot_per_node
ON node_assignments(node_id) WHERE released_at IS NULL;
CREATE TABLE IF NOT EXISTS node_audit (
    node_id TEXT NOT NULL REFERENCES compute_nodes, action TEXT NOT NULL, at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS worker_identities (
    fingerprint BLOB PRIMARY KEY, node_id TEXT NOT NULL REFERENCES compute_nodes,
    policy_version INTEGER NOT NULL, revoked_at REAL, UNIQUE(node_id,policy_version)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_live_identity
ON worker_identities(node_id) WHERE revoked_at IS NULL;
CREATE TABLE IF NOT EXISTS worker_sessions (
    session_id TEXT PRIMARY KEY, node_id TEXT NOT NULL, policy_version INTEGER NOT NULL,
    registration_id TEXT NOT NULL, disconnect_id TEXT, UNIQUE(node_id,registration_id),
    FOREIGN KEY(node_id,policy_version) REFERENCES worker_identities(node_id,policy_version)
);
CREATE TABLE IF NOT EXISTS worker_jobs (
    session_id TEXT NOT NULL REFERENCES worker_sessions, claim_id TEXT NOT NULL,
    task_id TEXT NOT NULL, epoch INTEGER NOT NULL, attempt_id INTEGER NOT NULL,
    progress INTEGER NOT NULL DEFAULT 0, report_id TEXT, report_digest BLOB, final_state TEXT,
    PRIMARY KEY(session_id,claim_id), UNIQUE(task_id,epoch), UNIQUE(session_id,report_id),
    FOREIGN KEY(task_id,epoch) REFERENCES node_assignments(task_id,epoch)
);
-- An older local worker must not be able to impersonate an enrolled or revoked node.
CREATE TRIGGER IF NOT EXISTS require_worker_identity BEFORE UPDATE OF session_id ON compute_nodes
WHEN NEW.session_id IS NOT NULL AND EXISTS (SELECT 1 FROM worker_identities WHERE node_id=NEW.node_id)
 AND NOT EXISTS (
    SELECT 1 FROM worker_sessions JOIN worker_identities USING(node_id,policy_version)
    WHERE node_id=NEW.node_id AND session_id=NEW.session_id AND revoked_at IS NULL
 )
BEGIN
    SELECT RAISE(ABORT,'enrolled node requires an authenticated worker');
END;
-- Also reject a claim by an older writer that lacks the reservation hook.
CREATE TRIGGER IF NOT EXISTS require_node_assignment BEFORE UPDATE OF lease_epoch ON tasks
WHEN NEW.lease_epoch > OLD.lease_epoch AND EXISTS (SELECT 1 FROM compute_nodes)
 AND EXISTS (SELECT 1 FROM project_tasks WHERE task_id=NEW.task_id)
 AND NOT EXISTS (SELECT 1 FROM node_assignments WHERE task_id=NEW.task_id AND epoch=NEW.lease_epoch)
BEGIN
    SELECT RAISE(ABORT,'managed task requires node admission');
END;
-- Lost contact, an expired lease and an unknown outcome do not prove the slot is free.
CREATE TRIGGER IF NOT EXISTS release_node_assignment AFTER UPDATE OF state ON tasks
WHEN OLD.state IN ('running','cancel_requested')
 AND NEW.state IN ('done','cancelled','failed','retry_wait','queued')
BEGIN
    UPDATE node_assignments SET released_at=NEW.updated_at, release_reason=NEW.state
    WHERE task_id=NEW.task_id AND epoch=NEW.lease_epoch AND released_at IS NULL;
END;
"""

NODE_VIEW = """
SELECT n.*,a.task_id,a.epoch,a.session_id AS assignment_session,
       t.lease_epoch,t.lease_until,t.state AS task_state
FROM compute_nodes n
LEFT JOIN node_assignments a ON a.node_id=n.node_id AND a.released_at IS NULL
LEFT JOIN tasks t ON t.task_id=a.task_id
"""

# Tasks submitted before node registration use the original single-CPU contract.
DEMAND = "COALESCE(r.cpu_cores,1) AS cpu_cores,COALESCE(r.gpu_count,0) AS gpu_count"


class NodeRegistry:
    """One local store connection represents at most one live worker session."""

    def __init__(self, store: ProjectStore):
        self._store = store
        self._db = store._db
        self._db.executescript(SCHEMA)
        self.node_id: str | None = None
        self._session: str | None = None

    def managed(self) -> bool:
        """Read within the caller's transaction. Offline or drained nodes still count."""
        return self._db.execute("SELECT 1 FROM compute_nodes LIMIT 1").fetchone() is not None

    def register(
        self, node_id: str, projects: list[str], *, capacity: Resources, cost_ms: int = 100, ttl_seconds: float = 6
    ) -> None:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", node_id):
            raise ValueError("invalid node identifier")
        if type(cost_ms) is not int or not 1 <= cost_ms <= 86_400_000:
            raise ValueError("invalid estimated duration")
        if not math.isfinite(ttl_seconds) or not 0.5 <= ttl_seconds <= 300:
            raise ValueError("node ttl must be between 0.5 and 300 seconds")
        with self._store._write() as now:
            known = {r[0] for r in self._db.execute("SELECT DISTINCT project_id FROM project_inputs")}
            if not projects or not set(projects) <= known:
                raise ValueError("explicit known projects required")
            if self._db.execute("SELECT 1 FROM compute_nodes WHERE node_id=?", (node_id,)).fetchone():
                raise ValueError("node already registered")
            if (
                not self.managed()
                and self._db.execute(
                    """SELECT 1 FROM project_tasks JOIN tasks USING(task_id)
                   WHERE state IN ('running','cancel_requested') AND lease_until>? LIMIT 1""",
                    (now,),
                ).fetchone()
            ):
                raise ValueError("wait for active local tasks before enabling managed workers")
            self._db.execute(
                """INSERT INTO compute_nodes(node_id,projects_json,cpu_cores,gpu_count,cost_ms,ttl_seconds)
                   VALUES (?,?,?,?,?,?)""",
                (
                    node_id,
                    json.dumps(sorted(set(projects))),
                    capacity.cpu_cores,
                    capacity.gpu_count,
                    cost_ms,
                    ttl_seconds,
                ),
            )
            self._audit(node_id, "registered", now)

    def _audit(self, node_id: str, action: str, now: float) -> None:
        self._db.execute("INSERT INTO node_audit VALUES (?,?,?)", (node_id, action, now))

    def _lookup(self, node_id: str):
        row = self._db.execute(NODE_VIEW + " WHERE n.node_id=?", (node_id,)).fetchone()
        if not row:
            raise ValueError("unknown node")
        return row

    def control(self, node_id: str, action: str) -> None:
        with self._store._write() as now:
            row = self._lookup(node_id)
            if action in ("drain", "resume"):
                self._db.execute("UPDATE compute_nodes SET draining=? WHERE node_id=?", (action == "drain", node_id))
            elif action in ("gpu-busy", "gpu-idle") and row["gpu_count"]:
                self._db.execute("UPDATE compute_nodes SET gpu_busy=? WHERE node_id=?", (action == "gpu-busy", node_id))
            elif action == "confirm-idle":
                # An operator must verify the old execution stopped before clearing a stranded slot.
                if (
                    not row["task_id"]
                    or (row["expires_at"] or 0) > now
                    or (row["lease_epoch"] == row["epoch"] and (row["lease_until"] or 0) > now)
                ):
                    raise ValueError("only an offline node with an expired assignment can be cleared")
                self._db.execute(
                    """UPDATE node_assignments SET released_at=?, release_reason='confirmed_idle'
                       WHERE node_id=? AND released_at IS NULL""",
                    (now, node_id),
                )
            else:
                raise ValueError("unsupported node operation")
            self._audit(node_id, action, now)

    def connect(self, node_id: str) -> float:
        """Establish a fresh session. A previous process cannot renew this incarnation."""
        session = uuid.uuid4().hex
        with self._store._write() as now:
            if self._db.execute("SELECT 1 FROM worker_identities WHERE node_id=?", (node_id,)).fetchone():
                raise ValueError("enrolled node requires an authenticated worker")
            ttl = self._connect(node_id, session, now)
        self.node_id, self._session = node_id, session
        return ttl

    def _connect(self, node_id: str, session: str, now: float) -> float:
        row = self._lookup(node_id)
        if self._session or (row["expires_at"] or 0) > now or row["task_id"]:
            raise ValueError("node already online or requires idle confirmation")
        self._db.execute(
            "UPDATE compute_nodes SET session_id=?,heartbeat_at=?,expires_at=? WHERE node_id=?",
            (session, now, now + row["ttl_seconds"], node_id),
        )
        self._audit(node_id, "connected", now)
        return row["ttl_seconds"]

    def pulse(self) -> None:
        with self._store._write() as now:
            self._pulse(now)

    def _pulse(self, now: float) -> None:
        changed = self._db.execute(
            """UPDATE compute_nodes SET heartbeat_at=?,expires_at=?+ttl_seconds
               WHERE node_id=? AND session_id=? AND expires_at>?""",
            (now, now, self.node_id, self._session, now),
        )
        if not changed.rowcount:
            raise LeaseLost("node session expired")

    def disconnect(self) -> None:
        with self._store._write() as now:
            self._disconnect(now)
        self.node_id = self._session = None

    def _disconnect(self, now: float) -> None:
        changed = self._db.execute(
            "UPDATE compute_nodes SET session_id=NULL,expires_at=NULL WHERE node_id=? AND session_id=?",
            (self.node_id, self._session),
        )
        if changed.rowcount:
            self._audit(self.node_id, "disconnected", now)

    @contextmanager
    def bound(self, node_id: str, session_id: str, now: float) -> Iterator[None]:
        """Bind one authenticated call while the caller holds the store transaction lock."""
        if self._session:
            raise RuntimeError("node connection already in use")
        self.node_id, self._session = node_id, session_id
        try:
            self.require_session(now)
            yield
        finally:
            self.node_id = self._session = None

    @staticmethod
    def _node(row, now: float) -> Node:
        online = (row["expires_at"] or 0) > now
        occupied = row["task_id"] is not None
        healthy = (
            online
            and row["session_id"] == row["assignment_session"]
            and row["epoch"] == row["lease_epoch"]
            and row["task_state"] in ("running", "cancel_requested")
            and (row["lease_until"] or 0) > now
        )
        return Node(
            node_id=row["node_id"],
            projects=frozenset(json.loads(row["projects_json"])),
            capacity=Resources(row["cpu_cores"], row["gpu_count"]),
            cost_ms=row["cost_ms"],
            online=online,
            draining=bool(row["draining"]),
            gpu_busy=bool(row["gpu_busy"]),
            occupied=occupied,
            quarantined=occupied and not healthy,
        )

    def status(self) -> list[dict]:
        with self._store._read():
            now = time.time()
            result = []
            for row in self._db.execute(NODE_VIEW + " ORDER BY n.node_id"):
                node = self._node(row, now)
                result.append(
                    {
                        "node_id": node.node_id,
                        "projects": sorted(node.projects),
                        "state": node.state,
                        "online": node.online,
                        "draining": node.draining,
                        "gpu_busy": node.gpu_busy,
                        "cpu_cores": node.capacity.cpu_cores,
                        "gpu_count": node.capacity.gpu_count,
                        "cost_ms": node.cost_ms,
                        "heartbeat_at": row["heartbeat_at"],
                        "expires_at": row["expires_at"],
                        "task_id": row["task_id"],
                        "epoch": row["epoch"],
                    }
                )
            return result

    def snapshot(self, now: float) -> list[Node]:
        """Evaluate membership, liveness and occupancy against one transaction snapshot."""
        return [self._node(row, now) for row in self._db.execute(NODE_VIEW)]

    def require_session(self, now: float) -> None:
        if not self._db.execute(
            "SELECT 1 FROM compute_nodes WHERE node_id=? AND session_id=? AND expires_at>?",
            (self.node_id, self._session, now),
        ).fetchone():
            raise LeaseLost("node session expired")

    def admit(self, lease: TaskLease, now: float) -> bool:
        """Called under BEGIN IMMEDIATE. No worker can rely on a stale queue scan."""
        if not self.managed():
            return True
        if self.node_id is None:
            return False
        self.require_session(now)
        row = self._db.execute(
            f"""SELECT p.project_id,{DEMAND} FROM project_tasks p
                LEFT JOIN task_resources r USING(task_id) WHERE p.task_id=?""",
            (lease.task_id,),
        ).fetchone()
        if not row:
            return False
        demand = Resources(row["cpu_cores"], row["gpu_count"])
        if choose(self.snapshot(now), row["project_id"], demand).node_id != self.node_id:
            return False
        self._db.execute(
            """INSERT INTO node_assignments(task_id,epoch,node_id,session_id,assigned_at)
               VALUES (?,?,?,?,?)""",
            (lease.task_id, lease.epoch, self.node_id, self._session, now),
        )
        self._store._event(lease, "task.assigned", {"node_id": self.node_id}, now)
        return True

    def require_assignment(self, lease: TaskLease, now: float) -> None:
        if not self.managed():
            return
        if not self._db.execute(
            """SELECT 1 FROM node_assignments a JOIN compute_nodes n USING(node_id,session_id)
               WHERE a.task_id=? AND a.epoch=? AND a.node_id=? AND a.session_id=?
               AND a.released_at IS NULL AND n.expires_at>?""",
            (lease.task_id, lease.epoch, self.node_id, self._session, now),
        ).fetchone():
            raise LeaseLost("node assignment expired")
