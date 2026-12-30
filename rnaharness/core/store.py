"""Project policy, durable submissions and immutable receipts for the local demo."""

from __future__ import annotations

import json
import secrets
import sqlite3
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from ..compute.scheduler import Node, Resources, choose
from ..orchestration import StepSpec, TaskLease, TaskPlan, TaskStore
from ..orchestration.store import DUE_TASKS
from .access import AccessDenied, InvalidToken
from .artifacts import (
    CorruptArtifact,
    LocalArtifactStore,
    StorageUnavailable,
    digest,
    verify,
)
from .knowledge import Knowledge
from .nodes import DEMAND, NodeRegistry
from .transfers import Transfers

TOOL = "demo.checksum"
DEFAULT_RESOURCES = Resources()
SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS actors (
    actor_id TEXT PRIMARY KEY, token_digest TEXT UNIQUE NOT NULL
);
CREATE TABLE IF NOT EXISTS memberships (
    project_id TEXT NOT NULL, actor_id TEXT NOT NULL REFERENCES actors,
    role TEXT NOT NULL CHECK(role IN ('member','reader')), grant_id TEXT NOT NULL,
    PRIMARY KEY(project_id,actor_id)
);
CREATE TABLE IF NOT EXISTS project_audit (
    project_id TEXT NOT NULL, actor_id TEXT NOT NULL, action TEXT NOT NULL, at REAL NOT NULL, task_id TEXT
);
CREATE TABLE IF NOT EXISTS project_inputs (
    project_id TEXT NOT NULL, input_ref TEXT NOT NULL, content BLOB NOT NULL,
    PRIMARY KEY(project_id,input_ref)
);
CREATE TABLE IF NOT EXISTS project_tasks (
    task_id TEXT PRIMARY KEY REFERENCES tasks, project_id TEXT NOT NULL,
    actor_id TEXT NOT NULL REFERENCES actors, input_ref TEXT NOT NULL, key_digest TEXT NOT NULL,
    FOREIGN KEY(project_id,input_ref) REFERENCES project_inputs,
    UNIQUE(project_id,actor_id,key_digest)
);
-- Expose opaque cursors without disclosing gaps in the shared ledger sequence.
CREATE TABLE IF NOT EXISTS project_events (
    seq INTEGER PRIMARY KEY REFERENCES events, project_id TEXT NOT NULL,
    event_id TEXT UNIQUE NOT NULL DEFAULT (lower(hex(randomblob(16))))
);
CREATE INDEX IF NOT EXISTS project_events_order ON project_events(project_id,seq);
-- task.created precedes its project mapping. Both writes share the submission transaction.
CREATE TRIGGER IF NOT EXISTS map_initial_events AFTER INSERT ON project_tasks BEGIN
    INSERT INTO project_events(seq,project_id)
    SELECT seq,NEW.project_id FROM events WHERE task_id=NEW.task_id;
END;
CREATE TRIGGER IF NOT EXISTS map_project_event AFTER INSERT ON events BEGIN
    INSERT INTO project_events(seq,project_id)
    SELECT NEW.seq,project_id FROM project_tasks WHERE task_id=NEW.task_id;
END;
CREATE TABLE IF NOT EXISTS artifacts (
    artifact_id TEXT PRIMARY KEY, task_id TEXT UNIQUE NOT NULL REFERENCES project_tasks,
    content BLOB NOT NULL, digest TEXT NOT NULL, tool TEXT NOT NULL, tool_version TEXT NOT NULL,
    worker_id TEXT NOT NULL, epoch INTEGER NOT NULL, executed_at REAL NOT NULL,
    published_by TEXT NOT NULL, publication_epoch INTEGER NOT NULL, published_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS artifact_namespace (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), namespace TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS artifact_audit (
    actor_id TEXT NOT NULL REFERENCES actors, artifact_id TEXT REFERENCES artifacts,
    operation TEXT NOT NULL, outcome TEXT NOT NULL, at REAL NOT NULL
);
"""

# Keep missing input mappings visible to integrity checks and garbage collection.
# The server only accepts the one canonical receipt for a versioned demo input.
RECEIPT_SOURCE = """
SELECT a.artifact_id,a.task_id,a.content,a.storage_ref,a.digest,a.size_bytes,a.version,
       p.input_ref,p.project_id,p.actor_id,i.content AS original
FROM artifacts a
LEFT JOIN project_tasks p ON p.task_id=a.task_id
LEFT JOIN project_inputs i ON i.project_id=p.project_id AND i.input_ref=p.input_ref
"""

# Only these columns may be returned to a project client, including on a fresh
# authorization check after a slow object read.
LINEAGE = f"""
SELECT p.project_id,p.actor_id,p.task_id,p.input_ref,a.artifact_id,a.digest,a.size_bytes,a.version,
       a.tool,a.tool_version,a.worker_id,a.epoch,a.executed_at,a.published_by,
       a.publication_epoch,a.published_at,t.created_at AS submitted_at,t.attempt,
       execution.node_id,publisher.node_id AS publication_node_id,{DEMAND}
FROM artifacts a JOIN project_tasks p USING(task_id) JOIN tasks t USING(task_id)
LEFT JOIN task_resources r USING(task_id)
LEFT JOIN node_assignments execution ON execution.task_id=a.task_id AND execution.epoch=a.epoch
LEFT JOIN node_assignments publisher ON publisher.task_id=a.task_id AND publisher.epoch=a.publication_epoch
WHERE a.artifact_id=? AND a.task_id=? AND p.project_id=? AND p.input_ref=?
  AND a.digest=? AND a.version=? AND a.size_bytes=? AND t.state='done'
"""

TASK_VIEW = f"""
SELECT p.task_id,p.project_id,p.actor_id,p.input_ref,t.state,t.attempt,t.created_at,t.updated_at,
       t.cancel_reason,t.lease_until,a.artifact_id,a.digest,n.node_id,{DEMAND},
       CASE WHEN t.state='done' THEN 100
            WHEN t.state IN ('running','cancel_requested') THEN j.progress END AS progress_percent
FROM project_tasks p JOIN tasks t USING(task_id) LEFT JOIN artifacts a USING(task_id)
LEFT JOIN task_resources r USING(task_id)
LEFT JOIN node_assignments n ON n.task_id=p.task_id AND n.epoch=COALESCE(a.epoch,t.lease_epoch)
LEFT JOIN worker_jobs j ON j.task_id=p.task_id AND j.epoch=t.lease_epoch
"""


# These terminal decisions never need a worker to load a plan or read a project input.
UNCONFIRMED = """
SELECT t.task_id,t.state FROM tasks t JOIN project_tasks p USING(task_id)
WHERE t.state IN ('running','cancel_requested') AND t.lease_until<=?
AND (t.state='cancel_requested' OR EXISTS (
    SELECT 1 FROM steps s WHERE s.task_id=t.task_id AND s.state='running' AND s.attempt>=s.max_attempts
)) LIMIT 32
"""


class UnsupportedResources(ValueError):
    pass


class CursorExpired(Exception):
    pass


def _task_view(row: sqlite3.Row, actor: str, grant: sqlite3.Row, nodes: list[Node], now: float) -> dict:
    fields = dict(row)
    if grant["artifact_grant_id"] is None:
        fields["artifact_id"] = fields["digest"] = None
    state = fields["state"]
    lease_until = fields.pop("lease_until")
    demand = Resources(fields.pop("cpu_cores"), fields.pop("gpu_count"))
    reason = {
        "retry_wait": "retry_backoff",
        "cancel_requested": "waiting_for_cancellation_ack",
        "unknown": "manual_review_required",
    }.get(state)
    if state == "queued":
        reason = choose(nodes, row["project_id"], demand).wait_reason if nodes else None
        reason = reason or "waiting_for_worker"
    elif state == "running" and (
        (lease_until or 0) <= now or any(n.node_id == row["node_id"] and n.quarantined for n in nodes)
    ):
        reason = "waiting_for_recovery"
    return {
        **fields,
        "resources": demand.as_dict(),
        "can_cancel": grant["role"] == "member"
        and actor == row["actor_id"]
        and state in ("queued", "running", "retry_wait"),
        "wait_reason": reason,
    }


class ProjectStore(TaskStore):
    def __init__(self, path: Path | str):
        super().__init__(path, replay_safe_tools={TOOL})
        self._db.executescript(SCHEMA)
        self._db.execute("PRAGMA synchronous=FULL")
        self.nodes = NodeRegistry(self)
        self.files = self._artifact_store()
        self.transfers = Transfers(self)
        self.knowledge = Knowledge(self)

    def _artifact_store(self) -> LocalArtifactStore:
        # Additive upgrade. Old receipts remain readable until the operator migrates them.
        with self._write():
            if "artifact_grant_id" not in {r["name"] for r in self._db.execute("PRAGMA table_info(memberships)")}:
                self._db.execute("ALTER TABLE memberships ADD COLUMN artifact_grant_id TEXT")
                self._db.execute("UPDATE memberships SET artifact_grant_id=grant_id")
            if "storage_ref" not in {r["name"] for r in self._db.execute("PRAGMA table_info(artifacts)")}:
                self._db.execute("ALTER TABLE artifacts ADD COLUMN storage_ref TEXT")
                self._db.execute("ALTER TABLE artifacts ADD COLUMN size_bytes INTEGER NOT NULL DEFAULT 0")
                self._db.execute("ALTER TABLE artifacts ADD COLUMN version INTEGER NOT NULL DEFAULT 1")
                self._db.execute("UPDATE artifacts SET size_bytes=length(content)")
            self._db.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_object_per_receipt ON artifacts(storage_ref)")
            self._db.execute("INSERT OR IGNORE INTO artifact_namespace VALUES (1,lower(hex(randomblob(16))))")
            namespace = self._db.execute("SELECT namespace FROM artifact_namespace WHERE singleton=1").fetchone()[0]
        return LocalArtifactStore(self.db_path, namespace)

    def _admit(self, lease: TaskLease, now: float) -> bool:
        return self.nodes.admit(lease, now)

    def _require_lease(self, lease: TaskLease, now: float, *, allow_cancel: bool = False) -> None:
        super()._require_lease(lease, now, allow_cancel=allow_cancel)
        self.nodes.require_assignment(lease, now)

    @contextmanager
    def _read(self) -> Iterator[None]:
        # Authorization and the data it covers must come from the same snapshot.
        with self._lock, self._db:
            self._db.execute("BEGIN")
            yield

    def bootstrap(self) -> dict[str, str]:
        """Local operator command. Never reset a running demo's credentials."""
        # Set once for this local demo database. Readers can then coexist with worker commits.
        with self._lock:
            self._db.execute("PRAGMA journal_mode=WAL").fetchone()
        tokens = {name: secrets.token_urlsafe(32) for name in ("alice", "bob", "carol")}
        with self._write() as now:
            if self._db.execute("SELECT 1 FROM actors LIMIT 1").fetchone():
                raise ValueError("demo already initialized")
            self._db.executemany(
                "INSERT INTO actors VALUES (?,?)",
                [(name, digest(token.encode())) for name, token in tokens.items()],
            )
            for project in ("A", "B"):
                for ref in ("art_demo_001@1", "art_demo_002@1"):
                    self._db.execute(
                        "INSERT INTO project_inputs VALUES (?,?,?)",
                        (project, ref, f"synthetic {project} {ref}\n".encode()),
                    )
            self._grant("A", "alice", "member", now, artifacts=True)
            self._grant("B", "bob", "member", now, artifacts=True)
            self._grant("A", "carol", "reader", now, artifacts=True)
        return tokens

    def set_role(self, project: str, actor: str, role: str | None) -> None:
        """Only the local operator can change membership. Each grant invalidates prior streams."""
        with self._write() as now:
            if not self._db.execute(
                "SELECT 1 FROM actors LEFT JOIN disabled_actors USING(actor_id) WHERE actor_id=? AND disabled_at IS NULL",
                (actor,),
            ).fetchone():
                raise ValueError("unknown or disabled actor")
            if not self._db.execute("SELECT 1 FROM project_inputs WHERE project_id=?", (project,)).fetchone():
                raise ValueError("unknown project")
            self._grant(project, actor, role, now)

    def set_artifact_access(self, project: str, actor: str, *, allow: bool) -> None:
        """A separate operator grant for receipt bytes and their lineage, scoped to a membership."""
        if type(allow) is not bool:
            raise ValueError("an explicit allow or deny decision is required")
        with self._write() as now:
            changed = self._db.execute(
                "UPDATE memberships SET artifact_grant_id=? WHERE project_id=? AND actor_id=?",
                (uuid.uuid4().hex if allow else None, project, actor),
            )
            if not changed.rowcount:
                raise ValueError("artifact access requires a current project membership")
            action = "artifacts_allowed" if allow else "artifacts_denied"
            self._db.execute("INSERT INTO project_audit VALUES (?,?,?,?,NULL)", (project, actor, action, now))

    def _grant(self, project: str, actor: str, role: str | None, now: float, *, artifacts: bool = False) -> None:
        if role is None:
            self._db.execute("DELETE FROM memberships WHERE project_id=? AND actor_id=?", (project, actor))
        else:
            self._db.execute(
                """INSERT OR REPLACE INTO memberships(project_id,actor_id,role,grant_id,artifact_grant_id)
                   VALUES (?,?,?,?,?)""",
                (project, actor, role, uuid.uuid4().hex, uuid.uuid4().hex if artifacts else None),
            )
        self._db.execute("INSERT INTO project_audit VALUES (?,?,?,?,NULL)", (project, actor, role or "revoked", now))

    def _actor(self, token: str) -> str:
        row = self._db.execute("SELECT actor_id FROM actors WHERE token_digest=?", (digest(token.encode()),)).fetchone()
        if not row:
            raise InvalidToken
        return row["actor_id"]

    def _member(self, actor: str, project: str, *, compute: bool = False) -> sqlite3.Row:
        row = self._db.execute(
            "SELECT role,grant_id,artifact_grant_id FROM memberships WHERE actor_id=? AND project_id=?",
            (actor, project),
        ).fetchone()
        if not row or (compute and row["role"] != "member"):
            raise AccessDenied
        return row

    def submit(self, token: str, project: str, key: str, ref: str, *, resources: Resources = DEFAULT_RESOURCES) -> str:
        with self._write() as now:
            actor = self._actor(token)
            self._member(actor, project, compute=True)
            if not self._db.execute(
                "SELECT 1 FROM project_inputs WHERE project_id=? AND input_ref=?", (project, ref)
            ).fetchone():
                raise AccessDenied
            # Map each scoped client key to a private ledger key. Never attach a legacy task.
            scope = (project, actor, digest(key.encode()))
            prior = self._db.execute(
                """SELECT t.idempotency_key FROM project_tasks p JOIN tasks t USING(task_id)
                   WHERE p.project_id=? AND p.actor_id=? AND p.key_digest=?""",
                scope,
            ).fetchone()
            # Keep the original plan hash for submissions made before node scheduling existed.
            params: dict[str, Any] = {"project": project, "ref": ref}
            if resources != DEFAULT_RESOURCES:
                if not self.nodes.managed():
                    raise UnsupportedResources
                params["resources"] = resources.as_dict()
            plan = TaskPlan(TOOL, [StepSpec("checksum", TOOL, params)])
            task_id = self._create_task(
                session_id=json.dumps([project, actor]),
                plan_json=json.dumps(plan.to_dict()),
                key=prior["idempotency_key"] if prior else uuid.uuid4().hex,
                max_attempts=2,
                now=now,
            )
            if not prior:
                self._db.execute(
                    "INSERT INTO project_tasks VALUES (?,?,?,?,?)", (task_id, project, actor, ref, scope[2])
                )
                self._db.execute(
                    "INSERT INTO task_resources VALUES (?,?,?)", (task_id, resources.cpu_cores, resources.gpu_count)
                )
            return task_id

    def task(self, token: str, task_id: str) -> dict:
        with self._read():
            actor = self._actor(token)
            row = self._db.execute(TASK_VIEW + " WHERE p.task_id=?", (task_id,)).fetchone()
            if not row:
                raise AccessDenied
            grant = self._member(actor, row["project_id"])
            now = time.time()
            return _task_view(row, actor, grant, self.nodes.snapshot(now), now)

    def cancel(self, token: str, task_id: str) -> str:
        with self._write() as now:
            actor = self._actor(token)
            row = self._db.execute(
                "SELECT project_id FROM project_tasks WHERE task_id=? AND actor_id=?", (task_id, actor)
            ).fetchone()
            if not row:
                raise AccessDenied
            self._member(actor, row["project_id"], compute=True)
            return self._request_cancel(task_id, "cancelled by submitter", now)

    def snapshot(self, token: str, project: str) -> dict:
        with self._read():
            actor = self._actor(token)
            grant = self._member(actor, project)
            tasks = self._db.execute(TASK_VIEW + " WHERE p.project_id=? ORDER BY t.created_at,p.task_id", (project,))
            cursor = self._db.execute(
                "SELECT event_id FROM project_events WHERE project_id=? ORDER BY seq DESC LIMIT 1", (project,)
            ).fetchone()
            now = time.time()
            nodes = self.nodes.snapshot(now)
            return {
                "tasks": [_task_view(row, actor, grant, nodes, now) for row in tasks],
                "last_event_id": cursor["event_id"] if cursor else "0",
            }

    def open_stream(self, token: str, project: str, cursor: str) -> tuple[str, int]:
        with self._read():
            grant = self._member(self._actor(token), project)
            if cursor == "0":
                return grant["grant_id"], 0
            row = self._db.execute(
                "SELECT seq FROM project_events WHERE project_id=? AND event_id=?", (project, cursor)
            ).fetchone()
            if not row:
                raise CursorExpired
            return grant["grant_id"], row["seq"]

    def next_event(self, token: str, project: str, grant_id: str, cursor: int) -> dict | None:
        try:
            with self._read():
                actor = self._actor(token)
                if self._member(actor, project)["grant_id"] != grant_id:
                    raise AccessDenied
                # Only the public envelope goes on the stream. A result requires a fresh read.
                event = self._db.execute(
                    """SELECT seq,event_id,event_type,task_id,created_at FROM project_events JOIN events USING(seq)
                       WHERE project_id=? AND seq>? ORDER BY seq LIMIT 1""",
                    (project, cursor),
                ).fetchone()
                return dict(event) if event else None
        except AccessDenied:
            # End the read snapshot before acquiring a write lock for the audit entry.
            with self._write() as now:
                self._db.execute(
                    "INSERT INTO project_audit VALUES (?,?,'stream_blocked',?,NULL)", (project, actor, now)
                )
            raise

    def _reconcile_unconfirmed(self) -> None:
        # Avoid taking the SQLite write lock on every idle poll. Verify again as the writer.
        with self._lock:
            if not self._db.execute(UNCONFIRMED, (time.time(),)).fetchone():
                return
        with self._write() as now:
            self._reconcile_expired(now)

    def _reconcile_expired(self, now: float) -> None:
        for row in self._db.execute(UNCONFIRMED, (now,)).fetchall():
            reason = (
                "worker did not confirm cancellation before expiry"
                if row["state"] == "cancel_requested"
                else "last attempt expired at its retry limit"
            )
            self._unknown(row["task_id"], reason, now)

    def ready(self) -> list[str]:
        """Reconcile expired work and return only tasks admissible on this worker."""
        self._reconcile_unconfirmed()
        with self._read():
            now = time.time()
            return self._ready(now)

    def _ready(self, now: float) -> list[str]:
        nodes = self.nodes.snapshot(now)
        if nodes:
            if self.nodes.node_id is None:
                raise ValueError("registered nodes require worker --node-id")
            self.nodes.require_session(now)
        rows = self._db.execute(
            f"""SELECT p.task_id,p.project_id,{DEMAND} FROM project_tasks p JOIN (
                SELECT task_id,updated_at FROM tasks WHERE state='queued'
                UNION ALL {DUE_TASKS}
            ) q USING(task_id) JOIN tasks t USING(task_id) LEFT JOIN task_resources r USING(task_id)
            WHERE t.state!='cancel_requested' ORDER BY q.updated_at,p.task_id""",
            (now, now),
        )
        # Apply the batch limit after admission so a blocked queue prefix cannot starve other projects.
        ready = []
        for row in rows:
            if nodes:
                request = Resources(row["cpu_cores"], row["gpu_count"])
                if choose(nodes, row["project_id"], request).node_id != self.nodes.node_id:
                    continue
            ready.append(row["task_id"])
            if len(ready) == 32:
                break
        return ready

    def checksum(self, tool: str, params: dict) -> dict:
        if tool != TOOL:
            raise ValueError("unsupported demo tool")
        with self._read():
            row = self._db.execute(
                "SELECT content FROM project_inputs WHERE project_id=? AND input_ref=?",
                (params["project"], params["ref"]),
            ).fetchone()
            return {
                "ok": True,
                "tool_version": "1",
                "data": {"input_ref": params["ref"], "sha256": digest(row["content"])},
            }

    def _install_receipt(self, data: bytes, checksum: str) -> str:
        # Only the first publication may create the directory. If it goes missing
        # after a successful commit, stop writing until the operator restores it.
        existing = self._db.execute("SELECT 1 FROM artifacts WHERE storage_ref IS NOT NULL LIMIT 1").fetchone()
        return self.files.put(data, checksum, create=existing is None)

    def _publish(self, lease: TaskLease, result: Any, now: float) -> None:
        # Accepted work belongs to the project. Revoking a member cuts off reads,
        # including open streams, without redirecting the receipt to a personal account.
        # A different lease may finalize a previously committed checkpoint.
        # This plan has exactly one step, and its completion event is atomic with the result.
        row = self._db.execute(
            """SELECT s.result_json,p.input_ref,i.content,e.payload_json,e.created_at FROM project_tasks p
               JOIN project_inputs i USING(project_id,input_ref) JOIN steps s USING(task_id)
               JOIN events e USING(task_id)
               WHERE p.task_id=? AND s.step_id='checksum' AND s.tool=? AND e.event_type='tool.completed'
               ORDER BY e.seq DESC LIMIT 1""",
            (lease.task_id, TOOL),
        ).fetchone()
        if not row:
            self._fail(lease, "missing checksum checkpoint", now)
            return
        checkpoint = json.loads(row["result_json"])
        execution = json.loads(row["payload_json"])
        receipt = checkpoint.get("data")
        if (
            receipt != {"input_ref": row["input_ref"], "sha256": digest(row["content"])}
            or checkpoint.get("tool_version") != "1"
            or execution.get("tool") != TOOL
        ):
            self._fail(lease, "invalid checksum receipt", now)
            return
        content = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()
        artifact_id = uuid.uuid4().hex
        checksum = digest(content)
        ref = self._install_receipt(content, checksum)
        # A slow file sync can cross a lease or node deadline. Never publish a stale grant.
        now = time.time()
        self._require_lease(lease, now)
        # The legacy NOT NULL content column stays empty for file-backed receipts.
        self._db.execute(
            """INSERT INTO artifacts(
                   artifact_id,task_id,content,digest,tool,tool_version,worker_id,epoch,executed_at,
                   published_by,publication_epoch,published_at,storage_ref,size_bytes
               ) VALUES (?,?,X'',?,?,?,?,?,?,?,?,?,?,?)""",
            (
                artifact_id,
                lease.task_id,
                checksum,
                execution["tool"],
                checkpoint["tool_version"],
                execution["worker_id"],
                execution["epoch"],
                row["created_at"],
                lease.worker_id,
                lease.epoch,
                now,
                ref,
                len(content),
            ),
        )
        self._db.execute(
            """INSERT INTO project_audit
               SELECT project_id,actor_id,'published_to_project',?,task_id FROM project_tasks WHERE task_id=?""",
            (now, lease.task_id),
        )
        super()._publish(lease, {**result, "artifact_id": artifact_id}, now)

    def _artifact_data(self, row: sqlite3.Row) -> bytes:
        if row["storage_ref"] is None:
            data = row["content"]
            verify(data, row["size_bytes"], row["digest"])
        else:
            if row["content"] != b"":
                raise CorruptArtifact
            data = self.files.read(row["storage_ref"], row["size_bytes"], row["digest"])
        # A valid object from a different project must not pass even when its
        # digest and length have been copied along with the storage reference.
        if row["version"] != 1 or not isinstance(row["original"], bytes):
            raise CorruptArtifact
        expected = {"input_ref": row["input_ref"], "sha256": digest(row["original"])}
        if data != json.dumps(expected, sort_keys=True, separators=(",", ":")).encode():
            raise CorruptArtifact
        return data

    def _artifact_source(self, artifact_id: str) -> sqlite3.Row | None:
        return self._db.execute(RECEIPT_SOURCE + " WHERE a.artifact_id=?", (artifact_id,)).fetchone()

    def _lineage(self, row: sqlite3.Row) -> dict | None:
        """Caller must authorize in the same transaction, by membership or an exact transfer."""
        visible = self._db.execute(
            LINEAGE,
            (
                row["artifact_id"],
                row["task_id"],
                row["project_id"],
                row["input_ref"],
                row["digest"],
                row["version"],
                row["size_bytes"],
            ),
        ).fetchone()
        if not visible:
            return None
        lineage = dict(visible)
        lineage["resources"] = {"cpu_cores": lineage.pop("cpu_cores"), "gpu_count": lineage.pop("gpu_count")}
        lineage["input_sha256"] = digest(row["original"]) if isinstance(row["original"], bytes) else None
        lineage["classification"] = "project"
        return lineage

    def _artifact_grant(self, actor: str, artifact_id: str) -> sqlite3.Row | None:
        return self._db.execute(
            """SELECT m.artifact_grant_id,p.project_id FROM artifacts a JOIN project_tasks p USING(task_id)
               JOIN tasks t USING(task_id) JOIN memberships m ON m.project_id=p.project_id
               WHERE a.artifact_id=? AND t.state='done' AND m.actor_id=? AND m.artifact_grant_id IS NOT NULL""",
            (artifact_id, actor),
        ).fetchone()

    def _audit_artifact(
        self, actor: str, artifact_id: str, operation: str, now: float, *, allowed: bool, error: Exception | None = None
    ) -> None:
        if not allowed:
            outcome = "denied"
        elif error:
            outcome = "integrity_failed" if isinstance(error, CorruptArtifact) else "unavailable"
        else:
            outcome = "allowed"
        # Record only known IDs. Neither a guessed path nor a token belongs in the audit log.
        self._db.execute(
            """INSERT INTO artifact_audit VALUES
               (?,(SELECT artifact_id FROM artifacts WHERE artifact_id=?),?,?,?)""",
            (actor, artifact_id, operation, outcome, now),
        )

    def artifact(self, token: str, artifact_id: str, *, operation: str = "download") -> tuple[bytes, dict]:
        if operation not in ("download", "lineage"):
            raise ValueError("unknown receipt operation")
        with self._read():
            actor = self._actor(token)
            grant = self._artifact_grant(actor, artifact_id)
            row = self._artifact_source(artifact_id) if grant else None

        # Disk I/O must not block a concurrent revocation. An old grant also stays
        # invalid after a revoke/regrant cycle, even if the actor's role is unchanged.
        error = None
        if row:
            try:
                data = self._artifact_data(row)
            except (CorruptArtifact, StorageUnavailable) as exc:
                error = exc

        visible = None
        with self._write() as now:
            if row and self._artifact_grant(actor, artifact_id) == grant:
                visible = self._lineage(row)
            self._audit_artifact(actor, artifact_id, operation, now, allowed=bool(visible), error=error)
        if not visible:
            raise AccessDenied
        if error:
            raise error
        return data, visible

    def migrate_artifacts(self, limit: int = 100) -> int:
        """Move one batch of legacy inline receipts without changing IDs, hashes or provenance."""
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("batch size must be between 1 and 1000")
        with self._write():
            rows = self._db.execute(
                RECEIPT_SOURCE + " WHERE a.storage_ref IS NULL ORDER BY a.artifact_id LIMIT ?", (limit,)
            ).fetchall()
            for row in rows:
                ref = self._install_receipt(self._artifact_data(row), row["digest"])
                self._db.execute(
                    "UPDATE artifacts SET storage_ref=?,content=X'' WHERE artifact_id=?", (ref, row["artifact_id"])
                )
            return len(rows)

    def check_artifacts(self, *, remove_orphans: bool = False) -> dict:
        """Serialize maintenance with publishers. Never collect when an original fails verification."""
        if type(remove_orphans) is not bool:
            raise ValueError("an explicit cleanup decision is required")
        live = set()
        checked = legacy = damaged = 0
        with self._write():
            for row in self._db.execute(RECEIPT_SOURCE):
                checked += 1
                if row["storage_ref"] is None:
                    legacy += 1
                else:
                    live.add(row["storage_ref"])
                try:
                    self._artifact_data(row)
                except CorruptArtifact:
                    damaged += 1
            orphans = None if damaged else self.files.orphans(live, remove=remove_orphans)
        return {
            "checked": checked,
            "legacy": legacy,
            "damaged": damaged,
            "orphans": orphans,
            "removed": orphans if remove_orphans and orphans else 0,
        }
