"""Operator-scoped, time-limited handover of synthetic project evidence."""

from __future__ import annotations

import json
import os
import re
import secrets
import sqlite3
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING

from .access import AccessDenied
from .artifacts import CorruptArtifact, StorageUnavailable, digest

if TYPE_CHECKING:
    from .store import ProjectStore

SCHEMA = """
CREATE TABLE IF NOT EXISTS disabled_actors (
    actor_id TEXT PRIMARY KEY REFERENCES actors, disabled_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS transfer_cases (
    transfer_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, basis_ref TEXT NOT NULL,
    owner TEXT NOT NULL REFERENCES actors, requester TEXT NOT NULL REFERENCES actors,
    delegate TEXT NOT NULL REFERENCES actors, reviewer1 TEXT NOT NULL REFERENCES actors,
    reviewer2 TEXT NOT NULL REFERENCES actors, valid_until REAL NOT NULL,
    manifest TEXT NOT NULL, manifest_digest TEXT NOT NULL,
    requested_at REAL, revoked_at REAL, UNIQUE(project_id,basis_ref)
);
CREATE TABLE IF NOT EXISTS transfer_approvals (
    transfer_id TEXT NOT NULL REFERENCES transfer_cases, actor_id TEXT NOT NULL REFERENCES actors,
    manifest_digest TEXT NOT NULL, approved_at REAL NOT NULL, PRIMARY KEY(transfer_id,actor_id)
);
CREATE TABLE IF NOT EXISTS transfer_receipts (
    transfer_id TEXT PRIMARY KEY REFERENCES transfer_cases, actor_id TEXT NOT NULL REFERENCES actors,
    manifest_digest TEXT NOT NULL, artifact_id TEXT NOT NULL REFERENCES artifacts,
    artifact_digest TEXT NOT NULL, accepted_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS transfer_audit (
    seq INTEGER PRIMARY KEY, transfer_id TEXT NOT NULL REFERENCES transfer_cases,
    actor_id TEXT REFERENCES actors, action TEXT NOT NULL, at REAL NOT NULL,
    artifact_id TEXT REFERENCES artifacts
);
CREATE INDEX IF NOT EXISTS transfer_history ON transfer_audit(transfer_id,seq);
"""

NOTE_TYPES = ("code", "environment", "open_question", "negative_result", "decision")
IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,64}")


class TransferConflict(Exception):
    """A known participant supplied stale evidence or attempted an invalid transition."""


def canonical(value: dict) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


class Transfers:
    """Use the core's connection, writer lock, actor authentication and archive verifier."""

    def __init__(self, store: ProjectStore):
        self.store = store
        self.db = store._db
        self.db.executescript(SCHEMA)

    def add_actor(self, actor: str, token_file: Path) -> None:
        """Provision a new demo identity with no permissions. Never reset an existing credential."""
        if not IDENTIFIER.fullmatch(actor):
            raise ValueError("invalid actor name")
        with self.store._write():
            if not self.db.execute("SELECT 1 FROM project_inputs LIMIT 1").fetchone():
                raise ValueError("initialize the demo before adding accounts")
            if self.db.execute("SELECT 1 FROM actors WHERE actor_id=?", (actor,)).fetchone():
                raise ValueError("actor already exists")
            token = secrets.token_urlsafe(32)
            self.db.execute("INSERT INTO actors(actor_id,token_digest) VALUES (?,?)", (actor, digest(token.encode())))
            fd = os.open(token_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode=0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as out:
                json.dump({actor: token}, out)
                out.flush()
                os.fsync(out.fileno())

    def _audit(self, case: str, actor: str | None, action: str, now: float, artifact: str | None = None) -> None:
        self.db.execute(
            "INSERT INTO transfer_audit(transfer_id,actor_id,action,at,artifact_id) VALUES (?,?,?,?,?)",
            (case, actor, action, now, artifact),
        )

    def disable(self, actor: str) -> None:
        """Invalidate the account globally, retaining historical attribution."""
        with self.store._write() as now:
            if not self.db.execute("SELECT 1 FROM actors WHERE actor_id=?", (actor,)).fetchone():
                raise ValueError("unknown actor")
            if not self.db.execute("INSERT OR IGNORE INTO disabled_actors VALUES (?,?)", (actor, now)).rowcount:
                return
            # This value cannot be a bearer token's hex digest, including for legacy readers.
            self.db.execute("UPDATE actors SET token_digest='disabled:'||actor_id WHERE actor_id=?", (actor,))
            self.db.execute(
                """INSERT INTO project_audit SELECT project_id,actor_id,'disabled_'||role,?,NULL
                   FROM memberships WHERE actor_id=?""",
                (now, actor),
            )
            self.db.execute("DELETE FROM memberships WHERE actor_id=?", (actor,))
            cases = self.db.execute(
                """SELECT transfer_id FROM transfer_cases WHERE ? IN (requester,delegate,reviewer1,reviewer2)
                   AND revoked_at IS NULL AND valid_until>?""",
                (actor, now),
            ).fetchall()
            for row in cases:
                self._revoke(row["transfer_id"], actor, now, "participant_disabled")

    def _inventory(self, project: str, owner: str, tasks: list[str], notes: dict[str, str]) -> dict:
        if not 1 <= len(tasks) <= 32 or len(set(tasks)) != len(tasks):
            raise ValueError("select 1 to 32 distinct project tasks")
        if not isinstance(notes, dict) or not set(notes) <= set(NOTE_TYPES):
            raise ValueError("unknown inventory category")
        inventory = {
            "inputs": [],
            "results": [],
            "todo": [],
            "outcomes": [],
            "unavailable": [],
            "notes": {},
            "missing": [],
        }
        for kind in NOTE_TYPES:
            if kind not in notes:
                inventory["missing"].append(kind)
                continue
            text = notes[kind]
            if not isinstance(text, str) or not text.strip() or len(text) > 320 or not text.isprintable():
                raise ValueError("expected a short, approved project summary")
            inventory["notes"][kind] = {"version": 1, "owner": owner, "summary": text, "digest": digest(text.encode())}
        for task in sorted(tasks):
            row = self.db.execute(
                """SELECT p.input_ref,p.actor_id,i.content,t.state,t.attempt,a.artifact_id,a.digest,a.version,a.size_bytes
                   FROM project_tasks p JOIN tasks t USING(task_id)
                   JOIN project_inputs i USING(project_id,input_ref) LEFT JOIN artifacts a USING(task_id)
                   WHERE p.project_id=? AND p.task_id=?""",
                (project, task),
            ).fetchone()
            if not row:
                raise ValueError("task outside the project")
            common = {"task_id": task, "actor_id": row["actor_id"]}
            inventory["inputs"].append({**common, "input_ref": row["input_ref"], "digest": digest(row["content"])})
            if row["state"] == "done":
                source = self.store._artifact_source(row["artifact_id"])
                try:
                    if not source:
                        raise CorruptArtifact
                    self.store._artifact_data(source)
                except (CorruptArtifact, StorageUnavailable):
                    inventory["unavailable"].append(common)
                    continue
                inventory["results"].append(
                    {
                        **common,
                        "artifact_id": row["artifact_id"],
                        "digest": row["digest"],
                        "version": row["version"],
                        "size_bytes": row["size_bytes"],
                    }
                )
            else:
                bucket = "outcomes" if row["state"] in ("failed", "cancelled") else "todo"
                inventory[bucket].append({**common, "state": row["state"], "attempt": row["attempt"]})
        if not inventory["results"]:
            raise ValueError("select at least one verified receipt for review")
        return inventory

    def prepare(
        self,
        project: str,
        *,
        owner: str,
        requester: str,
        delegate: str,
        reviewers: list[str],
        basis_ref: str,
        ttl_seconds: int,
        tasks: list[str],
        notes: dict[str, str],
    ) -> str:
        """Local institutional operator attests the basis and freezes a single, non-renewable scope."""
        actors = [owner, requester, delegate, *reviewers]
        if len(reviewers) != 2 or len(set(actors)) != 5:
            raise ValueError("owner, requester, delegate and both reviewers must be distinct")
        if not IDENTIFIER.fullmatch(basis_ref) or type(ttl_seconds) is not int or not 1 <= ttl_seconds <= 86400:
            raise ValueError("supply a case reference and a lifetime of 1 to 86400 seconds")
        # Pin the task snapshot while checking bounded receipts. No writer lock during file reads.
        with self.store._read():
            inventory = self._inventory(project, owner, tasks, notes)
        with self.store._write() as now:
            if not self.db.execute(
                """SELECT 1 FROM memberships WHERE project_id=? AND actor_id=? AND role='member'
                   UNION ALL SELECT 1 FROM project_audit JOIN disabled_actors USING(actor_id)
                   WHERE project_id=? AND actor_id=? AND action='disabled_member'""",
                (project, owner, project, owner),
            ).fetchone():
                raise ValueError("owner must be a current or disabled project member")
            for person in actors[1:]:
                if not self.db.execute(
                    """SELECT 1 FROM actors LEFT JOIN disabled_actors USING(actor_id)
                       WHERE actor_id=? AND disabled_at IS NULL""",
                    (person,),
                ).fetchone():
                    raise ValueError("every participant needs an active account")
            if self.db.execute(
                "SELECT 1 FROM transfer_cases WHERE project_id=? AND basis_ref=?", (project, basis_ref)
            ).fetchone():
                raise ValueError("case reference already used")
            case = uuid.uuid4().hex
            end = float(now + ttl_seconds)
            first, second = sorted(reviewers)
            manifest = canonical(
                {
                    "transfer_id": case,
                    "project_id": project,
                    "basis_ref": basis_ref,
                    "owner": owner,
                    "requester": requester,
                    "delegate": delegate,
                    "reviewers": [first, second],
                    "prepared_at": now,
                    "valid_until": end,
                    "access": "temporary_read",
                    "inventory": inventory,
                }
            )
            self.db.execute(
                """INSERT INTO transfer_cases VALUES (?,?,?,?,?,?,?,?,?,?,?,NULL,NULL)""",
                (
                    case,
                    project,
                    basis_ref,
                    owner,
                    requester,
                    delegate,
                    first,
                    second,
                    end,
                    manifest,
                    digest(manifest.encode()),
                ),
            )
            self._audit(case, None, "prepared", now)
            return case

    def _case(self, case: str, actor: str) -> sqlite3.Row:
        row = self.db.execute("SELECT * FROM transfer_cases WHERE transfer_id=?", (case,)).fetchone()
        if not row or actor not in (row["requester"], row["reviewer1"], row["reviewer2"], row["delegate"]):
            raise AccessDenied
        self._verify_manifest(row)
        return row

    @staticmethod
    def _verify_manifest(row: sqlite3.Row) -> dict:
        if digest(row["manifest"].encode()) != row["manifest_digest"]:
            raise TransferConflict
        manifest = json.loads(row["manifest"])
        fields = ("transfer_id", "project_id", "owner", "requester", "delegate", "basis_ref", "valid_until")
        if any(manifest[key] != row[key] for key in fields) or manifest["reviewers"] != [
            row["reviewer1"],
            row["reviewer2"],
        ]:
            raise TransferConflict
        return manifest

    def _approvals(self, row: sqlite3.Row) -> list[dict]:
        return [
            dict(r)
            for r in self.db.execute(
                """SELECT actor_id,approved_at FROM transfer_approvals WHERE transfer_id=? AND manifest_digest=?
               AND actor_id IN (?,?) ORDER BY approved_at,actor_id""",
                (row["transfer_id"], row["manifest_digest"], row["reviewer1"], row["reviewer2"]),
            )
        ]

    def _status(self, row: sqlite3.Row, now: float) -> dict:
        case = row["transfer_id"]
        approvals = self._approvals(row)
        receipt = self.db.execute("SELECT * FROM transfer_receipts WHERE transfer_id=?", (case,)).fetchone()
        if row["revoked_at"] is not None:
            state = "revoked"
        elif now >= row["valid_until"]:
            state = "expired"
        elif row["requested_at"] is None:
            state = "prepared"
        elif len(approvals) != 2:
            state = "pending"
        else:
            state = "accepted" if receipt else "active"
        return {
            "transfer_id": case,
            "state": state,
            "manifest_digest": row["manifest_digest"],
            "valid_until": row["valid_until"],
            "approvals": approvals,
            "receipt": dict(receipt) if receipt else None,
        }

    def request(self, token: str, project: str, authorization_id: str) -> dict:
        with self.store._write() as now:
            actor = self.store._actor(token)
            row = self._case(authorization_id, actor)
            if row["requester"] != actor or row["project_id"] != project:
                raise AccessDenied
            if row["revoked_at"] is not None or now >= row["valid_until"]:
                raise TransferConflict
            if not self.db.execute("SELECT 1 FROM disabled_actors WHERE actor_id=?", (row["owner"],)).fetchone():
                raise TransferConflict
            if row["requested_at"] is None:
                self.db.execute("UPDATE transfer_cases SET requested_at=? WHERE transfer_id=?", (now, authorization_id))
                self._audit(authorization_id, actor, "requested", now)
            return self._status(self._case(authorization_id, actor), now)

    def view(self, token: str, case: str) -> dict:
        with self.store._write() as now:
            actor = self.store._actor(token)
            row = self._case(case, actor)
            status = self._status(row, now)
            if row["requested_at"] is None or (
                actor == row["delegate"] and status["state"] not in ("active", "accepted")
            ):
                raise AccessDenied
            if status["state"] not in ("revoked", "expired"):
                status["manifest"] = json.loads(row["manifest"])
                self._audit(case, actor, "manifest_viewed", now)
            return status

    def approve(self, token: str, case: str, expected: str) -> dict:
        with self.store._write() as now:
            actor = self.store._actor(token)
            row = self._case(case, actor)
            if actor not in (row["reviewer1"], row["reviewer2"]):
                raise AccessDenied
            if (
                row["requested_at"] is None
                or row["revoked_at"] is not None
                or now >= row["valid_until"]
                or expected != row["manifest_digest"]
            ):
                raise TransferConflict
            if not self.db.execute(
                "SELECT 1 FROM transfer_audit WHERE transfer_id=? AND actor_id=? AND action='manifest_viewed'",
                (case, actor),
            ).fetchone():
                raise TransferConflict
            changed = self.db.execute(
                """INSERT INTO transfer_approvals VALUES (?,?,?,?)
                   ON CONFLICT(transfer_id,actor_id) DO NOTHING""",
                (case, actor, expected, now),
            )
            if changed.rowcount:
                self._audit(case, actor, "approved", now)
            return self._status(row, now)

    def _revoke(self, case: str, actor: str | None, now: float, action: str = "revoked") -> None:
        changed = self.db.execute(
            "UPDATE transfer_cases SET revoked_at=? WHERE transfer_id=? AND revoked_at IS NULL AND valid_until>?",
            (now, case, now),
        )
        if changed.rowcount:
            self._audit(case, actor, action, now)

    def revoke(self, token: str, case: str, expected: str) -> dict:
        with self.store._write() as now:
            actor = self.store._actor(token)
            row = self._case(case, actor)
            if actor not in (row["requester"], row["reviewer1"], row["reviewer2"]):
                raise AccessDenied
            if row["requested_at"] is None or expected != row["manifest_digest"] or now >= row["valid_until"]:
                raise TransferConflict
            self._revoke(case, actor, now)
            return self._status(self._case(case, actor), now)

    def revoke_authorization(self, case: str) -> None:
        with self.store._write() as now:
            if not self.db.execute("SELECT 1 FROM transfer_cases WHERE transfer_id=?", (case,)).fetchone():
                raise ValueError("unknown transfer")
            self._revoke(case, None, now)

    def history(self, case: str) -> dict:
        """Local audit report survives expiry, without returning notes or archived content."""
        with self.store._read():
            row = self.db.execute(
                """SELECT c.*,d.disabled_at AS owner_disabled_at FROM transfer_cases c
                   LEFT JOIN disabled_actors d ON c.owner=d.actor_id WHERE transfer_id=?""",
                (case,),
            ).fetchone()
            if not row:
                raise ValueError("unknown transfer")
            manifest = self._verify_manifest(row)
            events = [
                dict(r)
                for r in self.db.execute(
                    """SELECT actor_id,action,at,artifact_id FROM transfer_audit
                   WHERE transfer_id=? ORDER BY seq""",
                    (case,),
                )
            ]
            return {
                **self._status(row, time.time()),
                **{
                    key: manifest[key]
                    for key in ("project_id", "owner", "requester", "delegate", "reviewers", "basis_ref")
                },
                "owner_disabled_at": row["owner_disabled_at"],
                "tasks": [item["task_id"] for item in manifest["inventory"]["inputs"]],
                "events": events,
            }

    def _permit(self, actor: str, case: str, artifact_id: str, now: float) -> tuple[sqlite3.Row, sqlite3.Row]:
        row = self._case(case, actor)
        if actor != row["delegate"] or self._status(row, now)["state"] not in ("active", "accepted"):
            raise AccessDenied
        inventory = json.loads(row["manifest"])["inventory"]
        approved = next((item for item in inventory["results"] if item["artifact_id"] == artifact_id), None)
        if not approved:
            raise AccessDenied
        original = next((item for item in inventory["inputs"] if item["task_id"] == approved["task_id"]), None)
        source = self.store._artifact_source(artifact_id)
        if (
            not source
            or source["project_id"] != row["project_id"]
            or any(approved[key] != source[key] for key in ("task_id", "actor_id", "digest", "size_bytes", "version"))
        ):
            raise AccessDenied
        if (
            not original
            or source["input_ref"] != original["input_ref"]
            or not isinstance(source["original"], bytes)
            or digest(source["original"]) != original["digest"]
        ):
            raise AccessDenied
        return row, source

    def evidence(
        self,
        token: str,
        case: str,
        artifact_id: str,
        *,
        operation: str,
        manifest_digest: str | None = None,
        artifact_digest: str | None = None,
    ) -> bytes | dict:
        """Check the exact transfer and frozen version on both sides of the file read."""
        if operation not in ("download", "lineage", "accept"):
            raise ValueError("invalid operation")
        try:
            return self._verified_evidence(token, case, artifact_id, operation, manifest_digest, artifact_digest)
        except (AccessDenied, TransferConflict):
            # The read snapshot or failed transition has closed. Commit only the denial.
            with self.store._write() as now:
                actor = self.store._actor(token)
                self.store._audit_artifact(actor, artifact_id, operation, now, allowed=False)
            raise

    def _verified_evidence(
        self,
        token: str,
        case: str,
        artifact_id: str,
        operation: str,
        manifest_digest: str | None,
        artifact_digest: str | None,
    ) -> bytes | dict:
        with self.store._read():
            actor = self.store._actor(token)
            row, source = self._permit(actor, case, artifact_id, time.time())
        error = None
        try:
            data = self.store._artifact_data(source)
        except (StorageUnavailable, CorruptArtifact) as exc:
            error = exc
        with self.store._write() as now:
            actor = self.store._actor(token)
            current, fresh = self._permit(actor, case, artifact_id, now)
            if (
                current["manifest_digest"] != row["manifest_digest"]
                or fresh["original"] != source["original"]
                or fresh["input_ref"] != source["input_ref"]
            ):
                raise AccessDenied
            lineage = self.store._lineage(fresh)
            if not lineage:
                raise AccessDenied
            self.store._audit_artifact(actor, artifact_id, operation, now, allowed=True, error=error)
            if error:
                self._audit(case, actor, "verification_failed", now, artifact_id)
            elif operation == "accept":
                if manifest_digest != current["manifest_digest"] or artifact_digest != fresh["digest"]:
                    raise TransferConflict
                previous = self._status(current, now)["receipt"]
                if previous:
                    if previous["artifact_id"] != artifact_id:
                        raise TransferConflict
                    return previous
                if not self.db.execute(
                    """SELECT 1 FROM transfer_audit WHERE transfer_id=? AND actor_id=? AND artifact_id=?
                       AND action='lineage'""",
                    (case, actor, artifact_id),
                ).fetchone():
                    raise TransferConflict
                self.db.execute(
                    "INSERT INTO transfer_receipts VALUES (?,?,?,?,?,?)",
                    (case, actor, manifest_digest, artifact_id, artifact_digest, now),
                )
                self._audit(case, actor, "accepted", now, artifact_id)
                return self._status(current, now)["receipt"]
            else:
                self._audit(case, actor, operation, now, artifact_id)
        if error:
            raise error
        return data if operation == "download" else lineage
