"""Project-only, revocable access to small, immutable UTF-8 originals."""

from __future__ import annotations

import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .access import AccessDenied
from .artifacts import (
    MAX_RECEIPT_BYTES,
    CorruptArtifact,
    LocalArtifactStore,
    StorageUnavailable,
    digest,
)
from .knowledge_index import VISIBLE, KnowledgeIndex, Scope, excerpt, normalize

if TYPE_CHECKING:
    from .store import ProjectStore

SCHEMA = """
CREATE TABLE IF NOT EXISTS knowledge_epochs (
    project_id TEXT PRIMARY KEY, policy_version INTEGER NOT NULL, index_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS knowledge_documents (
    document_id TEXT PRIMARY KEY, project_id TEXT NOT NULL REFERENCES knowledge_epochs, title TEXT NOT NULL,
    version INTEGER NOT NULL, digest TEXT NOT NULL, size_bytes INTEGER NOT NULL, storage_ref TEXT UNIQUE NOT NULL,
    created_at REAL NOT NULL, active INTEGER NOT NULL, replaces TEXT UNIQUE REFERENCES knowledge_documents
);
CREATE TABLE IF NOT EXISTS knowledge_grants (
    project_id TEXT NOT NULL, actor_id TEXT NOT NULL, membership_id TEXT NOT NULL,
    document_id TEXT NOT NULL REFERENCES knowledge_documents, grant_id TEXT NOT NULL UNIQUE,
    digest TEXT NOT NULL, export_grant TEXT UNIQUE, PRIMARY KEY(document_id,actor_id),
    FOREIGN KEY(project_id,actor_id) REFERENCES memberships(project_id,actor_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS knowledge_by_reader ON knowledge_grants(project_id, actor_id);
CREATE TRIGGER IF NOT EXISTS knowledge_granted AFTER INSERT ON knowledge_grants BEGIN
    UPDATE knowledge_epochs SET policy_version=policy_version+1 WHERE project_id=NEW.project_id;
END;
CREATE TRIGGER IF NOT EXISTS knowledge_revoked AFTER DELETE ON knowledge_grants BEGIN
    UPDATE knowledge_epochs SET policy_version=policy_version+1 WHERE project_id=OLD.project_id;
END;
CREATE TRIGGER IF NOT EXISTS knowledge_export_changed AFTER UPDATE OF export_grant ON knowledge_grants BEGIN
    UPDATE knowledge_epochs SET policy_version=policy_version+1 WHERE project_id=NEW.project_id;
END;
CREATE TABLE IF NOT EXISTS knowledge_summaries (
    seq INTEGER PRIMARY KEY, summary_id TEXT UNIQUE NOT NULL, session_id TEXT NOT NULL,
    project_id TEXT NOT NULL, actor_id TEXT NOT NULL REFERENCES actors, membership_id TEXT NOT NULL,
    source_count INTEGER NOT NULL, created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS knowledge_history ON knowledge_summaries(session_id,seq);
CREATE TABLE IF NOT EXISTS knowledge_citations (
    citation_id TEXT PRIMARY KEY, summary_id TEXT NOT NULL REFERENCES knowledge_summaries(summary_id),
    position INTEGER NOT NULL, document_id TEXT NOT NULL REFERENCES knowledge_documents,
    grant_id TEXT NOT NULL, digest TEXT NOT NULL, UNIQUE(summary_id,position)
);
CREATE TABLE IF NOT EXISTS knowledge_exports (
    export_id TEXT PRIMARY KEY, document_id TEXT NOT NULL REFERENCES knowledge_documents,
    actor_id TEXT NOT NULL REFERENCES actors, export_grant TEXT NOT NULL, exported_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS knowledge_audit (
    seq INTEGER PRIMARY KEY, project_id TEXT NOT NULL, actor_id TEXT REFERENCES actors,
    action TEXT NOT NULL, outcome TEXT NOT NULL, document_id TEXT REFERENCES knowledge_documents, at REAL NOT NULL
);
"""


class InvalidKnowledgeRequest(ValueError):
    """Malformed public request. Do not echo the query or payload."""


SavedSummary = tuple[sqlite3.Row, list[sqlite3.Row]]


@dataclass(frozen=True)
class VerifiedDocuments:
    scope: Scope
    rows: dict[str, sqlite3.Row]
    texts: dict[str, str]
    saved: list[SavedSummary]
    now: float


def _id() -> str:
    return uuid.uuid4().hex


class Knowledge:
    def __init__(self, store: ProjectStore):
        self.store = store
        self.db = store._db
        self.db.executescript(SCHEMA)
        self.index = KnowledgeIndex(self.db)
        # Reuse the bounded private file verifier in a separate directory so
        # older receipt-only garbage collectors can never remove these originals.
        path = store.db_path
        self.files = LocalArtifactStore(path.with_name(path.name + ".knowledge"), store.files.namespace)

    def _audit(
        self, project: str, actor: str | None, action: str, outcome: str, now: float, doc: str | None = None
    ) -> None:
        # A known project can have no documents yet. Use the core's project
        # catalog, never a caller-supplied name or the presence of an index.
        self.db.execute(
            """INSERT INTO knowledge_audit(project_id,actor_id,action,outcome,document_id,at)
               SELECT project_id,?,?,?,?,? FROM project_inputs WHERE project_id=? LIMIT 1""",
            (actor, action, outcome, doc, now, project),
        )

    def _text(self, row: sqlite3.Row) -> str:
        data = self.files.read(row["storage_ref"], row["size_bytes"], row["digest"])
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise CorruptArtifact from exc

    def _active(self, project: str, doc: str) -> sqlite3.Row:
        row = self.db.execute(
            "SELECT * FROM knowledge_documents WHERE document_id=? AND project_id=? AND active=1",
            (doc, project),
        ).fetchone()
        if not row:
            raise ValueError("expected an active document in the selected project")
        return row

    def publish(self, project: str, title: str, data: bytes, *, replaces: str | None = None) -> dict:
        """Publish a new immutable version. Every version needs explicit grants."""
        if not title.strip() or not title.isprintable() or len(title) > 120:
            raise ValueError("supply a short document title")
        if not 0 < len(data) <= MAX_RECEIPT_BYTES:
            raise ValueError("expected 1 to 4096 bytes of approved UTF-8 text")
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError("expected UTF-8 text") from None
        if not text.strip() or any(not (c.isprintable() or c in "\t\n\r") for c in text):
            raise ValueError("expected plain text")
        doc = _id()
        checksum = digest(data)
        with self.store._write() as now:
            if not self.db.execute("SELECT 1 FROM project_inputs WHERE project_id=?", (project,)).fetchone():
                raise ValueError("unknown project")
            self.db.execute("INSERT OR IGNORE INTO knowledge_epochs VALUES (?,0,0)", (project,))
            version = 1
            if replaces is not None:
                version = self._active(project, replaces)["version"] + 1
                self._retire(project, replaces, now)
            first = self.db.execute("SELECT 1 FROM knowledge_documents LIMIT 1").fetchone() is None
            ref = self.files.put(data, checksum, create=first)
            self.db.execute(
                "INSERT INTO knowledge_documents VALUES (?,?,?,?,?,?,?,?,1,?)",
                (doc, project, title, version, checksum, len(data), ref, now, replaces),
            )
            self.index.enqueue(doc)
            self._audit(project, None, "publish", "allowed", now, doc)
        return {"document_id": doc, "version": version, "digest": checksum}

    def _retire(self, project: str, doc: str, now: float) -> None:
        self.db.execute("UPDATE knowledge_documents SET active=0 WHERE document_id=?", (doc,))
        self.db.execute("DELETE FROM knowledge_grants WHERE document_id=?", (doc,))
        self.index.enqueue(doc)
        self._audit(project, None, "retire", "allowed", now, doc)

    def retire(self, project: str, doc: str) -> None:
        with self.store._write() as now:
            self._active(project, doc)
            self._retire(project, doc, now)

    def set_access(self, project: str, doc: str, actor: str, permission: str) -> None:
        if permission not in ("read", "read-export", "deny"):
            raise ValueError("unknown document permission")
        with self.store._write() as now:
            document = self._active(project, doc)
            try:
                membership = self.store._member(actor, project)["grant_id"]
            except AccessDenied:
                raise ValueError("document access requires an active project membership") from None
            prior = self.db.execute(
                "SELECT * FROM knowledge_grants WHERE actor_id=? AND document_id=?",
                (actor, doc),
            ).fetchone()
            export = permission == "read-export"
            if permission == "deny":
                self.db.execute("DELETE FROM knowledge_grants WHERE actor_id=? AND document_id=?", (actor, doc))
            elif prior:
                if prior["membership_id"] != membership or prior["digest"] != document["digest"]:
                    raise ValueError("document or membership no longer matches this grant")
                if bool(prior["export_grant"]) == export:
                    return
                # A change to export rights must leave legitimate read history intact.
                self.db.execute(
                    "UPDATE knowledge_grants SET export_grant=? WHERE grant_id=?",
                    (_id() if export else None, prior["grant_id"]),
                )
            else:
                self.db.execute(
                    "INSERT INTO knowledge_grants VALUES (?,?,?,?,?,?,?)",
                    (project, actor, membership, doc, _id(), document["digest"], _id() if export else None),
                )
            self._audit(project, actor, "access_" + permission, "allowed", now, doc)

    def reindex(self, *, rebuild: bool = False, limit: int = 100) -> dict:
        """Drain one bounded outbox batch. File reads hold no database lock."""
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("batch size must be between 1 and 1000")
        with self.store._write():
            if rebuild:
                self.db.execute(
                    "INSERT OR IGNORE INTO knowledge_outbox(document_id) SELECT document_id FROM knowledge_documents"
                )
            batch = self.db.execute(
                """SELECT d.*,o.seq FROM knowledge_outbox o JOIN knowledge_documents d USING(document_id)
                   ORDER BY o.seq LIMIT ?""",
                (limit,),
            ).fetchall()
        processed = damaged = 0
        for row in batch:
            try:
                text = self._text(row) if row["active"] else None
            except (CorruptArtifact, StorageUnavailable):
                # Keep the failed version pending without starving later documents in small batches.
                with self.store._write():
                    if self.db.execute("DELETE FROM knowledge_outbox WHERE seq=?", (row["seq"],)).rowcount:
                        self.index.enqueue(row["document_id"])
                damaged += 1
                continue
            with self.store._write():
                fresh = self.db.execute(
                    """SELECT d.*,o.seq FROM knowledge_outbox o JOIN knowledge_documents d USING(document_id)
                       WHERE o.seq=?""",
                    (row["seq"],),
                ).fetchone()
                if fresh == row:
                    self.index.update(row, text)
                    processed += 1
        with self.store._read():
            pending = self.db.execute("SELECT count(*) FROM knowledge_outbox").fetchone()[0]
        return {"processed": processed, "damaged": damaged, "pending": pending}

    def check(self, *, remove_orphans: bool = False) -> dict:
        if type(remove_orphans) is not bool:
            raise ValueError("an explicit cleanup decision is required")
        with self.store._write():
            live = set()
            damaged = 0
            for row in self.db.execute("SELECT * FROM knowledge_documents"):
                live.add(row["storage_ref"])
                try:
                    self._text(row)
                except CorruptArtifact:
                    damaged += 1
            orphans = None if damaged else self.files.orphans(live, remove=remove_orphans)
            return {
                "checked": len(live),
                "damaged": damaged,
                "orphans": orphans,
                "removed": orphans if remove_orphans and orphans else 0,
            }

    def exports(self, project: str) -> list[dict]:
        """Local copy register. A new grant cannot clear a prior review flag."""
        with self.store._read():
            records = self.db.execute(
                """SELECT e.export_id,e.actor_id,e.document_id,d.version,d.digest,e.exported_at,
                          CASE WHEN g.grant_id IS NULL OR d.active=0 THEN 'review' ELSE 'current' END AS disposition
                   FROM knowledge_exports e JOIN knowledge_documents d USING(document_id)
                   LEFT JOIN knowledge_grants g ON g.document_id=d.document_id AND g.actor_id=e.actor_id
                        AND g.export_grant=e.export_grant AND g.digest=d.digest
                   WHERE d.project_id=? ORDER BY e.exported_at,e.export_id""",
                (project,),
            )
            return [dict(r) for r in records]

    def _scope(self, actor: str, project: str) -> Scope:
        member = self.store._member(actor, project)
        epochs = self.db.execute(
            "SELECT policy_version,index_version FROM knowledge_epochs WHERE project_id=?", (project,)
        ).fetchone()
        return Scope(project, actor, member["grant_id"], *(epochs or (0, 0)))

    def _source(self, scope: Scope, doc: str, *, export: bool = False) -> sqlite3.Row:
        row = self.db.execute(
            "SELECT d.*,g.grant_id,CASE WHEN ? THEN g.export_grant END AS export_grant "
            + VISIBLE
            + " AND d.document_id=? AND m.grant_id=?",
            (export, scope.project, scope.actor, doc, scope.membership),
        ).fetchone()
        if not row or (export and not row["export_grant"]):
            raise AccessDenied
        return row

    def _saved(self, scope: Scope, kind: str, key: str) -> list[SavedSummary]:
        selector = {
            "sessions": "session_id=?",
            "summaries": "summary_id=?",
            "citations": "summary_id=(SELECT summary_id FROM knowledge_citations WHERE citation_id=?)",
        }[kind]
        summaries = self.db.execute(
            f"""SELECT * FROM knowledge_summaries
                WHERE project_id=? AND actor_id=? AND membership_id=? AND {selector} ORDER BY seq""",
            (scope.project, scope.actor, scope.membership, key),
        ).fetchall()
        if not summaries:
            raise AccessDenied
        saved = []
        for summary in summaries:
            refs = self.db.execute(
                "SELECT * FROM knowledge_citations WHERE summary_id=? ORDER BY position", (summary["summary_id"],)
            ).fetchall()
            if not refs or len(refs) != summary["source_count"]:
                raise AccessDenied
            saved.append((summary, refs))
        return saved

    @contextmanager
    def _deliver(
        self,
        token: str,
        project: str,
        action: str,
        *,
        documents: tuple[str, ...] = (),
        query: str | None = None,
        limit: int = 10,
        history: tuple[str, str] | None = None,
    ) -> Iterator[VerifiedDocuments]:
        """Resolve every dependency before I/O, recheck current grants and commit the audit before returning."""
        actor = None
        try:
            with self.store._read():
                actor = self.store._actor(token)
                scope = self._scope(actor, project)
                saved = self._saved(scope, *history) if history else []
                if query is not None:
                    documents = self.index.candidates(scope, query)
                sources = {doc: self._source(scope, doc, export=action == "export") for doc in documents}
                for _, refs in saved:
                    for ref in refs:
                        doc = ref["document_id"]
                        if doc not in sources:
                            sources[doc] = self._source(scope, doc)
                        if sources[doc]["grant_id"] != ref["grant_id"] or sources[doc]["digest"] != ref["digest"]:
                            raise AccessDenied

            texts = {}
            error = None
            for doc, row in sources.items():
                try:
                    text = self._text(row)
                except (CorruptArtifact, StorageUnavailable) as exc:
                    error = exc
                    break
                if query is not None and query not in normalize(text) and query not in normalize(row["title"]):
                    continue
                texts[doc] = text
                if query is not None and len(texts) == limit:
                    break

            with self.store._write() as now:
                current = self._scope(self.store._actor(token), project)
                if current.membership != scope.membership or current.actor != scope.actor:
                    raise AccessDenied
                if any(self._source(current, doc, export=action == "export") != row for doc, row in sources.items()):
                    raise AccessDenied
                if history and saved != self._saved(current, *history):
                    raise AccessDenied
                if error:
                    raise error
                yield VerifiedDocuments(scope, sources, texts, saved, now)
                for doc in texts or (None,):
                    self._audit(project, actor, action, "allowed", now, doc)
        except (AccessDenied, CorruptArtifact, StorageUnavailable) as exc:
            if actor is not None:
                with self.store._write() as now:
                    outcome = "denied" if isinstance(exc, AccessDenied) else "unavailable"
                    self._audit(project, actor, action, outcome, now)
            raise

    @staticmethod
    def _metadata(row: sqlite3.Row) -> dict:
        return {k: row[k] for k in ("project_id", "document_id", "version", "title", "digest", "size_bytes")}

    def search(self, token: str, project: str, query: str, limit: int = 10) -> dict:
        query = normalize(query)
        if not 2 <= len(query) <= 80 or not query.isprintable() or type(limit) is not int or not 1 <= limit <= 20:
            raise InvalidKnowledgeRequest
        with self._deliver(token, project, "search", query=query, limit=limit) as verified:
            return {
                "results": [
                    {**self._metadata(verified.rows[doc]), "excerpt": excerpt(text, query)}
                    for doc, text in verified.texts.items()
                ]
            }

    def document(self, token: str, project: str, doc: str, *, export: bool = False) -> dict:
        action = "export" if export else "read"
        with self._deliver(token, project, action, documents=(doc,)) as verified:
            result = {**self._metadata(verified.rows[doc]), "text": verified.texts[doc]}
            if export:
                result["export_id"] = _id()
                self.db.execute(
                    "INSERT INTO knowledge_exports VALUES (?,?,?,?,?)",
                    (result["export_id"], doc, verified.scope.actor, verified.rows[doc]["export_grant"], verified.now),
                )
            return result

    @staticmethod
    def _render(entry: SavedSummary, verified: VerifiedDocuments) -> dict:
        """An extractive summary with literal character offsets, reconstructed at read time."""
        summary, refs = entry
        citations = []
        for ref in refs:
            doc = ref["document_id"]
            text = verified.texts[doc]
            start = len(text) - len(text.lstrip())
            quote = text[start : start + 180].rstrip()
            citations.append(
                {
                    **Knowledge._metadata(verified.rows[doc]),
                    "citation_id": ref["citation_id"],
                    "start": start,
                    "end": start + len(quote),
                    "quote": quote,
                }
            )
        return {
            "session_id": summary["session_id"],
            "summary_id": summary["summary_id"],
            "created_at": summary["created_at"],
            "summary": "\n".join(f"[{i}] {ref['quote']}" for i, ref in enumerate(citations, 1)),
            "citations": citations,
        }

    def summarize(self, token: str, project: str, documents: list[str], session_id: str | None = None) -> dict:
        if not 1 <= len(documents) <= 8 or len(set(documents)) != len(documents):
            raise InvalidKnowledgeRequest
        history = ("sessions", session_id) if session_id is not None else None
        with self._deliver(token, project, "summarize", documents=tuple(documents), history=history) as verified:
            scope = verified.scope
            if len(verified.saved) >= 8:
                raise InvalidKnowledgeRequest
            key = _id()
            self.db.execute(
                """INSERT INTO knowledge_summaries(summary_id,session_id,project_id,actor_id,membership_id,source_count,created_at)
                   VALUES (?,?,?,?,?,?,?)""",
                (key, session_id or _id(), project, scope.actor, scope.membership, len(documents), verified.now),
            )
            for pos, doc in enumerate(documents):
                self.db.execute(
                    "INSERT INTO knowledge_citations VALUES (?,?,?,?,?,?)",
                    (_id(), key, pos, doc, verified.rows[doc]["grant_id"], verified.rows[doc]["digest"]),
                )
            return self._render(self._saved(scope, "summaries", key)[0], verified)

    def history(self, token: str, project: str, kind: str, key: str) -> dict:
        if kind not in ("summaries", "citations", "sessions"):
            raise InvalidKnowledgeRequest
        with self._deliver(token, project, kind, history=(kind, key)) as verified:
            summaries = [self._render(entry, verified) for entry in verified.saved]
            if kind == "sessions":
                return {"session_id": key, "summaries": summaries}
            if kind == "citations":
                return next(c for c in summaries[0]["citations"] if c["citation_id"] == key)
            return summaries[0]
