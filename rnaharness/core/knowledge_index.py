"""Rebuildable candidate IDs for the local project document demo."""

from __future__ import annotations

import hashlib
import sqlite3
import unicodedata
from collections import OrderedDict
from dataclasses import dataclass

# A posting is a hint, never text or proof of authorization. Two-character
# substrings support literal Chinese searches without a tokenizer dependency.
SCHEMA = """
CREATE TABLE IF NOT EXISTS knowledge_outbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, document_id TEXT UNIQUE NOT NULL REFERENCES knowledge_documents
);
CREATE TABLE IF NOT EXISTS knowledge_terms (
    term BLOB NOT NULL, document_id TEXT NOT NULL REFERENCES knowledge_documents,
    PRIMARY KEY(term,document_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS knowledge_terms_by_doc ON knowledge_terms(document_id);
"""

# Always join the current document grant to the current project membership.
# The same relation drives uncached selection, direct reads and final validation.
VISIBLE = """
FROM knowledge_documents d
JOIN knowledge_grants g ON g.document_id=d.document_id AND g.project_id=d.project_id AND g.digest=d.digest
JOIN memberships m ON m.project_id=g.project_id AND m.actor_id=g.actor_id AND m.grant_id=g.membership_id
WHERE d.project_id=? AND g.actor_id=? AND d.active=1
"""


@dataclass(frozen=True)
class Scope:
    project: str
    actor: str
    membership: str
    policy_version: int
    index_version: int


def normalize(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def excerpt(text: str, query: str) -> str:
    """Locate a normalized hit, but return unmodified text from the original."""
    at = normalize(text).find(query)
    if at < 0:
        return text[:180]  # A title match.
    # Whitespace folding and Unicode normalization can change string length.
    lo, hi = 0, len(text)
    while lo < hi:
        mid = (lo + hi) // 2
        if len(normalize(text[:mid])) <= at:
            lo = mid + 1
        else:
            hi = mid
    start = max(0, lo - 1 - 48)
    return text[start : start + 180]


def _terms(text: str) -> set[bytes]:
    return {hashlib.sha256(text[i : i + 2].encode()).digest() for i in range(len(text) - 1)}


class KnowledgeIndex:
    """The store lock serializes local cache access. Epochs also cover other processes."""

    def __init__(self, db: sqlite3.Connection):
        self.db = db
        db.executescript(SCHEMA)
        self._cache: OrderedDict[tuple[Scope, bytes], tuple[str, ...]] = OrderedDict()

    def enqueue(self, doc: str) -> None:
        self.db.execute("INSERT OR IGNORE INTO knowledge_outbox(document_id) VALUES (?)", (doc,))

    def update(self, row: sqlite3.Row, text: str | None) -> None:
        doc = row["document_id"]
        self.db.execute("DELETE FROM knowledge_terms WHERE document_id=?", (doc,))
        if text is not None:
            terms = _terms(normalize(row["title"])) | _terms(normalize(text))
            self.db.executemany("INSERT INTO knowledge_terms VALUES (?,?)", ((t, doc) for t in terms))
        self.db.execute("DELETE FROM knowledge_outbox WHERE document_id=?", (doc,))
        self.db.execute(
            "UPDATE knowledge_epochs SET index_version=index_version+1 WHERE project_id=?", (row["project_id"],)
        )

    def candidates(self, scope: Scope, query: str) -> tuple[str, ...]:
        key = (scope, hashlib.sha256(query.encode()).digest())
        if key in self._cache:
            self._cache.move_to_end(key)
            return self._cache[key]
        terms = _terms(query)
        # Intersect postings only within the actor's readable set. Do not rank or
        # truncate against other users' hits. Verify literal matches in the original.
        slots = ",".join("?" for _ in terms)
        rows = self.db.execute(
            "SELECT d.document_id "
            + VISIBLE
            + f"""
            AND (SELECT COUNT(*) FROM knowledge_terms t
                 WHERE t.document_id=d.document_id AND t.term IN ({slots}))=?
            ORDER BY d.created_at DESC,d.document_id""",
            (scope.project, scope.actor, *terms, len(terms)),
        )
        ids = tuple(row[0] for row in rows)
        if len(ids) <= 128:
            self._cache[key] = ids
            if len(self._cache) > 64:
                self._cache.popitem(last=False)
        return ids
