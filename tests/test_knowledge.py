"""Local project knowledge. No model, service or external corpus is required."""

import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Event

import pytest

from rnaharness.core.access import AccessDenied, InvalidToken
from rnaharness.core.artifacts import CorruptArtifact, StorageUnavailable
from rnaharness.core.knowledge import InvalidKnowledgeRequest
from rnaharness.core.store import ProjectStore

TITLE = "Shared title"
FIRST = "  归档校验 Alpha-sentinel.\nPreserve the first receipt.\n"
SECOND = "归档校验 Beta-sentinel. Keep one task queued."
FOREIGN = "归档校验 Gamma-sentinel. Project B only."
QUERY = "归档校验"


class Demo:
    def __init__(self, store):
        self.store = store
        self.db = store._db
        self.k = store.knowledge
        self.tokens = store.bootstrap()
        self.alice, self.bob, self.carol = [self.tokens[a] for a in ("alice", "bob", "carol")]
        self.first = self.add("A", FIRST)
        self.second = self.add("A", SECOND)
        self.foreign = self.add("B", FOREIGN)
        self.k.set_access("A", self.first, "alice", "read-export")
        self.k.set_access("A", self.second, "alice", "read")
        self.k.set_access("A", self.first, "carol", "read")
        self.k.set_access("B", self.foreign, "bob", "read")

    def add(self, project, body, **kwargs):
        return self.k.publish(project, TITLE, body.encode(), **kwargs)["document_id"]

    def hits(self, token, project="A", query=QUERY, limit=10):
        rows = self.k.search(token, project, query, limit)["results"]
        return [r["document_id"] for r in rows]

    def blob(self, doc):
        ref = self.k._active("A", doc)["storage_ref"]
        return self.k.files.root / f"{self.k.files.namespace}-{ref}.blob"

    def epochs(self):
        return tuple(
            self.db.execute("SELECT policy_version,index_version FROM knowledge_epochs WHERE project_id='A'").fetchone()
        )


@pytest.fixture
def demo(tmp_path):
    with closing(ProjectStore(tmp_path / "project.db")) as store:
        yield Demo(store)


def test_queue_is_durable_index_is_rebuildable_and_cache_separates_readers(demo, monkeypatch):
    d = demo
    assert d.hits(d.alice) == []
    assert d.k.search(d.alice, "A", QUERY) == {"results": []}
    with closing(ProjectStore(d.store.db_path)) as operator:
        assert operator.knowledge.reindex(limit=1) == {"processed": 1, "pending": 2, "damaged": 0}
        assert d.hits(d.alice) == [d.first]
        assert operator.knowledge.reindex() == {"processed": 2, "pending": 0, "damaged": 0}
    assert d.hits(d.alice) == [d.second, d.first]
    assert d.hits(d.alice, limit=1) == [d.second]
    assert d.hits(d.carol, limit=1) == [d.first]
    assert d.hits(d.bob, "B") == [d.foreign]
    assert d.hits(d.carol, query="   SHARED  title ") == [d.first]
    assert d.hits(d.carol, query="aLpHa-SENTINEL") == [d.first]
    assert d.hits(d.carol, query="Ｂｅｔａ") == []
    assert d.hits(d.alice, query="Ｂｅｔａ") == [d.second]
    assert d.hits(d.alice, query="Gamma-sentinel") == []
    assert d.hits(d.alice, query="%_") == []
    assert d.k.reindex(rebuild=True)["processed"] == 3
    assert d.k.reindex()["processed"] == 0
    original = d.k._text

    def authorized(row):
        assert row["document_id"] == d.first
        return original(row)

    monkeypatch.setattr(d.k, "_text", authorized)
    assert d.hits(d.carol, limit=1) == [d.first]
    assert d.hits(d.carol) == [d.first]
    with pytest.raises(AccessDenied):
        d.k.document(d.carol, "A", d.second)
    with pytest.raises(AccessDenied):
        d.k.document(d.carol, "A", d.first, export=True)
    assert d.k.exports("A") == []


def test_project_and_version_grants_default_deny_even_for_identical_titles(demo):
    d = demo
    d.k.reindex()
    with pytest.raises(AccessDenied):
        d.hits(d.alice, "B")
    with pytest.raises(AccessDenied):
        d.k.document(d.alice, "A", d.foreign)
    with pytest.raises(ValueError):
        d.k.set_access("A", d.foreign, "alice", "read")
    with pytest.raises(ValueError):
        d.k.set_access("B", d.foreign, "alice", "read")
    d.store.set_role("B", "alice", "reader")
    assert d.hits(d.alice, "B") == []
    d.k.set_access("B", d.foreign, "alice", "read")
    assert d.hits(d.alice, "B") == [d.foreign]
    assert d.hits(d.alice, "A") == [d.second, d.first]
    for project, wrong in (("A", d.foreign), ("B", d.first)):
        with pytest.raises(AccessDenied):
            d.k.document(d.alice, project, wrong)
    with pytest.raises(AccessDenied):
        d.k.summarize(d.alice, "A", [d.first, d.foreign])
    assert d.db.execute("SELECT COUNT(*) FROM knowledge_summaries").fetchone()[0] == 0


def test_revoke_before_reindex_blocks_cached_hits_mixed_summaries_and_saved_history(demo):
    d = demo
    d.k.reindex()
    assert d.hits(d.alice) == d.hits(d.alice) == [d.second, d.first]
    cached = list(d.k.index._cache.items())
    single = d.k.summarize(d.alice, "A", [d.first])
    session = single["session_id"]
    mixed = d.k.summarize(d.alice, "A", [d.first, d.second], session)
    assert d.k.history(d.alice, "A", "sessions", session)["summaries"] == [single, mixed]
    links = [("sessions", session), ("summaries", mixed["summary_id"])]
    for ref in mixed["citations"]:
        links.append(("citations", ref["citation_id"]))
        doc = d.k.document(d.alice, "A", ref["document_id"])
        assert ref["quote"] == doc["text"][ref["start"] : ref["end"]]
        assert ref["digest"] == hashlib.sha256(doc["text"].encode()).hexdigest()
        assert d.k.history(d.alice, "A", "citations", ref["citation_id"]) == ref
    version, index = d.epochs()
    terms = d.db.execute("SELECT count(*) FROM knowledge_terms").fetchone()[0]
    with closing(ProjectStore(d.store.db_path)) as operator:
        operator.knowledge.set_access("A", d.second, "alice", "deny")
    assert d.epochs() == (version + 1, index)
    assert list(d.k.index._cache.items()) == cached
    assert d.db.execute("SELECT count(*) FROM knowledge_terms").fetchone()[0] == terms
    assert d.hits(d.alice) == [d.first]
    assert d.hits(d.alice, query="Beta-sentinel") == []
    with pytest.raises(AccessDenied):
        d.k.document(d.alice, "A", d.second)
    with pytest.raises(AccessDenied):
        d.k.summarize(d.alice, "A", [d.first, d.second])
    with pytest.raises(AccessDenied):
        d.k.summarize(d.alice, "A", [d.first], session)
    assert d.k.history(d.alice, "A", "summaries", single["summary_id"]) == single
    for kind, key in links:
        with pytest.raises(AccessDenied):
            d.k.history(d.alice, "A", kind, key)
    d.k.set_access("A", d.second, "alice", "read")
    assert d.hits(d.alice) == [d.second, d.first]
    for kind, key in links:
        with pytest.raises(AccessDenied):
            d.k.history(d.alice, "A", kind, key)
    assert d.k.summarize(d.alice, "A", [d.second])["session_id"] != session


def test_personal_session_bindings_and_no_plaintext_in_cache_or_ledger(demo):
    d = demo
    d.k.reindex()
    d.hits(d.alice, query="Alpha-sentinel")
    summary = d.k.summarize(d.alice, "A", [d.first])
    sid = summary["session_id"]
    d.store.set_role("B", "alice", "reader")
    for actor, project in ((d.carol, "A"), (d.alice, "B")):
        with pytest.raises(AccessDenied):
            d.k.summarize(actor, project, [d.first], sid)
        with pytest.raises(AccessDenied):
            d.k.history(actor, project, "sessions", sid)
        with pytest.raises(AccessDenied):
            d.k.history(actor, project, "summaries", summary["summary_id"])
        with pytest.raises(AccessDenied):
            d.k.history(actor, project, "citations", summary["citations"][0]["citation_id"])
    for _ in range(70):
        d.hits(d.alice, query=f"no-match-{_}")
    assert len(d.k.index._cache) == 64
    stored = "\n".join(d.db.iterdump()) + repr(d.k.index._cache)
    for value in [*d.tokens.values(), "Alpha-sentinel", "no-match-", QUERY, str(d.store.db_path.parent)]:
        assert value not in stored
    assert not {"storage_ref", "grant_id", "membership_id"} & d.k.document(d.alice, "A", d.first).keys()
    assert all(key not in json.dumps(summary) for key in ("storage_ref", "grant_id", "membership_id"))


@pytest.mark.parametrize("change", ["revoke", "regrant", "disable", "retire", "replace"])
def test_exports_requiring_follow_up_survive_regrant_and_restart(demo, change):
    d = demo
    d.k.reindex()
    exported = d.k.document(d.alice, "A", d.first, export=True)
    assert exported["text"] == FIRST
    assert d.k.exports("A")[0]["disposition"] == "current"
    assert d.k.exports("B") == []
    if change == "revoke":
        d.store.set_role("A", "alice", None)
        d.store.set_role("A", "alice", "member")
    elif change == "regrant":
        d.store.set_role("A", "alice", "member")
    elif change == "disable":
        d.store.transfers.disable("alice")
    elif change == "retire":
        d.k.retire("A", d.first)
    else:
        replacement = d.add("A", "归档校验 新版", replaces=d.first)
        assert d.k._active("A", replacement)["version"] == 2
        assert d.hits(d.carol) == []
        with pytest.raises(AccessDenied):
            d.k.document(d.alice, "A", replacement)
    with closing(ProjectStore(d.store.db_path)) as reopened:
        k = reopened.knowledge
        with pytest.raises(InvalidToken if change == "disable" else AccessDenied):
            k.document(d.alice, "A", d.first)
        if change in ("revoke", "regrant"):
            k.set_access("A", d.first, "alice", "read-export")
            assert k.document(d.alice, "A", d.first)["text"] == FIRST
        (row,) = k.exports("A")
        assert row["export_id"] == exported["export_id"] and row["disposition"] == "review"
        assert "text" not in row and "title" not in row


def test_export_permission_is_independent_of_read_history(demo):
    d = demo
    summary = d.k.summarize(d.alice, "A", [d.first])
    d.k.document(d.alice, "A", d.first, export=True)
    d.k.set_access("A", d.first, "alice", "read")
    with pytest.raises(AccessDenied):
        d.k.document(d.alice, "A", d.first, export=True)
    assert d.k.document(d.alice, "A", d.first)["text"] == FIRST
    assert d.k.history(d.alice, "A", "summaries", summary["summary_id"]) == summary
    d.k.set_access("A", d.first, "alice", "read-export")
    d.k.document(d.alice, "A", d.first, export=True)
    assert [row["disposition"] for row in d.k.exports("A")] == ["review", "current"]


def test_index_queue_recovers_from_damaged_first_item_and_retirement(demo):
    d = demo
    path = d.blob(d.first)
    data = path.read_bytes()
    path.write_bytes(b"broken")
    assert d.k.reindex(limit=1) == {"processed": 0, "pending": 3, "damaged": 1}
    assert d.k.reindex(limit=2) == {"processed": 2, "pending": 1, "damaged": 0}
    assert d.hits(d.alice) == [d.second]
    path.write_bytes(data)
    assert d.k.reindex()["processed"] == 1
    assert d.hits(d.alice) == [d.second, d.first]
    d.k.retire("A", d.first)

    def postings():
        return d.db.execute("SELECT count(*) FROM knowledge_terms WHERE document_id=?", (d.first,)).fetchone()[0]

    assert postings() > 0
    assert d.hits(d.alice) == [d.second]
    assert d.k.reindex()["processed"] == 1
    assert postings() == 0
    assert d.k.check(remove_orphans=True) == {"checked": 3, "damaged": 0, "orphans": 0, "removed": 0}
    assert path.read_bytes() == data


@pytest.mark.parametrize("operation", ["search", "read", "export", "summarize", "summaries", "sessions", "citations"])
def test_revoke_and_regrant_while_disk_read_is_in_flight(demo, monkeypatch, operation):
    d = demo
    d.k.reindex()
    assert d.hits(d.carol) == [d.first]
    d.k.set_access("A", d.first, "carol", "read-export")
    summary = d.k.summarize(d.carol, "A", [d.first])
    assert d.hits(d.carol) == [d.first]

    def run():
        if operation == "search":
            return d.hits(d.carol)
        if operation in ("read", "export"):
            return d.k.document(d.carol, "A", d.first, export=operation == "export")
        if operation == "summarize":
            return d.k.summarize(d.carol, "A", [d.first])
        key = {
            "summaries": summary["summary_id"],
            "sessions": summary["session_id"],
            "citations": summary["citations"][0]["citation_id"],
        }[operation]
        return d.k.history(d.carol, "A", operation, key)

    got_bytes, release = Event(), Event()
    original = d.k._text

    def delayed(row):
        text = original(row)
        got_bytes.set()
        assert release.wait(6)
        return text

    monkeypatch.setattr(d.k, "_text", delayed)
    with closing(ProjectStore(d.store.db_path)) as other, ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(run)
        assert got_bytes.wait(6)
        try:
            other.knowledge.set_access("A", d.first, "carol", "deny")
            other.knowledge.set_access("A", d.first, "carol", "read-export")
        finally:
            release.set()
        with pytest.raises(AccessDenied):
            future.result(timeout=5)
    assert d.k.exports("A") == []
    assert d.db.execute("SELECT count(*) FROM knowledge_summaries").fetchone()[0] == 1
    audit = d.db.execute("SELECT action,outcome FROM knowledge_audit ORDER BY seq DESC LIMIT 1").fetchone()
    assert tuple(audit) == (operation, "denied")


@pytest.mark.parametrize("change", ["missing", "corrupt", "unavailable"])
def test_no_fallback_to_index_cache_or_summary_after_original_loss(demo, monkeypatch, change):
    d = demo
    d.k.reindex()
    summary = d.k.summarize(d.carol, "A", [d.first])
    assert d.hits(d.carol) == [d.first]
    expected = CorruptArtifact
    if change == "missing":
        d.blob(d.first).rename(d.blob(d.first).with_suffix(".unavailable"))
    elif change == "corrupt":
        d.blob(d.first).write_bytes(b"x" * len(FIRST.encode()))
    else:
        expected = StorageUnavailable

        def unavailable(*args):
            raise StorageUnavailable

        monkeypatch.setattr(d.k.files, "read", unavailable)
    with pytest.raises(expected):
        d.hits(d.carol)
    with pytest.raises(expected):
        d.k.document(d.carol, "A", d.first)
    with pytest.raises(expected):
        d.k.history(d.carol, "A", "sessions", summary["session_id"])
    with pytest.raises(expected):
        d.k.history(d.carol, "A", "citations", summary["citations"][0]["citation_id"])
    d.k.set_access("A", d.first, "carol", "deny")
    assert d.hits(d.carol) == []
    with pytest.raises(AccessDenied):
        d.k.document(d.carol, "A", d.first)


def test_late_index_job_cannot_revive_a_superseded_document(demo, monkeypatch):
    d = demo
    original = d.k._text
    with closing(ProjectStore(d.store.db_path)) as other:

        def replace(row):
            data = original(row)
            other.knowledge.publish("A", TITLE, b"Replacement", replaces=d.first)
            return data

        monkeypatch.setattr(d.k, "_text", replace)
        assert d.k.reindex(limit=1)["processed"] == 0
        assert other.knowledge.reindex()["pending"] == 0
        assert not d.db.execute("SELECT 1 FROM knowledge_terms WHERE document_id=?", (d.first,)).fetchone()
        assert d.hits(d.carol) == []


def test_audit_failure_rolls_back_visibility_grants_and_derived_records(demo):
    d = demo
    d.k.reindex()
    # Let retirement run, then fail the replacement after its file is installed.
    d.db.execute("""CREATE TEMP TRIGGER reject_knowledge BEFORE INSERT ON knowledge_audit
                  WHEN NEW.action!='retire' BEGIN SELECT RAISE(ABORT,'audit offline'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        d.k.document(d.alice, "A", d.first, export=True)
    with pytest.raises(sqlite3.IntegrityError):
        d.k.summarize(d.alice, "A", [d.first])
    with pytest.raises(sqlite3.IntegrityError):
        d.hits(d.alice)
    with pytest.raises(sqlite3.IntegrityError):
        d.k.set_access("A", d.second, "carol", "read")
    with pytest.raises(sqlite3.IntegrityError):
        d.add("A", "uncommitted original", replaces=d.first)
    d.db.execute("DROP TRIGGER reject_knowledge")
    for table in ("knowledge_exports", "knowledge_summaries", "knowledge_citations", "knowledge_outbox"):
        assert d.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
    assert d.hits(d.carol) == [d.first]
    assert d.k.check()["orphans"] == 1
    assert d.store.check_artifacts(remove_orphans=True)["removed"] == 0
    assert d.k.check(remove_orphans=True)["removed"] == 1
    assert d.k.check()["damaged"] == 0


def test_thin_history_never_silently_loses_one_dependency(demo):
    d = demo
    summary = d.k.summarize(d.alice, "A", [d.first, d.second])
    with d.store._write():
        d.db.execute("DELETE FROM knowledge_citations WHERE document_id=?", (d.second,))
    with pytest.raises(AccessDenied):
        d.k.history(d.alice, "A", "sessions", summary["session_id"])
    with pytest.raises(AccessDenied):
        d.k.history(d.alice, "A", "citations", summary["citations"][0]["citation_id"])


def test_validate_local_publication_and_bounded_queries(demo):
    d = demo
    for body in (b"", b" ", b"\xff", b"x" * 4097, b"black\x00box"):
        with pytest.raises(ValueError):
            d.k.publish("A", TITLE, body)
    for title in ("", "bad\nname", "X" * 121):
        with pytest.raises(ValueError):
            d.k.publish("A", title, b"text")
    for q, limit in ((" ", 1), ("a", 1), ("a" * 81, 1), ("ok", 0), ("ok", 21), ("ok", True)):
        with pytest.raises(InvalidKnowledgeRequest):
            d.k.search(d.alice, "A", q, limit)
    for selected in ([], [d.first, d.first], [str(i) for i in range(9)]):
        with pytest.raises(InvalidKnowledgeRequest):
            d.k.summarize(d.alice, "A", selected)
    with pytest.raises(ValueError):
        d.k.publish("A", TITLE, b"new", replaces=d.foreign)
    with pytest.raises(ValueError):
        d.k.set_access("A", d.first, "carol", "admin")
    with pytest.raises(ValueError):
        d.k.reindex(limit=0)
    assert d.k.check()["checked"] == 3


def test_literal_unicode_hit_comes_from_verified_text_not_a_normalized_copy(demo):
    d = demo
    content = "Prefix " * 80 + "ＡＢＣ\n\t核对" + " end" * 25
    doc = d.add("A", content)
    d.k.set_access("A", doc, "alice", "read")
    d.k.reindex()
    (hit,) = d.k.search(d.alice, "A", "abc 核对")["results"]
    assert hit["document_id"] == doc
    assert "ＡＢＣ\n\t核对" in hit["excerpt"] and hit["excerpt"] in content
    assert d.hits(d.alice, query="fixprefix") == []


def test_empty_project_access_is_audited_without_persisting_untrusted_input(tmp_path):
    with closing(ProjectStore(tmp_path / "empty.db")) as store:
        tokens = store.bootstrap()
        assert store.knowledge.search(tokens["carol"], "A", "private search") == {"results": []}
        with pytest.raises(AccessDenied):
            store.knowledge.document(tokens["bob"], "A", "0" * 32)
        with pytest.raises(AccessDenied):
            store.knowledge.search(tokens["bob"], "unrecognized-project", "private search")
        records = store._db.execute(
            "SELECT project_id,actor_id,action,outcome,document_id FROM knowledge_audit ORDER BY seq"
        )
        assert list(map(tuple, records)) == [
            ("A", "carol", "search", "allowed", None),
            ("A", "bob", "read", "denied", None),
        ]
        stored = "\n".join(store._db.iterdump())
        assert "private search" not in stored and "unrecognized-project" not in stored
