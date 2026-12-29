"""Temporary, independently approved access to selected synthetic project receipts."""

import hashlib
import json
import os
import shutil
import sqlite3
import stat
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from threading import Barrier, Event
from unittest.mock import patch

import pytest

from rnaharness.core.access import AccessDenied, InvalidToken
from rnaharness.core.artifacts import CorruptArtifact
from rnaharness.core.store import ProjectStore
from rnaharness.core.transfers import TransferConflict
from rnaharness.orchestration import TaskRunner


def sha(value):
    return hashlib.sha256(value.encode()).hexdigest()


class Demo:
    def __init__(self, store, root):
        self.store = store
        self.tr = store.transfers
        self.tokens = store.bootstrap()
        for name in ("coordinator", "reviewer1", "reviewer2", "delegate"):
            path = root / name
            self.tr.add_actor(name, path)
            if os.name == "posix":
                assert stat.S_IMODE(path.stat().st_mode) == 0o600
            self.tokens.update(json.loads(path.read_text()))
        self.first, self.aid = self.publish("first")
        self.queued = store.submit(self.tokens["alice"], "A", "waiting", "art_demo_002@1")

    def publish(self, key, actor="alice", project="A"):
        task = self.store.submit(self.tokens[actor], project, key, "art_demo_001@1")
        TaskRunner(self.store, self.store.checksum).run_task(task)
        return task, self.store.task(self.tokens[actor], task)["artifact_id"]

    def prepare(self, **overrides):
        args = {
            "owner": "alice",
            "requester": "coordinator",
            "delegate": "delegate",
            "reviewers": ["reviewer1", "reviewer2"],
            "ttl_seconds": 300,
            "basis_ref": "CASE-001",
            "tasks": [self.first, self.queued],
            "notes": {"decision": "保留首份回执。", "code": "Demo v1"},
        }
        return self.tr.prepare("A", **{**args, **overrides})

    def request(self, **overrides):
        case = self.prepare(**overrides)
        self.tr.disable("alice")
        status = self.tr.request(self.tokens["coordinator"], "A", case)
        return case, status["manifest_digest"]

    def activate(self, **overrides):
        case, checksum = self.request(**overrides)
        for actor in ("reviewer1", "reviewer2"):
            self.tr.view(self.tokens[actor], case)
            self.tr.approve(self.tokens[actor], case, checksum)
        return case, checksum

    def proof(self, case, aid=None, operation="lineage", **args):
        return self.tr.evidence(self.tokens["delegate"], case, aid or self.aid, operation=operation, **args)

    def actions(self, case):
        return [event["action"] for event in self.tr.history(case)["events"]]

    def blob(self):
        ref = self.store._artifact_source(self.aid)["storage_ref"]
        return self.store.files.root / f"{self.store.files.namespace}-{ref}.blob"


@pytest.fixture
def demo(tmp_path):
    with closing(ProjectStore(tmp_path / "demo.sqlite3")) as store:
        yield Demo(store, tmp_path)


def test_separate_credentials_and_permanent_global_disable(demo, tmp_path):
    tr, store, tokens = demo.tr, demo.store, demo.tokens
    path = tmp_path / "delegate"
    with pytest.raises(FileExistsError):
        tr.add_actor("new", path)
    with pytest.raises(ValueError):
        tr.add_actor("delegate", tmp_path / "replacement")
    assert json.loads(path.read_text()) == {"delegate": tokens["delegate"]}
    with pytest.raises(ValueError):
        store.set_role("A", "new", "reader")
    store.set_role("B", "alice", "member")
    grant, cursor = store.open_stream(tokens["alice"], "A", "0")
    content, lineage = store.artifact(tokens["alice"], demo.aid)
    case = demo.prepare()
    with pytest.raises(TransferConflict):
        tr.request(tokens["coordinator"], "A", case)
    tr.disable("alice")
    tr.disable("alice")
    with pytest.raises(InvalidToken):
        store.next_event(tokens["alice"], "A", grant, cursor)
    with pytest.raises(InvalidToken):
        store.snapshot(tokens["alice"], "B")
    with pytest.raises(InvalidToken):
        store.artifact(tokens["alice"], demo.aid)
    with pytest.raises(ValueError):
        store.set_role("A", "alice", "member")
    with pytest.raises(ValueError):
        store.set_artifact_access("A", "alice", allow=True)
    assert store.artifact(tokens["carol"], demo.aid) == (content, lineage)
    assert lineage["actor_id"] == "alice"
    assert tr.history(case)["owner_disabled_at"] is not None
    assert demo.prepare(basis_ref="CASE-002") != case
    with pytest.raises(ValueError):
        demo.prepare()


def test_reject_invalid_scope_no_basis_or_overlapping_roles(demo):
    foreign, _ = demo.publish("foreign", "bob", "B")
    for change in (
        {"basis_ref": ""},
        {"basis_ref": " "},
        {"owner": "carol"},
        {"owner": "bob"},
        {"ttl_seconds": 0},
        {"ttl_seconds": 86401},
        {"ttl_seconds": True},
        {"delegate": "coordinator"},
        {"delegate": "alice"},
        {"requester": "reviewer1"},
        {"reviewers": ["reviewer1"]},
        {"reviewers": ["reviewer1", "reviewer1"]},
        {"reviewers": ["reviewer1", "unknown"]},
        {"reviewers": ["delegate", "reviewer2"]},
        {"tasks": []},
        {"tasks": [demo.queued]},
        {"tasks": [demo.first, demo.first]},
        {"tasks": [demo.first, foreign]},
        {"tasks": [demo.first, "absent"]},
        {"tasks": [str(i) for i in range(33)]},
        {"notes": {"path": "private"}},
        {"notes": {"code": ""}},
        {"notes": {"decision": "x" * 321}},
        {"notes": {"environment": ["unreviewed"]}},
        {"notes": {"code": "multiline\ncontent"}},
    ):
        with pytest.raises(ValueError):
            demo.prepare(**change)
    demo.tr.disable("reviewer1")
    with pytest.raises(ValueError):
        demo.prepare()
    assert not demo.store._db.execute("SELECT 1 FROM transfer_cases").fetchone()


def test_former_membership_is_not_a_disabled_owner_grant(demo):
    demo.store.set_role("A", "alice", "reader")
    demo.tr.disable("alice")
    with pytest.raises(ValueError):
        demo.prepare()


def test_frozen_scoped_inventory_does_not_expand_when_work_finishes(demo, monkeypatch):
    store, tr, t = demo.store, demo.tr, demo.tokens
    excluded, hidden = demo.publish("other")
    foreign, other = demo.publish("foreign", "bob", "B")
    cancelled = store.submit(t["alice"], "A", "cancel", "art_demo_002@1")
    store.cancel(t["alice"], cancelled)
    case, checksum = demo.activate(tasks=[demo.queued, cancelled, demo.first])
    status = tr.view(t["delegate"], case)
    manifest = status["manifest"]
    raw = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    assert sha(raw) == checksum
    assert all(
        value not in raw
        for value in [*t.values(), excluded, hidden, foreign, other, "storage_ref", "key_digest", "synthetic A"]
    )
    inventory = manifest["inventory"]
    assert inventory["missing"] == ["environment", "open_question", "negative_result"]
    assert inventory["notes"]["decision"] == {
        "owner": "alice",
        "version": 1,
        "summary": "保留首份回执。",
        "digest": sha("保留首份回执。"),
    }
    assert {i["input_ref"] for i in inventory["inputs"]} == {"art_demo_001@1", "art_demo_002@1"}
    assert all(i["digest"] == sha(f"synthetic A {i['input_ref']}\n") for i in inventory["inputs"])
    assert [(i["state"], i["task_id"]) for i in inventory["outcomes"]] == [("cancelled", cancelled)]
    assert [(i["state"], i["task_id"]) for i in inventory["todo"]] == [("queued", demo.queued)]
    assert [(i["version"], i["artifact_id"]) for i in inventory["results"]] == [(1, demo.aid)]
    TaskRunner(store, store.checksum).run_task(demo.queued)
    late = store.task(t["carol"], demo.queued)["artifact_id"]
    assert late and tr.view(t["delegate"], case)["manifest"] == manifest
    assert demo.proof(case, operation="download") == store.artifact(t["carol"], demo.aid)[0]
    assert demo.proof(case) == store.artifact(t["carol"], demo.aid)[1]
    monkeypatch.setattr(store, "_artifact_data", lambda _: pytest.fail("unauthorized file access"))
    for aid in (late, hidden, other, "0" * 32):
        with pytest.raises(AccessDenied):
            demo.proof(case, aid)
    for actor in ("coordinator", "reviewer1", "reviewer2", "carol", "bob"):
        with pytest.raises(AccessDenied):
            tr.evidence(t[actor], case, demo.aid, operation="download")
    with pytest.raises(AccessDenied):
        store.artifact(t["delegate"], demo.aid)
    with pytest.raises(AccessDenied):
        store.snapshot(t["delegate"], "A")
    with pytest.raises(AccessDenied):
        store.submit(t["delegate"], "A", "no", "art_demo_001@1")


def test_broken_objects_are_listed_as_gaps_never_authorized(demo):
    extra, good = demo.publish("second")
    path = demo.blob()
    saved = path.read_bytes()
    path.write_bytes(b"broken")
    with pytest.raises(ValueError, match="verified receipt"):
        demo.prepare()
    case, _ = demo.activate(tasks=[demo.first, extra])
    inventory = demo.tr.view(demo.tokens["delegate"], case)["manifest"]["inventory"]
    assert inventory["unavailable"] == [{"actor_id": "alice", "task_id": demo.first}]
    assert [item["artifact_id"] for item in inventory["results"]] == [good]
    path.write_bytes(saved)
    with pytest.raises(AccessDenied):
        demo.proof(case)


def test_approval_requires_designated_reviewers_to_view_exact_manifest(demo):
    tr, t = demo.tr, demo.tokens
    case = demo.prepare()
    tr.disable("alice")
    for actor in ("coordinator", "reviewer1", "delegate"):
        with pytest.raises(AccessDenied):
            tr.view(t[actor], case)
    for actor in ("bob", "delegate", "reviewer1", "carol"):
        with pytest.raises(AccessDenied):
            tr.request(t[actor], "A", case)
    with pytest.raises(AccessDenied):
        tr.request(t["coordinator"], "B", case)
    status = tr.request(t["coordinator"], "A", case)
    checksum = status["manifest_digest"]
    assert tr.request(t["coordinator"], "A", case) == status
    assert demo.actions(case).count("requested") == 1
    assert "manifest" not in status and status["state"] == "pending"
    for actor in ("coordinator", "delegate", "carol", "bob"):
        with pytest.raises(AccessDenied):
            tr.approve(t[actor], case, checksum)
    with pytest.raises(TransferConflict):
        tr.approve(t["reviewer1"], case, checksum)
    tr.view(t["reviewer1"], case)
    with pytest.raises(TransferConflict):
        tr.approve(t["reviewer1"], case, "0" * 64)
    status = tr.approve(t["reviewer1"], case, checksum)
    assert status["state"] == "pending" and len(status["approvals"]) == 1
    with pytest.raises(TransferConflict):
        tr.approve(t["reviewer2"], case, checksum)
    with pytest.raises(AccessDenied):
        tr.view(t["delegate"], case)
    with pytest.raises(AccessDenied):
        demo.proof(case)


def test_concurrent_retries_count_once_per_identity_across_connections(demo):
    case, checksum = demo.request()
    with ExitStack() as stack, ThreadPoolExecutor(max_workers=4) as pool:
        stores = [stack.enter_context(closing(ProjectStore(demo.store.db_path))) for _ in range(4)]
        barrier = Barrier(len(stores))

        def approve(store):
            barrier.wait(5)
            return store.transfers.approve(token, case, checksum)

        for actor, state in (("reviewer1", "pending"), ("reviewer2", "active")):
            token = demo.tokens[actor]
            demo.tr.view(token, case)
            replies = list(pool.map(approve, stores))
            assert all(reply == replies[0] and reply["state"] == state for reply in replies)
        assert demo.actions(case).count("approved") == 2
    with closing(ProjectStore(demo.store.db_path)) as reopened:
        assert reopened.transfers.view(demo.tokens["delegate"], case)["state"] == "active"


def test_signoff_is_bound_to_reviewed_receipt_and_survives_restart(demo):
    second, other = demo.publish("second")
    case, checksum = demo.activate(tasks=[demo.first, second])
    content = demo.proof(case, operation="download")
    args = {"operation": "accept", "manifest_digest": checksum, "artifact_digest": hashlib.sha256(content).hexdigest()}
    with pytest.raises(TransferConflict):
        demo.proof(case, **args)
    demo.proof(case)
    for change in ({"manifest_digest": "0" * 64}, {"artifact_digest": "0" * 64}, {"aid": other}):
        with pytest.raises(TransferConflict):
            demo.proof(case, **{**args, **change})
    receipt = demo.proof(case, **args)
    assert receipt["artifact_id"] == demo.aid and receipt["actor_id"] == "delegate"
    assert demo.proof(case, **args) == receipt
    demo.proof(case, other)
    with pytest.raises(TransferConflict):
        demo.proof(case, other, **args)
    assert demo.actions(case).count("accepted") == 1
    with closing(ProjectStore(demo.store.db_path)) as reopened:
        status = reopened.transfers.view(demo.tokens["delegate"], case)
        assert status["state"] == "accepted" and status["receipt"] == receipt
        assert status["valid_until"] == status["manifest"]["prepared_at"] + 300
        assert reopened.transfers.evidence(demo.tokens["delegate"], case, demo.aid, **args) == receipt


@pytest.mark.parametrize("phase", ["prepared", "pending", "active", "accepted"])
def test_exact_expiry_blocks_every_transition_and_survives_restart(demo, phase):
    tr, t = demo.tr, demo.tokens
    if phase == "prepared":
        case = demo.prepare()
        tr.disable("alice")
        checksum = tr.history(case)["manifest_digest"]
    elif phase == "pending":
        case, checksum = demo.request()
        tr.view(t["reviewer1"], case)
        tr.approve(t["reviewer1"], case, checksum)
        tr.view(t["reviewer2"], case)
    else:
        case, checksum = demo.activate()
        if phase == "accepted":
            proof = demo.proof(case)
            demo.proof(case, operation="accept", manifest_digest=checksum, artifact_digest=proof["digest"])
    status = tr.history(case)
    assert status["state"] == phase
    with patch("time.time", return_value=status["valid_until"]), closing(ProjectStore(demo.store.db_path)) as reopened:
        current = reopened.transfers
        with pytest.raises(AccessDenied):
            current.view(t["delegate"], case)
        with pytest.raises(AccessDenied):
            current.evidence(t["delegate"], case, demo.aid, operation="download")
        with pytest.raises(TransferConflict):
            current.request(t["coordinator"], "A", case)
        with pytest.raises(TransferConflict):
            current.approve(t["reviewer2"], case, checksum)
        current.revoke_authorization(case)
        assert current.history(case)["state"] == "expired"
        if phase != "prepared":
            view = current.view(t["reviewer2"], case)
            assert view["state"] == "expired" and "manifest" not in view
            assert view["receipt"] == status["receipt"]


def test_preemptive_operator_and_reviewer_revocations_are_final(demo):
    tr, t = demo.tr, demo.tokens
    prepared = demo.prepare()
    tr.revoke_authorization(prepared)
    case, checksum = demo.activate(basis_ref="CASE-002")
    with pytest.raises(TransferConflict):
        tr.request(t["coordinator"], "A", prepared)
    with pytest.raises(AccessDenied):
        tr.revoke(t["delegate"], case, checksum)
    with pytest.raises(TransferConflict):
        tr.revoke(t["reviewer1"], case, "0" * 64)
    reply = tr.revoke(t["reviewer2"], case, checksum)
    assert reply["state"] == "revoked"
    assert tr.revoke(t["coordinator"], case, checksum) == reply
    assert demo.actions(case).count("revoked") == 1
    with pytest.raises(TransferConflict):
        tr.request(t["coordinator"], "A", case)
    with pytest.raises(TransferConflict):
        tr.approve(t["reviewer2"], case, checksum)
    with pytest.raises(AccessDenied):
        demo.proof(case)


@pytest.mark.parametrize("actor", ["reviewer1", "coordinator", "delegate"])
def test_participant_disable_revokes_existing_access(demo, actor):
    case, _ = demo.activate()
    demo.tr.disable(actor)
    with pytest.raises(InvalidToken):
        demo.tr.view(demo.tokens[actor], case)
    assert demo.tr.history(case)["state"] == "revoked"
    assert demo.actions(case)[-1] == "participant_disabled"
    with pytest.raises(InvalidToken if actor == "delegate" else AccessDenied):
        demo.proof(case)


@pytest.mark.parametrize("operation", ["download", "lineage", "accept"])
@pytest.mark.parametrize("cause", ["revoke", "expire"])
def test_scope_is_checked_again_after_disk_read(demo, monkeypatch, operation, cause):
    case, checksum = demo.activate()
    proof = demo.proof(case)
    deadline = demo.tr.history(case)["valid_until"]
    read, release = Event(), Event()
    original = demo.store._artifact_data

    def blocked(source):
        data = original(source)
        read.set()
        assert release.wait(5)
        return data

    monkeypatch.setattr(demo.store, "_artifact_data", blocked)
    with closing(ProjectStore(demo.store.db_path)) as other, ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            demo.proof, case, operation=operation, manifest_digest=checksum, artifact_digest=proof["digest"]
        )
        assert read.wait(5)
        if cause == "revoke":
            other.transfers.revoke(demo.tokens["coordinator"], case, checksum)
        else:
            monkeypatch.setattr("time.time", lambda: deadline)
        release.set()
        with pytest.raises(AccessDenied):
            future.result(timeout=5)
    actions = demo.actions(case)
    assert actions.count("lineage") == 1 and "download" not in actions and "accepted" not in actions
    assert demo.tr.history(case)["receipt"] is None


def test_post_review_corruption_forbids_acknowledgement(demo):
    case, checksum = demo.activate()
    proof = demo.proof(case)
    demo.blob().write_bytes(b"corrupt")
    with pytest.raises(CorruptArtifact):
        demo.proof(case, operation="accept", manifest_digest=checksum, artifact_digest=proof["digest"])
    assert demo.tr.history(case)["receipt"] is None
    assert demo.actions(case)[-1] == "verification_failed"


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE transfer_cases SET valid_until=valid_until+1",
        "UPDATE transfer_cases SET manifest='{}'",
        "UPDATE project_inputs SET content=x'01' WHERE project_id='A'",
        "UPDATE project_tasks SET actor_id='carol' WHERE project_id='A'",
        "UPDATE artifacts SET version=2",
    ],
)
def test_manifest_or_frozen_source_drift_fails_closed(demo, statement):
    case, _ = demo.activate()
    with demo.store._write():
        demo.store._db.execute(statement)
    with pytest.raises((TransferConflict, AccessDenied)):
        demo.proof(case)


def test_failed_audit_rolls_back_approval_and_signoff(demo):
    case, checksum = demo.request()
    tr, t, db = demo.tr, demo.tokens, demo.store._db
    for reviewer in ("reviewer1", "reviewer2"):
        tr.view(t[reviewer], case)
    tr.approve(t["reviewer1"], case, checksum)
    db.execute("""CREATE TEMP TRIGGER fail_approval BEFORE INSERT ON transfer_audit
                WHEN NEW.action='approved' BEGIN SELECT RAISE(ABORT,'offline'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        tr.approve(t["reviewer2"], case, checksum)
    assert tr.history(case)["state"] == "pending"
    with pytest.raises(AccessDenied):
        demo.proof(case)
    db.execute("DROP TRIGGER fail_approval")
    tr.approve(t["reviewer2"], case, checksum)
    proof = demo.proof(case)
    db.execute("""CREATE TEMP TRIGGER fail_reads BEFORE INSERT ON transfer_audit
                WHEN NEW.action IN ('accepted','download') BEGIN SELECT RAISE(ABORT,'offline'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        demo.proof(case, operation="download")
    with pytest.raises(sqlite3.IntegrityError):
        demo.proof(case, operation="accept", manifest_digest=checksum, artifact_digest=proof["digest"])
    status = tr.history(case)
    assert status["receipt"] is None and status["state"] == "active"
    assert "download" not in demo.actions(case)


def test_delegated_reads_audit_denials_without_recording_unknown_identifiers(demo):
    case, checksum = demo.activate()
    with pytest.raises(AccessDenied):
        demo.proof(case, "0" * 32, operation="download")
    demo.proof(case)
    demo.tr.revoke(demo.tokens["coordinator"], case, checksum)
    with pytest.raises(AccessDenied):
        demo.proof(case)
    rows = demo.store._db.execute(
        "SELECT artifact_id,operation,outcome FROM artifact_audit WHERE actor_id='delegate' ORDER BY rowid"
    )
    assert list(map(tuple, rows)) == [
        (None, "download", "denied"),
        (demo.aid, "lineage", "allowed"),
        (demo.aid, "lineage", "denied"),
    ]


def test_new_case_for_same_receipt_requires_fresh_review_by_everyone(demo):
    tr, t = demo.tr, demo.tokens
    old, first_digest = demo.activate()
    proof = demo.proof(old)
    tr.revoke(t["coordinator"], old, first_digest)
    current, digest = demo.request(basis_ref="CASE-002")
    assert digest != first_digest
    for actor in ("reviewer1", "reviewer2"):
        with pytest.raises(TransferConflict):
            tr.approve(t[actor], current, digest)
        tr.view(t[actor], current)
        with pytest.raises(TransferConflict):
            tr.approve(t[actor], current, first_digest)
        tr.approve(t[actor], current, digest)
    with pytest.raises(TransferConflict):
        demo.proof(current, operation="accept", manifest_digest=digest, artifact_digest=proof["digest"])
    with pytest.raises(AccessDenied):
        demo.proof(old)
    assert demo.proof(current) == proof


def test_restore_requires_matching_archive_and_keeps_account_and_scope(demo, tmp_path):
    case, checksum = demo.activate()
    proof = demo.proof(case)
    receipt = demo.proof(case, operation="accept", manifest_digest=checksum, artifact_digest=proof["digest"])
    restored = tmp_path / "restored.sqlite3"
    with closing(sqlite3.connect(restored)) as target:
        demo.store._db.backup(target)
    with closing(ProjectStore(restored)) as copy:
        actor = demo.tokens["delegate"]
        with pytest.raises(InvalidToken):
            copy.snapshot(demo.tokens["alice"], "A")
        with pytest.raises(AccessDenied):
            copy.artifact(actor, demo.aid)
        with pytest.raises(CorruptArtifact):
            copy.transfers.evidence(actor, case, demo.aid, operation="lineage")
        shutil.copytree(demo.store.files.root, copy.files.root)
        assert copy.transfers.evidence(actor, case, demo.aid, operation="lineage") == proof
        status = copy.transfers.view(actor, case)
        assert status["state"] == "accepted" and status["receipt"] == receipt
        assert not copy._db.execute("PRAGMA foreign_key_check").fetchall()
