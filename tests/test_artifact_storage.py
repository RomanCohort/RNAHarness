"""Local immutable objects, authorization and publication failure boundaries."""

import hashlib
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from rnaharness.core.artifacts import CorruptArtifact, StorageUnavailable
from rnaharness.core.store import AccessDenied, ProjectStore
from rnaharness.orchestration import TaskRunner

REF = "art_demo_001@1"


@pytest.fixture
def demo(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(ProjectStore(path)) as store:
        users = store.bootstrap()

        def submit(key="job"):
            return store.submit(users["alice"], "A", key, REF)

        def publish(key="job"):
            task = submit(key)
            TaskRunner(store, store.checksum).run_task(task, "original")
            return store.task(users["alice"], task)

        yield SimpleNamespace(path=path, store=store, submit=submit, publish=publish, **users)


def test_each_publication_has_its_own_private_object_and_public_manifest(demo):
    first = demo.publish()
    second = demo.publish("next")
    assert first["digest"] == second["digest"] and first["artifact_id"] != second["artifact_id"]
    root = demo.store.files.root
    objects = list(root.glob("*.blob"))
    assert len(objects) == 2 and not list(root.glob("*.tmp"))
    if os.name == "posix":
        assert not root.stat().st_mode & 0o077
        assert all(not obj.stat().st_mode & 0o077 for obj in objects)
    with closing(ProjectStore(demo.path)) as reopened:
        content, lineage = reopened.artifact(demo.carol, first["artifact_id"])
        assert all(obj.read_bytes() == content for obj in objects)
        assert lineage["version"] == 1 and lineage["classification"] == "project"
        assert lineage["size_bytes"] == len(content)
        assert hashlib.sha256(content).hexdigest() == first["digest"] == lineage["digest"]
        assert not {"storage_ref", "content", "artifact_grant_id"} & lineage.keys()
        rows = reopened._db.execute("SELECT storage_ref,content FROM artifacts").fetchall()
        assert len({r["storage_ref"] for r in rows}) == 2 and all(r["content"] == b"" for r in rows)
        visible = json.dumps([lineage, reopened.snapshot(demo.carol, "A"), reopened.list_events(first["task_id"])])
        assert str(root) not in visible and all(r["storage_ref"] not in visible for r in rows)
        assert reopened.check_artifacts() == {"checked": 2, "legacy": 0, "damaged": 0, "orphans": 0, "removed": 0}


def test_task_access_is_separate_from_reading_receipts_and_no_denied_request_opens_storage(demo, monkeypatch):
    task = demo.publish()
    aid = task["artifact_id"]
    demo.store.set_artifact_access("A", "alice", allow=False)
    with pytest.raises(ValueError):
        demo.store.set_artifact_access("A", "bob", allow=True)
    demo.store.set_role("A", "bob", "reader")
    assert demo.store.submit(demo.alice, "A", "new", REF)
    with monkeypatch.context() as m:
        m.setattr(demo.store.files, "read", lambda *_: pytest.fail("opened file before authorization"))
        for user in (demo.alice, demo.bob):
            redacted = demo.store.task(user, task["task_id"])
            assert redacted["state"] == "done"
            assert redacted["artifact_id"] is redacted["digest"] is None
            assert demo.store.snapshot(user, "A")["tasks"][0] == redacted
            for action in ("download", "lineage"):
                with pytest.raises(AccessDenied):
                    demo.store.artifact(user, aid, operation=action)
    demo.store.set_artifact_access("A", "bob", allow=True)
    assert demo.store.artifact(demo.bob, aid)[0] == demo.store.artifact(demo.carol, aid)[0]
    with pytest.raises(AccessDenied):
        demo.store.submit(demo.bob, "A", "still-a-reader", REF)
    demo.store.set_role("A", "bob", None)
    demo.store.set_role("A", "bob", "reader")
    with pytest.raises(AccessDenied):
        demo.store.artifact(demo.bob, aid)
    assert demo.store._db.execute("SELECT COUNT(*) FROM artifact_audit WHERE outcome='denied'").fetchone()[0] == 5


@pytest.mark.parametrize("change", ["members", "receipts"])
def test_revocation_and_regrant_while_reading_does_not_release_bytes(demo, monkeypatch, change):
    task = demo.publish()
    opened, proceed = Event(), Event()
    read = demo.store.files.read

    def slow_read(*args):
        data = read(*args)
        opened.set()
        assert proceed.wait(timeout=5)
        return data

    with closing(ProjectStore(demo.path)) as admin, ThreadPoolExecutor(max_workers=1) as pool:
        monkeypatch.setattr(demo.store.files, "read", slow_read)
        pending = pool.submit(demo.store.artifact, demo.carol, task["artifact_id"])
        try:
            assert opened.wait(timeout=3)
            if change == "members":
                admin.set_role("A", "carol", None)
                admin.set_role("A", "carol", "reader")
            else:
                admin.set_artifact_access("A", "carol", allow=False)
            admin.set_artifact_access("A", "carol", allow=True)
        finally:
            proceed.set()
        with pytest.raises(AccessDenied):
            pending.result(timeout=5)
        assert admin.artifact(demo.carol, task["artifact_id"])[1]["digest"] == task["digest"]
        assert [r[0] for r in admin._db.execute("SELECT outcome FROM artifact_audit ORDER BY rowid")] == [
            "denied",
            "allowed",
        ]


@pytest.mark.parametrize("damage", ["missing", "truncated", "changed", "link", "symlink", "invalid_key"])
def test_integrity_failure_is_private_and_never_serves_a_checkpoint(demo, tmp_path, damage):
    task = demo.publish()
    obj = next(demo.store.files.root.glob("*.blob"))
    if damage == "missing":
        obj.unlink()
    elif damage == "truncated":
        obj.write_bytes(b"x")
    elif damage == "changed":
        obj.write_bytes(b"x" * obj.stat().st_size)
    elif damage == "link":
        os.link(obj, tmp_path / "shared")
    elif damage == "symlink":
        if os.name != "posix":
            pytest.skip("symlink permission depends on the local Windows account")
        target = obj.rename(tmp_path / "outside")
        obj.symlink_to(target)
    else:
        with demo.store._db:
            demo.store._db.execute("UPDATE artifacts SET storage_ref='../not-a-key'")
    with pytest.raises(AccessDenied):
        demo.store.artifact(demo.bob, task["artifact_id"])
    for operation in ("download", "lineage"):
        with pytest.raises(CorruptArtifact):
            demo.store.artifact(demo.alice, task["artifact_id"], operation=operation)
    check = demo.store.check_artifacts(remove_orphans=True)
    assert check["damaged"] == 1 and check["removed"] == 0


def test_storage_failure_keeps_checkpoint_and_recovery_publishes_only_once(demo, monkeypatch):
    task = demo.submit()
    demo.store.files.root.mkdir(mode=0o700)
    with monkeypatch.context() as m:

        def full(*_):
            raise OSError("injected storage failure")

        m.setattr(os, "fsync", full)
        with pytest.raises(StorageUnavailable):
            TaskRunner(demo.store, demo.store.checksum).run_task(task, "executor")
    assert demo.store.task(demo.alice, task)["artifact_id"] is None
    assert demo.store.get_task(task)["steps"][0]["state"] == "done"
    assert not list(demo.store.files.root.glob("*.tmp"))
    with demo.store._db:
        demo.store._db.execute("UPDATE tasks SET lease_until=0")
    TaskRunner(demo.store, lambda *_: pytest.fail("ran a completed step twice")).run_task(task, "recovery")
    row = demo.store.task(demo.alice, task)
    assert row["attempt"] == 1 and row["state"] == "done"
    _, trace = demo.store.artifact(demo.alice, row["artifact_id"])
    assert trace["worker_id"] == "executor" and trace["published_by"] == "recovery"


def test_lease_expiring_during_file_sync_cannot_commit(demo, monkeypatch):
    task = demo.submit()
    put = demo.store.files.put
    with patch("time.time", return_value=1000) as clock:

        def slow_put(*args, **kwargs):
            ref = put(*args, **kwargs)
            clock.return_value = 1002
            return ref

        monkeypatch.setattr(demo.store.files, "put", slow_put)
        TaskRunner(demo.store, demo.store.checksum).run_task(task, "late", lease_seconds=1)
        assert demo.store.task(demo.alice, task)["artifact_id"] is None
        assert demo.store.check_artifacts()["orphans"] == 1
        assert demo.store.ready() == [task]
        TaskRunner(demo.store, demo.store.checksum).run_task(task, "fresh", lease_seconds=10)
    assert demo.store.task(demo.alice, task)["state"] == "done"
    assert demo.store.check_artifacts(remove_orphans=True)["removed"] == 1
    assert demo.store.check_artifacts()["checked"] == 1


def test_post_write_rollback_and_scoped_cleanup_never_touch_published_files(demo):
    published = demo.publish()
    store = demo.store
    with store._db:
        store._db.execute("""CREATE TEMP TRIGGER interrupt_publish BEFORE INSERT ON events
                            WHEN NEW.event_type='task.completed' BEGIN SELECT RAISE(ABORT,'failed'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        demo.publish("interrupted")
    directory = store.files.root
    abandoned = directory / f"{store.files.namespace}-{'a' * 32}.tmp"
    abandoned.touch(mode=0o600)
    foreign = directory / f"{'0' * 32}-{'b' * 32}.blob"
    foreign.write_bytes(b"unrelated")
    unknown = directory / "notes.txt"
    unknown.write_text("unrelated")
    if os.name == "posix":
        link = directory / f"{store.files.namespace}-{'c' * 32}.tmp"
        link.symlink_to(unknown)
    preview = store.check_artifacts()
    assert preview == {"checked": 1, "legacy": 0, "damaged": 0, "orphans": 2, "removed": 0}
    assert abandoned.exists()
    assert store.check_artifacts(remove_orphans=True)["removed"] == 2
    assert store.check_artifacts(remove_orphans=True)["removed"] == 0
    assert not abandoned.exists() and foreign.exists() and unknown.exists()
    if os.name == "posix":
        assert link.is_symlink()
    assert store.artifact(demo.alice, published["artifact_id"])[1]["digest"] == published["digest"]


def test_collector_cannot_remove_a_file_awaiting_commit(demo, monkeypatch):
    staged, proceed, collecting = Event(), Event(), Event()
    put = demo.store.files.put

    def pause_after_install(*args, **kwargs):
        ref = put(*args, **kwargs)
        staged.set()
        assert proceed.wait(timeout=5)
        return ref

    monkeypatch.setattr(demo.store.files, "put", pause_after_install)
    with closing(ProjectStore(demo.path)) as admin, ThreadPoolExecutor(max_workers=2) as pool:
        admin._db.set_trace_callback(lambda sql: collecting.set() if sql == "BEGIN IMMEDIATE" else None)
        published = pool.submit(demo.publish)
        try:
            assert staged.wait(timeout=3)
            sweep = pool.submit(admin.check_artifacts, remove_orphans=True)
            assert collecting.wait(timeout=3)
            assert not sweep.done()
        finally:
            proceed.set()
        task = published.result(timeout=5)
        result = sweep.result(timeout=5)
        assert result["checked"] == 1 and result["removed"] == 0
        assert admin.artifact(demo.alice, task["artifact_id"])[1]["digest"] == task["digest"]


def test_storage_key_collision_cannot_replace_an_existing_object(demo, monkeypatch):
    original = demo.publish()
    ref = demo.store._db.execute("SELECT storage_ref FROM artifacts").fetchone()[0]
    different = b"a different synthetic receipt"
    with monkeypatch.context() as m:
        m.setattr("rnaharness.core.artifacts.secrets.token_hex", lambda _: ref)
        with pytest.raises(StorageUnavailable):
            demo.store.files.put(different, hashlib.sha256(different).hexdigest())
    assert not list(demo.store.files.root.glob("*.tmp"))
    assert demo.store.artifact(demo.alice, original["artifact_id"])[1]["digest"] == original["digest"]


@pytest.mark.skipif(os.name != "posix", reason="POSIX permissions and symbolic links")
def test_refuse_redirected_or_shared_storage_directory(demo, tmp_path):
    outside = tmp_path / "unrelated"
    outside.mkdir(mode=0o700)
    directory = demo.store.files.root
    directory.symlink_to(outside, target_is_directory=True)
    with pytest.raises(StorageUnavailable):
        demo.publish()
    assert not list(outside.iterdir())
    directory.unlink()
    directory.mkdir()
    directory.chmod(0o755)
    with pytest.raises(StorageUnavailable):
        demo.publish("other")
    assert not list(directory.iterdir())


def test_legacy_migration_is_batched_idempotent_and_preserves_public_history(demo):
    objects = [demo.publish(key) for key in ("old1", "old2")]
    before = {task["artifact_id"]: demo.store.artifact(demo.alice, task["artifact_id"]) for task in objects}
    with demo.store._db:
        for aid, (content, _) in before.items():
            demo.store._db.execute(
                "UPDATE artifacts SET storage_ref=NULL,content=? WHERE artifact_id=?", (content, aid)
            )
    assert demo.store.check_artifacts(remove_orphans=True)["legacy"] == 2
    assert demo.store.migrate_artifacts(limit=1) == 1
    assert demo.store.check_artifacts()["legacy"] == 1
    assert demo.store.migrate_artifacts() == 1 and demo.store.migrate_artifacts() == 0
    assert demo.store.check_artifacts()["legacy"] == 0
    with closing(ProjectStore(demo.path)) as other:
        for aid, expected in before.items():
            assert other.artifact(demo.carol, aid) == expected
        assert other._db.execute("SELECT count(*) FROM artifacts WHERE content!=X''").fetchone()[0] == 0
        assert other._db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_failed_migration_never_drops_the_original_receipt(demo, monkeypatch):
    task = demo.publish()
    content, _ = demo.store.artifact(demo.alice, task["artifact_id"])
    with demo.store._db:
        demo.store._db.execute("UPDATE artifacts SET storage_ref=NULL,content=?", (content,))
        demo.store._db.execute("""CREATE TEMP TRIGGER reject_migration BEFORE UPDATE OF storage_ref ON artifacts
                                 BEGIN SELECT RAISE(ABORT,'interrupted'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        demo.store.migrate_artifacts()
    assert demo.store.check_artifacts()["legacy"] == 1
    monkeypatch.setattr(demo.store.files, "read", lambda *_: pytest.fail("inline fallback should not need a file"))
    assert demo.store.artifact(demo.alice, task["artifact_id"])[0] == content


def test_receipt_from_other_project_cannot_be_substituted_even_with_matching_file_metadata(demo):
    first = demo.publish()
    second = demo.store.submit(demo.bob, "B", "same-name", REF)
    TaskRunner(demo.store, demo.store.checksum).run_task(second)
    right = demo.store.task(demo.bob, second)
    data = demo.store.artifact(demo.bob, right["artifact_id"])[0]
    swapped = demo.store.files.put(data, right["digest"])
    with demo.store._db:
        demo.store._db.execute(
            "UPDATE artifacts SET storage_ref=?,digest=?,size_bytes=? WHERE artifact_id=?",
            (swapped, right["digest"], len(data), first["artifact_id"]),
        )
    with pytest.raises(CorruptArtifact):
        demo.store.artifact(demo.alice, first["artifact_id"])
    assert demo.store.check_artifacts(remove_orphans=True)["damaged"] == 1
    assert demo.store.artifact(demo.bob, right["artifact_id"])[0] == data


def test_missing_directory_stops_later_publications_until_restored(demo):
    archived = demo.publish("previous")
    root = demo.store.files.root
    backup = root.rename(root.with_suffix(".backup"))
    with pytest.raises(StorageUnavailable):
        demo.publish("later")
    assert not root.exists()
    assert demo.store.task(demo.alice, demo.submit("later"))["artifact_id"] is None
    backup.rename(root)
    assert demo.store.artifact(demo.carol, archived["artifact_id"])[1]["digest"] == archived["digest"]
