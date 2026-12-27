"""Project boundaries and transaction invariants. Uses only synthetic data."""

import hashlib
import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

from rnaharness.core.store import (
    AccessDenied,
    CorruptArtifact,
    CursorExpired,
    InvalidToken,
    ProjectStore,
)
from rnaharness.orchestration import (
    IdempotencyConflict,
    TaskRunner,
    TaskStore,
    parse_plan,
)

REF = "art_demo_001@1"


class ProjectStoreTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "project.db"
        self.store = ProjectStore(self.path)
        self.addCleanup(self.store.close)
        self.tokens = self.store.bootstrap()
        self.alice = self.tokens["alice"]
        self.bob = self.tokens["bob"]
        self.reader = self.tokens["carol"]

    def test_unknown_or_read_only_members_cannot_submit_or_cancel(self):
        task_id = self.store.submit(self.alice, "A", "one", REF)
        with self.assertRaises(InvalidToken):
            self.store.task("invalid-token", task_id)
        for token in (self.bob, self.reader):
            with self.assertRaises(AccessDenied):
                self.store.submit(token, "A", "one", REF)
            with self.assertRaises(AccessDenied):
                self.store.cancel(token, task_id)
        self.assertEqual(self.store.task(self.reader, task_id)["state"], "queued")
        self.store.set_role("A", "carol", "member")
        with self.assertRaises(AccessDenied):
            self.store.cancel(self.reader, task_id)
        self.assertEqual(self.store.cancel(self.alice, task_id), "cancelled")
        self.assertEqual(self.store.cancel(self.alice, task_id), "cancelled")
        self.assertEqual(self.store.ready(), [])

    def test_same_key_is_scoped_to_authenticated_submitter_and_project(self):
        self.store.set_role("B", "alice", "member")
        first = self.store.submit(self.alice, "A", "shared", REF)
        second = self.store.submit(self.alice, "B", "shared", REF)
        third = self.store.submit(self.bob, "B", "shared", REF)
        self.assertEqual(len({first, second, third}), 3)
        self.assertEqual(self.store.submit(self.alice, "A", "shared", REF), first)
        with self.assertRaises(IdempotencyConflict):
            self.store.submit(self.alice, "A", "shared", "art_demo_002@1")
        for project, expected in (("A", {first}), ("B", {second, third})):
            rows = self.store.snapshot(self.alice, project)["tasks"]
            self.assertEqual({t["task_id"] for t in rows}, expected)
        self.assertEqual(len(self.store.list_events(first)), 1)

    def test_concurrent_submissions_create_one_mapping_and_one_event(self):
        gate = Barrier(6, timeout=5)

        def submit(_):
            with closing(ProjectStore(self.path)) as other:
                gate.wait()
                return other.submit(self.alice, "A", "race", REF)

        with ThreadPoolExecutor(max_workers=6) as pool:
            ids = list(pool.map(submit, range(6)))
        self.assertEqual(len(set(ids)), 1)
        self.assertEqual(self.store.ready(), [ids[0]])
        self.assertEqual(len(self.store.list_events(ids[0])), 1)

    def test_failed_mapping_rolls_back_entire_submission(self):
        self.store._db.execute("""
            CREATE TEMP TRIGGER reject_mapping BEFORE INSERT ON project_tasks
            BEGIN SELECT RAISE(ABORT, 'rejected'); END
        """)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.submit(self.alice, "A", "one", REF)
        with closing(ProjectStore(self.path)) as other:
            for table in ("tasks", "steps", "events", "project_tasks", "project_events"):
                self.assertEqual(other._db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0)

    def test_legacy_rows_stay_out_of_the_worker_queue_and_snapshots(self):
        plan = parse_plan({"goal": "legacy", "steps": [{"id": "test", "tool": "legacy"}]})
        with closing(TaskStore(self.path)) as plain:
            old = plain.create_task("s", plan, idempotency_key="same")
        new = self.store.submit(self.alice, "A", "same", REF)
        self.assertNotEqual(new, old)
        self.assertEqual(self.store.ready(), [new])
        with self.assertRaises(AccessDenied):
            self.store.task(self.alice, old)
        self.assertEqual(len(self.store.snapshot(self.alice, "A")["tasks"]), 1)

    def test_revoke_and_regrant_invalidates_open_stream(self):
        grant, _ = self.store.open_stream(self.alice, "A", "0")
        self.store.submit(self.bob, "B", "other", REF)
        cursor = self.store.snapshot(self.bob, "B")["last_event_id"]
        self.assertIsNone(self.store.next_event(self.alice, "A", grant, 0))
        with self.assertRaises(CursorExpired):
            self.store.open_stream(self.alice, "A", cursor)
        with closing(ProjectStore(self.path)) as admin:
            admin.set_role("A", "alice", None)
            admin.set_role("A", "alice", "member")
        task_id = self.store.submit(self.alice, "A", "one", REF)
        with self.assertRaises(AccessDenied):
            self.store.next_event(self.alice, "A", grant, 0)
        fresh, _ = self.store.open_stream(self.alice, "A", "0")
        self.assertEqual(self.store.next_event(self.alice, "A", fresh, 0)["task_id"], task_id)

    def test_same_named_inputs_are_resolved_in_their_own_projects(self):
        for token, project in ((self.alice, "A"), (self.bob, "B")):
            task_id = self.store.submit(token, project, "same", REF)
            TaskRunner(self.store, self.store.checksum).run_task(task_id)
            task = self.store.task(token, task_id)
            content, lineage = self.store.artifact(token, task["artifact_id"])
            self.assertEqual(hashlib.sha256(content).hexdigest(), task["digest"])
            expected = hashlib.sha256(f"synthetic {project} {REF}\n".encode()).hexdigest()
            self.assertEqual(json.loads(content)["sha256"], expected)
            self.assertEqual(lineage["input_sha256"], expected)
            self.assertEqual(lineage["task_id"], task_id)

    def test_failed_publication_recovers_original_executor_without_rerunning(self):
        task_id = self.store.submit(self.alice, "A", "one", REF)
        self.store._db.execute("""
            CREATE TEMP TRIGGER reject_completion BEFORE INSERT ON events
            WHEN NEW.event_type='task.completed'
            BEGIN SELECT RAISE(ABORT, 'publication fault'); END
        """)
        with patch("time.time", return_value=1000) as clock, closing(ProjectStore(self.path)) as other:
            with self.assertRaisesRegex(sqlite3.IntegrityError, "publication fault"):
                TaskRunner(self.store, self.store.checksum).run_task(task_id, "executor", lease_seconds=1)
            self.assertIsNone(other.task(self.alice, task_id)["artifact_id"])
            self.assertEqual(other._db.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0], 0)
            self.assertEqual(other.get_task(task_id)["steps"][0]["state"], "done")
            clock.return_value += 2
            self.assertEqual(other.ready(), [task_id])
            TaskRunner(other, other.checksum).run_task(task_id, "publisher")
            task = other.task(self.alice, task_id)
            self.assertEqual(task["attempt"], 1)
            self.assertEqual(task["state"], "done")
            _, lineage = other.artifact(self.alice, task["artifact_id"])
            self.assertEqual(lineage["worker_id"], "executor")
            self.assertEqual(lineage["epoch"], 1)
            self.assertEqual(lineage["published_by"], "publisher")
            self.assertEqual(lineage["publication_epoch"], 2)

    def test_tokens_and_client_keys_are_not_in_ledger_or_event_payloads(self):
        key = "distinct-client-request-key"
        self.store.submit(self.alice, "A", key, REF)
        with self.assertRaises(ValueError):
            self.store.bootstrap()
        dump = "\n".join(self.store._db.iterdump())
        for private in [key, *self.tokens.values()]:
            self.assertNotIn(private, dump)

    def test_invalid_receipt_is_terminal_and_never_published(self):
        task_id = self.store.submit(self.alice, "A", "invalid", REF)
        result = {"ok": True, "tool_version": "1", "data": {"input_ref": REF, "sha256": "mismatch"}}
        task = TaskRunner(self.store, lambda *_: result).run_task(task_id)
        self.assertEqual(task["state"], "failed")
        self.assertIsNone(self.store.task(self.alice, task_id)["artifact_id"])
        self.assertEqual(self.store.list_events(task_id)[0]["event_type"], "task.failed")
        self.assertEqual(self.store.ready(), [])

    def test_bad_archive_digest_is_hidden_from_other_projects(self):
        task_id = self.store.submit(self.alice, "A", "damaged", REF)
        TaskRunner(self.store, self.store.checksum).run_task(task_id)
        artifact = self.store.task(self.alice, task_id)["artifact_id"]
        with self.store._db:
            self.store._db.execute("UPDATE artifacts SET content=?", (b"bad receipt",))
        with self.assertRaises(AccessDenied):
            self.store.artifact(self.bob, artifact)
        with self.assertRaises(CorruptArtifact):
            self.store.artifact(self.alice, artifact)
