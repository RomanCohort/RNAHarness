"""Lease fencing and commit boundaries for the local task ledger."""
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import patch

from rnaharness.orchestration import LeaseLost, TaskRunner, TaskStore, parse_plan


def success(value):
    return {"ok": True, "data": value}


class LedgerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "tasks.db"
        safe = {"stub", "first", "second"}
        self.store = TaskStore(self.path, replay_safe_tools=safe)
        self.addCleanup(self.store.close)
        self.other = TaskStore(self.path, replay_safe_tools=safe)
        self.addCleanup(self.other.close)
        self.plan = parse_plan({"goal": "demo", "steps": [{"id": "a", "tool": "stub"}]})
        clock = patch("time.time", return_value=1000)
        self.clock = clock.start()
        self.addCleanup(clock.stop)

    def events(self, task_id):
        return [e["event_type"] for e in reversed(self.other.list_events(task_id))]

    def test_late_success_or_failure_cannot_change_new_result(self):
        for late in (success("old"), {"ok": False, "error": {"code": "FAILED"}}):
            with self.subTest(late=late):
                task_id = self.store.create_task("s", self.plan)
                winner = TaskRunner(self.other, lambda *_: success("new"))

                def slow(*_, winner=winner, task_id=task_id, late=late):
                    self.clock.return_value += 2
                    winner.run_task(task_id, "B")
                    return late

                result = TaskRunner(self.store, slow).run_task(task_id, "A", lease_seconds=1)
                self.assertEqual(result["state"], "done")
                self.assertEqual(result["steps"][0]["result"], success("new"))
                self.assertEqual(self.events(task_id), [
                    "task.created", "tool.started", "tool.started", "tool.completed", "task.completed",
                ])
                history = reversed(self.other.list_events(task_id))
                grants = [(e["payload"]["worker_id"], e["payload"]["epoch"])
                          for e in history if e["event_type"] != "task.created"]
                self.assertEqual(grants, [("A", 1), ("B", 2), ("B", 2), ("B", 2)])

    def test_same_worker_id_reclaims_while_old_execution_is_in_flight(self):
        plan = parse_plan({"goal": "demo", "steps": [
            {"id": "a", "tool": "first"}, {"id": "b", "tool": "second"},
        ]})
        task_id = self.store.create_task("s", plan)
        calls = []

        def slow(tool, params):
            calls.append(tool)
            self.clock.return_value += 2
            self.other.claim_task(task_id, "local")
            return success("old")

        task = TaskRunner(self.store, slow).run_task(task_id, "local", lease_seconds=1)
        self.assertEqual(calls, ["first"])
        self.assertEqual(task["state"], "running")
        self.assertIsNone(task["steps"][0]["result"])
        self.assertEqual(self.events(task_id), ["task.created", "tool.started"])

    def test_expiry_alone_blocks_publication(self):
        task_id = self.store.create_task("s", self.plan)

        def slow(*_):
            self.clock.return_value += 1
            return success("late")

        task = TaskRunner(self.store, slow).run_task(task_id, lease_seconds=1)
        self.assertIsNone(task["steps"][0]["result"])
        self.assertEqual(self.events(task_id), ["task.created", "tool.started"])

    def test_same_worker_reclaim_invalidates_every_old_write(self):
        task_id = self.store.create_task("s", self.plan)
        step = self.plan.steps[0]
        old = self.store.claim_task(task_id, "local", lease_seconds=2)
        self.store.start_step(old, step, lease_seconds=2)
        self.clock.return_value += 1
        self.store.heartbeat(old, lease_seconds=2)
        self.clock.return_value += 1
        self.assertIsNone(self.other.claim_task(task_id, "local"))
        self.clock.return_value += 1
        with self.assertRaises(LeaseLost):
            self.store.heartbeat(old)
        current = self.other.claim_task(task_id, "local")
        self.assertGreater(current.epoch, old.epoch)
        before = self.other.get_task(task_id)
        for method, args in (
            (self.store.heartbeat, ()),
            (self.store.start_step, (step,)),
            (self.store.complete_step, (step, success("old"))),
            (self.store.reject_step, (step, "FAIL", "late")),
            (self.store.finish_task, (success("old"),)),
            (self.store.fail_task, ("late",)),
            (self.store.release_task, ()),
        ):
            with self.subTest(method=method.__name__), self.assertRaises(LeaseLost):
                method(old, *args)
        self.assertEqual(self.other.get_task(task_id), before)
        self.assertEqual(self.events(task_id), ["task.created", "tool.started"])

    def test_expiry_while_waiting_for_database_write_lock(self):
        task_id = self.store.create_task("s", self.plan)
        lease = self.store.claim_task(task_id, "A", lease_seconds=1)
        waiting = Event()

        def trace(sql):
            if sql == "BEGIN IMMEDIATE":
                waiting.set()

        self.store._db.set_trace_callback(trace)
        with ThreadPoolExecutor(max_workers=1) as pool:
            with self.other._db:
                self.other._db.execute("BEGIN IMMEDIATE")
                future = pool.submit(self.store.heartbeat, lease)
                self.assertTrue(waiting.wait(timeout=3))
                self.clock.return_value += 1
            with self.assertRaises(LeaseLost):
                future.result(timeout=5)
        self.assertIsNotNone(self.other.claim_task(task_id, "B"))

    def test_wrong_worker_and_repeated_terminal_writes_are_rejected(self):
        task_id = self.store.create_task("s", self.plan)
        lease = self.store.claim_task(task_id, "A")
        with self.assertRaises(LeaseLost):
            self.other.fail_task(replace(lease, worker_id="B"), "wrong owner")
        with self.assertRaises(ValueError):
            self.store.finish_task(lease, success("incomplete"))
        step = self.plan.steps[0]
        self.store.start_step(lease, step)
        self.store.reject_step(lease, step, "ERROR", "failed")
        with self.assertRaises(LeaseLost):
            self.store.fail_task(lease, "duplicate")
        with self.assertRaises(LeaseLost):
            self.store.finish_task(lease, success("late"))
        self.assertEqual(self.other.get_task(task_id)["state"], "failed")
        self.assertEqual(self.events(task_id), ["task.created", "tool.started", "tool.failed", "task.failed"])

    def test_concurrent_claim_and_duplicate_publication(self):
        task_id = self.store.create_task("s", self.plan)
        stores = [self.store, self.other] * 2
        ready = Barrier(len(stores), timeout=5)

        def claim(store):
            ready.wait()
            return store.claim_task(task_id, "local")

        def publish(store):
            ready.wait()
            try:
                store.finish_task(lease, {"value": "winner"})
            except LeaseLost:
                return False
            return True

        with ThreadPoolExecutor(max_workers=len(stores)) as pool:
            grants = [grant for grant in pool.map(claim, stores) if grant is not None]
            self.assertEqual(len(grants), 1)
            lease = grants[0]
            step = self.plan.steps[0]
            self.store.start_step(lease, step)
            self.store.complete_step(lease, step, success("ok"))
            self.assertEqual(sum(pool.map(publish, stores)), 1)
        with self.assertRaises(LeaseLost):
            self.store.fail_task(lease, "too late")
        self.assertEqual(self.other.get_task(task_id)["result"], {"value": "winner"})
        self.assertEqual(self.events(task_id), [
            "task.created", "tool.started", "tool.completed", "task.completed",
        ])

    def test_retry_counts_steps_independently_and_preserves_prior_checkpoint(self):
        plan = parse_plan({"goal": "demo", "steps": [
            {"id": "a", "tool": "first"}, {"id": "b", "tool": "second", "max_attempts": 2},
        ]})
        task_id = self.store.create_task("s", plan)

        def execute(tool, params):
            if tool == "first":
                return success(1)
            return {"ok": False, "error": {"code": "BUSY", "retryable": True}}

        task = TaskRunner(self.store, execute).run_task(task_id)
        self.assertEqual(task["state"], "retry_wait")
        self.assertEqual(task["attempt"], 2)
        self.assertEqual([step["attempt"] for step in task["steps"]], [1, 1])
        self.assertEqual(task["steps"][0]["result"], success(1))
        self.assertIsNone(task["worker_id"])
        self.assertEqual(self.events(task_id)[-1], "tool.retry")

    @unittest.skipIf(sqlite3.sqlite_version_info < (3, 35), "fixture requires DROP COLUMN")
    def test_upgrade_legacy_database_preserves_rows_and_persists_epoch(self):
        task_id = self.store.create_task("s", self.plan)
        events = self.events(task_id)
        self.store._db.execute("ALTER TABLE tasks DROP COLUMN lease_epoch")
        with closing(TaskStore(self.path)) as upgraded:
            self.assertEqual(upgraded.get_task(task_id)["lease_epoch"], 0)
            grant = upgraded.claim_task(task_id, "local")
            self.assertEqual(grant.epoch, 1)
            upgraded.release_task(grant)
        with closing(TaskStore(self.path)) as reopened:
            self.assertEqual(reopened.claim_task(task_id, "local").epoch, 2)
            self.assertEqual(reopened.get_task(task_id)["plan"], self.plan.to_dict())
        self.assertEqual(self.events(task_id), events)

    def block_event(self, event_type):
        self.store._db.execute(f"""
            CREATE TEMP TRIGGER reject_event BEFORE INSERT ON events
            WHEN NEW.event_type = '{event_type}'
            BEGIN SELECT RAISE(ABORT, 'event rejected'); END
        """)

    def test_created_event_failure_rolls_back_task_and_steps(self):
        self.block_event("task.created")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "event rejected"):
            self.store.create_task("s", self.plan)
        self.assertEqual(self.other.list_tasks(), [])
        self.assertEqual(self.other._db.execute("SELECT COUNT(*) FROM steps").fetchone()[0], 0)

    def test_step_event_failure_rolls_back_all_related_changes(self):
        for event in ("tool.started", "tool.completed", "tool.retry", "tool.failed", "task.failed"):
            with self.subTest(event=event):
                task_id = self.store.create_task("s", self.plan)
                lease = self.store.claim_task(task_id, "A")
                step = self.plan.steps[0]
                if event != "tool.started":
                    self.store.start_step(lease, step)
                before = self.other.get_task(task_id)
                events = self.events(task_id)
                self.block_event(event)
                with self.assertRaisesRegex(sqlite3.IntegrityError, "event rejected"):
                    if event == "tool.started":
                        self.store.start_step(lease, step)
                    elif event == "tool.completed":
                        self.store.complete_step(lease, step, success("ok"))
                    else:
                        due = self.clock.return_value + 1 if event == "tool.retry" else None
                        self.store.reject_step(lease, step, "FAIL", "error", retry_at=due)
                self.store._db.execute("DROP TRIGGER reject_event")
                self.assertEqual(self.other.get_task(task_id), before)
                self.assertEqual(self.events(task_id), events)

    def test_completion_event_failure_preserves_checkpoint_for_recovery(self):
        task_id = self.store.create_task("s", self.plan)
        self.block_event("task.completed")
        calls = []

        def execute(tool, params):
            calls.append(tool)
            return success("persisted")

        with self.assertRaisesRegex(sqlite3.IntegrityError, "event rejected"):
            TaskRunner(self.store, execute).run_task(task_id, "A", lease_seconds=1)
        before = self.other.get_task(task_id)
        self.assertEqual(before["state"], "running")
        self.assertIsNone(before["result"])
        self.assertEqual(before["steps"][0]["result"], success("persisted"))
        self.assertEqual(self.events(task_id), ["task.created", "tool.started", "tool.completed"])
        self.clock.return_value += 2
        after = TaskRunner(self.other, execute).run_task(task_id, "B")
        self.assertEqual(after["state"], "done")
        self.assertEqual(calls, ["stub"])
        self.assertEqual(self.events(task_id).count("task.completed"), 1)
