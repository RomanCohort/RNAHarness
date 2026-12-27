"""Recovery contracts for synthetic, local tasks. No external workers required."""

import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import patch

from rnaharness.orchestration import (
    CancelRequested,
    IdempotencyConflict,
    LeaseLost,
    TaskRunner,
    TaskStore,
    check_cancelled,
    parse_plan,
)

OK = {"ok": True, "data": "receipt"}
BUSY = {"ok": False, "error": {"code": "BUSY", "retryable": True}}


def plan(*tools, params=None, attempts=2):
    return parse_plan({
        "goal": "demo",
        "steps": [
            {"id": str(i), "tool": tool, "params": params or {}, "max_attempts": attempts}
            for i, tool in enumerate(tools or ("demo",))
        ],
    })


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "tasks.db"
        self.store = TaskStore(self.path)
        self.addCleanup(self.store.close)

    def events(self, task_id):
        return [e["event_type"] for e in reversed(self.store.list_events(task_id))]

    def test_idempotency_compares_normalized_request(self):
        create = self.store.create_task
        task_id = create("s", plan(params={"b": 2, "a": [1, 2]}), idempotency_key="key")
        reordered = plan(params={"a": [1, 2], "b": 2})
        self.assertEqual(create("s", reordered, idempotency_key="key"), task_id)
        for session, request, limit in [
            ("s", plan(params={"a": [2, 1], "b": 2}), 3),
            ("s", reordered, 4),
            ("other", reordered, 3),
        ]:
            with self.subTest(session=session, limit=limit), self.assertRaises(IdempotencyConflict):
                create(session, request, idempotency_key="key", max_attempts=limit)
        self.assertEqual(len(self.store.list_tasks()), 1)
        self.assertEqual(self.events(task_id), ["task.created"])

    def test_due_retry_resumes_after_restart_and_skips_completed_steps(self):
        calls = []

        def execute(tool, params):
            calls.append(tool)
            return BUSY if tool == "demo" and calls.count(tool) == 1 else OK

        task_id = self.store.create_task("s", plan("prep", "demo"))
        with patch("time.time", return_value=1000) as clock:
            with closing(TaskStore(self.path, replay_safe_tools={"demo"})) as first:
                before = TaskRunner(first, execute, backoff_seconds=10).run_task(task_id)
                self.assertEqual(before["state"], "retry_wait")
            with closing(TaskStore(self.path, replay_safe_tools={"demo"})) as second:
                runner = TaskRunner(second, execute)
                clock.return_value = 1009
                self.assertEqual(runner.run_due(), [])
                self.assertEqual(runner.run_task(task_id)["state"], "retry_wait")
                clock.return_value = 1010
                result, = runner.run_due()
                self.assertEqual(result["state"], "done")
                self.assertEqual([s["attempt"] for s in result["steps"]], [1, 2])
                self.assertEqual(runner.run_due(), [])
        self.assertEqual(calls, ["prep", "demo", "demo"])

    def test_queued_cancel_is_idempotent_and_terminal(self):
        task_id = self.store.create_task("s", plan())
        self.assertEqual(self.store.request_cancel(task_id, reason="first"), "cancelled")
        self.assertEqual(self.store.request_cancel(task_id, reason="again"), "cancelled")
        self.assertIsNone(self.store.claim_task(task_id, "late"))
        self.assertEqual(self.store.get_task(task_id)["cancel_reason"], "first")
        self.assertEqual(self.events(task_id), ["task.created", "task.cancelled"])

    def test_running_cancel_waits_for_executor_then_discards_late_result(self):
        started, resume = Event(), Event()
        calls = []

        def execute(tool, params):
            calls.append(tool)
            started.set()
            resume.wait(timeout=5)
            return OK

        task_id = self.store.create_task("s", plan("first", "second"))
        with closing(TaskStore(self.path)) as owner, ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(TaskRunner(owner, execute).run_task, task_id)
            try:
                self.assertTrue(started.wait(timeout=3))
                for _ in range(2):
                    self.assertEqual(self.store.request_cancel(task_id), "cancel_requested")
                self.assertNotIn("task.cancelled", self.events(task_id))
            finally:
                resume.set()
            result = future.result(timeout=5)
        self.assertEqual(calls, ["first"])
        self.assertEqual(result["state"], "cancelled")
        self.assertIsNone(result["steps"][0]["result"])
        self.assertEqual(self.events(task_id), [
            "task.created", "tool.started", "task.cancel_requested", "task.cancelled",
        ])

    def test_long_step_renews_before_another_worker_can_take_over(self):
        task_id = self.store.create_task("s", plan())
        renewed = Event()
        original = self.store.heartbeat
        heartbeats = []

        def heartbeat(*args, **kwargs):
            original(*args, **kwargs)
            heartbeats.append(True)
            if len(heartbeats) >= 4:
                renewed.set()

        with patch.object(self.store, "heartbeat", heartbeat), ThreadPoolExecutor(max_workers=1) as pool:
            resume = Event()
            runner = TaskRunner(self.store, lambda *_: resume.wait(timeout=5) and OK)
            future = pool.submit(runner.run_task, task_id, "A", lease_seconds=0.6)
            try:
                self.assertTrue(renewed.wait(timeout=3))
                with closing(TaskStore(self.path)) as other:
                    self.assertIsNone(other.claim_task(task_id, "B"))
                    self.assertEqual(other.get_task(task_id)["state"], "running")
            finally:
                resume.set()
            self.assertEqual(future.result(timeout=5)["state"], "done")
        self.assertEqual(self.events(task_id).count("task.completed"), 1)

    def test_concurrent_idempotency_conflict_returns_only_the_matching_id(self):
        ready = Barrier(4, timeout=5)

        def submit(value):
            with closing(TaskStore(self.path)) as store:
                ready.wait()
                try:
                    return store.create_task("s", plan(params={"n": value}), idempotency_key="same")
                except IdempotencyConflict:
                    return None

        with ThreadPoolExecutor(max_workers=4) as pool:
            ids = list(pool.map(submit, (1, 2, 1, 2)))
        task, = self.store.list_tasks()
        task_id = task["task_id"]
        self.assertIn(ids, ([task_id, None] * 2, [None, task_id] * 2))
        self.assertEqual(self.events(task_id), ["task.created"])

    def test_retry_limit_and_external_wait_never_busy_loop(self):
        with closing(TaskStore(self.path, replay_safe_tools={"demo"})) as store:
            external = store.create_task("s", plan())
            store.release_task(store.claim_task(external, "A"), waiting_external=True)
            retry = store.create_task("s", plan())
            runner = TaskRunner(store, lambda *_: BUSY, backoff_seconds=0)
            self.assertEqual(runner.run_task(retry)["state"], "retry_wait")
            result, = runner.run_due()
            self.assertEqual(result["state"], "failed")
            self.assertEqual(result["attempt"], 2)
            self.assertEqual(runner.run_due(), [])
            self.assertEqual(self.events(retry).count("task.failed"), 1)
            self.assertEqual(runner.run_task(external)["state"], "waiting_external")
            self.assertEqual(store.request_cancel(external), "unknown")

    def test_recovery_loop_wakes_and_stops_without_resubmission(self):
        task_id = self.store.create_task("s", plan())
        stop = Event()
        calls = []

        def execute(tool, params):
            calls.append(tool)
            if len(calls) == 1:
                return BUSY
            stop.set()
            return OK

        with closing(TaskStore(self.path, replay_safe_tools={"demo"})) as store:
            runner = TaskRunner(store, execute, backoff_seconds=0.05)
            runner.run_task(task_id)
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(runner.serve_recovery, stop, poll_seconds=0.01)
                try:
                    future.result(timeout=3)
                finally:
                    stop.set()
        self.assertEqual(calls, ["demo", "demo"])
        self.assertEqual(self.store.get_task(task_id)["state"], "done")

    def test_no_replay_without_host_permission_even_if_plan_requests_it(self):
        proposed = parse_plan({"goal": "demo", "steps": [
            {"id": "x", "tool": "demo", "replay_safe": True},
        ]})
        task_id = self.store.create_task("s", proposed)
        runner = TaskRunner(self.store, lambda *_: BUSY, backoff_seconds=0)
        self.assertEqual(runner.run_task(task_id)["state"], "unknown")
        self.assertEqual(runner.run_due(), [])
        self.assertEqual(runner.run_task(task_id)["state"], "unknown")
        self.assertEqual(self.events(task_id), ["task.created", "tool.started", "task.unknown"])

    def test_expired_attempt_requires_permission_and_remaining_budget(self):
        with patch("time.time", return_value=1000) as clock:
            for allowed, attempts in (((), 2), ({"demo"}, 1)):
                with self.subTest(allowed=allowed), closing(TaskStore(self.path, replay_safe_tools=allowed)) as store:
                    request = plan(attempts=attempts)
                    task_id = store.create_task("s", request)
                    lease = store.claim_task(task_id, "A")
                    store.start_step(lease, request.steps[0], lease_seconds=1)
                    clock.return_value += 1
                    task, = TaskRunner(store, lambda *_: OK).run_due("B")
                    self.assertEqual(task["state"], "unknown")
                    self.assertEqual(task["steps"][0]["state"], "unknown")
                    self.assertEqual(store.due_task_ids(), [])
                    with self.assertRaises(LeaseLost):
                        store.complete_step(lease, request.steps[0], OK)

    def test_expired_cancellation_cannot_be_acked_or_replayed(self):
        with patch("time.time", return_value=1000) as clock:
            task_id = self.store.create_task("s", plan())
            lease = self.store.claim_task(task_id, "A")
            self.store.start_step(lease, plan().steps[0])
            self.store.request_cancel(task_id, reason="stop")
            self.store.heartbeat(lease, lease_seconds=1)
            with self.assertRaises(CancelRequested):
                self.store.complete_step(lease, plan().steps[0], OK)
            clock.return_value += 1
            with self.assertRaises(LeaseLost):
                self.store.acknowledge_cancel(lease)
            task, = TaskRunner(self.store, lambda *_: OK).run_due()
            self.assertEqual(task["state"], "unknown")
            self.assertEqual(task["cancel_reason"], "stop")
            self.assertEqual(self.events(task_id)[-2:], ["task.cancel_requested", "task.unknown"])

    def test_cancel_in_backoff_prevents_discovered_work_from_running(self):
        with closing(TaskStore(self.path, replay_safe_tools={"demo"})) as store:
            task_id = store.create_task("s", plan())
            runner = TaskRunner(store, lambda *_: BUSY, backoff_seconds=0)
            runner.run_task(task_id)
            self.assertEqual(store.due_task_ids(), [task_id])
            self.assertEqual(self.store.request_cancel(task_id), "cancelled")
            self.assertEqual(runner.run_due(), [])
            self.assertEqual(runner.run_task(task_id)["state"], "cancelled")
            self.assertEqual(self.events(task_id).count("tool.started"), 1)

    def test_cancel_races_retry_and_uncertain_external_error(self):
        for safe, expected in (({"demo"}, "cancelled"), ((), "unknown")):
            with self.subTest(safe=safe), closing(TaskStore(self.path, replay_safe_tools=safe)) as store:
                task_id = store.create_task("s", plan())

                def execute(*_, task_id=task_id):
                    self.store.request_cancel(task_id)
                    raise TimeoutError("lost response")

                result = TaskRunner(store, execute).run_task(task_id)
                self.assertEqual(result["state"], expected)
                self.assertNotIn("tool.retry", self.events(task_id))
                self.assertEqual(self.events(task_id)[-1], f"task.{expected}")

    def test_cancelled_event_insert_failure_rolls_back_ack(self):
        task_id = self.store.create_task("s", plan())
        lease = self.store.claim_task(task_id, "A")
        self.store.request_cancel(task_id)
        self.store._db.execute("""
            CREATE TEMP TRIGGER block_cancel BEFORE INSERT ON events
            WHEN NEW.event_type='task.cancelled'
            BEGIN SELECT RAISE(ABORT, 'reject'); END
        """)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.acknowledge_cancel(lease)
        with closing(TaskStore(self.path)) as other:
            self.assertEqual(other.get_task(task_id)["state"], "cancel_requested")
            other.acknowledge_cancel(lease)
        self.assertEqual(self.events(task_id).count("task.cancelled"), 1)

    def test_failed_renewal_suppresses_result_and_stops_heartbeat(self):
        task_id = self.store.create_task("s", plan())
        failed = Event()

        def fail(*args, **kwargs):
            failed.set()
            raise LeaseLost(task_id)

        with patch.object(self.store, "heartbeat", side_effect=fail) as renew:
            runner = TaskRunner(self.store, lambda *_: failed.wait(timeout=2) and OK)
            result = runner.run_task(task_id, lease_seconds=0.3)
            self.assertEqual(renew.call_count, 1)
        self.assertIsNone(result["steps"][0]["result"])
        self.assertEqual(self.events(task_id), ["task.created", "tool.started"])

    @unittest.skipIf(sqlite3.sqlite_version_info < (3, 35), "fixture requires DROP COLUMN")
    def test_existing_ledger_migration_distinguishes_waits_and_checks_original_content(self):
        with closing(TaskStore(self.path, replay_safe_tools={"demo"})) as store:
            retry = store.create_task("s", plan(), idempotency_key="old")
            TaskRunner(store, lambda *_: BUSY, backoff_seconds=0).run_task(retry)
            external = store.create_task("s", plan())
            store.release_task(store.claim_task(external, "E"), waiting_external=True)
            with store._db:
                store._db.execute("UPDATE tasks SET state='waiting_external'")
                store._db.execute("ALTER TABLE tasks DROP COLUMN request_hash")
                store._db.execute("ALTER TABLE tasks DROP COLUMN cancel_reason")
        with closing(TaskStore(self.path, replay_safe_tools={"demo"})) as upgraded:
            with self.assertRaises(IdempotencyConflict):
                upgraded.create_task("s", plan("changed"), idempotency_key="old")
            self.assertEqual(upgraded.create_task("s", plan(), idempotency_key="old"), retry)
            self.assertTrue(upgraded.get_task(retry)["request_hash"])
            self.assertEqual(upgraded.due_task_ids(), [retry])
            self.assertEqual(upgraded.get_task(external)["state"], "waiting_external")
            result, = TaskRunner(upgraded, lambda *_: OK).run_due()
            self.assertEqual(result["state"], "done")

    def test_cooperative_executor_observes_cancel_and_cleans_up_before_ack(self):
        task_id = self.store.create_task("s", plan())
        seen = []

        def execute(tool, params):
            check_cancelled()
            self.store.request_cancel(task_id)
            try:
                check_cancelled()
                seen.append("continued")
            finally:
                seen.append(self.store.get_task(task_id)["state"])
            return OK

        result = TaskRunner(self.store, execute).run_task(task_id)
        self.assertEqual(seen, ["cancel_requested"])
        self.assertEqual(result["state"], "cancelled")
        self.assertEqual(self.events(task_id)[-1], "task.cancelled")
        with self.assertRaises(LookupError):
            check_cancelled()

    def test_completion_wins_against_late_cancel(self):
        task_id = self.store.create_task("s", plan())
        before = TaskRunner(self.store, lambda *_: OK).run_task(task_id)
        self.assertEqual(self.store.request_cancel(task_id), "done")
        self.assertEqual(self.store.get_task(task_id), before)
        self.assertEqual(self.events(task_id)[-1], "task.completed")

    def test_invalid_retry_flag_does_not_trigger_replay(self):
        with closing(TaskStore(self.path, replay_safe_tools={"demo"})) as store:
            task_id = store.create_task("s", plan())
            result = TaskRunner(store, lambda *_: {"ok": False, "error": {"retryable": "false"}}).run_task(task_id)
            self.assertEqual(result["state"], "failed")
            self.assertEqual(store.due_task_ids(), [])

    def test_invalid_timing_parameters_do_not_claim_a_task(self):
        task_id = self.store.create_task("s", plan())
        for value in (0, -1, float("inf"), float("nan")):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.store.claim_task(task_id, "A", lease_seconds=value)
        self.assertEqual(self.store.get_task(task_id)["lease_epoch"], 0)
