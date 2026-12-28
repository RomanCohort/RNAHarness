"""Synthetic node admission and fencing. No hardware or external services."""

import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

from rnaharness.compute.scheduler import Node, Resources, choose
from rnaharness.core.store import ProjectStore
from rnaharness.orchestration import (
    IdempotencyConflict,
    LeaseLost,
    TaskPlan,
    TaskRunner,
    TaskStore,
)

GPU = Resources(2, 1)
REF = "art_demo_001@1"


class SchedulerTests(unittest.TestCase):
    def test_filter_all_hard_constraints_before_ranking(self):
        slow = Node("slow", frozenset({"A"}), GPU, 500, True, False, False, False, False)
        fast = replace(slow, node_id="fast", cost_ms=1)
        for reason, changes in (
            ("no_authorized_node", {"projects": frozenset({"B"})}),
            ("insufficient_capacity", {"capacity": Resources(1, 1)}),
            ("insufficient_capacity", {"capacity": Resources(8, 0)}),
            ("node_draining", {"draining": True}),
            ("node_offline", {"online": False}),
            ("node_quarantined", {"quarantined": True}),
            ("node_busy", {"occupied": True}),
            ("gpu_busy", {"gpu_busy": True}),
        ):
            with self.subTest(reason=reason):
                rejected = replace(fast, **changes)
                decision = choose([rejected], "A", GPU)
                self.assertIsNone(decision.node_id)
                self.assertEqual(decision.wait_reason, reason)
                self.assertEqual(choose([rejected, slow], "A", GPU).node_id, "slow")
        self.assertEqual(choose([slow, fast], "A", GPU).node_id, "fast")
        self.assertEqual(choose([slow, replace(fast, cost_ms=500)], "A", GPU).node_id, "fast")
        self.assertEqual(choose([replace(fast, gpu_busy=True)], "A", Resources()).node_id, "fast")


class NodeAdmissionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "tasks.sqlite3"
        self.store = self.open_store()
        self.alice = self.store.bootstrap()["alice"]
        timer = patch("time.time", return_value=1000)
        self.clock = timer.start()
        self.addCleanup(timer.stop)

    def open_store(self):
        store = ProjectStore(self.path)
        self.addCleanup(store.close)
        return store

    def register(self, name="one", project="A", cost=100, resources=GPU):
        self.store.nodes.register(name, [project], capacity=resources, cost_ms=cost, ttl_seconds=3)

    def connect(self, name):
        worker = self.open_store()
        worker.nodes.connect(name)
        return worker

    def submit(self, key="job"):
        return self.store.submit(self.alice, "A", key, REF, resources=GPU)

    def test_no_legacy_bypass_and_no_widening_when_authorized_node_goes_offline(self):
        self.register("fast", "B", 1)
        fast = self.connect("fast")
        task = self.submit()
        self.assertEqual(self.store.task(self.alice, task)["wait_reason"], "no_authorized_node")
        self.assertIsNone(fast.claim_task(task, "fast"))
        self.assertIsNone(self.store.claim_task(task, "unbound"))
        self.register("slow")
        slow = self.connect("slow")
        self.assertEqual(slow.ready(), [task])
        self.assertEqual(fast.ready(), [])
        self.clock.return_value += 2
        fast.nodes.pulse()
        self.clock.return_value += 1
        self.assertEqual(self.store.task(self.alice, task)["wait_reason"], "node_offline")
        self.assertIsNone(fast.claim_task(task, "fast"))
        self.assertEqual(self.store.task(self.alice, task)["attempt"], 0)

    def test_capacity_changes_are_part_of_idempotency(self):
        self.register()
        task = self.submit()
        self.assertEqual(self.submit(), task)
        with self.assertRaises(IdempotencyConflict):
            self.store.submit(self.alice, "A", "job", REF)
        self.assertEqual(self.store.task(self.alice, task)["resources"], {"cpu_cores": 2, "gpu_count": 1})

    def test_recheck_drain_and_occupancy_inside_claim(self):
        self.register()
        worker = self.connect("one")
        first = self.submit()
        second = self.submit("other")
        self.assertIn(first, worker.ready())
        self.store.nodes.control("one", "drain")
        self.assertIsNone(worker.claim_task(first, "worker"))
        self.store.nodes.control("one", "resume")
        lease = worker.claim_task(first, "worker")
        self.assertIsNotNone(lease)
        self.assertIsNone(worker.claim_task(second, "worker"))
        self.assertEqual(self.store.task(self.alice, second)["wait_reason"], "node_busy")
        worker.fail_task(lease, "synthetic test")
        self.assertIsNotNone(worker.claim_task(second, "worker"))

    def test_session_expiry_fences_publication_and_requires_idle_confirmation(self):
        self.register("old", cost=1)
        self.register("new")
        old = self.connect("old")
        task = self.submit()
        lease = old.claim_task(task, "same", lease_seconds=5)
        self.clock.return_value += 3
        with self.assertRaises(LeaseLost):
            old.heartbeat(lease)
        with self.assertRaises(LeaseLost):
            old.fail_task(lease, "late")
        with self.assertRaises(ValueError):
            self.store.nodes.control("old", "confirm-idle")
        self.assertEqual(self.store.nodes.status()[1]["state"], "quarantined")
        self.clock.return_value += 3
        new = self.connect("new")
        TaskRunner(new, new.checksum).run_task(task, "same")
        row = self.store.task(self.alice, task)
        self.assertEqual(row["state"], "done")
        self.assertEqual(row["node_id"], "new")
        self.assertEqual(self.store.artifact(self.alice, row["artifact_id"])[1]["node_id"], "new")
        with closing(ProjectStore(self.path)) as replacement:
            with self.assertRaises(ValueError):
                replacement.nodes.connect("old")
            self.store.nodes.control("old", "confirm-idle")
            replacement.nodes.connect("old")
            with self.assertRaises(LeaseLost):
                old.nodes.pulse()
            self.assertEqual(replacement.nodes.status()[1]["state"], "available")

    def test_unconfirmed_cancellation_is_not_dispatched_to_another_project(self):
        self.register()
        self.register("other", project="B")
        owner = self.connect("one")
        task = self.submit()
        lease = owner.claim_task(task, "executor", lease_seconds=1)
        self.assertEqual(self.store.cancel(self.alice, task), "cancel_requested")
        self.clock.return_value += 2
        other = self.connect("other")
        self.assertEqual(other.ready(), [])
        self.assertEqual(self.store.task(self.alice, task)["state"], "unknown")
        with self.assertRaises(LeaseLost):
            owner.acknowledge_cancel(lease)
        self.assertEqual(self.store.nodes.status()[0]["state"], "quarantined")

    def test_recovery_budget_exhaustion_does_not_need_another_available_node(self):
        self.register()
        self.register("two", cost=200)
        task = self.submit()
        for name in ("one", "two"):
            worker = self.connect(name)
            lease = worker.claim_task(task, "worker", lease_seconds=1)
            spec = TaskPlan.from_dict(worker.get_task(task)["plan"]).steps[0]
            worker.start_step(lease, spec, lease_seconds=1)
            self.clock.return_value += 2
        self.assertEqual(worker.ready(), [])
        row = self.store.task(self.alice, task)
        self.assertEqual(row["state"], "unknown")
        self.assertEqual(row["attempt"], 2)
        self.assertEqual(row["wait_reason"], "manual_review_required")
        self.assertEqual([node["state"] for node in self.store.nodes.status()], ["quarantined", "quarantined"])

    def test_assignment_and_event_roll_back_if_claim_fails(self):
        self.register()
        worker = self.connect("one")
        task = self.submit()
        worker._db.execute("""
            CREATE TEMP TRIGGER reject_claim BEFORE UPDATE OF lease_epoch ON tasks
            BEGIN SELECT RAISE(ABORT, 'claim fault'); END
        """)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "claim fault"):
            worker.claim_task(task, "executor")
        self.assertEqual(self.store.nodes.status()[0]["state"], "available")
        self.assertEqual(self.store.get_task(task)["lease_epoch"], 0)
        self.assertEqual([event["event_type"] for event in self.store.list_events(task)], ["task.created"])
        self.assertEqual(self.store._db.execute("SELECT count(*) FROM node_assignments").fetchone()[0], 0)

    def test_uncertain_publication_keeps_slot_and_tracks_both_nodes(self):
        self.register("executor", cost=1)
        self.register("publisher", cost=2)
        executor = self.connect("executor")
        task = self.submit()
        executor._db.execute("""
            CREATE TEMP TRIGGER reject_publish BEFORE INSERT ON events WHEN NEW.event_type='task.completed'
            BEGIN SELECT RAISE(ABORT, 'publish fault'); END
        """)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "publish fault"):
            TaskRunner(executor, executor.checksum).run_task(task, "same", lease_seconds=1)
        self.assertEqual(self.store.nodes.status()[0]["state"], "busy")
        self.assertIsNone(self.store.task(self.alice, task)["artifact_id"])
        self.clock.return_value += 4
        self.assertEqual(self.store.task(self.alice, task)["wait_reason"], "waiting_for_recovery")
        publisher = self.connect("publisher")
        TaskRunner(publisher, publisher.checksum).run_task(task, "same")
        row = self.store.task(self.alice, task)
        self.assertEqual(row["attempt"], 1)
        _, lineage = self.store.artifact(self.alice, row["artifact_id"])
        self.assertEqual(row["node_id"], "executor")
        self.assertEqual(lineage["node_id"], "executor")
        self.assertEqual(lineage["publication_node_id"], "publisher")
        self.assertEqual(self.store.nodes.status()[0]["state"], "quarantined")
        self.assertEqual(self.store.nodes.status()[1]["state"], "available")

    def test_allowlist_and_capabilities_come_from_the_operator(self):
        for name, projects in (("bad/name", ["A"]), ("node", []), ("node", ["A", "missing"])):
            with self.assertRaises(ValueError):
                self.store.nodes.register(name, projects, capacity=GPU)
        for invalid in ({"cpu_cores": 0}, {"gpu_count": 2}, {"cpu_cores": True}):
            with self.assertRaises(ValueError):
                Resources(**invalid)
        for invalid in ({"cost_ms": 0}, {"ttl_seconds": float("inf")}, {"ttl_seconds": -1}):
            with self.assertRaises(ValueError):
                self.store.nodes.register("node", ["A"], capacity=GPU, **invalid)
        with self.assertRaises(ValueError):
            self.connect("unregistered")
        self.assertEqual(self.store.nodes.status(), [])
        self.register(project="B")
        with self.assertRaises(ValueError):
            self.register(project="A")
        self.assertEqual(self.store.nodes.status()[0]["projects"], ["B"])

    def test_only_one_session_can_bind_and_late_disconnect_is_harmless(self):
        self.register()
        contenders = [self.open_store() for _ in range(5)]
        gate = Barrier(len(contenders), timeout=5)

        def bind(store):
            gate.wait()
            try:
                store.nodes.connect("one")
            except ValueError:
                return None
            return store

        with ThreadPoolExecutor(max_workers=len(contenders)) as pool:
            live = [store for store in pool.map(bind, contenders) if store]
        self.assertEqual(len(live), 1)
        self.clock.return_value += 3
        replacement = self.connect("one")
        with self.assertRaises(LeaseLost):
            live[0].nodes.pulse()
        live[0].nodes.disconnect()
        replacement.nodes.pulse()
        self.assertEqual(self.store.nodes.status()[0]["state"], "available")
        self.assertNotIn("session_id", self.store.nodes.status()[0])

    def test_first_registration_protects_inflight_work_and_prior_defaults(self):
        previous = self.store.submit(self.alice, "A", "before", REF)
        with self.store._db:
            # The previous schema had no resource rows.
            self.store._db.execute("DELETE FROM task_resources")
        running = self.store.submit(self.alice, "A", "local", REF)
        lease = self.store.claim_task(running, "local")
        with self.assertRaisesRegex(ValueError, "active local tasks"):
            self.register()
        self.store.fail_task(lease, "test")
        self.register()
        self.assertEqual(previous, self.store.submit(self.alice, "A", "before", REF))
        with self.assertRaisesRegex(ValueError, "node-id"):
            self.store.ready()
        with (
            closing(TaskStore(self.path)) as old,
            self.assertRaisesRegex(sqlite3.IntegrityError, "requires node admission"),
        ):
            old.claim_task(previous, "unmanaged")
        worker = self.connect("one")
        self.assertEqual(worker.ready(), [previous])
        TaskRunner(worker, worker.checksum).run_task(previous)
        row = self.store.task(self.alice, previous)
        self.assertEqual(row["state"], "done")
        self.assertEqual(row["resources"], Resources().as_dict())

    def test_blocked_queue_prefix_does_not_hide_runnable_work(self):
        self.register(resources=Resources(1, 0))
        worker = self.connect("one")
        first = self.submit("blocked")
        for i in range(36):
            self.submit(f"blocked-{i}")
        self.clock.return_value += 1
        last = self.store.submit(self.alice, "A", "fits", REF)
        self.assertEqual(worker.ready(), [last])
        self.assertEqual(self.store.task(self.alice, first)["wait_reason"], "insufficient_capacity")

    def test_cheapest_eligible_node_wins_even_if_the_other_polls_first(self):
        self.register("slow", cost=200)
        slow = self.connect("slow")
        first = self.submit("first")
        self.assertEqual(slow.ready(), [first])
        self.register("fast", cost=1)
        fast = self.connect("fast")
        self.assertIsNone(slow.claim_task(first, "same"))
        lease = fast.claim_task(first, "same")
        self.assertIsNotNone(lease)
        with self.assertRaises(LeaseLost):
            slow.fail_task(lease, "wrong session")
        other = self.submit("second")
        self.assertEqual(fast.ready(), [])
        self.assertEqual(slow.ready(), [other])
        self.assertIsNotNone(slow.claim_task(other, "same"))
        self.assertEqual(self.store.task(self.alice, first)["node_id"], "fast")
        self.assertEqual(self.store.task(self.alice, other)["node_id"], "slow")
