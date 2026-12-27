import tempfile
import unittest
from pathlib import Path

from rnaharness.orchestration import (
    DefaultVerifier,
    TaskPlan,
    TaskRunner,
    TaskStore,
    parse_plan,
)


class OrchestrationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.store = TaskStore(self.root / "tasks.db", replay_safe_tools={"x"})

    def tearDown(self):
        self.store.close()
        self._tmp.cleanup()

    def test_parse_plan_rejects_bad_dependency(self):
        with self.assertRaises(ValueError):
            parse_plan({
                "goal": "bad",
                "steps": [{"id": "a", "tool": "x", "params": {}, "requires": ["missing"]}],
            })

    def test_task_runs_checkpoints_and_is_idempotent(self):
        plan = parse_plan({
            "goal": "two steps",
            "steps": [
                {"id": "a", "tool": "gene_resolve", "params": {"symbol": "TP53"}, "required_fields": ["data.matches"]},
                {"id": "b", "tool": "vienna", "params": {"sequence": "ACG"}, "requires": ["a"]},
            ],
        })
        task_id = self.store.create_task("s1", plan, idempotency_key="same")
        self.assertEqual(self.store.create_task("s1", plan, idempotency_key="same"), task_id)
        calls = []

        def executor(tool, params):
            calls.append((tool, params))
            return {"ok": True, "data": {"matches": [{"id": "HGNC:11998"}]}}

        runner = TaskRunner(self.store, executor)
        result = runner.run_task(task_id)
        self.assertEqual(result["state"], "done")
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(self.store.list_events(task_id)), 6)

    def test_retryable_failure_is_checkpointed(self):
        plan = TaskPlan.from_dict({
            "goal": "retry",
            "steps": [{"id": "a", "tool": "x", "params": {}, "max_attempts": 2}],
        })
        task_id = self.store.create_task("s2", plan)
        calls = []

        def executor(tool, params):
            calls.append(tool)
            return {"ok": False, "error": {"code": "BUSY", "retryable": True}}

        runner = TaskRunner(self.store, executor, backoff_seconds=0)
        result = runner.run_task(task_id)
        self.assertEqual(result["state"], "retry_wait")
        self.assertEqual(len(calls), 1)

    def test_step_params_can_reference_previous_result(self):
        plan = parse_plan({
            "goal": "reference",
            "steps": [
                {"id": "a", "tool": "x", "params": {}, "required_fields": ["data.sequence"]},
                {"id": "b", "tool": "y", "params": {"sequence": {"$ref": "a.data.sequence"}}},
            ],
        })
        task_id = self.store.create_task("s-ref", plan)
        calls = []

        def executor(tool, params):
            calls.append((tool, params))
            if tool == "x":
                return {"ok": True, "data": {"sequence": "ACG"}}
            return {"ok": True, "data": {"structure": "((.))"}}

        result = TaskRunner(self.store, executor).run_task(task_id)
        self.assertEqual(result["state"], "done")
        self.assertEqual(calls[1], ("y", {"sequence": "ACG"}))

    def test_verifier_requires_evidence_when_requested(self):
        step = parse_plan({
            "goal": "evidence",
            "steps": [{"id": "a", "tool": "x", "params": {}, "require_evidence": True}],
        }).steps[0]
        check = DefaultVerifier().verify(step, {"ok": True, "data": {}})
        self.assertFalse(check.ok)
        self.assertEqual(check.code, "NO_EVIDENCE")
        check = DefaultVerifier().verify(step, {"ok": True, "data": {}, "evidence": [{"pmid": "1"}]})
        self.assertTrue(check.ok)
        check = DefaultVerifier().verify(step, {"ok": True, "data": {"evidence": [{"pmid": "1"}]}})
        self.assertTrue(check.ok)
        check = DefaultVerifier().verify(
            step,
            {"ok": True, "evidence": [], "data": {"evidence": [{"pmid": "1"}]}},
        )
        self.assertTrue(check.ok)


if __name__ == "__main__":
    unittest.main()
