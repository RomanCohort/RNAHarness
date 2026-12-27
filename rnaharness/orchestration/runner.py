"""Sequential durable runner for bounded RNA task graphs."""
from __future__ import annotations

import time
from typing import Any, Protocol

from .models import StepSpec, TaskPlan
from .store import LeaseLost, TaskLease, TaskStore
from .verifier import DefaultVerifier, Verification


class StepExecutor(Protocol):
    def __call__(self, tool: str, params: dict[str, Any]) -> dict[str, Any]: ...


class TaskRunner:
    """Execute one checkpointed step at a time; never rely on chat context."""

    def __init__(
        self,
        store: TaskStore,
        executor: StepExecutor,
        *,
        verifier: DefaultVerifier | None = None,
        backoff_seconds: float = 1.0,
    ) -> None:
        self.store = store
        self.executor = executor
        self.verifier = verifier or DefaultVerifier()
        self.backoff_seconds = backoff_seconds

    def run_task(self, task_id: str, worker_id: str = "local", *, lease_seconds: int = 120) -> dict[str, Any]:
        task = self.store.get_task(task_id)
        if not task:
            raise KeyError(task_id)
        if task["state"] in {"done", "failed", "cancelled"}:
            return task
        lease = self.store.claim_task(task_id, worker_id, lease_seconds=lease_seconds)
        if lease is None:
            return self.store.get_task(task_id) or task
        plan = TaskPlan.from_dict(task["plan"])
        try:
            for spec in plan.steps:
                snapshot = self.store.get_task(task_id)
                if snapshot is None:
                    raise KeyError(task_id)
                state = next(step["state"] for step in snapshot["steps"] if step["step_id"] == spec.id)
                if state == "done":
                    continue
                if state == "failed":
                    self.store.fail_task(lease, f"step failed: {spec.id}")
                    break
                if not self._run_step(lease, spec, snapshot, lease_seconds):
                    break
            else:
                self.store.finish_task(lease, {"task_id": task_id, "steps": len(plan.steps)})
        except LeaseLost:
            # Expiry alone is sufficient. Never translate a stale reply into a failure.
            pass
        return self.store.get_task(task_id) or task

    def _run_step(
        self, lease: TaskLease, spec: StepSpec, snapshot: dict[str, Any], lease_seconds: int
    ) -> bool:
        attempt = self.store.start_step(lease, spec, lease_seconds=lease_seconds)
        try:
            params = self._resolve_params(spec.params, snapshot)
            result = self.executor(spec.tool, params)
            check = self.verifier.verify(spec, result)
        except Exception as exc:  # noqa: BLE001 - tool implementations have no common error type
            check = Verification(False, "EXECUTOR_EXCEPTION", str(exc), True)
        else:
            if check.ok:
                self.store.complete_step(lease, spec, result)
                return True

        retry_at = None
        if check.retryable and attempt < spec.max_attempts:
            retry_at = time.time() + self.backoff_seconds * attempt
        self.store.reject_step(lease, spec, check.code, check.detail or check.code, retry_at=retry_at)
        return False

    @classmethod
    def _resolve_params(cls, value: Any, task: dict[str, Any]) -> Any:
        """Resolve explicit step-result references; never evaluate expressions."""
        if isinstance(value, dict):
            ref = value.get("$ref")
            if isinstance(ref, str):
                return cls._resolve_ref(ref, task)
            return {k: cls._resolve_params(v, task) for k, v in value.items()}
        if isinstance(value, list):
            return [cls._resolve_params(v, task) for v in value]
        return value

    @staticmethod
    def _resolve_ref(ref: str, task: dict[str, Any]) -> Any:
        step_id, _, path = ref.partition(".")
        if not step_id or not path:
            raise ValueError(f"invalid ref: {ref}")
        for step in task.get("steps", []):
            if step.get("step_id") != step_id:
                continue
            if step.get("state") != "done":
                raise ValueError(f"ref source step is not done: {step_id}")
            current = step.get("result")
            for part in path.split("."):
                if isinstance(current, dict) and part in current:
                    current = current[part]
                elif isinstance(current, list) and part.isdigit() and int(part) < len(current):
                    current = current[int(part)]
                else:
                    raise ValueError(f"ref path missing: {ref}")
            return current
        raise ValueError(f"ref source step not found: {step_id}")
