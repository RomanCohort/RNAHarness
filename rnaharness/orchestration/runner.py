"""Sequential durable runner for bounded RNA task graphs."""
from __future__ import annotations

import time
from typing import Any, Protocol

from .models import StepSpec, TaskPlan
from .store import TaskStore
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
        if not self.store.claim_task(task_id, worker_id, lease_seconds=lease_seconds):
            return self.store.get_task(task_id) or task
        plan = TaskPlan.from_dict(task["plan"])
        try:
            for spec in plan.steps:
                state = self._step_state(task_id, spec.id)
                if state == "done":
                    continue
                if state == "failed":
                    self.store.fail_task(task_id, f"step failed: {spec.id}")
                    break
                done = self._run_step(task_id, spec, worker_id, lease_seconds)
                if not done:
                    step_state = self._step_state(task_id, spec.id)
                    waiting_external = step_state == "queued"
                    self.store.release_task(
                        task_id,
                        worker_id,
                        waiting_external=waiting_external,
                    )
                    if not waiting_external:
                        self.store.fail_task(task_id, f"step failed: {spec.id}")
                    break
            else:
                self.store.finish_task(task_id, {"task_id": task_id, "steps": len(plan.steps)})
        except Exception as exc:
            self.store.fail_task(task_id, f"{type(exc).__name__}: {exc}")
        return self.store.get_task(task_id) or task

    def _step_state(self, task_id: str, step_id: str) -> str:
        task = self.store.get_task(task_id) or {}
        for step in task.get("steps", []):
            if step["step_id"] == step_id:
                return str(step["state"])
        return "queued"

    def _run_step(self, task_id: str, spec: StepSpec, worker_id: str, lease_seconds: int) -> bool:
        self.store.heartbeat(task_id, worker_id, lease_seconds=lease_seconds)
        attempt = self.store.increment_task_attempt(task_id)
        self.store.set_step_state(task_id, spec.id, "running", attempt=attempt)
        self.store.append_event(task_id, "tool.started", {"step": spec.id, "tool": spec.tool})
        try:
            task = self.store.get_task(task_id) or {}
            params = self._resolve_params(spec.params, task)
            result = self.executor(spec.tool, params)
            check: Verification = self.verifier.verify(spec, result)
        except Exception as exc:
            result = {"ok": False, "error": {"code": "EXECUTOR_EXCEPTION", "message": str(exc), "retryable": True}}
            check = Verification(False, "EXECUTOR_EXCEPTION", str(exc), True)
        if check.ok:
            self.store.set_step_state(task_id, spec.id, "done", result=result)
            self.store.append_event(task_id, "tool.completed", {"step": spec.id, "tool": spec.tool})
            return True
        if check.retryable and attempt < spec.max_attempts:
            self.store.set_step_state(
                task_id,
                spec.id,
                "queued",
                error=check.detail or check.code,
                next_attempt_at=time.time() + self.backoff_seconds * attempt,
            )
            self.store.append_event(task_id, "tool.retry", {"step": spec.id, "code": check.code})
        else:
            self.store.set_step_state(task_id, spec.id, "failed", error=check.detail or check.code)
            self.store.append_event(task_id, "tool.failed", {"step": spec.id, "code": check.code})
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
