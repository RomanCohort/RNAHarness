"""Strict parser for model-generated task plans."""
from __future__ import annotations

import json
from typing import Any

from .models import TaskPlan


class PlanError(ValueError):
    pass


def _strip_fences(text: str) -> str:
    value = text.strip()
    if value.startswith("```"):
        lines = value.splitlines()
        if lines and lines[0].strip().startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip().startswith("```"):
            lines = lines[:-1]
        value = "\n".join(lines).strip()
    return value


def parse_plan(raw: str | dict[str, Any], *, allowed_tools: set[str] | None = None) -> TaskPlan:
    """Parse and validate a typed plan; reject prose and loose tool loops."""
    if isinstance(raw, dict):
        payload = raw
    else:
        try:
            payload = json.loads(_strip_fences(raw))
        except (TypeError, ValueError) as exc:
            raise PlanError(f"plan is not valid JSON: {type(exc).__name__}") from None
    if not isinstance(payload, dict):
        raise PlanError("plan must be an object")
    plan = TaskPlan.from_dict(payload)
    if not plan.goal:
        raise PlanError("goal must be a non-empty string")
    if not plan.steps or len(plan.steps) > 50:
        raise PlanError("plan must contain 1-50 steps")
    seen: set[str] = set()
    for step in plan.steps:
        if not step.id or step.id in seen:
            raise PlanError("step ids must be non-empty and unique")
        seen.add(step.id)
        if not step.tool:
            raise PlanError(f"step {step.id}: tool must be non-empty")
        if allowed_tools is not None and step.tool not in allowed_tools:
            raise PlanError(f"step {step.id}: tool is not allowed: {step.tool}")
        if not isinstance(step.params, dict):
            raise PlanError(f"step {step.id}: params must be an object")
        for dep in step.requires:
            if dep not in seen:
                raise PlanError(f"step {step.id}: dependency must be an earlier step: {dep}")
    return plan
