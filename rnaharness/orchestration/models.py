"""Typed task graph models used by the durable orchestrator."""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class TaskState(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    RETRY_WAIT = "retry_wait"
    CANCEL_REQUESTED = "cancel_requested"
    UNKNOWN = "unknown"
    WAITING_EXTERNAL = "waiting_external"
    DONE = "done"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass(frozen=True)
class StepSpec:
    id: str
    tool: str
    params: dict[str, Any]
    requires: tuple[str, ...] = ()
    allow_empty: bool = False
    require_evidence: bool = False
    required_fields: tuple[str, ...] = ()
    max_attempts: int = 2

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "tool": self.tool,
            "params": self.params,
            "requires": list(self.requires),
            "allow_empty": self.allow_empty,
            "require_evidence": self.require_evidence,
            "required_fields": list(self.required_fields),
            "max_attempts": self.max_attempts,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> StepSpec:
        return cls(
            id=str(raw["id"]),
            tool=str(raw["tool"]),
            params=dict(raw.get("params") or {}),
            requires=tuple(str(x) for x in raw.get("requires") or ()),
            allow_empty=bool(raw.get("allow_empty", False)),
            require_evidence=bool(raw.get("require_evidence", False)),
            required_fields=tuple(str(x) for x in raw.get("required_fields") or ()),
            max_attempts=max(1, int(raw.get("max_attempts", 2))),
        )


@dataclass(frozen=True)
class TaskPlan:
    goal: str
    steps: list[StepSpec] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"goal": self.goal, "steps": [s.to_dict() for s in self.steps]}

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> TaskPlan:
        return cls(
            goal=str(raw.get("goal") or "").strip(),
            steps=[StepSpec.from_dict(s) for s in raw.get("steps") or []],
        )
