"""Deterministic verification gates for orchestrated steps."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .models import StepSpec


@dataclass(frozen=True)
class Verification:
    ok: bool
    code: str
    detail: str = ""
    retryable: bool = False


def _get_path(payload: dict[str, Any], path: str) -> Any:
    current: Any = payload
    for part in path.split("."):
        if isinstance(current, dict):
            if part not in current:
                return None
            current = current[part]
        elif isinstance(current, list):
            if not part.isdigit() or int(part) >= len(current):
                return None
            current = current[int(part)]
        else:
            return None
    return current


class DefaultVerifier:
    """Verify receipts before a step can be marked complete."""

    def verify(self, step: StepSpec, result: Any) -> Verification:
        if not isinstance(result, dict):
            return Verification(False, "BAD_RESULT", "tool result is not an object", True)
        if result.get("ok") is not True:
            error = result.get("error") if isinstance(result.get("error"), dict) else {}
            return Verification(
                False,
                str(error.get("code") or "TOOL_FAILED"),
                str(error.get("message") or "tool returned ok=false"),
                bool(error.get("retryable", False)),
            )
        data = result.get("data")
        if data is None and not step.allow_empty:
            return Verification(False, "EMPTY_DATA", "tool returned no data", True)
        for field in step.required_fields:
            if _get_path(result, field) in (None, "", [], {}):
                return Verification(False, "MISSING_FIELD", f"missing field: {field}", True)
        if step.require_evidence:
            evidence = result.get("evidence")
            if (not isinstance(evidence, list) or not evidence) and isinstance(data, dict):
                evidence = data.get("evidence")
            if not isinstance(evidence, list) or not evidence:
                return Verification(False, "NO_EVIDENCE", "step requires evidence", True)
        return Verification(True, "OK")
