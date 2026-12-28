"""Deterministic admission for one serial execution slot per local demo node."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Resources:
    cpu_cores: int = 1
    gpu_count: int = 0

    def __post_init__(self) -> None:
        if type(self.cpu_cores) is not int or not 1 <= self.cpu_cores <= 64:
            raise ValueError("cpu_cores must be between 1 and 64")
        if type(self.gpu_count) is not int or self.gpu_count not in (0, 1):
            raise ValueError("gpu_count must be 0 or 1")

    def as_dict(self) -> dict[str, int]:
        return {"cpu_cores": self.cpu_cores, "gpu_count": self.gpu_count}

    def fits(self, capacity: Resources) -> bool:
        return self.cpu_cores <= capacity.cpu_cores and self.gpu_count <= capacity.gpu_count


@dataclass(frozen=True)
class Node:
    node_id: str
    projects: frozenset[str]
    capacity: Resources
    cost_ms: int
    online: bool
    draining: bool
    gpu_busy: bool
    occupied: bool
    quarantined: bool

    @property
    def state(self) -> str:
        if self.quarantined:
            return "quarantined"
        if self.draining:
            return "draining"
        if not self.online:
            return "offline"
        if self.occupied:
            return "busy"
        return "available"


@dataclass(frozen=True)
class Decision:
    node_id: str | None
    wait_reason: str | None


def choose(nodes: list[Node], project: str, request: Resources) -> Decision:
    """Filter before ranking. A blocked project sees a reason, never a rejected node's identity."""
    candidates = [node for node in nodes if project in node.projects]
    if not candidates:
        return Decision(None, "no_authorized_node")
    candidates = [node for node in candidates if request.fits(node.capacity)]
    if not candidates:
        return Decision(None, "insufficient_capacity")
    candidates = [node for node in candidates if not node.quarantined]
    if not candidates:
        return Decision(None, "node_quarantined")
    candidates = [node for node in candidates if not node.draining]
    if not candidates:
        return Decision(None, "node_draining")
    candidates = [node for node in candidates if node.online]
    if not candidates:
        return Decision(None, "node_offline")
    candidates = [node for node in candidates if not (request.gpu_count and node.gpu_busy)]
    if not candidates:
        return Decision(None, "gpu_busy")
    candidates = [node for node in candidates if not node.occupied]
    if not candidates:
        return Decision(None, "node_busy")
    best = min(candidates, key=lambda node: (node.cost_ms, node.node_id))
    return Decision(best.node_id, None)
