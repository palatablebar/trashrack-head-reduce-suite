"""Data contracts for rake-cycle micro-batch gradient accumulation and version fencing."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any


class VersionFenceError(RuntimeError):
    """Raised when a stale rule version attempts to mutate an active rake accumulator."""


@dataclass
class RakeAccumulatorState:
    """Mutable per-rule-version state isolated across version upgrades and rollbacks."""

    rule_version: int
    step_index: int = 0
    pending_grads: dict[str, Decimal] = field(default_factory=dict)
    pending_weight: Decimal = Decimal("0")
    schedule_vector: dict[str, Decimal] = field(default_factory=dict)
    last_raw_norm: Decimal = Decimal("0")
    last_clipped_norm: Decimal = Decimal("0")
    last_was_clipped: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "step_index": self.step_index,
            "pending_weight": float(self.pending_weight),
            "pending_grads": {k: float(v) for k, v in sorted(self.pending_grads.items())},
            "schedule_vector": {k: float(v) for k, v in sorted(self.schedule_vector.items())},
            "last_raw_norm": float(self.last_raw_norm),
            "last_clipped_norm": float(self.last_clipped_norm),
            "last_was_clipped": self.last_was_clipped,
        }


@dataclass(frozen=True)
class RakeStepUpdate:
    """Result of committing one clipped and decayed rake-cycle scheduling step."""

    rule_version: int
    step_index: int
    raw_grad_norm: float
    clipped_grad_norm: float
    was_clipped: bool
    decay_factor: float
    applied_gradient: dict[str, float]
    schedule_vector: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "step_index": self.step_index,
            "raw_grad_norm": self.raw_grad_norm,
            "clipped_grad_norm": self.clipped_grad_norm,
            "was_clipped": self.was_clipped,
            "decay_factor": self.decay_factor,
            "applied_gradient": dict(sorted(self.applied_gradient.items())),
            "schedule_vector": dict(sorted(self.schedule_vector.items())),
        }
