"""Data contracts for flood debris surge scoring, stable weighting, and quarantine."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class BaySurgeAssessment:
    """Per-bay surge severity score, normalized priority weight, and quarantine flag."""

    bay_id: str
    active: bool
    raw_score: float
    normalized_weight: float
    surge_z: float
    quarantined: bool
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class SurgeGuardReport:
    """Aggregated surge monitoring output across all monitored intake bays."""

    rule_version: int
    temperature: float
    z_limit: float
    assessments: dict[str, BaySurgeAssessment]
    quarantined_bays: tuple[str, ...]
    weight_sum: float
    max_raw_score: float

    def active_weights(self) -> dict[str, float]:
        return {
            bay_id: item.normalized_weight
            for bay_id, item in sorted(self.assessments.items())
            if item.active
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "temperature": self.temperature,
            "z_limit": self.z_limit,
            "quarantined_bays": list(self.quarantined_bays),
            "weight_sum": self.weight_sum,
            "max_raw_score": self.max_raw_score,
            "assessments": {k: v.to_dict() for k, v in sorted(self.assessments.items())},
        }
