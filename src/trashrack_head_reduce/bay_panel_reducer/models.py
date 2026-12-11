"""Data contracts for Decimal-24 sharded bay reduction and retraction."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any


@dataclass(frozen=True)
class ShardMergePolicy:
    """Configuration policy for deterministic Decimal reduction and bounded history."""

    quantize_digits: int = 24
    digest_scale: str = "0.000000000001"
    max_commit_history: int = 256
    dynamic_pack_window_ms: int | None = None  # Phase-2 dynamic micro-batch hook


@dataclass(frozen=True)
class BayShardState:
    """Exact Decimal sufficient statistics for a single intake bay shard."""

    bay_id: str
    active_count: int = 0
    weight_sum: Decimal = Decimal("0")
    mean_mm: Decimal = Decimal("0")
    m2_mm2: Decimal = Decimal("0")
    flow_sum_cms: Decimal = Decimal("0")
    alert_ratio_sum: Decimal = Decimal("0")

    def variance(self) -> Decimal:
        if self.active_count <= 0 or self.weight_sum <= Decimal("0"):
            return Decimal("0")
        val = self.m2_mm2 / self.weight_sum
        return val if val > Decimal("0") else Decimal("0")


@dataclass(frozen=True)
class BayAggregateSummary:
    """Public floating-point and quantized summary for a single reduced intake bay."""

    bay_id: str
    active_count: int
    weight_sum: float
    mean_headloss_mm: float
    variance_mm2: float
    mean_flow_cms: float
    mean_alert_ratio: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "bay_id": self.bay_id,
            "active_count": self.active_count,
            "weight_sum": self.weight_sum,
            "mean_headloss_mm": self.mean_headloss_mm,
            "variance_mm2": self.variance_mm2,
            "mean_flow_cms": self.mean_flow_cms,
            "mean_alert_ratio": self.mean_alert_ratio,
        }


@dataclass(frozen=True)
class ReductionSnapshot:
    """Deterministic multi-bay reduction output with canonical checkpoint digest."""

    rule_version: int
    total_active: int
    bays: dict[str, BayAggregateSummary]
    checkpoint_digest: str
    committed_batch_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "total_active": self.total_active,
            "bays": {k: v.to_dict() for k, v in sorted(self.bays.items())},
            "checkpoint_digest": self.checkpoint_digest,
            "committed_batch_count": self.committed_batch_count,
        }
