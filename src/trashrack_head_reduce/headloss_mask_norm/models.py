"""Data contracts for shifted-baseline headloss normalization and bay guard states."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any


@dataclass(frozen=True)
class NormalizedReading:
    """Normalized active or masked bay reading retaining exact Decimal fields."""

    sample_id: str
    bay_id: str
    panel_id: str
    ts_ms: int
    headloss_mm: Decimal
    centered_mm: Decimal
    z_score: Decimal
    alert_ratio: Decimal
    flow_cms: Decimal
    weight: Decimal
    active: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_id": self.sample_id,
            "bay_id": self.bay_id,
            "panel_id": self.panel_id,
            "ts_ms": self.ts_ms,
            "headloss_mm": float(self.headloss_mm),
            "centered_mm": float(self.centered_mm),
            "z_score": float(self.z_score),
            "alert_ratio": float(self.alert_ratio),
            "flow_cms": float(self.flow_cms),
            "weight": float(self.weight),
            "active": self.active,
        }


@dataclass(frozen=True)
class NormalizedBayStats:
    """Shifted-anchor moments and guard flags for a single intake bay."""

    bay_id: str
    active_count: int
    masked_count: int
    anchor_mm: Decimal
    weighted_mean_mm: Decimal
    weighted_variance: Decimal
    weighted_stddev: Decimal
    zero_variance_guarded: bool
    empty_bay: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "bay_id": self.bay_id,
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "anchor_mm": float(self.anchor_mm),
            "weighted_mean_mm": float(self.weighted_mean_mm),
            "weighted_variance": float(self.weighted_variance),
            "weighted_stddev": float(self.weighted_stddev),
            "zero_variance_guarded": self.zero_variance_guarded,
            "empty_bay": self.empty_bay,
        }


@dataclass(frozen=True)
class NormalizedBatchFrame:
    """Batch-level normalization output keyed by active rule version."""

    batch_key: str
    rule_version: int
    watermark_ms: int
    readings: tuple[NormalizedReading, ...]
    bay_stats: dict[str, NormalizedBayStats]
    active_count: int
    masked_count: int

    def active_readings(self) -> tuple[NormalizedReading, ...]:
        return tuple(rec for rec in self.readings if rec.active)

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "batch_key": self.batch_key,
            "rule_version": self.rule_version,
            "watermark_ms": self.watermark_ms,
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "bays": {k: v.to_dict() for k, v in sorted(self.bay_stats.items())},
        }
