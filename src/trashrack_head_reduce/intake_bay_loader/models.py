"""Data contracts for hydropower intake bay telemetry ingestion and masking."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from decimal import Decimal
from enum import Enum
from typing import Any


class MaskReason(str, Enum):
    """Reason why an intake reading is masked or excluded from active aggregation."""

    ACTIVE = "active"
    GATE_CLOSED = "gate_closed"
    PADDING = "padding"
    MISSING_SENTINEL = "missing_sentinel"
    INVALID_WEIGHT = "invalid_weight"
    FUTURE_WATERMARK = "future_watermark"
    DUPLICATE = "duplicate"


@dataclass(frozen=True)
class BayReading:
    """Raw intake trashrack headloss and flow reading from a bay panel sensor."""

    sample_id: str
    bay_id: str
    panel_id: str
    ts_ms: int
    upstream_mm: float | None
    downstream_mm: float | None
    flow_cms: float = 0.0
    weight: float = 1.0
    gate_closed: bool = False
    is_padding: bool = False
    headloss_override_mm: float | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> BayReading:
        return cls(
            sample_id=str(raw["sample_id"]),
            bay_id=str(raw["bay_id"]),
            panel_id=str(raw.get("panel_id", "P-A")),
            ts_ms=int(raw["ts_ms"]),
            upstream_mm=raw.get("upstream_mm"),
            downstream_mm=raw.get("downstream_mm"),
            flow_cms=float(raw.get("flow_cms", 0.0)),
            weight=float(raw.get("weight", 1.0)),
            gate_closed=bool(raw.get("gate_closed", False)),
            is_padding=bool(raw.get("is_padding", False)),
            headloss_override_mm=raw.get("headloss_override_mm"),
        )


@dataclass(frozen=True)
class SanitizedReading:
    """Validated and canonically keyed reading with exact Decimal headloss."""

    sample_id: str
    bay_id: str
    panel_id: str
    ts_ms: int
    headloss_mm: Decimal
    flow_cms: Decimal
    weight: Decimal
    active: bool
    mask_reason: MaskReason

    def sort_key(self) -> tuple[str, str, int, str]:
        return (self.bay_id, self.panel_id, self.ts_ms, self.sample_id)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_id": self.sample_id,
            "bay_id": self.bay_id,
            "panel_id": self.panel_id,
            "ts_ms": self.ts_ms,
            "headloss_mm": float(self.headloss_mm),
            "flow_cms": float(self.flow_cms),
            "weight": float(self.weight),
            "active": self.active,
            "mask_reason": self.mask_reason.value,
        }


@dataclass(frozen=True)
class LoadedBayFrame:
    """Canonically ordered batch output separated into active, masked, and future-fenced."""

    batch_key: str
    watermark_ms: int
    records: tuple[SanitizedReading, ...]
    active_count: int
    masked_count: int
    future_leaked_ids: tuple[str, ...]
    duplicate_ids: tuple[str, ...]

    def active_records(self) -> tuple[SanitizedReading, ...]:
        return tuple(rec for rec in self.records if rec.active)

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "batch_key": self.batch_key,
            "watermark_ms": self.watermark_ms,
            "total_input": len(self.records) + len(self.future_leaked_ids) + len(self.duplicate_ids),
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "future_leaked_count": len(self.future_leaked_ids),
            "duplicate_count": len(self.duplicate_ids),
        }
