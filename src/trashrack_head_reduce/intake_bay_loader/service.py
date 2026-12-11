"""Causal intake telemetry loading, masking, and canonical sorting service."""

from __future__ import annotations

from decimal import Context, Decimal, InvalidOperation, ROUND_HALF_EVEN
import math
from typing import Iterable

from .models import BayReading, LoadedBayFrame, MaskReason, SanitizedReading

_SENTINEL_FLOOR = -9999.0
_ZERO = Decimal("0")
_CTX = Context(prec=24, rounding=ROUND_HALF_EVEN)


def _is_valid_number(value: float | None) -> bool:
    if value is None:
        return False
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(numeric):
        return False
    return numeric > _SENTINEL_FLOOR


def _to_decimal(value: float) -> Decimal:
    return _CTX.create_decimal(repr(float(value)))


class IntakeBayLoaderService:
    """Validates, masks, fences future timestamps, and canonically orders bay readings."""

    def __init__(self, sentinel_floor: float = _SENTINEL_FLOOR) -> None:
        self._sentinel_floor = sentinel_floor

    def _compute_headloss(self, reading: BayReading) -> Decimal | None:
        if reading.headloss_override_mm is not None:
            if not _is_valid_number(reading.headloss_override_mm):
                return None
            if float(reading.headloss_override_mm) <= self._sentinel_floor:
                return None
            return _to_decimal(reading.headloss_override_mm)
        if not _is_valid_number(reading.upstream_mm) or not _is_valid_number(reading.downstream_mm):
            return None
        if float(reading.upstream_mm) <= self._sentinel_floor:
            return None
        if float(reading.downstream_mm) <= self._sentinel_floor:
            return None
        try:
            up = _to_decimal(reading.upstream_mm)
            down = _to_decimal(reading.downstream_mm)
            return _CTX.subtract(up, down)
        except InvalidOperation:
            return None

    def _sanitize_single(self, reading: BayReading) -> SanitizedReading:
        if reading.is_padding:
            return SanitizedReading(
                sample_id=reading.sample_id,
                bay_id=reading.bay_id,
                panel_id=reading.panel_id,
                ts_ms=reading.ts_ms,
                headloss_mm=_ZERO,
                flow_cms=_ZERO,
                weight=_ZERO,
                active=False,
                mask_reason=MaskReason.PADDING,
            )
        if reading.gate_closed:
            return SanitizedReading(
                sample_id=reading.sample_id,
                bay_id=reading.bay_id,
                panel_id=reading.panel_id,
                ts_ms=reading.ts_ms,
                headloss_mm=_ZERO,
                flow_cms=_ZERO,
                weight=_ZERO,
                active=False,
                mask_reason=MaskReason.GATE_CLOSED,
            )
        headloss = self._compute_headloss(reading)
        if headloss is None:
            return SanitizedReading(
                sample_id=reading.sample_id,
                bay_id=reading.bay_id,
                panel_id=reading.panel_id,
                ts_ms=reading.ts_ms,
                headloss_mm=_ZERO,
                flow_cms=_ZERO,
                weight=_ZERO,
                active=False,
                mask_reason=MaskReason.MISSING_SENTINEL,
            )
        if not math.isfinite(reading.weight) or reading.weight <= 0.0:
            return SanitizedReading(
                sample_id=reading.sample_id,
                bay_id=reading.bay_id,
                panel_id=reading.panel_id,
                ts_ms=reading.ts_ms,
                headloss_mm=_ZERO,
                flow_cms=_ZERO,
                weight=_ZERO,
                active=False,
                mask_reason=MaskReason.INVALID_WEIGHT,
            )
        flow_val = _to_decimal(reading.flow_cms) if _is_valid_number(reading.flow_cms) else _ZERO
        if flow_val < _ZERO:
            flow_val = _ZERO
        return SanitizedReading(
            sample_id=reading.sample_id,
            bay_id=reading.bay_id,
            panel_id=reading.panel_id,
            ts_ms=reading.ts_ms,
            headloss_mm=headloss,
            flow_cms=flow_val,
            weight=_to_decimal(reading.weight),
            active=True,
            mask_reason=MaskReason.ACTIVE,
        )

    def load_batch(
        self,
        batch_key: str,
        readings: Iterable[BayReading | dict],
        watermark_ms: int,
        watermark_slack_ms: int = 0,
    ) -> LoadedBayFrame:
        effective_fence = int(watermark_ms) + max(0, int(watermark_slack_ms))
        materialized: list[BayReading] = [
            item if isinstance(item, BayReading) else BayReading.from_dict(item)
            for item in readings
        ]
        # Canonical pre-sort ensures duplicate handling and ordering are permutation invariant.
        materialized.sort(key=lambda r: (r.bay_id, r.panel_id, r.ts_ms, r.sample_id))

        seen_keys: set[tuple[str, str, str]] = set()
        sanitized: list[SanitizedReading] = []
        future_leaked: list[str] = []
        duplicates: list[str] = []
        active_count = 0
        masked_count = 0

        for reading in materialized:
            dedup_key = (reading.bay_id, reading.panel_id, reading.sample_id)
            if not reading.is_padding and dedup_key in seen_keys:
                duplicates.append(reading.sample_id)
                continue
            if not reading.is_padding:
                seen_keys.add(dedup_key)

            if not reading.is_padding and reading.ts_ms > effective_fence:
                future_leaked.append(reading.sample_id)
                continue

            rec = self._sanitize_single(reading)
            sanitized.append(rec)
            if rec.active:
                active_count += 1
            else:
                masked_count += 1

        sanitized.sort(key=lambda r: r.sort_key())
        return LoadedBayFrame(
            batch_key=batch_key,
            watermark_ms=effective_fence,
            records=tuple(sanitized),
            active_count=active_count,
            masked_count=masked_count,
            future_leaked_ids=tuple(sorted(future_leaked)),
            duplicate_ids=tuple(sorted(duplicates)),
        )
