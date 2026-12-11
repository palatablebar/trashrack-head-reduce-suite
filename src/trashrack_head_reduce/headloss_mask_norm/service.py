"""Shifted-anchor headloss normalization protecting high-baseline and empty bays."""

from __future__ import annotations

from collections import defaultdict
from decimal import Context, Decimal, ROUND_HALF_EVEN

from trashrack_head_reduce.hydro_snap_ledger.models import HydroRuleSpec
from trashrack_head_reduce.intake_bay_loader.models import LoadedBayFrame, SanitizedReading

from .models import NormalizedBatchFrame, NormalizedBayStats, NormalizedReading

_CTX = Context(prec=24, rounding=ROUND_HALF_EVEN)
_ZERO = Decimal("0")
_ONE = Decimal("1")


def _dec(value: float) -> Decimal:
    return _CTX.create_decimal(repr(float(value)))


class HeadlossMaskNormService:
    """Centers and normalizes intake headloss readings without cancellation or divide-by-zero."""

    def normalize_frame(
        self,
        frame: LoadedBayFrame,
        rule: HydroRuleSpec,
    ) -> NormalizedBatchFrame:
        grouped_active: dict[str, list[SanitizedReading]] = defaultdict(list)
        masked_per_bay: dict[str, int] = defaultdict(int)
        all_bays: set[str] = set()

        for rec in frame.records:
            all_bays.add(rec.bay_id)
            if rec.active:
                grouped_active[rec.bay_id].append(rec)
            else:
                masked_per_bay[rec.bay_id] += 1

        var_floor = max(_ZERO, _dec(rule.min_variance_floor))
        alert_mm = _dec(rule.headloss_alert_mm)
        if alert_mm <= _ZERO:
            alert_mm = _ONE

        bay_stats: dict[str, NormalizedBayStats] = {}
        for bay_id in sorted(all_bays):
            actives = grouped_active.get(bay_id, [])
            masked_cnt = masked_per_bay.get(bay_id, 0)
            bay_stats[bay_id] = self._compute_bay_stats(bay_id, actives, masked_cnt, var_floor)

        normalized_readings: list[NormalizedReading] = []
        for rec in frame.records:
            if not rec.active:
                normalized_readings.append(
                    NormalizedReading(
                        sample_id=rec.sample_id,
                        bay_id=rec.bay_id,
                        panel_id=rec.panel_id,
                        ts_ms=rec.ts_ms,
                        headloss_mm=_ZERO,
                        centered_mm=_ZERO,
                        z_score=_ZERO,
                        alert_ratio=_ZERO,
                        flow_cms=_ZERO,
                        weight=_ZERO,
                        active=False,
                    )
                )
                continue

            stats = bay_stats[rec.bay_id]
            centered = _CTX.subtract(rec.headloss_mm, stats.weighted_mean_mm)
            if stats.zero_variance_guarded or stats.weighted_stddev <= _ZERO:
                z_score = _ZERO
            else:
                z_score = _CTX.divide(centered, stats.weighted_stddev)
            alert_ratio = _CTX.divide(rec.headloss_mm, alert_mm)
            normalized_readings.append(
                NormalizedReading(
                    sample_id=rec.sample_id,
                    bay_id=rec.bay_id,
                    panel_id=rec.panel_id,
                    ts_ms=rec.ts_ms,
                    headloss_mm=rec.headloss_mm,
                    centered_mm=centered,
                    z_score=z_score,
                    alert_ratio=alert_ratio,
                    flow_cms=rec.flow_cms,
                    weight=rec.weight,
                    active=True,
                )
            )

        return NormalizedBatchFrame(
            batch_key=frame.batch_key,
            rule_version=rule.rule_version,
            watermark_ms=frame.watermark_ms,
            readings=tuple(normalized_readings),
            bay_stats=bay_stats,
            active_count=frame.active_count,
            masked_count=frame.masked_count,
        )

    def _compute_bay_stats(
        self,
        bay_id: str,
        actives: list[SanitizedReading],
        masked_count: int,
        var_floor: Decimal,
    ) -> NormalizedBayStats:
        if not actives:
            return NormalizedBayStats(
                bay_id=bay_id,
                active_count=0,
                masked_count=masked_count,
                anchor_mm=_ZERO,
                weighted_mean_mm=_ZERO,
                weighted_variance=_ZERO,
                weighted_stddev=_ZERO,
                zero_variance_guarded=True,
                empty_bay=True,
            )

        # Canonical shifted anchor eliminates catastrophic cancellation at high elevation offsets.
        anchor = min(rec.headloss_mm for rec in actives)
        weight_sum = _ZERO
        shifted_sum = _ZERO
        for rec in actives:
            delta = _CTX.subtract(rec.headloss_mm, anchor)
            weight_sum = _CTX.add(weight_sum, rec.weight)
            shifted_sum = _CTX.add(shifted_sum, _CTX.multiply(rec.weight, delta))

        if weight_sum <= _ZERO:
            return NormalizedBayStats(
                bay_id=bay_id,
                active_count=0,
                masked_count=masked_count,
                anchor_mm=_ZERO,
                weighted_mean_mm=_ZERO,
                weighted_variance=_ZERO,
                weighted_stddev=_ZERO,
                zero_variance_guarded=True,
                empty_bay=True,
            )

        shifted_mean = _CTX.divide(shifted_sum, weight_sum)
        mean_mm = _CTX.add(anchor, shifted_mean)

        m2 = _ZERO
        for rec in actives:
            centered = _CTX.subtract(_CTX.subtract(rec.headloss_mm, anchor), shifted_mean)
            m2 = _CTX.add(m2, _CTX.multiply(rec.weight, _CTX.multiply(centered, centered)))

        variance = _CTX.divide(m2, weight_sum)
        if variance <= var_floor or len(actives) < 2:
            return NormalizedBayStats(
                bay_id=bay_id,
                active_count=len(actives),
                masked_count=masked_count,
                anchor_mm=anchor,
                weighted_mean_mm=mean_mm,
                weighted_variance=variance if variance > _ZERO else _ZERO,
                weighted_stddev=_ZERO,
                zero_variance_guarded=True,
                empty_bay=False,
            )

        stddev = _CTX.sqrt(variance)
        return NormalizedBayStats(
            bay_id=bay_id,
            active_count=len(actives),
            masked_count=masked_count,
            anchor_mm=anchor,
            weighted_mean_mm=mean_mm,
            weighted_variance=variance,
            weighted_stddev=stddev,
            zero_variance_guarded=False,
            empty_bay=False,
        )
