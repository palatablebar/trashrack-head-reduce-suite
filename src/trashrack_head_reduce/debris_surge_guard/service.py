"""Flood debris surge detection with shifted-max stable normalization and quarantine."""

from __future__ import annotations

import math
from statistics import median

from trashrack_head_reduce.bay_panel_reducer.models import BayAggregateSummary, ReductionSnapshot
from trashrack_head_reduce.hydro_snap_ledger.models import HydroRuleSpec

from .models import BaySurgeAssessment, SurgeGuardReport

_MIN_TEMP = 1e-6
_EXP_FLOOR = -700.0


class DebrisSurgeGuardService:
    """Evaluates blockage surge severity, normalizes weights safely, and quarantines outliers."""

    def normalize_surge_weights(
        self,
        raw_scores: dict[str, float],
        temperature: float = 1.0,
        active_mask: dict[str, bool] | None = None,
    ) -> dict[str, float]:
        temp = max(_MIN_TEMP, float(temperature))
        keys = sorted(raw_scores.keys())
        active_keys = [
            k
            for k in keys
            if (active_mask is None or active_mask.get(k, True))
            and math.isfinite(raw_scores[k])
        ]
        if not active_keys:
            return {k: 0.0 for k in keys}

        max_score = max(raw_scores[k] for k in active_keys)
        exps: dict[str, float] = {}
        denom = 0.0
        for key in active_keys:
            scaled = (raw_scores[key] - max_score) / temp
            val = 0.0 if scaled < _EXP_FLOOR else math.exp(scaled)
            exps[key] = val
            denom += val

        if denom <= 0.0 or not math.isfinite(denom):
            uniform = 1.0 / len(active_keys)
            return {k: (uniform if k in exps else 0.0) for k in keys}

        weights: dict[str, float] = {}
        for key in keys:
            if key in exps:
                weights[key] = exps[key] / denom
            else:
                weights[key] = 0.0
        return weights

    def _raw_bay_score(self, summary: BayAggregateSummary, rule: HydroRuleSpec) -> float:
        alert = max(1e-6, rule.headloss_alert_mm)
        head_ratio = summary.mean_headloss_mm / alert
        spread = math.sqrt(max(0.0, summary.variance_mm2)) / alert
        flow_penalty = 1.0 / (1.0 + max(0.0, summary.mean_flow_cms) / 25.0)
        return head_ratio * 2.5 + spread * 0.75 + flow_penalty * 0.5

    def _compute_robust_z(self, scores: dict[str, float]) -> dict[str, float]:
        if len(scores) < 2:
            return {k: 0.0 for k in scores}
        ordered_vals = [scores[k] for k in sorted(scores)]
        med = median(ordered_vals)
        abs_devs = [abs(v - med) for v in ordered_vals]
        mad = median(abs_devs)
        if mad > 1e-12:
            scale = 1.4826 * mad
            return {k: (v - med) / scale for k, v in scores.items()}

        mean_val = sum(ordered_vals) / len(ordered_vals)
        var = sum((v - mean_val) ** 2 for v in ordered_vals) / len(ordered_vals)
        if var <= 1e-18:
            return {k: 0.0 for k in scores}
        std = math.sqrt(var)
        return {k: (v - mean_val) / std for k, v in scores.items()}

    def evaluate_snapshot(
        self,
        snapshot: ReductionSnapshot,
        rule: HydroRuleSpec,
        extra_score_offsets: dict[str, float] | None = None,
    ) -> SurgeGuardReport:
        offsets = extra_score_offsets or {}
        bay_ids = sorted(set(snapshot.bays.keys()) | set(offsets.keys()))
        raw_scores: dict[str, float] = {}
        active_mask: dict[str, bool] = {}

        for bay_id in bay_ids:
            summary = snapshot.bays.get(bay_id)
            if summary is None or summary.active_count <= 0:
                raw_scores[bay_id] = 0.0
                active_mask[bay_id] = False
                continue
            score = self._raw_bay_score(summary, rule) + float(offsets.get(bay_id, 0.0))
            raw_scores[bay_id] = score
            active_mask[bay_id] = True

        active_scores = {k: v for k, v in raw_scores.items() if active_mask[k]}
        z_scores = self._compute_robust_z(active_scores)

        quarantined_set: set[str] = set()
        reasons: dict[str, str] = {}
        for bay_id in bay_ids:
            if not active_mask[bay_id]:
                reasons[bay_id] = "inactive_bay"
                continue
            summary = snapshot.bays[bay_id]
            z_val = z_scores.get(bay_id, 0.0)
            if z_val > rule.surge_z_limit:
                quarantined_set.add(bay_id)
                reasons[bay_id] = "surge_z_outlier"
            elif summary.mean_headloss_mm > rule.headloss_alert_mm * 2.0:
                quarantined_set.add(bay_id)
                reasons[bay_id] = "critical_headloss_spike"
            else:
                reasons[bay_id] = "normal"

        eligible_mask = {
            bay_id: (active_mask[bay_id] and bay_id not in quarantined_set)
            for bay_id in bay_ids
        }
        # If every active bay is quarantined, retain weights across all active bays for emergency dispatch.
        if active_scores and not any(eligible_mask.values()):
            eligible_mask = dict(active_mask)

        weights = self.normalize_surge_weights(
            raw_scores=raw_scores,
            temperature=rule.surge_temperature,
            active_mask=eligible_mask,
        )

        assessments: dict[str, BaySurgeAssessment] = {}
        for bay_id in bay_ids:
            assessments[bay_id] = BaySurgeAssessment(
                bay_id=bay_id,
                active=active_mask[bay_id],
                raw_score=raw_scores[bay_id],
                normalized_weight=weights[bay_id],
                surge_z=z_scores.get(bay_id, 0.0),
                quarantined=bay_id in quarantined_set,
                reason=reasons[bay_id],
            )

        max_raw = max(active_scores.values()) if active_scores else 0.0
        weight_sum = sum(item.normalized_weight for item in assessments.values())
        return SurgeGuardReport(
            rule_version=rule.rule_version,
            temperature=rule.surge_temperature,
            z_limit=rule.surge_z_limit,
            assessments=assessments,
            quarantined_bays=tuple(sorted(quarantined_set)),
            weight_sum=weight_sum,
            max_raw_score=max_raw,
        )
