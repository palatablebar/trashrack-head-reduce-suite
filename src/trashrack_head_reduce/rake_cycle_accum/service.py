"""Micro-batch rake gradient accumulation with L2 clipping, decay, and version fencing."""

from __future__ import annotations

from decimal import Context, Decimal, ROUND_HALF_EVEN

from trashrack_head_reduce.bay_panel_reducer.models import ReductionSnapshot
from trashrack_head_reduce.debris_surge_guard.models import SurgeGuardReport
from trashrack_head_reduce.hydro_snap_ledger.models import HydroRuleSpec

from .models import RakeAccumulatorState, RakeStepUpdate, VersionFenceError

_CTX = Context(prec=24, rounding=ROUND_HALF_EVEN)
_ZERO = Decimal("0")
_ONE = Decimal("1")


def _dec(value: float | Decimal) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return _CTX.create_decimal(repr(float(value)))


class RakeCycleAccumulatorService:
    """Accumulates bay headloss gradients across micro-batches with strict version isolation."""

    def __init__(self, initial_rule_version: int = 1) -> None:
        self._active_version = initial_rule_version
        self._states: dict[int, RakeAccumulatorState] = {
            initial_rule_version: RakeAccumulatorState(rule_version=initial_rule_version)
        }

    @property
    def active_version(self) -> int:
        return self._active_version

    def _state_for(self, rule_version: int) -> RakeAccumulatorState:
        if rule_version not in self._states:
            self._states[rule_version] = RakeAccumulatorState(rule_version=rule_version)
        return self._states[rule_version]

    def _enforce_version(self, rule_version: int) -> RakeAccumulatorState:
        if rule_version != self._active_version:
            raise VersionFenceError(
                f"Stale rule version v{rule_version} rejected; active version is v{self._active_version}"
            )
        return self._state_for(rule_version)

    def activate_version(
        self,
        rule_version: int,
        reset_pending: bool = True,
    ) -> RakeAccumulatorState:
        """Switches active version while physically isolating prior version state."""
        self._active_version = rule_version
        state = self._state_for(rule_version)
        if reset_pending:
            state.pending_grads.clear()
            state.pending_weight = _ZERO
        return state

    def reset_version_state(self, rule_version: int) -> RakeAccumulatorState:
        """Discards all accumulated schedule state for one rule version before replay."""
        state = RakeAccumulatorState(rule_version=rule_version)
        self._states[rule_version] = state
        return state

    def replay_step_from_snapshot(
        self,
        snapshot: ReductionSnapshot,
        surge_report: SurgeGuardReport,
        rule: HydroRuleSpec,
    ) -> RakeStepUpdate:
        """Replays one historical commit step without enforcing the active-version fence.

        Used when rebuilding a schedule after retraction or process restart: the replay
        reproduces the exact per-batch gradient, L2 clip, and decay sequence that live
        ingestion would have produced over the corrected (retraction-free) commit set,
        so the resulting schedule vector matches a from-scratch full recomputation.
        """
        target = self._state_for(rule.rule_version)
        prev_active = self._active_version
        self._active_version = rule.rule_version
        try:
            return self.step_from_snapshot(snapshot, surge_report, rule)
        finally:
            # Restore the caller's active version; the replayed state stays stored in
            # ``self._states`` and remains reachable via get_state / later activation.
            self._active_version = prev_active

    def accumulate_micro_gradients(
        self,
        rule: HydroRuleSpec,
        weighted_gradients: dict[str, float | Decimal],
        micro_weight: float | Decimal = 1.0,
    ) -> RakeAccumulatorState:
        """Adds a micro-batch weighted gradient sum into the active version buffer."""
        state = self._enforce_version(rule.rule_version)
        w_dec = _dec(micro_weight)
        if w_dec <= _ZERO:
            return state
        state.pending_weight = _CTX.add(state.pending_weight, w_dec)
        for bay_id in sorted(weighted_gradients):
            g_val = _dec(weighted_gradients[bay_id])
            prev = state.pending_grads.get(bay_id, _ZERO)
            state.pending_grads[bay_id] = _CTX.add(prev, g_val)
        return state

    def commit_step(self, rule: HydroRuleSpec) -> RakeStepUpdate:
        """Normalizes accumulated micro-gradients, clips L2 norm, and applies scheduled decay."""
        state = self._enforce_version(rule.rule_version)
        max_norm = max(_dec(1e-9), _dec(rule.max_grad_norm))
        decay = min(_ONE, max(_ZERO, _dec(rule.decay_rate)))

        averaged: dict[str, Decimal] = {}
        if state.pending_weight > _ZERO:
            for bay_id in sorted(state.pending_grads):
                averaged[bay_id] = _CTX.divide(state.pending_grads[bay_id], state.pending_weight)

        norm_sq = _ZERO
        for bay_id in sorted(averaged):
            val = averaged[bay_id]
            norm_sq = _CTX.add(norm_sq, _CTX.multiply(val, val))
        raw_norm = _CTX.sqrt(norm_sq) if norm_sq > _ZERO else _ZERO

        was_clipped = raw_norm > max_norm
        scale = _CTX.divide(max_norm, raw_norm) if was_clipped and raw_norm > _ZERO else _ONE

        applied: dict[str, Decimal] = {}
        clipped_sq = _ZERO
        for bay_id in sorted(averaged):
            clipped_val = _CTX.multiply(averaged[bay_id], scale)
            applied[bay_id] = clipped_val
            clipped_sq = _CTX.add(clipped_sq, _CTX.multiply(clipped_val, clipped_val))
        clipped_norm = _CTX.sqrt(clipped_sq) if clipped_sq > _ZERO else _ZERO

        all_bays = sorted(set(state.schedule_vector.keys()) | set(applied.keys()))
        new_schedule: dict[str, Decimal] = {}
        for bay_id in all_bays:
            prev_sched = state.schedule_vector.get(bay_id, _ZERO)
            decayed = _CTX.multiply(prev_sched, decay)
            inc = applied.get(bay_id, _ZERO)
            new_schedule[bay_id] = _CTX.add(decayed, inc)

        state.step_index += 1
        state.schedule_vector = new_schedule
        state.pending_grads.clear()
        state.pending_weight = _ZERO
        state.last_raw_norm = raw_norm
        state.last_clipped_norm = clipped_norm
        state.last_was_clipped = was_clipped

        return RakeStepUpdate(
            rule_version=rule.rule_version,
            step_index=state.step_index,
            raw_grad_norm=float(raw_norm),
            clipped_grad_norm=float(clipped_norm),
            was_clipped=was_clipped,
            decay_factor=float(decay),
            applied_gradient={k: float(v) for k, v in applied.items()},
            schedule_vector={k: float(v) for k, v in new_schedule.items()},
        )

    def derive_bay_gradients(
        self,
        snapshot: ReductionSnapshot,
        surge_report: SurgeGuardReport,
        rule: HydroRuleSpec,
    ) -> dict[str, Decimal]:
        """Computes deterministic per-bay rake pressure gradients from reduced stats."""
        alert_mm = max(_dec(1e-6), _dec(rule.headloss_alert_mm))
        grads: dict[str, Decimal] = {}
        for bay_id in sorted(snapshot.bays):
            summary = snapshot.bays[bay_id]
            assessment = surge_report.assessments.get(bay_id)
            if assessment is not None and assessment.quarantined:
                grads[bay_id] = _ZERO
                continue
            weight_factor = _dec(assessment.normalized_weight) if assessment is not None else _ONE
            excess = _CTX.divide(_dec(summary.mean_headloss_mm), alert_mm)
            grads[bay_id] = _CTX.multiply(excess, _CTX.add(_ONE, weight_factor))
        return grads

    def step_from_snapshot(
        self,
        snapshot: ReductionSnapshot,
        surge_report: SurgeGuardReport,
        rule: HydroRuleSpec,
    ) -> RakeStepUpdate:
        grads = self.derive_bay_gradients(snapshot, surge_report, rule)
        self.accumulate_micro_gradients(rule, grads, micro_weight=_ONE)
        return self.commit_step(rule)

    def get_state(self, rule_version: int | None = None) -> RakeAccumulatorState:
        target = self._active_version if rule_version is None else rule_version
        return self._state_for(target)
