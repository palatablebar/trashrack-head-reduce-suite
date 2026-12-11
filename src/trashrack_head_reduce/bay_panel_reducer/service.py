"""Deterministic Decimal-24 parallel shard reducer with bounded late-batch retraction."""

from __future__ import annotations

from collections import OrderedDict, defaultdict
from decimal import Context, Decimal, ROUND_HALF_EVEN
import hashlib
import json
from typing import Iterable

from trashrack_head_reduce.headloss_mask_norm.models import (
    NormalizedBatchFrame,
    NormalizedReading,
)

from .models import (
    BayAggregateSummary,
    BayShardState,
    ReductionSnapshot,
    ShardMergePolicy,
)

_ZERO = Decimal("0")


class BayPanelReducerService:
    """Reduces normalized bay readings into permutation-invariant Decimal sufficient stats."""

    def __init__(self, policy: ShardMergePolicy | None = None) -> None:
        self._policy = policy or ShardMergePolicy()
        self._ctx = Context(prec=self._policy.quantize_digits, rounding=ROUND_HALF_EVEN)
        self._digest_quant = Decimal(self._policy.digest_scale)
        self._states_by_version: dict[int, dict[str, BayShardState]] = defaultdict(dict)
        self._history_by_version: dict[int, OrderedDict[str, dict[str, BayShardState]]] = (
            defaultdict(OrderedDict)
        )

    def build_shard_states(
        self,
        readings: Iterable[NormalizedReading],
    ) -> dict[str, BayShardState]:
        grouped: dict[str, list[NormalizedReading]] = defaultdict(list)
        for rec in readings:
            if rec.active and rec.weight > _ZERO:
                grouped[rec.bay_id].append(rec)

        shards: dict[str, BayShardState] = {}
        for bay_id in sorted(grouped):
            actives = grouped[bay_id]
            anchor = min(r.headloss_mm for r in actives)
            weight_sum = _ZERO
            shifted_sum = _ZERO
            flow_sum = _ZERO
            alert_sum = _ZERO
            for rec in actives:
                weight_sum = self._ctx.add(weight_sum, rec.weight)
                delta = self._ctx.subtract(rec.headloss_mm, anchor)
                shifted_sum = self._ctx.add(shifted_sum, self._ctx.multiply(rec.weight, delta))
                flow_sum = self._ctx.add(flow_sum, rec.flow_cms)
                alert_sum = self._ctx.add(
                    alert_sum,
                    self._ctx.multiply(rec.weight, rec.alert_ratio),
                )
            shifted_mean = self._ctx.divide(shifted_sum, weight_sum)
            mean_mm = self._ctx.add(anchor, shifted_mean)
            m2 = _ZERO
            for rec in actives:
                centered = self._ctx.subtract(
                    self._ctx.subtract(rec.headloss_mm, anchor),
                    shifted_mean,
                )
                m2 = self._ctx.add(
                    m2,
                    self._ctx.multiply(rec.weight, self._ctx.multiply(centered, centered)),
                )
            shards[bay_id] = BayShardState(
                bay_id=bay_id,
                active_count=len(actives),
                weight_sum=weight_sum,
                mean_mm=mean_mm,
                m2_mm2=m2,
                flow_sum_cms=flow_sum,
                alert_ratio_sum=alert_sum,
            )
        return shards

    def merge_pair(self, left: BayShardState, right: BayShardState) -> BayShardState:
        if left.active_count <= 0 or left.weight_sum <= _ZERO:
            return right
        if right.active_count <= 0 or right.weight_sum <= _ZERO:
            return left
        total_weight = self._ctx.add(left.weight_sum, right.weight_sum)
        delta = self._ctx.subtract(right.mean_mm, left.mean_mm)
        ratio = self._ctx.divide(right.weight_sum, total_weight)
        mean_mm = self._ctx.add(left.mean_mm, self._ctx.multiply(delta, ratio))
        cross_weight = self._ctx.divide(
            self._ctx.multiply(left.weight_sum, right.weight_sum),
            total_weight,
        )
        m2_mm2 = self._ctx.add(
            self._ctx.add(left.m2_mm2, right.m2_mm2),
            self._ctx.multiply(self._ctx.multiply(delta, delta), cross_weight),
        )
        return BayShardState(
            bay_id=left.bay_id,
            active_count=left.active_count + right.active_count,
            weight_sum=total_weight,
            mean_mm=mean_mm,
            m2_mm2=m2_mm2 if m2_mm2 > _ZERO else _ZERO,
            flow_sum_cms=self._ctx.add(left.flow_sum_cms, right.flow_sum_cms),
            alert_ratio_sum=self._ctx.add(left.alert_ratio_sum, right.alert_ratio_sum),
        )

    def retract_pair(self, total: BayShardState, delta_state: BayShardState) -> BayShardState:
        if delta_state.active_count <= 0 or delta_state.weight_sum <= _ZERO:
            return total
        rem_count = total.active_count - delta_state.active_count
        rem_weight = self._ctx.subtract(total.weight_sum, delta_state.weight_sum)
        if rem_count <= 0 or rem_weight <= _ZERO:
            return BayShardState(bay_id=total.bay_id)

        diff = self._ctx.subtract(total.mean_mm, delta_state.mean_mm)
        ratio = self._ctx.divide(delta_state.weight_sum, rem_weight)
        rem_mean = self._ctx.add(total.mean_mm, self._ctx.multiply(diff, ratio))

        delta_ab = self._ctx.subtract(delta_state.mean_mm, rem_mean)
        cross_weight = self._ctx.divide(
            self._ctx.multiply(rem_weight, delta_state.weight_sum),
            total.weight_sum,
        )
        correction = self._ctx.multiply(self._ctx.multiply(delta_ab, delta_ab), cross_weight)
        rem_m2 = self._ctx.subtract(
            self._ctx.subtract(total.m2_mm2, delta_state.m2_mm2),
            correction,
        )
        rem_flow = self._ctx.subtract(total.flow_sum_cms, delta_state.flow_sum_cms)
        rem_alert = self._ctx.subtract(total.alert_ratio_sum, delta_state.alert_ratio_sum)
        return BayShardState(
            bay_id=total.bay_id,
            active_count=rem_count,
            weight_sum=rem_weight,
            mean_mm=rem_mean,
            m2_mm2=rem_m2 if rem_m2 > _ZERO else _ZERO,
            flow_sum_cms=rem_flow if rem_flow > _ZERO else _ZERO,
            alert_ratio_sum=rem_alert,
        )

    def merge_shard_maps(
        self,
        shard_maps: Iterable[dict[str, BayShardState]],
    ) -> dict[str, BayShardState]:
        merged: dict[str, BayShardState] = {}
        for shard_map in shard_maps:
            for bay_id in sorted(shard_map):
                incoming = shard_map[bay_id]
                if incoming.active_count <= 0 or incoming.weight_sum <= _ZERO:
                    continue
                if bay_id in merged:
                    merged[bay_id] = self.merge_pair(merged[bay_id], incoming)
                else:
                    merged[bay_id] = incoming
        return merged

    def apply_frame(self, frame: NormalizedBatchFrame) -> ReductionSnapshot:
        version = frame.rule_version
        history = self._history_by_version[version]
        if frame.batch_key in history:
            return self.snapshot(version)

        batch_shards = self.build_shard_states(frame.readings)
        state_map = self._states_by_version[version]
        for bay_id in sorted(batch_shards):
            incoming = batch_shards[bay_id]
            if bay_id in state_map:
                state_map[bay_id] = self.merge_pair(state_map[bay_id], incoming)
            else:
                state_map[bay_id] = incoming

        history[frame.batch_key] = batch_shards
        while len(history) > self._policy.max_commit_history:
            history.popitem(last=False)
        return self.snapshot(version)

    def retract_batch(self, rule_version: int, batch_key: str) -> tuple[bool, ReductionSnapshot]:
        history = self._history_by_version[rule_version]
        batch_shards = history.pop(batch_key, None)
        if batch_shards is None:
            return False, self.snapshot(rule_version)
        self._apply_inverse(rule_version, batch_shards)
        return True, self.snapshot(rule_version)

    def retract_batch_with_shards(
        self,
        rule_version: int,
        batch_key: str,
        batch_shards: dict[str, BayShardState],
    ) -> tuple[bool, ReductionSnapshot]:
        """Inverse-retracts a batch whose shards come from the durable ledger.

        This covers batches evicted from the in-memory ring buffer or reloaded after a
        process restart: the durable sufficient-statistic shards are mathematically
        identical to what :meth:`build_shard_states` would produce, so the inverse merge
        restores the exact pre-commit state. Retracting an unknown batch is a no-op so
        retried retractions never double-subtract.
        """
        history = self._history_by_version[rule_version]
        history.pop(batch_key, None)
        if not batch_shards:
            return False, self.snapshot(rule_version)
        self._apply_inverse(rule_version, batch_shards)
        return True, self.snapshot(rule_version)

    def _apply_inverse(
        self,
        rule_version: int,
        batch_shards: dict[str, BayShardState],
    ) -> None:
        state_map = self._states_by_version[rule_version]
        for bay_id in sorted(batch_shards):
            if bay_id not in state_map:
                continue
            updated = self.retract_pair(state_map[bay_id], batch_shards[bay_id])
            if updated.active_count <= 0:
                state_map.pop(bay_id, None)
            else:
                state_map[bay_id] = updated

    def rebuild_version(
        self,
        rule_version: int,
        ordered_batches: list[tuple[str, dict[str, BayShardState]]],
    ) -> ReductionSnapshot:
        """Deterministically rebuilds one rule version by replaying durable batch shards.

        Batches must be supplied in canonical commit order. Replay uses the same
        associative :meth:`merge_pair` operator as live ingestion, so the rebuilt
        sufficient statistics and checkpoint digest are bit-for-bit identical to a
        whole-history full recomputation that never saw the retracted/purged batches.
        The in-memory history ring is repopulated (and still bounded) while the durable
        ledger remains the unbounded source of truth.
        """
        self.clear_version(rule_version)
        history = self._history_by_version[rule_version]
        state_map = self._states_by_version[rule_version]
        for batch_key, batch_shards in ordered_batches:
            if not batch_shards:
                continue
            for bay_id in sorted(batch_shards):
                incoming = batch_shards[bay_id]
                if incoming.active_count <= 0 or incoming.weight_sum <= _ZERO:
                    continue
                if bay_id in state_map:
                    state_map[bay_id] = self.merge_pair(state_map[bay_id], incoming)
                else:
                    state_map[bay_id] = incoming
            history[batch_key] = batch_shards
            while len(history) > self._policy.max_commit_history:
                history.popitem(last=False)
        return self.snapshot(rule_version)

    def get_history_shards(
        self,
        rule_version: int,
        batch_key: str,
    ) -> dict[str, BayShardState] | None:
        """Returns in-memory retained shards for a batch, or ``None`` once evicted."""
        return self._history_by_version[rule_version].get(batch_key)

    def retained_batch_keys(self, rule_version: int) -> tuple[str, ...]:
        return tuple(self._history_by_version[rule_version].keys())

    def version_keys(self) -> tuple[int, ...]:
        """Rule versions currently holding any in-memory state (including empty ones)."""
        return tuple(sorted(self._states_by_version.keys()))

    def snapshot_from_states(
        self,
        rule_version: int,
        state_map: dict[str, BayShardState],
        committed_batch_count: int = 0,
    ) -> ReductionSnapshot:
        summaries: dict[str, BayAggregateSummary] = {}
        canonical_rows: list[dict[str, str | int]] = []
        total_active = 0

        for bay_id in sorted(state_map):
            st = state_map[bay_id]
            if st.active_count <= 0 or st.weight_sum <= _ZERO:
                continue
            total_active += st.active_count
            variance = st.variance()
            mean_flow = self._ctx.divide(st.flow_sum_cms, Decimal(st.active_count))
            mean_alert = self._ctx.divide(st.alert_ratio_sum, st.weight_sum)
            summaries[bay_id] = BayAggregateSummary(
                bay_id=bay_id,
                active_count=st.active_count,
                weight_sum=float(st.weight_sum),
                mean_headloss_mm=float(st.mean_mm),
                variance_mm2=float(variance),
                mean_flow_cms=float(mean_flow),
                mean_alert_ratio=float(mean_alert),
            )
            canonical_rows.append(
                {
                    "bay_id": bay_id,
                    "active_count": st.active_count,
                    "weight_sum": str(st.weight_sum.quantize(self._digest_quant, context=self._ctx)),
                    "mean_mm": str(st.mean_mm.quantize(self._digest_quant, context=self._ctx)),
                    "variance_mm2": str(variance.quantize(self._digest_quant, context=self._ctx)),
                    "flow_sum_cms": str(st.flow_sum_cms.quantize(self._digest_quant, context=self._ctx)),
                }
            )

        payload = json.dumps(
            {"rule_version": rule_version, "bays": canonical_rows},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        digest = hashlib.sha256(payload).hexdigest()
        return ReductionSnapshot(
            rule_version=rule_version,
            total_active=total_active,
            bays=summaries,
            checkpoint_digest=digest,
            committed_batch_count=committed_batch_count,
        )

    def snapshot(self, rule_version: int) -> ReductionSnapshot:
        return self.snapshot_from_states(
            rule_version=rule_version,
            state_map=self._states_by_version[rule_version],
            committed_batch_count=len(self._history_by_version[rule_version]),
        )

    def clear_version(self, rule_version: int) -> None:
        self._states_by_version.pop(rule_version, None)
        self._history_by_version.pop(rule_version, None)
