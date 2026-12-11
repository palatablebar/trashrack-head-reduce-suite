"""Five-mode parity verifier, fault replay harness, and tracemalloc streaming benchmark."""

from __future__ import annotations

import random
import time
import tracemalloc

from trashrack_head_reduce.bay_panel_reducer.models import ReductionSnapshot, ShardMergePolicy
from trashrack_head_reduce.bay_panel_reducer.service import BayPanelReducerService
from trashrack_head_reduce.debris_surge_guard.service import DebrisSurgeGuardService
from trashrack_head_reduce.headloss_mask_norm.service import HeadlossMaskNormService
from trashrack_head_reduce.hydro_snap_ledger.models import HydroRuleSpec
from trashrack_head_reduce.hydro_snap_ledger.service import HydroSnapLedgerService
from trashrack_head_reduce.intake_bay_loader.models import BayReading
from trashrack_head_reduce.intake_bay_loader.service import IntakeBayLoaderService
from trashrack_head_reduce.rake_cycle_accum.service import RakeCycleAccumulatorService

from .models import ModeParityMetrics, ParityVerificationReport, StreamingBenchReport


class RackEquivBenchService:
    """Runs deterministic multi-mode parity verification and O(N) streaming benchmarks."""

    def __init__(self, tolerance: float = 1e-12) -> None:
        self._tolerance = tolerance
        self._loader = IntakeBayLoaderService()
        self._normalizer = HeadlossMaskNormService()
        self._surge = DebrisSurgeGuardService()

    def generate_synthetic_readings(
        self,
        count: int = 48,
        bay_count: int = 4,
        base_ts_ms: int = 1_700_000_000_000,
        high_baseline_mm: float = 1_850_000.0,
        seed: int = 9917,
        include_faults: bool = False,
    ) -> list[BayReading]:
        rng = random.Random(seed)
        panels = ("P-A", "P-B", "P-C")
        readings: list[BayReading] = []
        for idx in range(count):
            bay_idx = idx % bay_count
            headloss = 180.0 + bay_idx * 42.5 + rng.uniform(-12.0, 28.0)
            upstream = high_baseline_mm + rng.uniform(0.0, 250.0)
            readings.append(
                BayReading(
                    sample_id=f"S-{idx:05d}",
                    bay_id=f"BAY-{bay_idx + 1:02d}",
                    panel_id=panels[idx % len(panels)],
                    ts_ms=base_ts_ms + idx * 100,
                    upstream_mm=upstream,
                    downstream_mm=upstream - headloss,
                    flow_cms=32.0 + bay_idx * 4.0 + rng.uniform(-2.0, 3.0),
                    weight=round(rng.uniform(0.6, 1.5), 4),
                )
            )
        if include_faults:
            readings.extend(
                [
                    BayReading("PAD-01", "BAY-01", "P-A", base_ts_ms + 50, high_baseline_mm + 9999.0, high_baseline_mm, 999.0, 10.0, is_padding=True),
                    BayReading("GATE-01", "BAY-02", "P-B", base_ts_ms + 75, high_baseline_mm + 5000.0, high_baseline_mm, 0.0, 1.0, gate_closed=True),
                    BayReading("MISS-01", "BAY-03", "P-C", base_ts_ms + 80, None, None, headloss_override_mm=-9999.0),
                ]
            )
        return readings

    def _run_sequence(
        self, chunks: list[list[BayReading]], rule: HydroRuleSpec, watermark_ms: int
    ) -> ReductionSnapshot:
        reducer = BayPanelReducerService()
        for idx, chunk in enumerate(chunks):
            loaded = self._loader.load_batch(f"chk-{idx}", chunk, watermark_ms=watermark_ms)
            reducer.apply_frame(self._normalizer.normalize_frame(loaded, rule))
        return reducer.snapshot(rule.rule_version)

    def _run_sharded(
        self, readings: list[BayReading], rule: HydroRuleSpec, watermark_ms: int
    ) -> ReductionSnapshot:
        by_panel: dict[str, list[BayReading]] = {}
        for rec in readings:
            by_panel.setdefault(rec.panel_id, []).append(rec)
        reducer = BayPanelReducerService()
        shard_maps = [
            reducer.build_shard_states(
                self._normalizer.normalize_frame(
                    self._loader.load_batch(f"shard-{pid}", by_panel[pid], watermark_ms), rule
                ).readings
            )
            for pid in sorted(by_panel)
        ]
        return reducer.snapshot_from_states(
            rule.rule_version, reducer.merge_shard_maps(shard_maps), len(shard_maps)
        )

    @staticmethod
    def _compare_snapshots(
        mode: str, reference: ReductionSnapshot, candidate: ReductionSnapshot
    ) -> ModeParityMetrics:
        max_mean, max_var = 0.0, 0.0
        for bay_id in sorted(set(reference.bays) | set(candidate.bays)):
            ref_bay, cand_bay = reference.bays.get(bay_id), candidate.bays.get(bay_id)
            if ref_bay is None or cand_bay is None:
                max_mean = max_var = float("inf")
                continue
            max_mean = max(max_mean, abs(ref_bay.mean_headloss_mm - cand_bay.mean_headloss_mm))
            max_var = max(max_var, abs(ref_bay.variance_mm2 - cand_bay.variance_mm2))
        return ModeParityMetrics(
            mode, candidate.checkpoint_digest,
            reference.checkpoint_digest == candidate.checkpoint_digest,
            max_mean, max_var, candidate.total_active,
        )

    def verify_five_mode_parity(
        self, sample_count: int = 36, micro_size: int = 5, seed: int = 9917
    ) -> ParityVerificationReport:
        base_ts = 1_700_000_000_000
        watermark_ms = base_ts + sample_count * 200
        rule = HydroRuleSpec(rule_version=1)
        clean = self.generate_synthetic_readings(sample_count, base_ts_ms=base_ts, seed=seed)
        reference = self._run_sequence([clean], rule, watermark_ms)

        shuffled = list(clean)
        random.Random(seed + 7).shuffle(shuffled)
        micro_chunks = [clean[i : i + micro_size] for i in range(0, len(clean), micro_size)]
        mode_snaps = {
            "full_batch": reference,
            "micro_batch": self._run_sequence(micro_chunks, rule, watermark_ms),
            "single_record": self._run_sequence([[item] for item in clean], rule, watermark_ms),
            "shuffled": self._run_sequence([shuffled], rule, watermark_ms),
            "sharded": self._run_sharded(clean, rule, watermark_ms),
        }
        metrics = tuple(self._compare_snapshots(k, reference, v) for k, v in mode_snaps.items())

        padded = self.generate_synthetic_readings(
            sample_count, base_ts_ms=base_ts, seed=seed, include_faults=True
        )
        padded_cmp = self._compare_snapshots("padded", reference, self._run_sequence([padded], rule, watermark_ms))
        padding_zero_delta = padded_cmp.digest_matches and padded_cmp.max_mean_delta <= self._tolerance

        reducer = BayPanelReducerService()
        base_snap = reducer.apply_frame(
            self._normalizer.normalize_frame(self._loader.load_batch("base", clean, watermark_ms), rule)
        )
        late_raw = self.generate_synthetic_readings(6, base_ts_ms=base_ts + 50, seed=seed + 99)
        late_items = [
            BayReading(f"LATE-{i}", r.bay_id, r.panel_id, r.ts_ms, r.upstream_mm, r.downstream_mm, r.flow_cms, r.weight)
            for i, r in enumerate(late_raw)
        ]
        reducer.apply_frame(
            self._normalizer.normalize_frame(self._loader.load_batch("late-batch", late_items, watermark_ms), rule)
        )
        retracted, restored = reducer.retract_batch(rule.rule_version, "late-batch")
        retraction_exact = retracted and restored.checkpoint_digest == base_snap.checkpoint_digest

        ledger = HydroSnapLedgerService(":memory:")
        accum = RakeCycleAccumulatorService(initial_rule_version=1)
        try:
            r1 = ledger.get_active_rule()
            accum.step_from_snapshot(reference, self._surge.evaluate_snapshot(reference, r1), r1)
            ledger.rollback_rule(2)
            r2 = ledger.get_active_rule()
            accum.activate_version(r2.rule_version)
            v2_before = accum.get_state(2).step_index
            accum.step_from_snapshot(reference, self._surge.evaluate_snapshot(reference, r2), r2)
            ledger.rollback_rule(1)
            accum.activate_version(1)
            rollback_isolated = (
                v2_before == 0 and accum.get_state(1).step_index == 1
                and accum.get_state(2).step_index == 1 and ledger.get_active_rule().rule_version == 1
            )
        finally:
            ledger.close()

        max_mean = max(m.max_mean_delta for m in metrics)
        max_var = max(m.max_variance_delta for m in metrics)
        all_match = all(m.digest_matches for m in metrics)
        passed = (
            all_match and max_mean <= self._tolerance and max_var <= self._tolerance
            and padding_zero_delta and retraction_exact and rollback_isolated
        )
        return ParityVerificationReport(
            reference.checkpoint_digest, metrics, max_mean, max_var,
            all_match, padding_zero_delta, retraction_exact, rollback_isolated, passed,
        )

    def run_streaming_benchmark(
        self, total_items: int = 400, batch_count: int = 8, seed: int = 9917
    ) -> StreamingBenchReport:
        batches = max(1, int(batch_count))
        per_batch = max(1, int(total_items) // batches)
        effective_items = per_batch * batches
        rule = HydroRuleSpec(rule_version=1)
        reducer = BayPanelReducerService(policy=ShardMergePolicy(max_commit_history=64))
        base_ts = 1_700_000_000_000

        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        tracemalloc.reset_peak()

        latencies_ms: list[float] = []
        t_start = time.perf_counter()
        snapshot = reducer.snapshot(rule.rule_version)
        for b_idx in range(batches):
            chunk = self.generate_synthetic_readings(
                count=per_batch, base_ts_ms=base_ts + b_idx * per_batch * 100, seed=seed + b_idx
            )
            wm = base_ts + (b_idx + 1) * per_batch * 150
            b_start = time.perf_counter()
            loaded = self._loader.load_batch(f"bench-{b_idx}", chunk, watermark_ms=wm)
            snapshot = reducer.apply_frame(self._normalizer.normalize_frame(loaded, rule))
            latencies_ms.append((time.perf_counter() - b_start) * 1000.0)
        elapsed_ms = max(1e-3, (time.perf_counter() - t_start) * 1000.0)
        _, peak_bytes = tracemalloc.get_traced_memory()
        if not was_tracing:
            tracemalloc.stop()

        latencies_ms.sort()
        p95_idx = min(len(latencies_ms) - 1, int(len(latencies_ms) * 0.95))
        return StreamingBenchReport(
            effective_items, batches, round(elapsed_ms, 3),
            round(effective_items / (elapsed_ms / 1000.0), 2),
            round(latencies_ms[p95_idx], 3), round(peak_bytes / 1024.0, 2),
            round(peak_bytes / max(1, effective_items), 2),
            len(snapshot.bays), snapshot.checkpoint_digest,
        )
