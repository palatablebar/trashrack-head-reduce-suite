"""Top-level orchestration engine coordinating all seven trashrack alignment modules."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable

from .bay_panel_reducer import BayPanelReducerService, ReductionSnapshot, ShardMergePolicy
from .debris_surge_guard import DebrisSurgeGuardService, SurgeGuardReport
from .headloss_mask_norm import HeadlossMaskNormService
from .hydro_snap_ledger import (
    HydroRuleSpec,
    HydroSnapLedgerService,
    RuleRollbackOutcome,
)
from .intake_bay_loader import BayReading, IntakeBayLoaderService
from .rack_equiv_bench import (
    ParityVerificationReport,
    RackEquivBenchService,
    StreamingBenchReport,
)
from .rake_cycle_accum import RakeCycleAccumulatorService, RakeStepUpdate


@dataclass(frozen=True)
class AlignmentCycleResult:
    """Structured result emitted after committing or replaying one intake batch."""

    batch_key: str
    rule_version: int
    watermark_ms: int
    idempotent_replay: bool
    accepted_count: int
    masked_count: int
    future_leaked_count: int
    duplicate_count: int
    snapshot: ReductionSnapshot
    surge_report: SurgeGuardReport
    rake_update: RakeStepUpdate | None
    checkpoint_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_key": self.batch_key,
            "rule_version": self.rule_version,
            "watermark_ms": self.watermark_ms,
            "idempotent_replay": self.idempotent_replay,
            "accepted_count": self.accepted_count,
            "masked_count": self.masked_count,
            "future_leaked_count": self.future_leaked_count,
            "duplicate_count": self.duplicate_count,
            "checkpoint_digest": self.checkpoint_digest,
            "bay_summaries": {k: v.to_dict() for k, v in sorted(self.snapshot.bays.items())},
            "surge_report": self.surge_report.to_dict(),
            "rake_update": self.rake_update.to_dict() if self.rake_update else None,
        }


class TrashrackAlignmentEngine:
    """End-to-end hydropower trashrack alignment engine backed by SQLite WAL ledger."""

    def __init__(
        self,
        db_path: str = ":memory:",
        policy: ShardMergePolicy | None = None,
    ) -> None:
        self.ledger = HydroSnapLedgerService(db_path=db_path)
        self.loader = IntakeBayLoaderService()
        self.normalizer = HeadlossMaskNormService()
        self.reducer = BayPanelReducerService(policy=policy)
        self.surge_guard = DebrisSurgeGuardService()
        active_rule = self.ledger.get_active_rule()
        self.rake_accum = RakeCycleAccumulatorService(
            initial_rule_version=active_rule.rule_version
        )
        self.bench = RackEquivBenchService()
        self._last_watermark_ms = 0
        self._last_surge_by_version: dict[int, SurgeGuardReport] = {}

    def active_rule(self) -> HydroRuleSpec:
        rule = self.ledger.get_active_rule()
        if self.rake_accum.active_version != rule.rule_version:
            self.rake_accum.activate_version(rule.rule_version)
        return rule

    def submit_batch(
        self,
        batch_key: str,
        readings: Iterable[BayReading | dict[str, Any]],
        watermark_ms: int,
    ) -> AlignmentCycleResult:
        rule = self.active_rule()
        # Check idempotent replay before mutating in-memory accumulators.
        existing_commits = {c.batch_key: c for c in self.ledger.list_commits(limit=500)}
        if batch_key in existing_commits:
            prev = existing_commits[batch_key]
            snap = self.reducer.snapshot(prev.rule_version)
            surge = self._last_surge_by_version.get(
                prev.rule_version,
                self.surge_guard.evaluate_snapshot(snap, self.ledger.get_rule(prev.rule_version)),
            )
            return AlignmentCycleResult(
                batch_key=batch_key,
                rule_version=prev.rule_version,
                watermark_ms=prev.watermark_ms,
                idempotent_replay=True,
                accepted_count=prev.accepted_count,
                masked_count=prev.masked_count,
                future_leaked_count=prev.future_leaked_count,
                duplicate_count=int(prev.payload.get("duplicate_count", 0)),
                snapshot=snap,
                surge_report=surge,
                rake_update=None,
                checkpoint_digest=prev.checkpoint_digest,
            )

        loaded = self.loader.load_batch(
            batch_key=batch_key,
            readings=readings,
            watermark_ms=watermark_ms,
            watermark_slack_ms=rule.watermark_slack_ms,
        )
        normalized = self.normalizer.normalize_frame(loaded, rule)
        snapshot = self.reducer.apply_frame(normalized)
        surge = self.surge_guard.evaluate_snapshot(snapshot, rule)
        rake_update = self.rake_accum.step_from_snapshot(snapshot, surge, rule)
        self._last_watermark_ms = max(self._last_watermark_ms, loaded.watermark_ms)
        self._last_surge_by_version[rule.rule_version] = surge

        receipt = self.ledger.record_commit(
            batch_key=batch_key,
            rule_version=rule.rule_version,
            watermark_ms=loaded.watermark_ms,
            accepted_count=loaded.active_count,
            masked_count=loaded.masked_count,
            future_leaked_count=len(loaded.future_leaked_ids),
            checkpoint_digest=snapshot.checkpoint_digest,
            bay_count=len(snapshot.bays),
            quarantined_bays=surge.quarantined_bays,
            metrics={
                "total_active": snapshot.total_active,
                "rake_step": rake_update.step_index,
                "clipped": rake_update.was_clipped,
            },
            payload={
                "duplicate_count": len(loaded.duplicate_ids),
                "future_leaked_ids": list(loaded.future_leaked_ids),
            },
        )
        return AlignmentCycleResult(
            batch_key=batch_key,
            rule_version=rule.rule_version,
            watermark_ms=loaded.watermark_ms,
            idempotent_replay=receipt.idempotent_replay,
            accepted_count=loaded.active_count,
            masked_count=loaded.masked_count,
            future_leaked_count=len(loaded.future_leaked_ids),
            duplicate_count=len(loaded.duplicate_ids),
            snapshot=snapshot,
            surge_report=surge,
            rake_update=rake_update,
            checkpoint_digest=snapshot.checkpoint_digest,
        )

    def retract_batch(self, batch_key: str) -> dict[str, Any]:
        receipt = self.ledger.retract_commit(batch_key)
        retracted_reducer = False
        snapshot_dict: dict[str, Any] | None = None
        if receipt.found and receipt.rule_version is not None:
            retracted_reducer, snap = self.reducer.retract_batch(receipt.rule_version, batch_key)
            rule = self.ledger.get_rule(receipt.rule_version)
            self._last_surge_by_version[receipt.rule_version] = self.surge_guard.evaluate_snapshot(
                snap,
                rule,
            )
            snapshot_dict = snap.to_dict()
        return {
            "receipt": receipt.to_dict(),
            "reducer_updated": retracted_reducer,
            "snapshot": snapshot_dict,
        }

    def rollback_rule(
        self,
        target_version: int,
        expected_active_revision: int | None = None,
    ) -> RuleRollbackOutcome:
        outcome = self.ledger.rollback_rule(
            target_version=target_version,
            expected_active_revision=expected_active_revision,
        )
        self.rake_accum.activate_version(outcome.active_rule.rule_version, reset_pending=True)
        return outcome

    def get_state_summary(self) -> dict[str, Any]:
        rule = self.active_rule()
        snap = self.reducer.snapshot(rule.rule_version)
        surge = self._last_surge_by_version.get(
            rule.rule_version,
            self.surge_guard.evaluate_snapshot(snap, rule),
        )
        latest_db_snap = self.ledger.get_latest_snapshot(rule.rule_version)
        return {
            "active_rule": rule.to_dict(),
            "watermark_ms": self._last_watermark_ms,
            "reduction_snapshot": snap.to_dict(),
            "surge_report": surge.to_dict(),
            "rake_accumulator": self.rake_accum.get_state(rule.rule_version).to_dict(),
            "latest_persisted_snapshot": latest_db_snap.to_dict() if latest_db_snap else None,
        }

    def get_audit_summary(self, limit: int = 30) -> dict[str, Any]:
        rule = self.active_rule()
        commits = self.ledger.list_commits(limit=limit, include_retracted=True)
        surge = self._last_surge_by_version.get(rule.rule_version)
        return {
            "active_rule_version": rule.rule_version,
            "journal_mode": self.ledger.journal_mode,
            "watermark_ms": self._last_watermark_ms,
            "commit_count": len(commits),
            "retracted_count": sum(1 for c in commits if c.status == "RETRACTED"),
            "quarantined_bays": list(surge.quarantined_bays) if surge else [],
            "commits": [c.to_dict() for c in commits],
        }

    def run_demo(self) -> dict[str, Any]:
        base_ts = 1_700_000_000_000
        batch_data = self.bench.generate_synthetic_readings(
            count=24,
            base_ts_ms=base_ts,
            seed=9917,
            include_faults=True,
        )
        batch_data.append(
            BayReading(
                sample_id="FUTURE-01",
                bay_id="BAY-01",
                panel_id="P-A",
                ts_ms=base_ts + 999_999,
                upstream_mm=1_850_600.0,
                downstream_mm=1_850_100.0,
                flow_cms=25.0,
            )
        )
        cycle = self.submit_batch(
            batch_key="demo-intake-001",
            readings=batch_data,
            watermark_ms=base_ts + 10_000,
        )
        parity: ParityVerificationReport = self.bench.verify_five_mode_parity(
            sample_count=24,
            micro_size=4,
        )
        return {
            "cycle": cycle.to_dict(),
            "parity": {
                "passed": parity.passed,
                "max_mean_delta": parity.max_mean_delta,
                "max_variance_delta": parity.max_variance_delta,
                "all_digests_match": parity.all_digests_match,
                "padding_zero_delta": parity.padding_zero_delta,
                "retraction_exact": parity.retraction_exact,
                "rollback_isolated": parity.rollback_isolated,
            },
        }

    def run_bench(self, items: int = 400, batches: int = 8) -> StreamingBenchReport:
        return self.bench.run_streaming_benchmark(total_items=items, batch_count=batches)

    def run_fault_replay(self) -> ParityVerificationReport:
        return self.bench.verify_five_mode_parity(sample_count=36, micro_size=5)

    def close(self) -> None:
        self.ledger.close()
