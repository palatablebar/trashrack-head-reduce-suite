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
    RetractionEligibility,
    RetractionRejectedError,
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
class RetractionPolicy:
    """Bounded-memory policy defining the provable retraction window.

    Two independent bounds are maintained, satisfying both correction reach and
    flood-season cost constraints:

    - ``in_memory_history`` : per-version ring-buffer size for the reducer's live
      inverse-retraction path. Bounds steady-state memory regardless of uptime.
    - ``durable_shard_batches`` : number of batches whose compact Decimal sufficient
      statistics are retained in SQLite. Bounds durable storage; older audit rows remain
      but lose exact-retraction eligibility (reported as ``out_of_retention``).
      ``None`` means retain durable shards indefinitely (bounded implicitly by disk).
    """

    in_memory_history: int = 256
    durable_shard_batches: int | None = None

    def normalized(self) -> "RetractionPolicy":
        if self.in_memory_history < 1:
            raise ValueError("in_memory_history must be >= 1")
        if self.durable_shard_batches is not None and self.durable_shard_batches < 1:
            raise ValueError("durable_shard_batches must be >= 1 or None")
        return self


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
        retraction_policy: RetractionPolicy | None = None,
        replay_on_start: bool = True,
    ) -> None:
        self.retraction_policy = (retraction_policy or RetractionPolicy()).normalized()
        merge_policy = policy or ShardMergePolicy(
            max_commit_history=self.retraction_policy.in_memory_history
        )
        self.ledger = HydroSnapLedgerService(db_path=db_path)
        self.loader = IntakeBayLoaderService()
        self.normalizer = HeadlossMaskNormService()
        self.reducer = BayPanelReducerService(policy=merge_policy)
        self.surge_guard = DebrisSurgeGuardService()
        active_rule = self.ledger.get_active_rule()
        self.rake_accum = RakeCycleAccumulatorService(
            initial_rule_version=active_rule.rule_version
        )
        self.bench = RackEquivBenchService()
        self._last_watermark_ms = 0
        self._last_surge_by_version: dict[int, SurgeGuardReport] = {}
        self._next_seq_no = 0
        if replay_on_start:
            self.rebuild_from_ledger()

    # ------------------------------------------------------------------
    # Durable replay / restart recovery
    # ------------------------------------------------------------------
    def rebuild_from_ledger(self) -> dict[str, Any]:
        """Rebuilds reducer stats and rake schedules solely from durable ledger shards.

        This is the single correction-and-recovery primitive: every committed batch
        whose shard evidence is still retained is replayed through the exact same
        associative merge, surge evaluation, gradient, clip and decay operators used by
        live ingestion. Retracted batches carry no shard rows and are therefore
        automatically excluded, making the rebuilt state identical to a full
        recomputation over the corrected commit set — across shift changes and restarts.
        """
        durable_batches = self.ledger.list_committed_shard_batches()
        versions = sorted({ver for _, _, ver, _ in durable_batches})
        # Also clear any version that currently holds in-memory state but lost all
        # durable batches (e.g. the only remaining batch was just retracted), otherwise
        # stale pressure statistics would survive a correction.
        versions = sorted(set(versions) | set(self.reducer.version_keys()))
        for version in versions:
            rule = self.ledger.get_rule(version)
            ordered = [
                (batch_key, shards)
                for _, batch_key, ver, shards in durable_batches
                if ver == version
            ]
            self.reducer.rebuild_version(version, ordered)

            # Replay per-batch cumulative snapshots so clip/decay sequence is reproduced.
            self.rake_accum.reset_version_state(version)
            cumulative: dict[str, Any] = {}
            last_surge: SurgeGuardReport | None = None
            for batch_key, shards in ordered:
                for bay_id, shard in shards.items():
                    if bay_id in cumulative:
                        cumulative[bay_id] = self.reducer.merge_pair(cumulative[bay_id], shard)
                    else:
                        cumulative[bay_id] = shard
                snap = self.reducer.snapshot_from_states(version, dict(cumulative))
                surge = self.surge_guard.evaluate_snapshot(snap, rule)
                self.rake_accum.replay_step_from_snapshot(snap, surge, rule)
                last_surge = surge
            final_snap = self.reducer.snapshot(version)
            self._last_surge_by_version[version] = (
                last_surge
                if last_surge is not None
                else self.surge_guard.evaluate_snapshot(final_snap, rule)
            )

        self._next_seq_no = max(
            (seq for seq, _, _, _ in durable_batches),
            default=-1,
        ) + 1
        latest_watermark = 0
        for commit in self.ledger.list_commits(limit=500, include_retracted=True):
            latest_watermark = max(latest_watermark, commit.watermark_ms)
        self._last_watermark_ms = latest_watermark
        return {
            "replayed_batch_count": len(durable_batches),
            "replayed_versions": versions,
            "next_seq_no": self._next_seq_no,
        }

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
        # Durable idempotency check: authoritative even across restarts and beyond any
        # in-memory window, so replays never double-count and retracted keys are visible.
        existing = self.ledger.get_commit(batch_key)
        if existing is not None:
            prev = existing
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
        # Persist exact sufficient-statistic shards as the durable retraction evidence.
        # Always write (even an empty-marker row for fully masked batches) so eligibility,
        # retention ordering, and replay stay well defined for every committed batch.
        batch_shards = self.reducer.get_history_shards(rule.rule_version, batch_key) or {}
        self.ledger.record_commit_shards(
            batch_key=batch_key,
            rule_version=rule.rule_version,
            seq_no=self._next_seq_no,
            shards=batch_shards,
        )
        self._next_seq_no += 1
        self._enforce_durable_retention()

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

    def _enforce_durable_retention(self) -> list[str]:
        bound = self.retraction_policy.durable_shard_batches
        if bound is None:
            return []
        return self.ledger.purge_shard_retention(keep_batches=bound)

    # ------------------------------------------------------------------
    # Retraction scope and correction
    # ------------------------------------------------------------------
    def retraction_scope(self, batch_key: str) -> RetractionEligibility:
        """Returns the durable, restart-safe eligibility verdict for one batch key."""
        return self.ledger.check_retraction_eligibility(batch_key)

    def retraction_window(self) -> dict[str, Any]:
        """Describes the configured retraction window and current durable occupancy."""
        policy = self.retraction_policy
        durable_count = self.ledger.count_shard_batches()
        return {
            "in_memory_history_per_version": policy.in_memory_history,
            "durable_shard_batch_limit": policy.durable_shard_batches,
            "durable_shard_batches_retained": durable_count,
            "retraction_basis": (
                "A batch is retractable exactly while its Decimal sufficient-statistic"
                " shards are retained durably; in-memory eviction never blocks retraction,"
                " and retention-purged batches are rejected instead of partially corrected."
            ),
        }

    def retract_batch(self, batch_key: str) -> dict[str, Any]:
        """Idempotently retracts a batch and forces whole-history equivalent correction.

        Correction guarantee: after the ledger marks the batch RETRACTED, both the
        per-bay pressure statistics and the rake dispatch schedule are rebuilt by
        replaying every still-retained committed batch in canonical order. The result is
        identical to never having ingested the retracted batch (full recompute parity),
        while late valid samples carried by other batches remain counted. A repeated
        retraction returns the already-retracted receipt without any second subtraction.
        """
        eligibility = self.ledger.check_retraction_eligibility(batch_key)
        if not eligibility.found:
            return {
                "receipt": {
                    "batch_key": batch_key,
                    "found": False,
                    "already_retracted": False,
                    "rule_version": None,
                    "retracted_at_ms": None,
                },
                "eligibility": eligibility.to_dict(),
                "reducer_updated": False,
                "snapshot": None,
                "rebuild": None,
            }
        if eligibility.already_retracted:
            commit = self.ledger.get_commit(batch_key)
            return {
                "receipt": {
                    "batch_key": batch_key,
                    "found": True,
                    "already_retracted": True,
                    "rule_version": eligibility.rule_version,
                    "retracted_at_ms": commit.retracted_at_ms if commit else None,
                },
                "eligibility": eligibility.to_dict(),
                "reducer_updated": False,
                "snapshot": self.reducer.snapshot(
                    eligibility.rule_version  # type: ignore[arg-type]
                ).to_dict(),
                "rebuild": None,
            }
        if eligibility.out_of_retention:
            # Explicit refusal: never mark the ledger retracted without provable correction.
            raise RetractionRejectedError(
                f"batch_key {batch_key!r} is outside the retraction window"
                f" ({self.retraction_window()})"
            )

        receipt = self.ledger.retract_commit_enforced(batch_key)
        # Authoritative correction path: replay durable evidence excluding the retracted
        # batch, restoring bay pressure, surge weights and rake schedule together.
        rebuild_info = self.rebuild_from_ledger()
        target_version = receipt.rule_version
        snap = (
            self.reducer.snapshot(target_version)
            if target_version is not None
            else self.reducer.snapshot(self.active_rule().rule_version)
        )
        return {
            "receipt": receipt.to_dict(),
            "eligibility": eligibility.to_dict(),
            "reducer_updated": True,
            "snapshot": snap.to_dict(),
            "rebuild": rebuild_info,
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
            "retraction_window": self.retraction_window(),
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
            "retraction_window": self.retraction_window(),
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
