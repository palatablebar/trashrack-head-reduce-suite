"""Unit tests for durable commit-shard storage, eligibility verdicts and retention purge."""

from __future__ import annotations

from decimal import Decimal
import unittest

from trashrack_head_reduce.bay_panel_reducer.models import BayShardState
from trashrack_head_reduce.hydro_snap_ledger import (
    HydroSnapLedgerService,
    RetractionRejectedError,
)


def _shard(bay: str, count: int = 2, mean: str = "200.0") -> BayShardState:
    return BayShardState(
        bay_id=bay,
        active_count=count,
        weight_sum=Decimal(str(count)),
        mean_mm=Decimal(mean),
        m2_mm2=Decimal("1.5"),
        flow_sum_cms=Decimal("60"),
        alert_ratio_sum=Decimal("0.5"),
    )


class TestCommitShardLedger(unittest.TestCase):
    def setUp(self) -> None:
        self.ledger = HydroSnapLedgerService(":memory:")
        for idx, key in enumerate(("b0", "b1", "b2", "b3")):
            self.ledger.record_commit(
                batch_key=key,
                rule_version=1,
                watermark_ms=1000 + idx,
                accepted_count=2,
                masked_count=0,
                future_leaked_count=0,
                checkpoint_digest=f"dig-{idx}",
                bay_count=1,
                quarantined_bays=(),
                metrics={},
                payload={},
            )
            self.ledger.record_commit_shards(key, 1, idx, {f"BAY-0{idx + 1}": _shard(f"BAY-0{idx + 1}")})

    def tearDown(self) -> None:
        self.ledger.close()

    def test_shards_round_trip_exact_decimal_state(self) -> None:
        shards = self.ledger.get_commit_shards("b1")
        self.assertIsNotNone(shards)
        state = shards["BAY-02"]
        self.assertEqual(state.active_count, 2)
        self.assertEqual(state.mean_mm, Decimal("200.0"))
        self.assertEqual(state.m2_mm2, Decimal("1.5"))

    def test_empty_batch_persists_marker_but_returns_empty_shards(self) -> None:
        self.ledger.record_commit(
            "empty", 1, 9000, 0, 1, 0, "dig-e", 0, (), {}, {}
        )
        self.ledger.record_commit_shards("empty", 1, 99, {})
        self.assertEqual(self.ledger.get_commit_shards("empty"), {})
        # Marker row still proves durable retention for eligibility.
        self.assertTrue(self.ledger.check_retraction_eligibility("empty").shards_persisted)

    def test_replay_ordering_follows_commit_sequence(self) -> None:
        ordered = self.ledger.list_committed_shard_batches(rule_version=1)
        self.assertEqual([key for _, key, _, _ in ordered], ["b0", "b1", "b2", "b3"])
        self.assertEqual([seq for seq, _, _, _ in ordered], [0, 1, 2, 3])

    def test_retract_deletes_shards_and_blocks_replay_reentry(self) -> None:
        self.ledger.retract_commit("b2")
        self.assertIsNone(self.ledger.get_commit_shards("b2"))
        keys = [key for _, key, _, _ in self.ledger.list_committed_shard_batches()]
        self.assertNotIn("b2", keys)
        self.assertEqual(keys, ["b0", "b1", "b3"])

    def test_eligibility_lifecycle(self) -> None:
        self.assertEqual(
            self.ledger.check_retraction_eligibility("b0").reason, "retractable"
        )
        self.ledger.retract_commit("b0")
        self.assertTrue(
            self.ledger.check_retraction_eligibility("b0").already_retracted
        )
        self.assertEqual(
            self.ledger.check_retraction_eligibility("ghost").reason, "unknown_batch"
        )

    def test_purge_marks_batches_out_of_retention_without_touching_audit(self) -> None:
        purged = self.ledger.purge_shard_retention(keep_batches=2)
        self.assertEqual(purged, ["b0", "b1"])
        verdict = self.ledger.check_retraction_eligibility("b0")
        self.assertTrue(verdict.out_of_retention)
        self.assertFalse(verdict.retractable)
        # Audit row remains for forensics.
        self.assertEqual(self.ledger.get_commit("b0").status, "COMMITTED")
        with self.assertRaises(RetractionRejectedError):
            self.ledger.retract_commit_enforced("b0")
        # In-window batches still retract through the enforcing entry point.
        receipt = self.ledger.retract_commit_enforced("b3")
        self.assertTrue(receipt.found)
        self.assertFalse(receipt.already_retracted)

    def test_enforced_retract_is_idempotent_for_already_retracted(self) -> None:
        first = self.ledger.retract_commit_enforced("b1")
        second = self.ledger.retract_commit_enforced("b1")
        self.assertFalse(first.already_retracted)
        self.assertTrue(second.already_retracted)
        missing = self.ledger.retract_commit_enforced("never-existed")
        self.assertFalse(missing.found)


class TestRakeReplayRebuild(unittest.TestCase):
    def test_replay_reproduces_live_schedule_after_retraction(self) -> None:
        from trashrack_head_reduce.bay_panel_reducer import BayPanelReducerService
        from trashrack_head_reduce.debris_surge_guard import DebrisSurgeGuardService
        from trashrack_head_reduce.headloss_mask_norm import HeadlossMaskNormService
        from trashrack_head_reduce.hydro_snap_ledger import HydroRuleSpec
        from trashrack_head_reduce.intake_bay_loader import BayReading, IntakeBayLoaderService
        from trashrack_head_reduce.rake_cycle_accum import RakeCycleAccumulatorService

        loader, norm, guard = (
            IntakeBayLoaderService(),
            HeadlossMaskNormService(),
            DebrisSurgeGuardService(),
        )
        rule = HydroRuleSpec(rule_version=1)

        def frame(key: str, headloss: float):
            return norm.normalize_frame(
                loader.load_batch(
                    key,
                    [BayReading(f"{key}-s", "BAY-01", "P-A", 100, 1_850_000 + headloss, 1_850_000)],
                    watermark_ms=9999,
                ),
                rule,
            )

        # Live reference: three honest commits only.
        ref_reducer = BayPanelReducerService()
        ref_acc = RakeCycleAccumulatorService(1)
        cumulative: dict[str, object] = {}
        for key, hl in (("a", 200.0), ("c", 240.0), ("d", 260.0)):
            snap = ref_reducer.apply_frame(frame(key, hl))
            ref_acc.step_from_snapshot(snap, guard.evaluate_snapshot(snap, rule), rule)

        # Replay subject: four commits including a spiked batch b that is removed.
        sub_reducer = BayPanelReducerService()
        sub_acc = RakeCycleAccumulatorService(1)
        stored: list[tuple[str, dict]] = []
        for key, hl in (("a", 200.0), ("b", 900.0), ("c", 240.0), ("d", 260.0)):
            sub_reducer.apply_frame(frame(key, hl))
            stored.append((key, dict(sub_reducer.get_history_shards(1, key))))
        sub_acc.accumulate_micro_gradients(rule, {"BAY-01": 9.0}, 1.0)
        sub_acc.commit_step(rule)

        # Rebuild from corrected shard set (b removed) in canonical order.
        corrected = [(k, s) for k, s in stored if k != "b"]
        rebuilt_snap = sub_reducer.rebuild_version(1, corrected)
        sub_acc.reset_version_state(1)
        cumulative = {}
        last_surge = None
        for key, shards in corrected:
            for bay, shard in shards.items():
                cumulative[bay] = (
                    sub_reducer.merge_pair(cumulative[bay], shard) if bay in cumulative else shard
                )
            snap = sub_reducer.snapshot_from_states(1, dict(cumulative))
            surge = guard.evaluate_snapshot(snap, rule)
            sub_acc.replay_step_from_snapshot(snap, surge, rule)
            last_surge = surge
        self.assertEqual(rebuilt_snap.checkpoint_digest, ref_reducer.snapshot(1).checkpoint_digest)
        self.assertEqual(
            dict(sub_acc.get_state(1).schedule_vector),
            dict(ref_acc.get_state(1).schedule_vector),
        )
        self.assertEqual(sub_acc.get_state(1).step_index, 3)


if __name__ == "__main__":
    unittest.main()
