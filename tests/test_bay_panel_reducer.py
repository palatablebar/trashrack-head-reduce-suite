"""Unit tests for bay_panel_reducer Decimal-24 five-mode parity and retraction."""

from __future__ import annotations

import random
import unittest

from trashrack_head_reduce.bay_panel_reducer import BayPanelReducerService, ShardMergePolicy
from trashrack_head_reduce.headloss_mask_norm import HeadlossMaskNormService
from trashrack_head_reduce.hydro_snap_ledger import HydroRuleSpec
from trashrack_head_reduce.intake_bay_loader import BayReading, IntakeBayLoaderService


class TestBayPanelReducer(unittest.TestCase):
    def setUp(self) -> None:
        self.loader = IntakeBayLoaderService()
        self.norm = HeadlossMaskNormService()
        self.rule = HydroRuleSpec(rule_version=1)
        self.readings = [
            BayReading(
                sample_id=f"R-{i:03d}",
                bay_id=f"BAY-{(i % 3) + 1:02d}",
                panel_id=("P-A", "P-B", "P-C")[i % 3],
                ts_ms=1000 + i * 10,
                upstream_mm=1_850_000.0 + 140.0 + (i * 7.35),
                downstream_mm=1_850_000.0,
                flow_cms=28.0 + (i % 5) * 1.5,
                weight=0.75 + (i % 4) * 0.25,
            )
            for i in range(24)
        ]

    def _reduce_chunks(self, chunks: list[list[BayReading]]):
        reducer = BayPanelReducerService()
        for idx, chunk in enumerate(chunks):
            frame = self.norm.normalize_frame(
                self.loader.load_batch(f"c-{idx}", chunk, watermark_ms=999_999),
                self.rule,
            )
            reducer.apply_frame(frame)
        return reducer.snapshot(self.rule.rule_version)

    def test_single_micro_full_shuffled_parity_exact(self) -> None:
        full_snap = self._reduce_chunks([self.readings])
        single_snap = self._reduce_chunks([[r] for r in self.readings])
        micro_snap = self._reduce_chunks([self.readings[i : i + 5] for i in range(0, len(self.readings), 5)])
        shuffled = list(self.readings)
        random.Random(42).shuffle(shuffled)
        shuf_snap = self._reduce_chunks([shuffled])

        for candidate in (single_snap, micro_snap, shuf_snap):
            self.assertEqual(full_snap.checkpoint_digest, candidate.checkpoint_digest)
            for bay_id, ref in full_snap.bays.items():
                got = candidate.bays[bay_id]
                self.assertLess(abs(ref.mean_headloss_mm - got.mean_headloss_mm), 1e-12)
                self.assertLess(abs(ref.variance_mm2 - got.variance_mm2), 1e-12)

    def test_sharded_parallel_merge_matches_full_batch(self) -> None:
        full_snap = self._reduce_chunks([self.readings])
        reducer = BayPanelReducerService()
        shards = []
        for idx in range(0, len(self.readings), 6):
            frame = self.norm.normalize_frame(
                self.loader.load_batch(f"s-{idx}", self.readings[idx : idx + 6], watermark_ms=999_999),
                self.rule,
            )
            shards.append(reducer.build_shard_states(frame.readings))
        merged = reducer.merge_shard_maps(reversed(shards))
        sharded_snap = reducer.snapshot_from_states(self.rule.rule_version, merged, len(shards))
        self.assertEqual(full_snap.checkpoint_digest, sharded_snap.checkpoint_digest)

    def test_late_batch_retraction_restores_exact_pre_commit_state(self) -> None:
        reducer = BayPanelReducerService()
        f1 = self.norm.normalize_frame(
            self.loader.load_batch("b1", self.readings[:16], watermark_ms=999_999),
            self.rule,
        )
        snap1 = reducer.apply_frame(f1)
        f2 = self.norm.normalize_frame(
            self.loader.load_batch("b2-late", self.readings[16:], watermark_ms=999_999),
            self.rule,
        )
        snap2 = reducer.apply_frame(f2)
        self.assertNotEqual(snap1.checkpoint_digest, snap2.checkpoint_digest)

        ok, restored = reducer.retract_batch(self.rule.rule_version, "b2-late")
        self.assertTrue(ok)
        self.assertEqual(restored.checkpoint_digest, snap1.checkpoint_digest)
        for bay_id, ref in snap1.bays.items():
            self.assertLess(abs(ref.mean_headloss_mm - restored.bays[bay_id].mean_headloss_mm), 1e-12)
            self.assertLess(abs(ref.variance_mm2 - restored.bays[bay_id].variance_mm2), 1e-12)

    def test_duplicate_batch_key_is_idempotent_in_reducer(self) -> None:
        reducer = BayPanelReducerService()
        f1 = self.norm.normalize_frame(
            self.loader.load_batch("dup-key", self.readings[:8], watermark_ms=999_999),
            self.rule,
        )
        s1 = reducer.apply_frame(f1)
        s2 = reducer.apply_frame(f1)
        self.assertEqual(s1.total_active, s2.total_active)
        self.assertEqual(s1.checkpoint_digest, s2.checkpoint_digest)

    def test_bounded_history_eviction_caps_stored_commits(self) -> None:
        reducer = BayPanelReducerService(policy=ShardMergePolicy(max_commit_history=3))
        for idx in range(6):
            frame = self.norm.normalize_frame(
                self.loader.load_batch(f"k-{idx}", [self.readings[idx]], watermark_ms=999_999),
                self.rule,
            )
            snap = reducer.apply_frame(frame)
        self.assertEqual(snap.committed_batch_count, 3)
        ok_evicted, _ = reducer.retract_batch(self.rule.rule_version, "k-0")
        self.assertFalse(ok_evicted)
        ok_recent, _ = reducer.retract_batch(self.rule.rule_version, "k-5")
        self.assertTrue(ok_recent)

    def test_version_partitioning_isolates_rule_versions(self) -> None:
        reducer = BayPanelReducerService()
        f1 = self.norm.normalize_frame(
            self.loader.load_batch("v1-b", self.readings[:6], watermark_ms=999_999),
            HydroRuleSpec(rule_version=1),
        )
        f2 = self.norm.normalize_frame(
            self.loader.load_batch("v2-b", self.readings[6:10], watermark_ms=999_999),
            HydroRuleSpec(rule_version=2),
        )
        s1 = reducer.apply_frame(f1)
        s2 = reducer.apply_frame(f2)
        self.assertEqual(s1.total_active, 6)
        self.assertEqual(s2.total_active, 4)
        self.assertNotEqual(s1.checkpoint_digest, s2.checkpoint_digest)

    def test_retract_all_batches_clears_bays_cleanly(self) -> None:
        reducer = BayPanelReducerService()
        f1 = self.norm.normalize_frame(
            self.loader.load_batch("only", self.readings[:3], watermark_ms=999_999),
            self.rule,
        )
        reducer.apply_frame(f1)
        ok, empty_snap = reducer.retract_batch(self.rule.rule_version, "only")
        self.assertTrue(ok)
        self.assertEqual(empty_snap.total_active, 0)
        self.assertEqual(len(empty_snap.bays), 0)


if __name__ == "__main__":
    unittest.main()
