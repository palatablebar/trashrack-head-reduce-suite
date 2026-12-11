"""Unit tests for rake_cycle_accum micro-batch step equivalence, clipping, and version isolation."""

from __future__ import annotations

import math
import unittest

from trashrack_head_reduce.bay_panel_reducer import BayAggregateSummary, ReductionSnapshot
from trashrack_head_reduce.debris_surge_guard import DebrisSurgeGuardService
from trashrack_head_reduce.hydro_snap_ledger import HydroRuleSpec
from trashrack_head_reduce.rake_cycle_accum import (
    RakeCycleAccumulatorService,
    VersionFenceError,
)


class TestRakeCycleAccum(unittest.TestCase):
    def setUp(self) -> None:
        self.rule_v1 = HydroRuleSpec(rule_version=1, max_grad_norm=5.0, decay_rate=0.9)
        self.rule_v2 = HydroRuleSpec(rule_version=2, max_grad_norm=2.0, decay_rate=0.8)

    def test_micro_batch_accumulation_matches_full_batch_step_exactly(self) -> None:
        full_acc = RakeCycleAccumulatorService(initial_rule_version=1)
        micro_acc = RakeCycleAccumulatorService(initial_rule_version=1)

        parts = [
            ({"BAY-01": 1.25, "BAY-02": 0.75}, 1.0),
            ({"BAY-01": 2.10, "BAY-02": 1.40}, 2.0),
            ({"BAY-01": 0.65, "BAY-02": 0.85}, 1.0),
        ]
        total_g = {
            "BAY-01": sum(p[0]["BAY-01"] for p in parts),
            "BAY-02": sum(p[0]["BAY-02"] for p in parts),
        }
        total_w = sum(p[1] for p in parts)

        full_acc.accumulate_micro_gradients(self.rule_v1, total_g, micro_weight=total_w)
        full_upd = full_acc.commit_step(self.rule_v1)

        for g_map, w in parts:
            micro_acc.accumulate_micro_gradients(self.rule_v1, g_map, micro_weight=w)
        micro_upd = micro_acc.commit_step(self.rule_v1)

        self.assertAlmostEqual(full_upd.raw_grad_norm, micro_upd.raw_grad_norm, places=12)
        for bay_id in ("BAY-01", "BAY-02"):
            self.assertAlmostEqual(
                full_upd.schedule_vector[bay_id],
                micro_upd.schedule_vector[bay_id],
                places=12,
            )

    def test_l2_norm_clipping_caps_gradient_to_rule_limit(self) -> None:
        acc = RakeCycleAccumulatorService(initial_rule_version=1)
        acc.accumulate_micro_gradients(self.rule_v1, {"BAY-01": 6.0, "BAY-02": 8.0}, micro_weight=1.0)
        upd = acc.commit_step(self.rule_v1)
        self.assertTrue(upd.was_clipped)
        self.assertAlmostEqual(upd.raw_grad_norm, 10.0, places=12)
        self.assertAlmostEqual(upd.clipped_grad_norm, 5.0, places=12)
        norm_check = math.hypot(upd.applied_gradient["BAY-01"], upd.applied_gradient["BAY-02"])
        self.assertAlmostEqual(norm_check, 5.0, places=12)

    def test_exponential_decay_applies_across_consecutive_steps(self) -> None:
        acc = RakeCycleAccumulatorService(initial_rule_version=1)
        acc.accumulate_micro_gradients(self.rule_v1, {"BAY-01": 2.0}, micro_weight=1.0)
        upd1 = acc.commit_step(self.rule_v1)
        acc.accumulate_micro_gradients(self.rule_v1, {"BAY-01": 1.0}, micro_weight=1.0)
        upd2 = acc.commit_step(self.rule_v1)
        self.assertAlmostEqual(upd1.schedule_vector["BAY-01"], 2.0, places=12)
        self.assertAlmostEqual(upd2.schedule_vector["BAY-01"], 2.0 * 0.9 + 1.0, places=12)

    def test_stale_rule_version_mutation_rejected_by_version_fence(self) -> None:
        acc = RakeCycleAccumulatorService(initial_rule_version=1)
        acc.activate_version(2)
        with self.assertRaises(VersionFenceError):
            acc.accumulate_micro_gradients(self.rule_v1, {"BAY-01": 1.0})
        with self.assertRaises(VersionFenceError):
            acc.commit_step(self.rule_v1)

    def test_version_switch_and_rollback_physically_isolate_accumulators(self) -> None:
        acc = RakeCycleAccumulatorService(initial_rule_version=1)
        acc.accumulate_micro_gradients(self.rule_v1, {"BAY-01": 3.0}, micro_weight=1.0)
        acc.commit_step(self.rule_v1)
        # Add pending gradients on v1 before switching to v2.
        acc.accumulate_micro_gradients(self.rule_v1, {"BAY-01": 9.0}, micro_weight=1.0)

        acc.activate_version(2, reset_pending=True)
        self.assertEqual(acc.get_state(2).step_index, 0)
        self.assertEqual(acc.get_state(2).schedule_vector, {})
        acc.accumulate_micro_gradients(self.rule_v2, {"BAY-01": 1.0}, micro_weight=1.0)
        upd_v2 = acc.commit_step(self.rule_v2)
        self.assertAlmostEqual(upd_v2.schedule_vector["BAY-01"], 1.0, places=12)

        # Rolling back to v1 resets stale pending gradients while preserving v1 committed schedule.
        acc.activate_version(1, reset_pending=True)
        st_v1 = acc.get_state(1)
        self.assertEqual(st_v1.step_index, 1)
        self.assertEqual(float(st_v1.pending_weight), 0.0)
        self.assertAlmostEqual(float(st_v1.schedule_vector["BAY-01"]), 3.0, places=12)

    def test_quarantined_bay_receives_zero_derived_gradient(self) -> None:
        snap = ReductionSnapshot(
            rule_version=1,
            total_active=20,
            bays={
                "BAY-01": BayAggregateSummary("BAY-01", 5, 5.0, 200.0, 4.0, 32.0, 0.5),
                "BAY-02": BayAggregateSummary("BAY-02", 5, 5.0, 205.0, 4.0, 32.0, 0.51),
                "BAY-03": BayAggregateSummary("BAY-03", 5, 5.0, 210.0, 4.0, 32.0, 0.52),
                "BAY-04": BayAggregateSummary("BAY-04", 5, 5.0, 990.0, 50.0, 5.0, 2.4),
            },
            checkpoint_digest="xyz",
            committed_batch_count=1,
        )
        surge = DebrisSurgeGuardService().evaluate_snapshot(snap, self.rule_v1)
        acc = RakeCycleAccumulatorService(initial_rule_version=1)
        upd = acc.step_from_snapshot(snap, surge, self.rule_v1)
        self.assertIn("BAY-04", surge.quarantined_bays)
        self.assertEqual(upd.applied_gradient["BAY-04"], 0.0)
        self.assertGreater(upd.applied_gradient["BAY-01"], 0.0)

    def test_zero_pending_weight_commit_advances_step_with_decay_only(self) -> None:
        acc = RakeCycleAccumulatorService(initial_rule_version=1)
        acc.accumulate_micro_gradients(self.rule_v1, {"BAY-01": 4.0}, micro_weight=1.0)
        acc.commit_step(self.rule_v1)
        upd2 = acc.commit_step(self.rule_v1)
        self.assertEqual(upd2.step_index, 2)
        self.assertFalse(upd2.was_clipped)
        self.assertAlmostEqual(upd2.schedule_vector["BAY-01"], 3.6, places=12)


if __name__ == "__main__":
    unittest.main()
