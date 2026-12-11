"""Unit tests for debris_surge_guard overflow-safe weighting and outlier quarantine."""

from __future__ import annotations

import math
import unittest

from trashrack_head_reduce.bay_panel_reducer import BayAggregateSummary, ReductionSnapshot
from trashrack_head_reduce.debris_surge_guard import DebrisSurgeGuardService
from trashrack_head_reduce.hydro_snap_ledger import HydroRuleSpec


class TestDebrisSurgeGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.guard = DebrisSurgeGuardService()
        self.rule = HydroRuleSpec(rule_version=1, headloss_alert_mm=400.0, surge_temperature=1.0, surge_z_limit=2.5)

    def test_extreme_positive_scores_avoid_overflow(self) -> None:
        weights = self.guard.normalize_surge_weights(
            {"BAY-01": 1000.0, "BAY-02": 1002.0, "BAY-03": 999.0},
            temperature=1.0,
        )
        for val in weights.values():
            self.assertTrue(math.isfinite(val))
            self.assertGreaterEqual(val, 0.0)
        self.assertAlmostEqual(sum(weights.values()), 1.0, places=12)
        self.assertGreater(weights["BAY-02"], weights["BAY-01"])

    def test_extreme_negative_scores_avoid_underflow_nan(self) -> None:
        weights = self.guard.normalize_surge_weights(
            {"BAY-01": -1000.0, "BAY-02": -998.0, "BAY-03": -1005.0},
            temperature=0.5,
        )
        for val in weights.values():
            self.assertTrue(math.isfinite(val))
        self.assertAlmostEqual(sum(weights.values()), 1.0, places=12)
        self.assertGreater(weights["BAY-02"], weights["BAY-03"])

    def test_masked_bays_receive_strictly_zero_weight(self) -> None:
        weights = self.guard.normalize_surge_weights(
            {"BAY-01": 10.0, "BAY-02": 1000.0, "BAY-03": 12.0},
            temperature=1.0,
            active_mask={"BAY-01": True, "BAY-02": False, "BAY-03": True},
        )
        self.assertEqual(weights["BAY-02"], 0.0)
        self.assertAlmostEqual(weights["BAY-01"] + weights["BAY-03"], 1.0, places=12)

    def test_all_masked_bays_return_zero_weights_without_error(self) -> None:
        weights = self.guard.normalize_surge_weights(
            {"BAY-01": 50.0, "BAY-02": -50.0},
            active_mask={"BAY-01": False, "BAY-02": False},
        )
        self.assertEqual(weights, {"BAY-01": 0.0, "BAY-02": 0.0})

    def test_outlier_bay_quarantined_and_excluded_from_normal_weights(self) -> None:
        snap = ReductionSnapshot(
            rule_version=1,
            total_active=20,
            bays={
                "BAY-01": BayAggregateSummary("BAY-01", 5, 5.0, 180.0, 4.0, 35.0, 0.45),
                "BAY-02": BayAggregateSummary("BAY-02", 5, 5.0, 185.0, 5.0, 34.0, 0.46),
                "BAY-03": BayAggregateSummary("BAY-03", 5, 5.0, 190.0, 4.5, 36.0, 0.47),
                "BAY-04": BayAggregateSummary("BAY-04", 5, 5.0, 950.0, 120.0, 8.0, 2.375),
            },
            checkpoint_digest="abc",
            committed_batch_count=1,
        )
        report = self.guard.evaluate_snapshot(snap, self.rule)
        self.assertEqual(report.quarantined_bays, ("BAY-04",))
        self.assertTrue(report.assessments["BAY-04"].quarantined)
        self.assertEqual(report.assessments["BAY-04"].normalized_weight, 0.0)
        self.assertAlmostEqual(report.weight_sum, 1.0, places=12)

    def test_rule_temperature_and_z_limit_propagation_changes_report(self) -> None:
        snap = ReductionSnapshot(
            rule_version=2,
            total_active=12,
            bays={
                "BAY-01": BayAggregateSummary("BAY-01", 4, 4.0, 200.0, 2.0, 30.0, 0.5),
                "BAY-02": BayAggregateSummary("BAY-02", 4, 4.0, 260.0, 2.0, 30.0, 0.65),
                "BAY-03": BayAggregateSummary("BAY-03", 4, 4.0, 310.0, 2.0, 30.0, 0.77),
            },
            checkpoint_digest="def",
            committed_batch_count=1,
        )
        r_warm = self.guard.evaluate_snapshot(snap, HydroRuleSpec(rule_version=1, surge_temperature=2.0))
        r_cold = self.guard.evaluate_snapshot(snap, HydroRuleSpec(rule_version=2, surge_temperature=0.25))
        self.assertGreater(
            r_cold.assessments["BAY-03"].normalized_weight,
            r_warm.assessments["BAY-03"].normalized_weight,
        )

    def test_empty_snapshot_returns_empty_report_cleanly(self) -> None:
        empty_snap = ReductionSnapshot(1, 0, {}, "empty", 0)
        report = self.guard.evaluate_snapshot(empty_snap, self.rule)
        self.assertEqual(report.quarantined_bays, ())
        self.assertEqual(report.weight_sum, 0.0)
        self.assertEqual(report.max_raw_score, 0.0)


if __name__ == "__main__":
    unittest.main()
