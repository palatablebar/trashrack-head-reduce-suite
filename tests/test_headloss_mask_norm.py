"""Unit tests for headloss_mask_norm shifted-baseline and zero-variance guards."""

from __future__ import annotations

from decimal import Decimal
import unittest

from trashrack_head_reduce.headloss_mask_norm import HeadlossMaskNormService
from trashrack_head_reduce.hydro_snap_ledger import HydroRuleSpec
from trashrack_head_reduce.intake_bay_loader import BayReading, IntakeBayLoaderService


class TestHeadlossMaskNorm(unittest.TestCase):
    def setUp(self) -> None:
        self.loader = IntakeBayLoaderService()
        self.norm = HeadlossMaskNormService()
        self.rule = HydroRuleSpec(rule_version=1, headloss_alert_mm=400.0, min_variance_floor=1e-12)

    def test_high_baseline_offset_avoids_catastrophic_cancellation(self) -> None:
        base = 100_000_000.0
        readings = [
            BayReading("S1", "BAY-01", "P-A", 100, None, None, headloss_override_mm=base + 0.001),
            BayReading("S2", "BAY-01", "P-A", 110, None, None, headloss_override_mm=base + 0.002),
            BayReading("S3", "BAY-01", "P-A", 120, None, None, headloss_override_mm=base + 0.003),
        ]
        loaded = self.loader.load_batch("b-high", readings, watermark_ms=200)
        normed = self.norm.normalize_frame(loaded, self.rule)
        stats = normed.bay_stats["BAY-01"]
        expected_var = (2.0 * (0.001 ** 2)) / 3.0
        self.assertFalse(stats.zero_variance_guarded)
        self.assertAlmostEqual(float(stats.weighted_variance), expected_var, places=12)
        self.assertAlmostEqual(float(stats.weighted_mean_mm), base + 0.002, places=9)

    def test_zero_variance_bay_safely_guarded_without_div_zero(self) -> None:
        readings = [
            BayReading("S1", "BAY-01", "P-A", 100, 1850200.0, 1850000.0, 20.0),
            BayReading("S2", "BAY-01", "P-B", 110, 1850200.0, 1850000.0, 20.0),
        ]
        loaded = self.loader.load_batch("b-zero", readings, watermark_ms=200)
        normed = self.norm.normalize_frame(loaded, self.rule)
        stats = normed.bay_stats["BAY-01"]
        self.assertTrue(stats.zero_variance_guarded)
        self.assertFalse(stats.empty_bay)
        for rec in normed.active_readings():
            self.assertEqual(rec.z_score, Decimal("0"))

    def test_all_masked_empty_bay_returns_safe_zeros(self) -> None:
        readings = [
            BayReading("G1", "BAY-02", "P-A", 100, 1850500.0, 1850000.0, gate_closed=True),
            BayReading("P1", "BAY-02", "P-B", 110, 1850500.0, 1850000.0, is_padding=True),
        ]
        loaded = self.loader.load_batch("b-empty", readings, watermark_ms=200)
        normed = self.norm.normalize_frame(loaded, self.rule)
        stats = normed.bay_stats["BAY-02"]
        self.assertTrue(stats.empty_bay)
        self.assertTrue(stats.zero_variance_guarded)
        self.assertEqual(stats.active_count, 0)
        self.assertEqual(stats.masked_count, 2)
        self.assertEqual(stats.weighted_mean_mm, Decimal("0"))

    def test_padding_injection_contributes_strictly_zero_to_stats(self) -> None:
        clean = [
            BayReading("S1", "BAY-01", "P-A", 100, 1850100.0, 1850000.0, 20.0, weight=1.0),
            BayReading("S2", "BAY-01", "P-B", 110, 1850300.0, 1850000.0, 24.0, weight=3.0),
        ]
        with_pad = clean + [
            BayReading("PAD-1", "BAY-01", "P-C", 120, 1859999.0, 1850000.0, 999.0, weight=50.0, is_padding=True),
            BayReading("GATE-1", "BAY-01", "P-C", 130, 1858888.0, 1850000.0, 0.0, gate_closed=True),
        ]
        n_clean = self.norm.normalize_frame(self.loader.load_batch("c", clean, 200), self.rule)
        n_pad = self.norm.normalize_frame(self.loader.load_batch("p", with_pad, 200), self.rule)
        self.assertEqual(
            n_clean.bay_stats["BAY-01"].weighted_mean_mm,
            n_pad.bay_stats["BAY-01"].weighted_mean_mm,
        )
        self.assertEqual(
            n_clean.bay_stats["BAY-01"].weighted_variance,
            n_pad.bay_stats["BAY-01"].weighted_variance,
        )

    def test_weighted_moments_and_alert_ratio_respect_active_rule(self) -> None:
        readings = [
            BayReading("S1", "BAY-01", "P-A", 100, 1850200.0, 1850000.0, weight=1.0),
            BayReading("S2", "BAY-01", "P-B", 110, 1850600.0, 1850000.0, weight=3.0),
        ]
        rule_v2 = HydroRuleSpec(rule_version=2, headloss_alert_mm=200.0)
        loaded = self.loader.load_batch("b-w", readings, 200)
        normed = self.norm.normalize_frame(loaded, rule_v2)
        self.assertEqual(normed.rule_version, 2)
        self.assertAlmostEqual(float(normed.bay_stats["BAY-01"].weighted_mean_mm), 500.0, places=12)
        ratios = {r.sample_id: float(r.alert_ratio) for r in normed.active_readings()}
        self.assertAlmostEqual(ratios["S1"], 1.0, places=12)
        self.assertAlmostEqual(ratios["S2"], 3.0, places=12)

    def test_single_active_reading_sets_zero_variance_guard(self) -> None:
        readings = [BayReading("ONLY", "BAY-03", "P-A", 100, 1850250.0, 1850000.0)]
        normed = self.norm.normalize_frame(self.loader.load_batch("b-one", readings, 200), self.rule)
        stats = normed.bay_stats["BAY-03"]
        self.assertEqual(stats.active_count, 1)
        self.assertTrue(stats.zero_variance_guarded)
        self.assertAlmostEqual(float(stats.weighted_mean_mm), 250.0, places=12)

    def test_summary_dict_serializes_cleanly(self) -> None:
        readings = [
            BayReading("S1", "BAY-01", "P-A", 100, 1850120.0, 1850000.0),
            BayReading("S2", "BAY-01", "P-B", 110, 1850180.0, 1850000.0),
        ]
        normed = self.norm.normalize_frame(self.loader.load_batch("b-ser", readings, 200), self.rule)
        summary = normed.to_summary_dict()
        self.assertEqual(summary["rule_version"], 1)
        self.assertIn("BAY-01", summary["bays"])


if __name__ == "__main__":
    unittest.main()
