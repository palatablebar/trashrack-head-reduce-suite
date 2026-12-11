"""Unit tests for intake_bay_loader causal filtering, masking, and canonical ordering."""

from __future__ import annotations

from decimal import Decimal
import math
import unittest

from trashrack_head_reduce.intake_bay_loader import (
    BayReading,
    IntakeBayLoaderService,
    MaskReason,
)


class TestIntakeBayLoader(unittest.TestCase):
    def setUp(self) -> None:
        self.loader = IntakeBayLoaderService()

    def test_causal_watermark_fences_future_readings(self) -> None:
        readings = [
            BayReading("S1", "BAY-01", "P-A", 1000, 1850200.0, 1850000.0, 30.0),
            BayReading("S2", "BAY-01", "P-A", 1001, 1850500.0, 1850000.0, 30.0),
            BayReading("S3", "BAY-01", "P-A", 950, 1850150.0, 1850000.0, 28.0),
        ]
        frame = self.loader.load_batch("b-causal", readings, watermark_ms=1000)
        self.assertEqual(frame.active_count, 2)
        self.assertEqual(frame.future_leaked_ids, ("S2",))
        self.assertEqual([r.sample_id for r in frame.active_records()], ["S3", "S1"])

    def test_watermark_slack_propagated_from_rule(self) -> None:
        readings = [
            BayReading("S1", "BAY-01", "P-A", 1250, 1850200.0, 1850000.0, 25.0),
            BayReading("S2", "BAY-01", "P-A", 1600, 1850200.0, 1850000.0, 25.0),
        ]
        frame = self.loader.load_batch("b-slack", readings, watermark_ms=1000, watermark_slack_ms=300)
        self.assertEqual(frame.active_count, 1)
        self.assertEqual(frame.future_leaked_ids, ("S2",))

    def test_gate_closed_and_padding_masked_zero_values(self) -> None:
        readings = [
            BayReading("ACT", "BAY-01", "P-A", 100, 1850300.0, 1850000.0, 31.0),
            BayReading("GATE", "BAY-01", "P-A", 110, 1850900.0, 1850000.0, 0.0, gate_closed=True),
            BayReading("PAD", "BAY-01", "P-A", 999999, 1859999.0, 1850000.0, 88.0, is_padding=True),
        ]
        frame = self.loader.load_batch("b-mask", readings, watermark_ms=200)
        self.assertEqual(frame.active_count, 1)
        self.assertEqual(frame.masked_count, 2)
        by_id = {r.sample_id: r for r in frame.records}
        self.assertEqual(by_id["GATE"].mask_reason, MaskReason.GATE_CLOSED)
        self.assertEqual(by_id["GATE"].headloss_mm, Decimal("0"))
        self.assertEqual(by_id["PAD"].mask_reason, MaskReason.PADDING)
        self.assertEqual(by_id["PAD"].weight, Decimal("0"))

    def test_missing_sentinel_nan_inf_and_invalid_weight_masked(self) -> None:
        readings = [
            BayReading("NONE", "BAY-01", "P-A", 100, None, 1850000.0),
            BayReading("NAN", "BAY-01", "P-A", 101, math.nan, 1850000.0),
            BayReading("INF", "BAY-01", "P-A", 102, math.inf, 1850000.0),
            BayReading("SENT", "BAY-01", "P-A", 103, 0.0, 0.0, headloss_override_mm=-9999.0),
            BayReading("NEG_W", "BAY-01", "P-A", 104, 1850200.0, 1850000.0, weight=-1.0),
        ]
        frame = self.loader.load_batch("b-sent", readings, watermark_ms=200)
        self.assertEqual(frame.active_count, 0)
        self.assertEqual(frame.masked_count, 5)
        by_id = {r.sample_id: r for r in frame.records}
        self.assertEqual(by_id["SENT"].mask_reason, MaskReason.MISSING_SENTINEL)
        self.assertEqual(by_id["NEG_W"].mask_reason, MaskReason.INVALID_WEIGHT)

    def test_canonical_sorting_is_permutation_invariant(self) -> None:
        raw_a = [
            BayReading("S2", "BAY-02", "P-B", 200, 1850300.0, 1850000.0, 20.0),
            BayReading("S1", "BAY-01", "P-A", 100, 1850200.0, 1850000.0, 20.0),
            BayReading("S3", "BAY-01", "P-B", 150, 1850250.0, 1850000.0, 20.0),
        ]
        raw_b = list(reversed(raw_a))
        frame_a = self.loader.load_batch("b1", raw_a, watermark_ms=500)
        frame_b = self.loader.load_batch("b1", raw_b, watermark_ms=500)
        self.assertEqual(frame_a.records, frame_b.records)

    def test_duplicate_sample_ids_deduplicated_deterministically(self) -> None:
        readings = [
            BayReading("DUP-1", "BAY-01", "P-A", 100, 1850200.0, 1850000.0, 25.0),
            BayReading("DUP-1", "BAY-01", "P-A", 100, 1850200.0, 1850000.0, 25.0),
            BayReading("OK-1", "BAY-01", "P-A", 110, 1850220.0, 1850000.0, 26.0),
        ]
        frame = self.loader.load_batch("b-dup", readings, watermark_ms=500)
        self.assertEqual(frame.active_count, 2)
        self.assertEqual(frame.duplicate_ids, ("DUP-1",))

    def test_dict_ingestion_preserves_high_baseline_headloss(self) -> None:
        raw = [
            {
                "sample_id": "H1",
                "bay_id": "BAY-04",
                "panel_id": "P-C",
                "ts_ms": 500,
                "upstream_mm": 100_000_000.125,
                "downstream_mm": 100_000_000.0,
                "flow_cms": 40.5,
                "weight": 1.25,
            }
        ]
        frame = self.loader.load_batch("b-dict", raw, watermark_ms=500)
        self.assertEqual(frame.active_count, 1)
        self.assertAlmostEqual(float(frame.active_records()[0].headloss_mm), 0.125, places=12)


if __name__ == "__main__":
    unittest.main()
