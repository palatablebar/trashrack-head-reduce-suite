"""Unit tests for rack_equiv_bench five-mode parity verifier and tracemalloc benchmark."""

from __future__ import annotations

import unittest

from trashrack_head_reduce.rack_equiv_bench import RackEquivBenchService


class TestRackEquivBench(unittest.TestCase):
    def setUp(self) -> None:
        self.bench = RackEquivBenchService(tolerance=1e-12)

    def test_five_mode_parity_passes_all_modes_and_fault_checks(self) -> None:
        report = self.bench.verify_five_mode_parity(sample_count=24, micro_size=4, seed=9917)
        self.assertTrue(report.passed)
        self.assertTrue(report.all_digests_match)
        self.assertTrue(report.padding_zero_delta)
        self.assertTrue(report.retraction_exact)
        self.assertTrue(report.rollback_isolated)
        self.assertLessEqual(report.max_mean_delta, 1e-12)
        self.assertLessEqual(report.max_variance_delta, 1e-12)
        self.assertEqual(len(report.modes), 5)

    def test_parity_report_modes_cover_all_five_execution_shapes(self) -> None:
        report = self.bench.verify_five_mode_parity(sample_count=18, micro_size=3, seed=101)
        mode_names = {m.mode for m in report.modes}
        self.assertEqual(
            mode_names,
            {"full_batch", "micro_batch", "single_record", "shuffled", "sharded"},
        )
        for item in report.modes:
            self.assertTrue(item.digest_matches)
            self.assertEqual(item.total_active, 18)

    def test_synthetic_generator_is_deterministic_per_seed(self) -> None:
        a = self.bench.generate_synthetic_readings(count=12, seed=77, include_faults=True)
        b = self.bench.generate_synthetic_readings(count=12, seed=77, include_faults=True)
        self.assertEqual(a, b)
        self.assertEqual(len(a), 15)

    def test_streaming_benchmark_reports_positive_throughput_and_bounded_memory(self) -> None:
        rep = self.bench.run_streaming_benchmark(total_items=240, batch_count=6, seed=9917)
        self.assertEqual(rep.total_items, 240)
        self.assertEqual(rep.batch_count, 6)
        self.assertGreater(rep.items_per_sec, 0.0)
        self.assertGreaterEqual(rep.p95_batch_ms, 0.0)
        self.assertGreater(rep.peak_memory_kb, 0.0)
        self.assertEqual(rep.active_bays, 4)

    def test_streaming_memory_scales_linearly_without_quadratic_growth(self) -> None:
        small = self.bench.run_streaming_benchmark(total_items=160, batch_count=8, seed=11)
        large = self.bench.run_streaming_benchmark(total_items=640, batch_count=32, seed=11)
        # Bounded per-bay sufficient stats + bounded history keep peak memory well below quadratic (16x).
        self.assertLess(large.peak_memory_kb, max(small.peak_memory_kb * 6.0, 512.0))

    def test_parity_report_serialization_contains_expected_keys(self) -> None:
        report = self.bench.verify_five_mode_parity(sample_count=12, micro_size=4)
        data = report.to_dict()
        self.assertIn("reference_digest", data)
        self.assertIn("modes", data)
        self.assertTrue(data["passed"])

    def test_bench_report_serialization_contains_expected_keys(self) -> None:
        rep = self.bench.run_streaming_benchmark(total_items=80, batch_count=4)
        data = rep.to_dict()
        self.assertIn("peak_memory_kb", data)
        self.assertIn("p95_batch_ms", data)
        self.assertEqual(len(data["checkpoint_digest"]), 64)


if __name__ == "__main__":
    unittest.main()
