"""End-to-end tests for durable retraction, restart replay, idempotency and scope policy."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from trashrack_head_reduce.bay_panel_reducer import ShardMergePolicy
from trashrack_head_reduce.engine import RetractionPolicy, TrashrackAlignmentEngine
from trashrack_head_reduce.hydro_snap_ledger import RetractionRejectedError
from trashrack_head_reduce.http_api import TrashrackRouter


def reading(sid: str, bay: str, ts: int, headloss: float, flow: float = 30.0) -> dict:
    return {
        "sample_id": sid,
        "bay_id": bay,
        "panel_id": "P-A",
        "ts_ms": ts,
        "upstream_mm": 1_850_000.0 + headloss,
        "downstream_mm": 1_850_000.0,
        "flow_cms": flow,
    }


class TestRetractionCorrectionEngine(unittest.TestCase):
    def _engine(self, db_path: str = ":memory:", **kw) -> TrashrackAlignmentEngine:
        policy = ShardMergePolicy(max_commit_history=2)
        return TrashrackAlignmentEngine(db_path=db_path, policy=policy, **kw)

    def _honest_batch(self, idx: int) -> list[dict]:
        ts = 1000 + idx * 100 if idx < 3 else 6000 + idx * 100
        hl = 210.0 if idx >= 3 else None
        return [
            reading(f"N{idx}-{b}", f"BAY-0{b}", ts, (210.0 + b * 5) if hl is None else hl)
            for b in range(1, 4)
        ]

    def _build_with_false_alarm(self, db_path: str) -> TrashrackAlignmentEngine:
        engine = self._engine(db_path)
        for i in range(3):
            engine.submit_batch(f"normal-{i}", self._honest_batch(i), watermark_ms=10_000)
        engine.submit_batch(
            "false-alarm",
            [reading("FA-1", "BAY-01", 5000, 900.0), reading("FA-2", "BAY-02", 5000, 230.0)],
            watermark_ms=10_000,
        )
        for i in range(3, 6):
            engine.submit_batch(f"normal-{i}", self._honest_batch(i), watermark_ms=20_000)
        return engine

    def _reference_engine(self) -> TrashrackAlignmentEngine:
        ref = self._engine(":memory:")
        for i in range(6):
            ref.submit_batch(f"normal-{i}", self._honest_batch(i), watermark_ms=20_000)
        return ref

    def test_evicted_batch_retraction_matches_full_recompute(self) -> None:
        engine = self._build_with_false_alarm(":memory:")
        # The false-alarm batch has been evicted from the in-memory ring buffer.
        self.assertIsNone(engine.reducer.get_history_shards(1, "false-alarm"))
        self.assertTrue(engine.retraction_scope("false-alarm").retractable)
        before = engine.reducer.snapshot(1).bays["BAY-01"].mean_headloss_mm

        result = engine.retract_batch("false-alarm")
        self.assertTrue(result["reducer_updated"])
        after_snap = engine.reducer.snapshot(1)
        self.assertLess(after_snap.bays["BAY-01"].mean_headloss_mm, before)

        ref = self._reference_engine()
        self.assertEqual(after_snap.checkpoint_digest, ref.reducer.snapshot(1).checkpoint_digest)
        # Rake dispatch schedule is corrected together with pressure statistics.
        self.assertEqual(
            {k: round(v, 12) for k, v in engine.rake_accum.get_state(1).schedule_vector.items()},
            {k: round(v, 12) for k, v in ref.rake_accum.get_state(1).schedule_vector.items()},
        )
        engine.close()
        ref.close()

    def test_retried_retraction_never_double_subtracts(self) -> None:
        engine = self._build_with_false_alarm(":memory:")
        first = engine.retract_batch("false-alarm")
        digest_after_first = engine.reducer.snapshot(1).checkpoint_digest
        self.assertTrue(first["reducer_updated"])
        second = engine.retract_batch("false-alarm")
        self.assertTrue(second["receipt"]["already_retracted"])
        self.assertFalse(second["reducer_updated"])
        self.assertEqual(engine.reducer.snapshot(1).checkpoint_digest, digest_after_first)
        engine.close()

    def test_restart_replay_reproduces_corrected_state_and_schedule(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = str(Path(tmpdir) / "ledger.db")
            engine = self._build_with_false_alarm(db_file)
            engine.retract_batch("false-alarm")
            corrected_digest = engine.reducer.snapshot(1).checkpoint_digest
            corrected_schedule = dict(engine.rake_accum.get_state(1).schedule_vector)
            engine.close()

            restarted = self._engine(db_file)
            self.assertEqual(restarted.reducer.snapshot(1).checkpoint_digest, corrected_digest)
            self.assertEqual(
                dict(restarted.rake_accum.get_state(1).schedule_vector),
                corrected_schedule,
            )
            # Idempotency survives the restart.
            again = restarted.retract_batch("false-alarm")
            self.assertTrue(again["receipt"]["already_retracted"])
            self.assertEqual(restarted.reducer.snapshot(1).checkpoint_digest, corrected_digest)
            restarted.close()

    def test_late_valid_samples_remain_counted_after_correction(self) -> None:
        engine = self._build_with_false_alarm(":memory:")
        engine.retract_batch("false-alarm")
        engine.submit_batch(
            "late-valid",
            [reading("LATE-1", "BAY-03", 9000, 260.0)],
            watermark_ms=30_000,
        )
        snap = engine.reducer.snapshot(1)
        self.assertIn("BAY-03", snap.bays)
        ref = self._reference_engine()
        ref.submit_batch(
            "late-valid",
            [reading("LATE-1", "BAY-03", 9000, 260.0)],
            watermark_ms=30_000,
        )
        self.assertEqual(snap.checkpoint_digest, ref.reducer.snapshot(1).checkpoint_digest)
        engine.close()
        ref.close()

    def test_durable_retention_bound_defines_and_rejects_out_of_scope(self) -> None:
        engine = self._engine(
            ":memory:",
            retraction_policy=RetractionPolicy(in_memory_history=2, durable_shard_batches=3),
        )
        for i in range(5):
            engine.submit_batch(f"ret-{i}", [reading(f"R{i}", "BAY-01", 1000 + i, 300.0)], 9000)
        window = engine.retraction_window()
        self.assertEqual(window["durable_shard_batches_retained"], 3)
        self.assertEqual(window["durable_shard_batch_limit"], 3)

        old = engine.retraction_scope("ret-0")
        self.assertTrue(old.out_of_retention)
        self.assertFalse(old.retractable)
        with self.assertRaises(RetractionRejectedError):
            engine.retract_batch("ret-0")
        # Refusal must not produce a ledger/reducer mismatch.
        self.assertEqual(engine.ledger.get_commit("ret-0").status, "COMMITTED")

        recent = engine.retraction_scope("ret-4")
        self.assertEqual(recent.reason, "retractable")
        engine.retract_batch("ret-4")
        self.assertEqual(engine.ledger.get_commit("ret-4").status, "RETRACTED")
        engine.close()

    def test_unknown_batch_scope_and_http_semantics(self) -> None:
        engine = self._engine(":memory:")
        router = TrashrackRouter(engine)
        self.assertEqual(engine.retraction_scope("missing").reason, "unknown_batch")
        st_missing, _ = router.dispatch(
            "POST", "/api/v1/trashrack/retract", json.dumps({"batch_key": "missing"}).encode()
        )
        self.assertEqual(st_missing, 404)

        engine.submit_batch("k", [reading("K", "BAY-01", 100, 200.0)], 9000)
        engine.ledger.purge_shard_retention(keep_batches=0)
        st_conflict, body = router.dispatch(
            "POST", "/api/v1/trashrack/retract", json.dumps({"batch_key": "k"}).encode()
        )
        self.assertEqual(st_conflict, 409)
        self.assertEqual(body["error"], "retraction_out_of_retention")
        self.assertTrue(body["eligibility"]["out_of_retention"])

        st_window, window_body = router.dispatch("GET", "/api/v1/trashrack/retraction-scope")
        self.assertEqual(st_window, 200)
        self.assertIn("retraction_basis", window_body)
        engine.close()

    def test_rebuilt_state_independent_of_rebuild_technique(self) -> None:
        # Inverse retraction (fast path with durable shards) and whole-history replay
        # must converge on the identical digest.
        engine = self._build_with_false_alarm(":memory:")
        shards = engine.ledger.get_commit_shards("false-alarm")
        self.assertIsNotNone(shards)
        # Fast inverse path on a fresh reducer holding the same cumulative state.
        fast = self._build_with_false_alarm(":memory:")
        ok, fast_snap = fast.reducer.retract_batch_with_shards(1, "false-alarm", shards)
        self.assertTrue(ok)

        engine.retract_batch("false-alarm")
        self.assertEqual(fast_snap.checkpoint_digest, engine.reducer.snapshot(1).checkpoint_digest)
        engine.close()
        fast.close()


if __name__ == "__main__":
    unittest.main()
