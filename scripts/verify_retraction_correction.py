"""Adversarial verification of retraction correction, restart replay, idempotency and scope."""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from trashrack_head_reduce.bay_panel_reducer import ShardMergePolicy
from trashrack_head_reduce.engine import RetractionPolicy, TrashrackAlignmentEngine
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


def fresh_engine(db_path: str, **kw) -> TrashrackAlignmentEngine:
    # Tiny in-memory ring so eviction happens quickly; durable shards keep correction alive.
    policy = ShardMergePolicy(max_commit_history=2)
    return TrashrackAlignmentEngine(db_path=db_path, policy=policy, **kw)


def assert_equal(label: str, got, expected) -> None:
    status = "OK " if got == expected else "FAIL"
    print(f"[{status}] {label}: got={got!r} expected={expected!r}")
    assert got == expected, label


def main() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        db_file = str(Path(tmpdir) / "ledger.db")

        # ---------------------------------------------------------------
        # Scenario A: ring-buffer eviction (shift change) then retraction.
        # ---------------------------------------------------------------
        engine = fresh_engine(db_file)
        router = TrashrackRouter(engine)
        # Three honest batches with normal headloss.
        for i in range(3):
            engine.submit_batch(
                f"normal-{i}",
                [reading(f"N{i}-{b}", f"BAY-0{b}", 1000 + i * 100, 210.0 + b * 5) for b in range(1, 4)],
                watermark_ms=10_000,
            )
        # One false-alarm batch with huge headloss on BAY-01.
        engine.submit_batch(
            "false-alarm",
            [reading("FA-1", "BAY-01", 5000, 900.0), reading("FA-2", "BAY-02", 5000, 230.0)],
            watermark_ms=10_000,
        )
        # Enough later batches to evict the false-alarm shards from the in-memory ring.
        for i in range(3, 6):
            engine.submit_batch(
                f"normal-{i}",
                [reading(f"N{i}-{b}", f"BAY-0{b}", 6000 + i * 100, 215.0) for b in range(1, 4)],
                watermark_ms=20_000,
            )

        in_memory = engine.reducer.get_history_shards(1, "false-alarm")
        assert_equal("false-alarm evicted from in-memory ring", in_memory, None)
        scope = engine.retraction_scope("false-alarm")
        assert_equal("evicted batch still retractable via durable shards", scope.retractable, True)

        before_mean = engine.reducer.snapshot(1).bays["BAY-01"].mean_headloss_mm
        before_sched = dict(engine.rake_accum.get_state(1).schedule_vector)
        print(f"[info] BAY-01 mean before retract = {before_mean:.4f}")

        result = engine.retract_batch("false-alarm")
        assert_equal("retract applied via rebuild", result["reducer_updated"], True)
        after_mean = engine.reducer.snapshot(1).bays["BAY-01"].mean_headloss_mm
        after_sched = dict(engine.rake_accum.get_state(1).schedule_vector)
        print(f"[info] BAY-01 mean after  retract = {after_mean:.4f}")
        assert after_mean < before_mean, "headloss must drop after removing inflated batch"

        # Reference engine: ingest the honest batches only (full recompute baseline).
        ref = fresh_engine(":memory:")
        for i in range(6):
            ref.submit_batch(
                f"normal-{i}",
                [
                    reading(
                        f"N{i}-{b}", f"BAY-0{b}",
                        (1000 + i * 100) if i < 3 else (6000 + i * 100),
                        (210.0 + b * 5) if i < 3 else 215.0,
                    )
                    for b in range(1, 4)
                ],
                watermark_ms=20_000,
            )
        ref_snap = ref.reducer.snapshot(1)
        got_snap = engine.reducer.snapshot(1)
        assert_equal(
            "pressure digest equals full recompute without false batch",
            got_snap.checkpoint_digest,
            ref_snap.checkpoint_digest,
        )
        assert_equal(
            "rake schedule equals full recompute without false batch",
            {k: round(v, 12) for k, v in after_sched.items()},
            {k: round(v, 12) for k, v in ref.rake_accum.get_state(1).schedule_vector.items()},
        )
        assert before_sched != after_sched, "rake schedule must be refreshed on retraction"

        # ---------------------------------------------------------------
        # Scenario B: retried retraction is idempotent (no double subtract).
        # ---------------------------------------------------------------
        retry = engine.retract_batch("false-alarm")
        assert_equal("retry reports already_retracted", retry["receipt"]["already_retracted"], True)
        assert_equal("retry does not mutate stats", retry["reducer_updated"], False)
        assert_equal(
            "digest stable across retried retraction",
            engine.reducer.snapshot(1).checkpoint_digest,
            got_snap.checkpoint_digest,
        )

        # ---------------------------------------------------------------
        # Scenario C: process restart (new engine, same SQLite file).
        # ---------------------------------------------------------------
        engine.close()
        restarted = fresh_engine(db_file)
        rest_snap = restarted.reducer.snapshot(1)
        assert_equal(
            "restart rebuild excludes retracted batch (same digest)",
            rest_snap.checkpoint_digest,
            ref_snap.checkpoint_digest,
        )
        assert_equal(
            "restart rebuilds rake schedule identically",
            {k: round(v, 12) for k, v in restarted.rake_accum.get_state(1).schedule_vector.items()},
            {k: round(v, 12) for k, v in ref.rake_accum.get_state(1).schedule_vector.items()},
        )
        # Retracting again after restart still cannot double-subtract.
        again = restarted.retract_batch("false-alarm")
        assert_equal("post-restart retry stays idempotent", again["receipt"]["already_retracted"], True)

        # Late valid sample in a separate batch is still counted after correction.
        restarted.submit_batch(
            "late-valid",
            [reading("LATE-1", "BAY-03", 9000, 260.0)],
            watermark_ms=30_000,
        )
        late_snap = restarted.reducer.snapshot(1)
        assert_equal("late valid sample is counted post-correction", "BAY-03" in late_snap.bays, True)

        # ---------------------------------------------------------------
        # Scenario D: bounded durable retention defines the retraction scope.
        # ---------------------------------------------------------------
        bounded = fresh_engine(
            ":memory:",
            retraction_policy=RetractionPolicy(in_memory_history=2, durable_shard_batches=3),
        )
        keys = [f"ret-{i}" for i in range(5)]
        for i, key in enumerate(keys):
            bounded.submit_batch(key, [reading(f"R{i}", "BAY-01", 1000 + i, 300.0 + i)], 9000)
        window = bounded.retraction_window()
        assert_equal("durable window occupancy is bounded", window["durable_shard_batches_retained"], 3)
        old_scope = bounded.retraction_scope("ret-0")
        assert_equal("oldest batch fell out of retention", old_scope.out_of_retention, True)
        assert_equal("out-of-window batch not retractable", old_scope.retractable, False)
        try:
            bounded.retract_batch("ret-0")
            raise AssertionError("expected RetractionRejectedError")
        except Exception as exc:  # noqa: BLE001
            assert "retraction window" in str(exc), str(exc)
            print("[OK ] out-of-retention retraction rejected explicitly:", type(exc).__name__)
        # Ledger row remains COMMITTED (no partial correction), stats untouched.
        assert_equal(
            "rejected retraction leaves commit status intact",
            bounded.ledger.get_commit("ret-0").status,
            "COMMITTED",
        )
        recent_scope = bounded.retraction_scope("ret-4")
        assert_equal("recent batch remains retractable", recent_scope.reason, "retractable")
        bounded.retract_batch("ret-4")
        assert_equal(
            "in-window retraction succeeds under bounded policy",
            bounded.ledger.get_commit("ret-4").status,
            "RETRACTED",
        )

        # Unknown batch scope and HTTP semantics.
        unknown = bounded.retraction_scope("does-not-exist")
        assert_equal("unknown batch reason", unknown.reason, "unknown_batch")
        st, body = TrashrackRouter(bounded).dispatch(
            "POST",
            "/api/v1/trashrack/retract",
            json.dumps({"batch_key": "ret-0"}).encode(),
        )
        assert_equal("HTTP 409 for out-of-retention retraction", st, 409)
        st_scope, body_scope = TrashrackRouter(bounded).dispatch(
            "GET", "/api/v1/trashrack/retraction-scope?batch_key=ret-4"
        )
        assert_equal("scope endpoint reachable", st_scope, 200)
        assert_equal("scope endpoint reports already_retracted", body_scope["eligibility"]["reason"], "already_retracted")

        bounded.close()
        ref.close()
        restarted.close()

    print("\nALL SCENARIOS PASSED")


if __name__ == "__main__":
    main()
