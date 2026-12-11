"""Unit tests for hydro_snap_ledger SQLite WAL optimistic locks, idempotency, and rollback."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from trashrack_head_reduce.hydro_snap_ledger import (
    HydroRuleSpec,
    HydroSnapLedgerService,
    OptimisticLockError,
    RuleNotFoundError,
)


class TestHydroSnapLedger(unittest.TestCase):
    def test_file_backed_ledger_enables_wal_and_seeds_rules(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = str(Path(tmpdir) / "ledger.db")
            ledger = HydroSnapLedgerService(db_file)
            try:
                self.assertEqual(ledger.journal_mode, "wal")
                active = ledger.get_active_rule()
                self.assertEqual(active.rule_version, 1)
                self.assertEqual(len(ledger.list_rules()), 2)
            finally:
                ledger.close()

    def test_optimistic_lock_update_increments_revision_and_blocks_stale_write(self) -> None:
        ledger = HydroSnapLedgerService(":memory:")
        try:
            r1 = ledger.get_rule(1)
            updated = ledger.update_rule_optimistic(
                HydroRuleSpec(rule_version=1, headloss_alert_mm=480.0),
                expected_revision=r1.revision,
            )
            self.assertEqual(updated.revision, r1.revision + 1)
            self.assertEqual(updated.headloss_alert_mm, 480.0)
            with self.assertRaises(OptimisticLockError):
                ledger.update_rule_optimistic(
                    HydroRuleSpec(rule_version=1, headloss_alert_mm=500.0),
                    expected_revision=r1.revision,
                )
        finally:
            ledger.close()

    def test_idempotent_batch_commit_prevents_duplicate_insert(self) -> None:
        ledger = HydroSnapLedgerService(":memory:")
        try:
            r1 = ledger.record_commit(
                batch_key="batch-001",
                rule_version=1,
                watermark_ms=1000,
                accepted_count=12,
                masked_count=2,
                future_leaked_count=1,
                checkpoint_digest="dig-a",
                bay_count=4,
                quarantined_bays=("BAY-04",),
                metrics={"total_active": 12},
                payload={"duplicate_count": 0},
            )
            r2 = ledger.record_commit(
                batch_key="batch-001",
                rule_version=1,
                watermark_ms=1000,
                accepted_count=12,
                masked_count=2,
                future_leaked_count=1,
                checkpoint_digest="dig-b",
                bay_count=4,
                quarantined_bays=(),
                metrics={"total_active": 99},
                payload={"duplicate_count": 5},
            )
            self.assertFalse(r1.idempotent_replay)
            self.assertTrue(r2.idempotent_replay)
            self.assertEqual(r2.commit.checkpoint_digest, "dig-a")
            self.assertEqual(len(ledger.list_commits()), 1)
        finally:
            ledger.close()

    def test_retract_commit_is_idempotent_and_handles_missing_key(self) -> None:
        ledger = HydroSnapLedgerService(":memory:")
        try:
            ledger.record_commit(
                batch_key="batch-ret",
                rule_version=1,
                watermark_ms=2000,
                accepted_count=5,
                masked_count=0,
                future_leaked_count=0,
                checkpoint_digest="dig-r",
                bay_count=2,
                quarantined_bays=(),
                metrics={},
                payload={},
            )
            first = ledger.retract_commit("batch-ret")
            second = ledger.retract_commit("batch-ret")
            missing = ledger.retract_commit("unknown-key")
            self.assertTrue(first.found)
            self.assertFalse(first.already_retracted)
            self.assertTrue(second.already_retracted)
            self.assertFalse(missing.found)
            self.assertEqual(len(ledger.list_commits(include_retracted=False)), 0)
        finally:
            ledger.close()

    def test_rollback_rule_switches_active_version_and_checks_revision(self) -> None:
        ledger = HydroSnapLedgerService(":memory:")
        try:
            active = ledger.get_active_rule()
            outcome = ledger.rollback_rule(target_version=2, expected_active_revision=active.revision)
            self.assertTrue(outcome.changed)
            self.assertEqual(outcome.previous_version, 1)
            self.assertEqual(outcome.active_rule.rule_version, 2)
            self.assertEqual(ledger.get_active_rule().rule_version, 2)

            with self.assertRaises(OptimisticLockError):
                ledger.rollback_rule(target_version=1, expected_active_revision=999)

            back = ledger.rollback_rule(target_version=1)
            self.assertEqual(back.active_rule.rule_version, 1)
            self.assertGreater(back.active_rule.revision, active.revision)
        finally:
            ledger.close()

    def test_register_new_rule_and_missing_rule_raises_not_found(self) -> None:
        ledger = HydroSnapLedgerService(":memory:")
        try:
            created = ledger.register_rule(
                HydroRuleSpec(rule_version=3, headloss_alert_mm=310.0, max_grad_norm=2.5),
                activate=True,
            )
            self.assertEqual(created.rule_version, 3)
            self.assertEqual(ledger.get_active_rule().rule_version, 3)
            with self.assertRaises(RuleNotFoundError):
                ledger.rollback_rule(target_version=99)
        finally:
            ledger.close()

    def test_latest_snapshot_queries_by_rule_version(self) -> None:
        ledger = HydroSnapLedgerService(":memory:")
        try:
            ledger.record_commit("k1", 1, 100, 4, 0, 0, "d1", 2, ("BAY-02",), {"step": 1}, {})
            ledger.rollback_rule(2)
            ledger.record_commit("k2", 2, 200, 6, 1, 0, "d2", 3, (), {"step": 1}, {})
            snap1 = ledger.get_latest_snapshot(rule_version=1)
            snap2 = ledger.get_latest_snapshot(rule_version=2)
            self.assertIsNotNone(snap1)
            self.assertIsNotNone(snap2)
            self.assertEqual(snap1.checkpoint_digest, "d1")
            self.assertEqual(snap1.quarantined_bays, ("BAY-02",))
            self.assertEqual(snap2.checkpoint_digest, "d2")
        finally:
            ledger.close()


if __name__ == "__main__":
    unittest.main()
