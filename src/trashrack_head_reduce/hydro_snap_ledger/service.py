"""SQLite WAL ledger implementation with optimistic locking and idempotent commits."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from typing import Any

from .models import (
    BayCommitRecord,
    CommitReceipt,
    HydroRuleSpec,
    OptimisticLockError,
    RackSnapshotRecord,
    RetractReceipt,
    RuleNotFoundError,
    RuleRollbackOutcome,
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS hydro_rules (
    rule_version INTEGER PRIMARY KEY, revision INTEGER NOT NULL,
    headloss_alert_mm REAL NOT NULL, min_variance_floor REAL NOT NULL,
    surge_temperature REAL NOT NULL, surge_z_limit REAL NOT NULL,
    max_grad_norm REAL NOT NULL, decay_rate REAL NOT NULL,
    watermark_slack_ms INTEGER NOT NULL, is_active INTEGER NOT NULL DEFAULT 0,
    updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bay_commits (
    batch_key TEXT PRIMARY KEY, rule_version INTEGER NOT NULL,
    watermark_ms INTEGER NOT NULL, accepted_count INTEGER NOT NULL,
    masked_count INTEGER NOT NULL, future_leaked_count INTEGER NOT NULL,
    checkpoint_digest TEXT NOT NULL, status TEXT NOT NULL,
    payload_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL, retracted_at_ms INTEGER,
    FOREIGN KEY(rule_version) REFERENCES hydro_rules(rule_version)
);
CREATE TABLE IF NOT EXISTS rack_snapshots (
    snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT, rule_version INTEGER NOT NULL,
    batch_key TEXT NOT NULL, checkpoint_digest TEXT NOT NULL, bay_count INTEGER NOT NULL,
    quarantined_json TEXT NOT NULL, metrics_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL,
    FOREIGN KEY(rule_version) REFERENCES hydro_rules(rule_version),
    FOREIGN KEY(batch_key) REFERENCES bay_commits(batch_key)
);
CREATE INDEX IF NOT EXISTS idx_commits_rule_status ON bay_commits(rule_version, status);
CREATE INDEX IF NOT EXISTS idx_snapshots_rule ON rack_snapshots(rule_version, snapshot_id DESC);
"""

_INSERT_RULE_SQL = (
    "INSERT INTO hydro_rules (rule_version, revision, headloss_alert_mm, min_variance_floor,"
    " surge_temperature, surge_z_limit, max_grad_norm, decay_rate, watermark_slack_ms,"
    " is_active, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)


def _now_ms() -> int:
    return int(time.time() * 1000)


class HydroSnapLedgerService:
    """Manages hydro_rules, bay_commits, and rack_snapshots using SQLite WAL."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._journal_mode = self._initialize_schema()

    @property
    def journal_mode(self) -> str:
        return self._journal_mode

    def _initialize_schema(self) -> str:
        with self._lock:
            mode_row = self._conn.execute("PRAGMA journal_mode=WAL").fetchone()
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute("PRAGMA busy_timeout=3000")
            self._conn.executescript(_SCHEMA_SQL)
            existing = self._conn.execute("SELECT COUNT(*) AS cnt FROM hydro_rules").fetchone()
            if existing is not None and int(existing["cnt"]) == 0:
                now = _now_ms()
                self._conn.execute("BEGIN IMMEDIATE")
                try:
                    self._conn.execute(
                        _INSERT_RULE_SQL, (1, 1, 420.0, 1e-12, 1.0, 2.5, 5.0, 0.92, 0, 1, now)
                    )
                    self._conn.execute(
                        _INSERT_RULE_SQL, (2, 1, 360.0, 1e-12, 0.75, 2.1, 3.5, 0.85, 500, 0, now)
                    )
                    self._conn.execute("COMMIT")
                except Exception:
                    self._conn.execute("ROLLBACK")
                    raise
            return str(mode_row[0]).lower() if mode_row is not None else "wal"

    @staticmethod
    def _row_to_rule(row: sqlite3.Row) -> HydroRuleSpec:
        return HydroRuleSpec(
            rule_version=int(row["rule_version"]),
            revision=int(row["revision"]),
            headloss_alert_mm=float(row["headloss_alert_mm"]),
            min_variance_floor=float(row["min_variance_floor"]),
            surge_temperature=float(row["surge_temperature"]),
            surge_z_limit=float(row["surge_z_limit"]),
            max_grad_norm=float(row["max_grad_norm"]),
            decay_rate=float(row["decay_rate"]),
            watermark_slack_ms=int(row["watermark_slack_ms"]),
            is_active=bool(row["is_active"]),
            updated_at_ms=int(row["updated_at_ms"]),
        )

    @staticmethod
    def _row_to_commit(row: sqlite3.Row) -> BayCommitRecord:
        return BayCommitRecord(
            batch_key=str(row["batch_key"]),
            rule_version=int(row["rule_version"]),
            watermark_ms=int(row["watermark_ms"]),
            accepted_count=int(row["accepted_count"]),
            masked_count=int(row["masked_count"]),
            future_leaked_count=int(row["future_leaked_count"]),
            checkpoint_digest=str(row["checkpoint_digest"]),
            status=str(row["status"]),
            payload=json.loads(str(row["payload_json"])),
            created_at_ms=int(row["created_at_ms"]),
            retracted_at_ms=(
                int(row["retracted_at_ms"]) if row["retracted_at_ms"] is not None else None
            ),
        )

    def get_active_rule(self) -> HydroRuleSpec:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM hydro_rules WHERE is_active = 1 ORDER BY rule_version DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise RuleNotFoundError("No active hydro rule configured")
            return self._row_to_rule(row)

    def get_rule(self, rule_version: int) -> HydroRuleSpec:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM hydro_rules WHERE rule_version = ?", (rule_version,)
            ).fetchone()
            if row is None:
                raise RuleNotFoundError(f"Rule version {rule_version} does not exist")
            return self._row_to_rule(row)

    def list_rules(self) -> list[HydroRuleSpec]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM hydro_rules ORDER BY rule_version ASC"
            ).fetchall()
            return [self._row_to_rule(r) for r in rows]

    def register_rule(self, rule: HydroRuleSpec, activate: bool = True) -> HydroRuleSpec:
        now = _now_ms()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if activate:
                    self._conn.execute("UPDATE hydro_rules SET is_active = 0 WHERE is_active = 1")
                self._conn.execute(
                    _INSERT_RULE_SQL,
                    (
                        rule.rule_version, max(1, rule.revision), rule.headloss_alert_mm,
                        rule.min_variance_floor, rule.surge_temperature, rule.surge_z_limit,
                        rule.max_grad_norm, rule.decay_rate, rule.watermark_slack_ms,
                        1 if activate else 0, now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return self.get_rule(rule.rule_version)

    def update_rule_optimistic(self, rule: HydroRuleSpec, expected_revision: int) -> HydroRuleSpec:
        now = _now_ms()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    "UPDATE hydro_rules SET revision = revision + 1, headloss_alert_mm = ?,"
                    " min_variance_floor = ?, surge_temperature = ?, surge_z_limit = ?,"
                    " max_grad_norm = ?, decay_rate = ?, watermark_slack_ms = ?, updated_at_ms = ?"
                    " WHERE rule_version = ? AND revision = ?",
                    (
                        rule.headloss_alert_mm, rule.min_variance_floor, rule.surge_temperature,
                        rule.surge_z_limit, rule.max_grad_norm, rule.decay_rate,
                        rule.watermark_slack_ms, now, rule.rule_version, expected_revision,
                    ),
                )
                if cur.rowcount != 1:
                    raise OptimisticLockError(
                        f"Revision conflict on rule v{rule.rule_version}: expected {expected_revision}"
                    )
                self._conn.execute("COMMIT")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise
            return self.get_rule(rule.rule_version)

    def rollback_rule(
        self, target_version: int, expected_active_revision: int | None = None
    ) -> RuleRollbackOutcome:
        now = _now_ms()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                active_row = self._conn.execute(
                    "SELECT rule_version, revision FROM hydro_rules WHERE is_active = 1 LIMIT 1"
                ).fetchone()
                if active_row is None:
                    raise RuleNotFoundError("No active rule found")
                prev_ver, prev_rev = int(active_row["rule_version"]), int(active_row["revision"])
                if expected_active_revision is not None and prev_rev != expected_active_revision:
                    raise OptimisticLockError(
                        f"Active revision mismatch: expected {expected_active_revision}, got {prev_rev}"
                    )
                target_row = self._conn.execute(
                    "SELECT rule_version FROM hydro_rules WHERE rule_version = ?", (target_version,)
                ).fetchone()
                if target_row is None:
                    raise RuleNotFoundError(f"Target rule version {target_version} not found")
                changed = prev_ver != target_version
                if changed:
                    self._conn.execute("UPDATE hydro_rules SET is_active = 0 WHERE is_active = 1")
                    self._conn.execute(
                        "UPDATE hydro_rules SET is_active = 1, revision = revision + 1,"
                        " updated_at_ms = ? WHERE rule_version = ?",
                        (now, target_version),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise
            return RuleRollbackOutcome(prev_ver, self.get_rule(target_version), changed)

    def record_commit(
        self,
        batch_key: str,
        rule_version: int,
        watermark_ms: int,
        accepted_count: int,
        masked_count: int,
        future_leaked_count: int,
        checkpoint_digest: str,
        bay_count: int,
        quarantined_bays: tuple[str, ...],
        metrics: dict[str, Any],
        payload: dict[str, Any],
    ) -> CommitReceipt:
        now = _now_ms()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM bay_commits WHERE batch_key = ?", (batch_key,)
                ).fetchone()
                if existing is not None:
                    snap_row = self._conn.execute(
                        "SELECT snapshot_id FROM rack_snapshots WHERE batch_key = ?"
                        " ORDER BY snapshot_id DESC LIMIT 1",
                        (batch_key,),
                    ).fetchone()
                    self._conn.execute("COMMIT")
                    return CommitReceipt(
                        self._row_to_commit(existing),
                        int(snap_row["snapshot_id"]) if snap_row else None,
                        True,
                    )
                self._conn.execute(
                    "INSERT INTO bay_commits (batch_key, rule_version, watermark_ms,"
                    " accepted_count, masked_count, future_leaked_count, checkpoint_digest,"
                    " status, payload_json, created_at_ms, retracted_at_ms)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, 'COMMITTED', ?, ?, NULL)",
                    (
                        batch_key, rule_version, watermark_ms, accepted_count, masked_count,
                        future_leaked_count, checkpoint_digest, json.dumps(payload, sort_keys=True),
                        now,
                    ),
                )
                cur = self._conn.execute(
                    "INSERT INTO rack_snapshots (rule_version, batch_key, checkpoint_digest,"
                    " bay_count, quarantined_json, metrics_json, created_at_ms)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        rule_version, batch_key, checkpoint_digest, bay_count,
                        json.dumps(list(quarantined_bays)), json.dumps(metrics, sort_keys=True), now,
                    ),
                )
                row = self._conn.execute(
                    "SELECT * FROM bay_commits WHERE batch_key = ?", (batch_key,)
                ).fetchone()
                self._conn.execute("COMMIT")
                return CommitReceipt(self._row_to_commit(row), int(cur.lastrowid), False)
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def retract_commit(self, batch_key: str) -> RetractReceipt:
        now = _now_ms()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT rule_version, status, retracted_at_ms FROM bay_commits WHERE batch_key = ?",
                    (batch_key,),
                ).fetchone()
                if row is None:
                    self._conn.execute("COMMIT")
                    return RetractReceipt(batch_key, False, False, None, None)
                if str(row["status"]) == "RETRACTED":
                    self._conn.execute("COMMIT")
                    return RetractReceipt(
                        batch_key, True, True, int(row["rule_version"]),
                        int(row["retracted_at_ms"]) if row["retracted_at_ms"] else None,
                    )
                self._conn.execute(
                    "UPDATE bay_commits SET status = 'RETRACTED', retracted_at_ms = ? WHERE batch_key = ?",
                    (now, batch_key),
                )
                self._conn.execute("COMMIT")
                return RetractReceipt(batch_key, True, False, int(row["rule_version"]), now)
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def get_latest_snapshot(self, rule_version: int | None = None) -> RackSnapshotRecord | None:
        with self._lock:
            if rule_version is None:
                row = self._conn.execute(
                    "SELECT * FROM rack_snapshots ORDER BY snapshot_id DESC LIMIT 1"
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM rack_snapshots WHERE rule_version = ? ORDER BY snapshot_id DESC LIMIT 1",
                    (rule_version,),
                ).fetchone()
            if row is None:
                return None
            return RackSnapshotRecord(
                int(row["snapshot_id"]), int(row["rule_version"]), str(row["batch_key"]),
                str(row["checkpoint_digest"]), int(row["bay_count"]),
                tuple(json.loads(str(row["quarantined_json"]))),
                json.loads(str(row["metrics_json"])), int(row["created_at_ms"]),
            )

    def list_commits(self, limit: int = 50, include_retracted: bool = True) -> list[BayCommitRecord]:
        with self._lock:
            sql = (
                "SELECT * FROM bay_commits ORDER BY created_at_ms DESC, batch_key ASC LIMIT ?"
                if include_retracted
                else "SELECT * FROM bay_commits WHERE status = 'COMMITTED'"
                " ORDER BY created_at_ms DESC, batch_key ASC LIMIT ?"
            )
            return [self._row_to_commit(r) for r in self._conn.execute(sql, (limit,)).fetchall()]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
