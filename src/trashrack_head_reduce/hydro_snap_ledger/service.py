"""SQLite WAL ledger implementation with optimistic locking and idempotent commits."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from decimal import Decimal
from typing import Any

from trashrack_head_reduce.bay_panel_reducer.models import BayShardState

from .models import (
    BayCommitRecord,
    CommitReceipt,
    HydroRuleSpec,
    OptimisticLockError,
    RackSnapshotRecord,
    RetractReceipt,
    RetractionEligibility,
    RetractionRejectedError,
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
CREATE TABLE IF NOT EXISTS bay_commit_shards (
    batch_key TEXT NOT NULL,
    rule_version INTEGER NOT NULL,
    bay_id TEXT NOT NULL,
    active_count INTEGER NOT NULL,
    weight_sum TEXT NOT NULL,
    mean_mm TEXT NOT NULL,
    m2_mm2 TEXT NOT NULL,
    flow_sum_cms TEXT NOT NULL,
    alert_ratio_sum TEXT NOT NULL,
    seq_no INTEGER NOT NULL,
    PRIMARY KEY (batch_key, bay_id),
    FOREIGN KEY(batch_key) REFERENCES bay_commits(batch_key)
);
CREATE INDEX IF NOT EXISTS idx_commits_rule_status ON bay_commits(rule_version, status);
CREATE INDEX IF NOT EXISTS idx_snapshots_rule ON rack_snapshots(rule_version, snapshot_id DESC);
CREATE INDEX IF NOT EXISTS idx_shards_batch ON bay_commit_shards(batch_key);
CREATE INDEX IF NOT EXISTS idx_shards_rule_seq ON bay_commit_shards(rule_version, seq_no);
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

    def get_commit(self, batch_key: str) -> BayCommitRecord | None:
        """Fetches a single commit row regardless of status; supports cross-restart idempotency."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM bay_commits WHERE batch_key = ?", (batch_key,)
            ).fetchone()
            return self._row_to_commit(row) if row is not None else None

    def record_commit_shards(
        self,
        batch_key: str,
        rule_version: int,
        seq_no: int,
        shards: dict[str, BayShardState],
    ) -> None:
        """Durably stores the exact Decimal sufficient-statistic shards of one committed batch.

        These rows are the authoritative source for exact inverse retraction and for
        deterministic whole-history replay after a shift change or process restart.
        Raw samples are never retained, keeping flood-season storage proportional to
        (batches x active bays) rather than to raw sample volume. A fully masked batch
        persists a single empty-marker sentinel row so its retraction eligibility and
        retention ordering remain well defined despite contributing zero statistics.
        """
        rows = [
            (
                batch_key,
                rule_version,
                bay_id,
                shard.active_count,
                str(shard.weight_sum),
                str(shard.mean_mm),
                str(shard.m2_mm2),
                str(shard.flow_sum_cms),
                str(shard.alert_ratio_sum),
                seq_no,
            )
            for bay_id, shard in sorted(shards.items())
        ]
        if not rows:
            # Sentinel: bay_id "" never collides with real bay identifiers.
            rows = [(batch_key, rule_version, "", 0, "0", "0", "0", "0", "0", seq_no)]
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "DELETE FROM bay_commit_shards WHERE batch_key = ?", (batch_key,)
                )
                self._conn.executemany(
                    "INSERT INTO bay_commit_shards (batch_key, rule_version, bay_id,"
                    " active_count, weight_sum, mean_mm, m2_mm2, flow_sum_cms,"
                    " alert_ratio_sum, seq_no) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    rows,
                )
                self._conn.execute("COMMIT")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    @staticmethod
    def _row_to_shard(batch_key: str, row: sqlite3.Row) -> tuple[str, BayShardState]:
        return str(row["bay_id"]), BayShardState(
            bay_id=str(row["bay_id"]),
            active_count=int(row["active_count"]),
            weight_sum=Decimal(str(row["weight_sum"])),
            mean_mm=Decimal(str(row["mean_mm"])),
            m2_mm2=Decimal(str(row["m2_mm2"])),
            flow_sum_cms=Decimal(str(row["flow_sum_cms"])),
            alert_ratio_sum=Decimal(str(row["alert_ratio_sum"])),
        )

    def get_commit_shards(self, batch_key: str) -> dict[str, BayShardState] | None:
        """Returns persisted shards for a batch, or ``None`` when the retention window purged them.

        An empty dict denotes a durably retained batch whose samples were all masked;
        ``None`` denotes a batch whose shard evidence no longer exists.
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM bay_commit_shards WHERE batch_key = ? ORDER BY bay_id ASC",
                (batch_key,),
            ).fetchall()
            if not rows:
                return None
            return dict(
                self._row_to_shard(batch_key, row) for row in rows if str(row["bay_id"]) != ""
            )

    def list_committed_shard_batches(
        self,
        rule_version: int | None = None,
    ) -> list[tuple[int, str, int, dict[str, BayShardState]]]:
        """Lists durable committed batches in canonical commit (seq) order for exact replay.

        Only batches still carrying shard rows and whose ledger status is COMMITTED are
        returned, so retracted and retention-purged batches never re-enter a rebuild.
        """
        with self._lock:
            if rule_version is None:
                rows = self._conn.execute(
                    "SELECT s.* FROM bay_commit_shards s"
                    " JOIN bay_commits c ON c.batch_key = s.batch_key"
                    " WHERE c.status = 'COMMITTED'"
                    " ORDER BY s.seq_no ASC, s.batch_key ASC, s.bay_id ASC"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT s.* FROM bay_commit_shards s"
                    " JOIN bay_commits c ON c.batch_key = s.batch_key"
                    " WHERE c.status = 'COMMITTED' AND s.rule_version = ?"
                    " ORDER BY s.seq_no ASC, s.batch_key ASC, s.bay_id ASC",
                    (rule_version,),
                ).fetchall()
            grouped: dict[str, list[sqlite3.Row]] = {}
            meta: dict[str, tuple[int, int]] = {}
            for row in rows:
                key = str(row["batch_key"])
                meta[key] = (int(row["seq_no"]), int(row["rule_version"]))
                if str(row["bay_id"]) == "":
                    grouped.setdefault(key, [])  # empty-marker batch, zero active shards
                    continue
                grouped.setdefault(key, []).append(row)
            ordered: list[tuple[int, str, int, dict[str, BayShardState]]] = []
            for key in sorted(grouped, key=lambda k: (meta[k][0], k)):
                seq_no, ver = meta[key]
                shards = dict(self._row_to_shard(key, row) for row in grouped[key])
                ordered.append((seq_no, key, ver, shards))
            return ordered

    def count_shard_batches(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(DISTINCT batch_key) AS cnt FROM bay_commit_shards"
            ).fetchone()
            return int(row["cnt"]) if row is not None else 0

    def purge_shard_retention(self, keep_batches: int) -> list[str]:
        """Enforces the durable retention bound by purging the oldest shard batches.

        Only shard rows (compact sufficient statistics) are deleted; the audit row in
        ``bay_commits`` is retained. Purged batches become ``out_of_retention`` and can
        no longer be exactly retracted, which is reported explicitly by eligibility checks.
        """
        if keep_batches < 0:
            raise ValueError("keep_batches must be non-negative")
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                rows = self._conn.execute(
                    "SELECT DISTINCT batch_key FROM bay_commit_shards"
                    " ORDER BY seq_no ASC, batch_key ASC"
                ).fetchall()
                all_keys = [str(r["batch_key"]) for r in rows]
                purge_keys = all_keys[: max(0, len(all_keys) - keep_batches)]
                if purge_keys:
                    placeholders = ",".join("?" for _ in purge_keys)
                    self._conn.execute(
                        f"DELETE FROM bay_commit_shards WHERE batch_key IN ({placeholders})",
                        purge_keys,
                    )
                self._conn.execute("COMMIT")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise
            return purge_keys

    def check_retraction_eligibility(self, batch_key: str) -> RetractionEligibility:
        """Computes the durable, restart-safe verdict on a batch's retraction scope."""
        with self._lock:
            row = self._conn.execute(
                "SELECT rule_version, status FROM bay_commits WHERE batch_key = ?",
                (batch_key,),
            ).fetchone()
            if row is None:
                return RetractionEligibility(
                    batch_key=batch_key,
                    found=False,
                    status=None,
                    rule_version=None,
                    shards_persisted=False,
                    retractable=False,
                    already_retracted=False,
                    out_of_retention=False,
                    reason="unknown_batch",
                )
            status = str(row["status"])
            rule_version = int(row["rule_version"])
            shard_row = self._conn.execute(
                "SELECT 1 FROM bay_commit_shards WHERE batch_key = ? LIMIT 1", (batch_key,)
            ).fetchone()
            shards_persisted = shard_row is not None
            if status == "RETRACTED":
                return RetractionEligibility(
                    batch_key=batch_key,
                    found=True,
                    status=status,
                    rule_version=rule_version,
                    shards_persisted=shards_persisted,
                    retractable=False,
                    already_retracted=True,
                    out_of_retention=False,
                    reason="already_retracted",
                )
            if not shards_persisted:
                return RetractionEligibility(
                    batch_key=batch_key,
                    found=True,
                    status=status,
                    rule_version=rule_version,
                    shards_persisted=False,
                    retractable=False,
                    already_retracted=False,
                    out_of_retention=True,
                    reason="out_of_retention",
                )
            return RetractionEligibility(
                batch_key=batch_key,
                found=True,
                status=status,
                rule_version=rule_version,
                shards_persisted=True,
                retractable=True,
                already_retracted=False,
                out_of_retention=False,
                reason="retractable",
            )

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
                # Remove durable shards in the same transaction so a retried retraction
                # after a crash cannot subtract the same batch twice.
                self._conn.execute(
                    "DELETE FROM bay_commit_shards WHERE batch_key = ?", (batch_key,)
                )
                self._conn.execute("COMMIT")
                return RetractReceipt(batch_key, True, False, int(row["rule_version"]), now)
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def retract_commit_enforced(self, batch_key: str) -> RetractReceipt:
        """Retracts only when durable shard evidence proves the batch is inside scope.

        Raises ``RetractionRejectedError`` for retention-purged batches instead of
        silently marking the ledger retracted while leaving aggregate stats unchanged.
        Already-retracted and unknown batches keep the idempotent / not-found semantics
        of :meth:`retract_commit`.
        """
        eligibility = self.check_retraction_eligibility(batch_key)
        if not eligibility.found:
            return RetractReceipt(batch_key, False, False, None, None)
        if eligibility.already_retracted:
            row = self.get_commit(batch_key)
            return RetractReceipt(
                batch_key,
                True,
                True,
                eligibility.rule_version,
                row.retracted_at_ms if row is not None else None,
            )
        if eligibility.out_of_retention:
            raise RetractionRejectedError(
                f"batch_key {batch_key!r} is outside the durable retraction window:"
                " sufficient-statistic shards have been purged, so exact correction is unavailable"
            )
        return self.retract_commit(batch_key)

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
