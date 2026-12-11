"""Data contracts for the SQLite WAL hydropower trashrack rule and snapshot ledger."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


class LedgerError(RuntimeError):
    """Base error raised by the hydropower snapshot ledger."""


class OptimisticLockError(LedgerError):
    """Raised when an optimistic revision precondition does not match the stored row."""


class RuleNotFoundError(LedgerError):
    """Raised when a requested rule version does not exist in hydro_rules."""


@dataclass(frozen=True)
class HydroRuleSpec:
    """Versioned threshold and numerical policy propagated to downstream modules."""

    rule_version: int
    revision: int = 1
    headloss_alert_mm: float = 420.0
    min_variance_floor: float = 1e-12
    surge_temperature: float = 1.0
    surge_z_limit: float = 2.5
    max_grad_norm: float = 5.0
    decay_rate: float = 0.92
    watermark_slack_ms: int = 0
    is_active: bool = True
    updated_at_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class BayCommitRecord:
    """Persisted batch commit record with idempotent key and retraction state."""

    batch_key: str
    rule_version: int
    watermark_ms: int
    accepted_count: int
    masked_count: int
    future_leaked_count: int
    checkpoint_digest: str
    status: str
    payload: dict[str, Any]
    created_at_ms: int
    retracted_at_ms: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RackSnapshotRecord:
    """Persisted point-in-time aggregate snapshot linked to a batch commit."""

    snapshot_id: int
    rule_version: int
    batch_key: str
    checkpoint_digest: str
    bay_count: int
    quarantined_bays: tuple[str, ...]
    metrics: dict[str, Any]
    created_at_ms: int

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["quarantined_bays"] = list(self.quarantined_bays)
        return data


@dataclass(frozen=True)
class CommitReceipt:
    """Outcome of recording a batch commit, distinguishing fresh writes from replays."""

    commit: BayCommitRecord
    snapshot_id: int | None
    idempotent_replay: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "commit": self.commit.to_dict(),
            "snapshot_id": self.snapshot_id,
            "idempotent_replay": self.idempotent_replay,
        }


@dataclass(frozen=True)
class RetractReceipt:
    """Outcome of retracting a committed batch key."""

    batch_key: str
    found: bool
    already_retracted: bool
    rule_version: int | None
    retracted_at_ms: int | None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RetractionEligibility:
    """Authoritative verdict on whether a batch may still be retracted.

    The verdict is derived solely from durable ledger state, so it stays
    consistent across shift changes and process restarts:

    - ``retractable``       : durable shard stats exist and the batch is COMMITTED.
    - ``already_retracted`` : ledger row is already marked RETRACTED (idempotent no-op).
    - ``out_of_retention``  : shard stats have been purged by the bounded retention
                              policy; exact inverse correction is no longer provable.
    - ``unknown_batch``     : no ledger row exists for the batch key.
    """

    batch_key: str
    found: bool
    status: str | None
    rule_version: int | None
    shards_persisted: bool
    retractable: bool
    already_retracted: bool
    out_of_retention: bool
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class RetractionRejectedError(LedgerError):
    """Raised when a retraction targets a batch outside the durable retention window."""


@dataclass(frozen=True)
class RuleRollbackOutcome:
    """Outcome of switching or rolling back the active rule version."""

    previous_version: int
    active_rule: HydroRuleSpec
    changed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "previous_version": self.previous_version,
            "active_rule": self.active_rule.to_dict(),
            "changed": self.changed,
        }
