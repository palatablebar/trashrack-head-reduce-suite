"""Data contracts for five-mode numerical parity checks and streaming benchmarks."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class ModeParityMetrics:
    """Comparison summary of one execution mode against the full-batch reference."""

    mode: str
    checkpoint_digest: str
    digest_matches: bool
    max_mean_delta: float
    max_variance_delta: float
    total_active: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ParityVerificationReport:
    """Comprehensive equivalence report across five batch modes and fault replays."""

    reference_digest: str
    modes: tuple[ModeParityMetrics, ...]
    max_mean_delta: float
    max_variance_delta: float
    all_digests_match: bool
    padding_zero_delta: bool
    retraction_exact: bool
    rollback_isolated: bool
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "reference_digest": self.reference_digest,
            "modes": [m.to_dict() for m in self.modes],
            "max_mean_delta": self.max_mean_delta,
            "max_variance_delta": self.max_variance_delta,
            "all_digests_match": self.all_digests_match,
            "padding_zero_delta": self.padding_zero_delta,
            "retraction_exact": self.retraction_exact,
            "rollback_isolated": self.rollback_isolated,
            "passed": self.passed,
        }


@dataclass(frozen=True)
class StreamingBenchReport:
    """Throughput, latency, and tracemalloc peak memory metrics for streaming batches."""

    total_items: int
    batch_count: int
    elapsed_ms: float
    items_per_sec: float
    p95_batch_ms: float
    peak_memory_kb: float
    bytes_per_item: float
    active_bays: int
    checkpoint_digest: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
