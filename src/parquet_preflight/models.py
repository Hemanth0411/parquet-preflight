"""Data models for audit and write-plan results."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

SCHEMA_VERSION = "1"


@dataclass(frozen=True)
class FileEntry:
    """A single Parquet object discovered locally or in S3."""

    path: str
    prefix: str
    size_bytes: int


@dataclass(frozen=True)
class SizeBucket:
    """Count and byte total for a file-size range."""

    label: str
    count: int
    total_bytes: int
    pct_of_files: float


@dataclass(frozen=True)
class PrefixStats:
    """Aggregated small-file stats for a single parent prefix."""

    prefix: str
    file_count: int
    small_file_count: int
    total_bytes: int
    avg_bytes: float
    small_file_ratio: float


@dataclass(frozen=True)
class FooterStats:
    """Sampled Parquet footer overhead stats (zero-dep last-8-byte read)."""

    sampled_files: int
    valid_parquet_files: int
    total_sampled_bytes: int
    total_footer_bytes: int
    avg_footer_overhead_pct: float
    max_footer_overhead_pct: float


@dataclass(frozen=True)
class AuditResult:
    """Full audit report for a local directory or S3 prefix."""

    target: str
    source: str
    file_count: int
    total_bytes: int
    min_bytes: int
    median_bytes: float
    avg_bytes: float
    max_bytes: int
    small_file_threshold_mb: float
    small_file_count: int
    small_file_ratio: float
    max_small_ratio: float
    buckets: list[SizeBucket]
    worst_prefixes: list[PrefixStats]
    footer_stats: FooterStats | None
    verdict: str  # PASS, WARN, FAIL
    reasons: list[str] = field(default_factory=list)
    recommendations: list[str] = field(default_factory=list)
    partition_rollups: list[PrefixStats] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"schema_version": SCHEMA_VERSION, **asdict(self)}


@dataclass(frozen=True)
class WritePlanResult:
    """Estimated Parquet write-plan diagnostics and coalesce recommendation."""

    total_bytes: float
    partitions: int
    target_file_mb: float
    estimated_avg_file_mb: float
    recommended_coalesce: int
    recommended_file_mb: float
    slots: int | None
    estimated_task_seconds: float | None
    estimated_commits_per_sec: float | None
    risk: str  # LOW, MEDIUM, HIGH
    reasons: list[str] = field(default_factory=list)
    recommendations: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"schema_version": SCHEMA_VERSION, **asdict(self)}
