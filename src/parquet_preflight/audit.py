"""Small-file audit logic for Parquet datasets."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from statistics import median

from parquet_preflight.models import (
    AuditResult,
    FileEntry,
    FooterStats,
    PrefixStats,
    SizeBucket,
)
from parquet_preflight.scanner import (
    PreflightError,
    is_s3_uri,
    read_footer_length,
    scan_local,
    scan_s3,
)

MB = 1024 * 1024

BUCKET_SPECS = [
    ("< 1 MB", 0, 1 * MB),
    ("1-10 MB", 1 * MB, 10 * MB),
    ("10-64 MB", 10 * MB, 64 * MB),
    ("64-256 MB", 64 * MB, 256 * MB),
    (">= 256 MB", 256 * MB, None),
]


def _build_buckets(entries: list[FileEntry]) -> list[SizeBucket]:
    total_files = len(entries)
    counts = [0] * len(BUCKET_SPECS)
    byte_sums = [0] * len(BUCKET_SPECS)

    for entry in entries:
        size = entry.size_bytes
        for idx, (_label, low, high) in enumerate(BUCKET_SPECS):
            if size >= low and (high is None or size < high):
                counts[idx] += 1
                byte_sums[idx] += size
                break

    buckets: list[SizeBucket] = []
    for idx, (label, _low, _high) in enumerate(BUCKET_SPECS):
        pct = (counts[idx] / total_files * 100.0) if total_files else 0.0
        buckets.append(
            SizeBucket(
                label=label,
                count=counts[idx],
                total_bytes=byte_sums[idx],
                pct_of_files=round(pct, 1),
            )
        )
    return buckets


def _build_worst_prefixes(
    entries: list[FileEntry],
    threshold_bytes: int,
    top_n: int = 5,
) -> list[PrefixStats]:
    grouped: dict[str, list[int]] = defaultdict(list)
    for entry in entries:
        grouped[entry.prefix].append(entry.size_bytes)

    stats: list[PrefixStats] = []
    for prefix, sizes in grouped.items():
        count = len(sizes)
        small_count = sum(1 for s in sizes if s < threshold_bytes)
        total = sum(sizes)
        stats.append(
            PrefixStats(
                prefix=prefix,
                file_count=count,
                small_file_count=small_count,
                total_bytes=total,
                avg_bytes=total / count if count else 0.0,
                small_file_ratio=round(small_count / count, 4) if count else 0.0,
            )
        )

    stats.sort(key=lambda p: (p.small_file_count, p.small_file_ratio, p.file_count), reverse=True)
    return stats[:top_n]


def _extract_hive_partition(prefix: str) -> str:
    """Return joined Hive `key=value` segments from a prefix, or '(unpartitioned)'."""
    norm = prefix.replace("\\", "/").strip("/")
    if not norm:
        return "(unpartitioned)"
    parts = []
    for seg in norm.split("/"):
        key, sep, value = seg.partition("=")
        if sep and key and value:
            parts.append(seg)
    return "/".join(parts) if parts else "(unpartitioned)"


def _build_partition_rollups(
    entries: list[FileEntry],
    threshold_bytes: int,
    top_n: int = 10,
) -> list[PrefixStats]:
    grouped: dict[str, list[int]] = defaultdict(list)
    for entry in entries:
        part_key = _extract_hive_partition(entry.prefix)
        grouped[part_key].append(entry.size_bytes)

    stats: list[PrefixStats] = []
    for part_key, sizes in grouped.items():
        count = len(sizes)
        small_count = sum(1 for s in sizes if s < threshold_bytes)
        total = sum(sizes)
        stats.append(
            PrefixStats(
                prefix=part_key,
                file_count=count,
                small_file_count=small_count,
                total_bytes=total,
                avg_bytes=total / count if count else 0.0,
                small_file_ratio=round(small_count / count, 4) if count else 0.0,
            )
        )

    stats.sort(key=lambda p: (p.small_file_count, p.small_file_ratio, p.file_count), reverse=True)
    return stats[:top_n]


def _sample_footers(
    entries: list[FileEntry],
    sample_count: int,
    s3_client=None,
) -> FooterStats | None:
    if sample_count <= 0 or not entries:
        return None

    # Prefer sampling the smallest files first to expose metadata overhead hotspots.
    candidates = sorted(entries, key=lambda e: e.size_bytes)[:sample_count]
    valid = 0
    total_bytes = 0
    total_footer = 0
    overheads: list[float] = []

    for entry in candidates:
        footer_len = read_footer_length(entry, s3_client=s3_client)
        if footer_len is None or entry.size_bytes <= 0:
            continue
        valid += 1
        total_bytes += entry.size_bytes
        total_footer += footer_len
        overheads.append((footer_len / entry.size_bytes) * 100.0)

    if valid == 0:
        return FooterStats(
            sampled_files=len(candidates),
            valid_parquet_files=0,
            total_sampled_bytes=0,
            total_footer_bytes=0,
            avg_footer_overhead_pct=0.0,
            max_footer_overhead_pct=0.0,
        )

    avg_pct = (total_footer / total_bytes) * 100.0 if total_bytes else 0.0
    return FooterStats(
        sampled_files=len(candidates),
        valid_parquet_files=valid,
        total_sampled_bytes=total_bytes,
        total_footer_bytes=total_footer,
        avg_footer_overhead_pct=round(avg_pct, 2),
        max_footer_overhead_pct=round(max(overheads), 2),
    )


def evaluate_entries(
    target: str,
    source: str,
    entries: list[FileEntry],
    min_mb: float = 64.0,
    max_small_ratio: float = 0.30,
    sample_footers: int = 0,
    s3_client=None,
    top_prefixes: int = 5,
    group_by_partition: bool = False,
) -> AuditResult:
    if not entries:
        raise PreflightError(f"No matching Parquet files found at: {target}")

    if not math.isfinite(min_mb) or min_mb <= 0:
        raise PreflightError("--min-mb must be a finite number greater than 0.")
    if not math.isfinite(max_small_ratio) or not (0.0 <= max_small_ratio <= 1.0):
        raise PreflightError("--max-small-ratio must be between 0.0 and 1.0.")
    if top_prefixes < 0:
        raise PreflightError("--top-prefixes must be 0 or greater.")

    sizes = [e.size_bytes for e in entries]
    file_count = len(sizes)
    total_bytes = sum(sizes)
    try:
        threshold_bytes = int(min_mb * MB)
    except OverflowError as exc:
        raise PreflightError("--min-mb is too large.") from exc
    small_count = sum(1 for s in sizes if s < threshold_bytes)
    small_ratio = small_count / file_count
    tiny_count = sum(1 for s in sizes if s < 1 * MB)
    tiny_ratio = tiny_count / file_count

    buckets = _build_buckets(entries)
    worst_prefixes = _build_worst_prefixes(entries, threshold_bytes, top_n=top_prefixes)
    partition_rollups = (
        _build_partition_rollups(entries, threshold_bytes, top_n=top_prefixes)
        if group_by_partition
        else []
    )
    footer_stats = _sample_footers(entries, sample_footers, s3_client=s3_client)

    reasons: list[str] = []
    recommendations: list[str] = []
    verdict = "PASS"

    # Determine verdict.
    if file_count >= 1000 and tiny_ratio >= 0.50:
        verdict = "FAIL"
        reasons.append(
            f"{tiny_count} of {file_count} files ({tiny_ratio:.0%}) are under 1 MB; "
            "high risk of slow scans and S3 503 SlowDown on read/write bursts."
        )
    elif small_ratio > max_small_ratio:
        if file_count >= 100 or small_ratio >= max(0.80, max_small_ratio + 0.25):
            verdict = "FAIL"
        else:
            verdict = "WARN"
        reasons.append(
            f"{small_count} of {file_count} files ({small_ratio:.0%}) are below {min_mb:g} MB "
            f"(limit: {max_small_ratio:.0%})."
        )
    elif tiny_count > 0 and tiny_ratio >= 0.20:
        verdict = "WARN"
        reasons.append(f"{tiny_count} of {file_count} files ({tiny_ratio:.0%}) are under 1 MB.")

    if (
        footer_stats
        and footer_stats.valid_parquet_files > 0
        and footer_stats.avg_footer_overhead_pct >= 25.0
    ):
        if verdict == "PASS":
            verdict = "WARN"
        reasons.append(
            f"Sampled Parquet footer overhead averages {footer_stats.avg_footer_overhead_pct:.1f}% "
            f"(max {footer_stats.max_footer_overhead_pct:.1f}%)."
        )

    if verdict != "PASS":
        target_bytes = 128 * MB
        ideal_files = max(1, round(total_bytes / target_bytes))
        recommendations.append(
            f"Compact to ~{ideal_files} file(s) targeting ~128 MB each "
            "(e.g., coalesce/repartition before write, or run a compaction job)."
        )
        safe_target = json.dumps(target)
        stripped = target.rstrip("/\\")
        staging_target = json.dumps(f"{stripped}-compacted")
        recommendations.append(
            f"PySpark hint: spark.read.parquet({safe_target}).coalesce({ideal_files})"
            f'.write.mode("overwrite").parquet({staging_target})'
        )
        if tiny_count > 0:
            recommendations.append(
                "Avoid inheriting a large shuffle.partitions count directly at write time."
            )

    return AuditResult(
        target=target,
        source=source,
        file_count=file_count,
        total_bytes=total_bytes,
        min_bytes=min(sizes),
        median_bytes=float(median(sizes)),
        avg_bytes=total_bytes / file_count,
        max_bytes=max(sizes),
        small_file_threshold_mb=min_mb,
        small_file_count=small_count,
        small_file_ratio=round(small_ratio, 4),
        max_small_ratio=max_small_ratio,
        buckets=buckets,
        worst_prefixes=worst_prefixes,
        footer_stats=footer_stats,
        verdict=verdict,
        reasons=reasons,
        recommendations=recommendations,
        partition_rollups=partition_rollups,
    )


def run_audit(
    target: str,
    min_mb: float = 64.0,
    max_small_ratio: float = 0.30,
    include_all: bool = False,
    max_files: int | None = None,
    sample_footers: int | None = None,
    profile: str | None = None,
    region: str | None = None,
    top_prefixes: int = 5,
    group_by_partition: bool = False,
) -> AuditResult:
    if is_s3_uri(target):
        entries, client = scan_s3(
            target,
            include_all=include_all,
            max_files=max_files,
            profile=profile,
            region=region,
        )
        source = "s3"
        # Default to 0 Range GETs on S3 unless explicitly requested (keeps audit cheap/fast).
        effective_sample = 0 if sample_footers is None else sample_footers
    else:
        entries = scan_local(
            target,
            include_all=include_all,
            max_files=max_files,
        )
        client = None
        source = "local"
        # Local footer reads are tiny (8 bytes) and free; sample up to 20 by default.
        effective_sample = 20 if sample_footers is None else sample_footers

    return evaluate_entries(
        target=target,
        source=source,
        entries=entries,
        min_mb=min_mb,
        max_small_ratio=max_small_ratio,
        sample_footers=effective_sample,
        s3_client=client,
        top_prefixes=top_prefixes,
        group_by_partition=group_by_partition,
    )
