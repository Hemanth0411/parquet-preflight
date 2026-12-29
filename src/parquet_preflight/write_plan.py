"""Heuristic write-plan checker for Spark/Parquet writes to object storage."""

from __future__ import annotations

import math

from parquet_preflight.models import WritePlanResult
from parquet_preflight.scanner import PreflightError

MB = 1024 * 1024
GB = 1024 * MB


def plan_write(
    total_bytes: float,
    partitions: int,
    target_file_mb: float = 128.0,
    slots: int | None = None,
    estimated_task_seconds: float | None = None,
) -> WritePlanResult:
    """Estimate output file size, commit burst rate, and recommended coalesce(N)."""
    if not math.isfinite(total_bytes) or total_bytes <= 0:
        raise PreflightError("Total dataset size must be a finite number greater than 0.")
    if partitions <= 0:
        raise PreflightError("--partitions must be a positive integer.")
    if not math.isfinite(target_file_mb) or target_file_mb <= 0:
        raise PreflightError("--target-mb must be a finite number greater than 0.")
    if slots is not None and slots <= 0:
        raise PreflightError("--slots must be a positive integer.")
    if estimated_task_seconds is not None and (
        not math.isfinite(estimated_task_seconds) or estimated_task_seconds <= 0
    ):
        raise PreflightError("--task-seconds must be a finite number greater than 0.")

    total_mb = total_bytes / MB
    estimated_avg_mb = total_mb / partitions
    ratio = total_mb / target_file_mb
    if not math.isfinite(ratio):
        raise PreflightError("Ratio of dataset size to --target-mb overflows finite range.")
    recommended_coalesce = max(1, math.ceil(ratio))
    recommended_file_mb = total_mb / recommended_coalesce

    commits_per_sec: float | None = None
    if slots is not None and estimated_task_seconds is not None:
        active_writers = min(partitions, slots)
        commits_per_sec = active_writers / estimated_task_seconds

    reasons: list[str] = []
    recommendations: list[str] = []
    risk = "LOW"

    if estimated_avg_mb < 1.0 and partitions >= 200:
        risk = "HIGH"
        reasons.append(
            f"Writing {partitions} files at ~{estimated_avg_mb:.3f} MB each creates "
            "extreme small-file and metadata overhead."
        )
    elif estimated_avg_mb < 16.0 and partitions >= 50:
        risk = "MEDIUM"
        reasons.append(
            f"Writing {partitions} files at ~{estimated_avg_mb:.2f} MB each is well below "
            f"the {target_file_mb:g} MB target."
        )
    elif estimated_avg_mb > 1024.0:
        risk = "MEDIUM"
        reasons.append(
            f"Writing {partitions} files at ~{estimated_avg_mb:.1f} MB each may reduce "
            "read parallelism and inflate single-task memory."
        )

    if commits_per_sec is not None:
        if commits_per_sec >= 500:
            risk = "HIGH"
            reasons.append(
                f"Estimated commit burst rate is ~{commits_per_sec:.0f} PUT/s to one prefix; "
                "high risk of S3 503 SlowDown before prefix auto-scaling reacts."
            )
        elif commits_per_sec >= 200:
            if risk == "LOW":
                risk = "MEDIUM"
            reasons.append(
                f"Estimated commit burst rate is ~{commits_per_sec:.0f} PUT/s to one prefix."
            )

    if recommended_coalesce < partitions:
        recommendations.append(
            f"Use coalesce({recommended_coalesce}) before write to target "
            f"~{recommended_file_mb:.1f} MB per file (reduces files from {partitions} "
            f"to {recommended_coalesce})."
        )
    elif recommended_coalesce > partitions and estimated_avg_mb > 512.0:
        recommendations.append(
            f"Consider repartition({recommended_coalesce}) to split large files down to "
            f"~{recommended_file_mb:.1f} MB each."
        )
    else:
        recommendations.append(
            f"Current partition count ({partitions}) is already near the {target_file_mb:g} MB target."
        )

    return WritePlanResult(
        total_bytes=total_bytes,
        partitions=partitions,
        target_file_mb=target_file_mb,
        estimated_avg_file_mb=round(estimated_avg_mb, 4),
        recommended_coalesce=recommended_coalesce,
        recommended_file_mb=round(recommended_file_mb, 2),
        slots=slots,
        estimated_task_seconds=estimated_task_seconds,
        estimated_commits_per_sec=round(commits_per_sec, 1)
        if commits_per_sec is not None
        else None,
        risk=risk,
        reasons=reasons,
        recommendations=recommendations,
    )
