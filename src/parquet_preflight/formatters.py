"""Human-readable terminal and JSON formatters."""

import json
import re

from parquet_preflight.models import AuditResult, WritePlanResult


def _md_code_cell(value: str) -> str:
    """Safely render an arbitrary string as an inline code span inside a Markdown table cell."""
    cleaned = value.replace("\r", " ").replace("\n", " ").replace("|", "\\|")
    runs = re.findall(r"`+", cleaned)
    fence = "`" * (max((len(r) for r in runs), default=0) + 1)
    if cleaned.startswith("`") or cleaned.endswith("`"):
        cleaned = f" {cleaned} "
    return f"{fence}{cleaned}{fence}"


def _md_text(value: str) -> str:
    """Flatten newlines for single-line Markdown bullets."""
    return value.replace("\r", " ").replace("\n", " ")


def format_bytes(num_bytes: float) -> str:
    value = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1024.0 or unit == "TB":
            if unit == "B":
                return f"{int(value)} B"
            return f"{value:.2f} {unit}"
        value /= 1024.0
    return f"{value:.2f} TB"


def format_audit_text(result: AuditResult) -> str:
    lines = [
        f"parquet-preflight audit  [{result.verdict}]",
        f"Target:      {result.target} ({result.source})",
        f"Files:       {result.file_count:,}",
        f"Total size:  {format_bytes(result.total_bytes)}",
        (
            f"File size:   min {format_bytes(result.min_bytes)} | "
            f"median {format_bytes(result.median_bytes)} | "
            f"avg {format_bytes(result.avg_bytes)} | "
            f"max {format_bytes(result.max_bytes)}"
        ),
        (
            f"Small files: {result.small_file_count:,} / {result.file_count:,} "
            f"({result.small_file_ratio:.1%}) below {result.small_file_threshold_mb:g} MB "
            f"[limit: {result.max_small_ratio:.0%}]"
        ),
        "",
        "Size distribution:",
    ]

    for bucket in result.buckets:
        bar_len = round(bucket.pct_of_files / 5.0)
        bar = "#" * bar_len
        lines.append(
            f"  {bucket.label:<10} {bucket.count:>7,}  {bucket.pct_of_files:>5.1f}%  "
            f"{format_bytes(bucket.total_bytes):>10}  {bar}"
        )

    if result.footer_stats is not None:
        fs = result.footer_stats
        lines.append("")
        if fs.valid_parquet_files > 0:
            lines.append(
                f"Parquet footer overhead (sampled {fs.valid_parquet_files}/{fs.sampled_files} smallest): "
                f"avg {fs.avg_footer_overhead_pct:.1f}% | max {fs.max_footer_overhead_pct:.1f}%"
            )
        else:
            lines.append(
                f"Parquet footer overhead: no valid PAR1 trailers found in {fs.sampled_files} sampled file(s)."
            )

    if len(result.worst_prefixes) > 1 or (
        result.worst_prefixes and result.worst_prefixes[0].prefix != "/"
    ):
        lines.append("")
        lines.append("Top small-file prefixes:")
        for p in result.worst_prefixes:
            lines.append(
                f"  {p.prefix}  ({p.small_file_count:,}/{p.file_count:,} small, "
                f"avg {format_bytes(p.avg_bytes)}, total {format_bytes(p.total_bytes)})"
            )

    if result.partition_rollups:
        lines.append("")
        lines.append("Hive partition rollups:")
        for p in result.partition_rollups:
            lines.append(
                f"  {p.prefix}  ({p.small_file_count:,}/{p.file_count:,} small, "
                f"{p.small_file_ratio:.0%}, avg {format_bytes(p.avg_bytes)}, "
                f"total {format_bytes(p.total_bytes)})"
            )

    if result.reasons:
        lines.append("")
        lines.append("Findings:")
        for reason in result.reasons:
            lines.append(f"  - {reason}")

    if result.recommendations:
        lines.append("")
        lines.append("Recommendations:")
        for rec in result.recommendations:
            lines.append(f"  - {rec}")

    return "\n".join(lines)


def format_audit_json(result: AuditResult) -> str:
    return json.dumps(result.to_dict(), indent=2)


def format_write_plan_text(result: WritePlanResult) -> str:
    lines = [
        f"parquet-preflight write-plan  [RISK: {result.risk}]",
        "Note: Heuristic estimate (not an AWS service guarantee).",
        f"Dataset size:         {format_bytes(result.total_bytes)}",
        f"Planned partitions:   {result.partitions:,}",
        f"Predicted avg file:   {result.estimated_avg_file_mb:.3f} MB",
        f"Target file size:     {result.target_file_mb:g} MB",
        f"Recommended coalesce: {result.recommended_coalesce:,} (~{result.recommended_file_mb:.1f} MB/file)",
    ]

    if result.estimated_commits_per_sec is not None:
        lines.append(
            f"Est. commit burst:    ~{result.estimated_commits_per_sec:.1f} PUT/s "
            f"(slots={result.slots}, task={result.estimated_task_seconds:g}s)"
        )

    if result.reasons:
        lines.append("")
        lines.append("Findings:")
        for reason in result.reasons:
            lines.append(f"  - {reason}")

    if result.recommendations:
        lines.append("")
        lines.append("Recommendations:")
        for rec in result.recommendations:
            lines.append(f"  - {rec}")

    return "\n".join(lines)


def format_write_plan_json(result: WritePlanResult) -> str:
    return json.dumps(result.to_dict(), indent=2)


def format_audit_github_summary(result: AuditResult) -> str:
    """Format an AuditResult as compact Markdown for $GITHUB_STEP_SUMMARY."""
    lines = [
        f"### parquet-preflight audit — `{result.verdict}`",
        "",
        "| Metric | Value |",
        "| --- | --- |",
        f"| Target | {_md_code_cell(result.target)} ({result.source}) |",
        f"| Files | {result.file_count:,} |",
        f"| Total size | {format_bytes(result.total_bytes)} |",
        f"| Median / Avg size | {format_bytes(result.median_bytes)} / {format_bytes(result.avg_bytes)} |",
        (
            f"| Small files (< {result.small_file_threshold_mb:g} MB) | "
            f"{result.small_file_count:,} ({result.small_file_ratio:.1%}, limit {result.max_small_ratio:.0%}) |"
        ),
    ]

    if result.footer_stats is not None and result.footer_stats.valid_parquet_files > 0:
        fs = result.footer_stats
        lines.append(
            f"| Footer overhead (sampled) | avg {fs.avg_footer_overhead_pct:.1f}% / max {fs.max_footer_overhead_pct:.1f}% |"
        )

    if result.partition_rollups:
        lines.extend(
            [
                "",
                "#### Hive partition rollups",
                "",
                "| Partition | Small / Total | Small % | Avg size | Total |",
                "| --- | --- | --- | --- | --- |",
            ]
        )
        for p in result.partition_rollups:
            lines.append(
                f"| {_md_code_cell(p.prefix)} | {p.small_file_count:,} / {p.file_count:,} | "
                f"{p.small_file_ratio:.0%} | {format_bytes(p.avg_bytes)} | {format_bytes(p.total_bytes)} |"
            )

    if result.reasons:
        lines.extend(["", "**Findings:**"])
        lines.extend(f"- {_md_text(r)}" for r in result.reasons)

    if result.recommendations:
        lines.extend(["", "**Recommendations:**"])
        lines.extend(f"- {_md_text(r)}" for r in result.recommendations)

    return "\n".join(lines)


def format_write_plan_github_summary(result: WritePlanResult) -> str:
    """Format a WritePlanResult as compact Markdown for $GITHUB_STEP_SUMMARY."""
    lines = [
        f"### parquet-preflight write-plan — Risk: `{result.risk}`",
        "",
        "| Metric | Value |",
        "| --- | --- |",
        f"| Dataset size | {format_bytes(result.total_bytes)} |",
        f"| Planned partitions | {result.partitions:,} |",
        f"| Predicted avg file | {result.estimated_avg_file_mb:.3f} MB |",
        f"| Recommended coalesce | `{result.recommended_coalesce:,}` (~{result.recommended_file_mb:.1f} MB/file) |",
    ]

    if result.estimated_commits_per_sec is not None:
        lines.append(
            f"| Est. commit burst | ~{result.estimated_commits_per_sec:.1f} PUT/s "
            f"(slots={result.slots}, task={result.estimated_task_seconds:g}s) |"
        )

    if result.reasons:
        lines.extend(["", "**Findings:**"])
        lines.extend(f"- {r}" for r in result.reasons)

    if result.recommendations:
        lines.extend(["", "**Recommendations:**"])
        lines.extend(f"- {r}" for r in result.recommendations)

    return "\n".join(lines)
