"""Command-line interface for parquet-preflight."""

from __future__ import annotations

import argparse
import math
import sys

from parquet_preflight import __version__
from parquet_preflight.audit import run_audit
from parquet_preflight.formatters import (
    format_audit_github_summary,
    format_audit_json,
    format_audit_text,
    format_write_plan_github_summary,
    format_write_plan_json,
    format_write_plan_text,
)
from parquet_preflight.scanner import PreflightError
from parquet_preflight.write_plan import GB, plan_write


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="parquet-preflight",
        description=(
            "Zero-dependency preflight CLI for Parquet small-file audits, "
            "S3 503 SlowDown risk checks, and Spark write planning."
        ),
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    # audit subcommand
    audit_p = sub.add_parser(
        "audit",
        help="Audit Parquet file sizes on local disk or an Amazon S3 prefix.",
    )
    audit_p.add_argument(
        "target",
        help="Local path or S3 URI (e.g., ./data or s3://bucket/prefix/).",
    )
    audit_p.add_argument(
        "--min-mb",
        type=float,
        default=64.0,
        help="Files smaller than this size (MB) count as small files. Default: 64.",
    )
    audit_p.add_argument(
        "--max-small-ratio",
        type=float,
        default=0.30,
        help="Allowed ratio of small files (0.0 to 1.0) before warning/failing. Default: 0.30.",
    )
    audit_p.add_argument(
        "--include-all",
        action="store_true",
        help="Include all non-hidden files instead of only *.parquet.",
    )
    audit_p.add_argument(
        "--max-files",
        type=int,
        default=None,
        help="Stop scanning after N files (useful for huge S3 prefixes).",
    )
    audit_p.add_argument(
        "--sample-footers",
        type=int,
        default=None,
        help=(
            "Number of smallest files to read the last 8 bytes from for Parquet footer "
            "overhead (defaults to 20 locally, 0 on S3)."
        ),
    )
    audit_p.add_argument(
        "--top-prefixes",
        type=int,
        default=5,
        help="How many small-file hotspot prefixes to display. Default: 5.",
    )
    audit_p.add_argument(
        "--group-by-partition",
        action="store_true",
        help="Aggregate small-file counts and ratios by Hive partition keys (key=value).",
    )
    audit_p.add_argument(
        "--profile",
        default=None,
        help="AWS CLI profile name for S3 scans (optional; CloudShell/IAM roles work automatically).",
    )
    audit_p.add_argument(
        "--region",
        default=None,
        help="AWS region name for S3 scans (optional).",
    )
    audit_p.add_argument(
        "--fail-on-warn",
        action="store_true",
        help="Exit with code 1 on WARN as well as FAIL.",
    )
    audit_p.add_argument(
        "--format",
        choices=["text", "json", "github-summary"],
        default="text",
        dest="output_format",
        help="Output format. Default: text.",
    )
    audit_p.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON output (alias for --format json).",
    )

    # write-plan subcommand
    plan_p = sub.add_parser(
        "write-plan",
        help="Estimate output file size, S3 burst risk, and recommended coalesce(N).",
    )
    size_group = plan_p.add_mutually_exclusive_group(required=True)
    size_group.add_argument(
        "--total-gb",
        type=float,
        help="Estimated total output size in GB.",
    )
    size_group.add_argument(
        "--rows",
        type=int,
        help="Estimated output row count (use with --row-bytes).",
    )
    plan_p.add_argument(
        "--row-bytes",
        type=float,
        default=None,
        help="Estimated average Parquet bytes per row (used with --rows).",
    )
    plan_p.add_argument(
        "--partitions",
        type=int,
        required=True,
        help="Planned write partition count (e.g., spark.sql.shuffle.partitions).",
    )
    plan_p.add_argument(
        "--target-mb",
        type=float,
        default=128.0,
        help="Target Parquet file size in MB. Default: 128.",
    )
    plan_p.add_argument(
        "--slots",
        type=int,
        default=None,
        help="Concurrent writer task slots (optional, for commit burst estimate).",
    )
    plan_p.add_argument(
        "--task-seconds",
        type=float,
        default=None,
        help="Estimated seconds per write task (used with --slots for PUT/s estimate).",
    )
    plan_p.add_argument(
        "--fail-on-risk",
        choices=["medium", "high"],
        default=None,
        help="Exit with code 1 if risk meets or exceeds this level.",
    )
    plan_p.add_argument(
        "--format",
        choices=["text", "json", "github-summary"],
        default="text",
        dest="output_format",
        help="Output format. Default: text.",
    )
    plan_p.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON output (alias for --format json).",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "audit":
            result = run_audit(
                target=args.target,
                min_mb=args.min_mb,
                max_small_ratio=args.max_small_ratio,
                include_all=args.include_all,
                max_files=args.max_files,
                sample_footers=args.sample_footers,
                profile=args.profile,
                region=args.region,
                top_prefixes=args.top_prefixes,
                group_by_partition=args.group_by_partition,
            )
            if args.as_json and args.output_format not in ("text", "json"):
                raise PreflightError("Cannot combine --json with a conflicting --format value.")
            fmt = "json" if args.as_json else args.output_format
            if fmt == "json":
                print(format_audit_json(result))
            elif fmt == "github-summary":
                print(format_audit_github_summary(result))
            else:
                print(format_audit_text(result))

            if result.verdict == "FAIL":
                return 1
            if result.verdict == "WARN" and args.fail_on_warn:
                return 1
            return 0

        if args.command == "write-plan":
            if args.total_gb is not None:
                if not math.isfinite(args.total_gb) or args.total_gb <= 0:
                    raise PreflightError("--total-gb must be a finite number greater than 0.")
                total_bytes = args.total_gb * GB
            else:
                if (
                    args.row_bytes is None
                    or not math.isfinite(args.row_bytes)
                    or args.row_bytes <= 0
                ):
                    raise PreflightError("--rows requires a positive finite --row-bytes value.")
                if args.rows <= 0:
                    raise PreflightError("--rows must be greater than 0.")
                try:
                    total_bytes = args.rows * args.row_bytes
                except OverflowError as exc:
                    raise PreflightError("--rows * --row-bytes overflows finite range.") from exc

            result = plan_write(
                total_bytes=total_bytes,
                partitions=args.partitions,
                target_file_mb=args.target_mb,
                slots=args.slots,
                estimated_task_seconds=args.task_seconds,
            )
            if args.as_json and args.output_format not in ("text", "json"):
                raise PreflightError("Cannot combine --json with a conflicting --format value.")
            fmt = "json" if args.as_json else args.output_format
            if fmt == "json":
                print(format_write_plan_json(result))
            elif fmt == "github-summary":
                print(format_write_plan_github_summary(result))
            else:
                print(format_write_plan_text(result))

            if args.fail_on_risk == "high" and result.risk == "HIGH":
                return 1
            if args.fail_on_risk == "medium" and result.risk in ("MEDIUM", "HIGH"):
                return 1
            return 0

    except PreflightError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    return 0
