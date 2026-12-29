"""Adversarial synthetic tests for parquet-preflight v0.2.0 features.

Targets:
1. `_extract_hive_partition`
2. `_build_partition_rollups`
3. `format_audit_github_summary` / `format_write_plan_github_summary`
4. PySpark compaction hint generation in `audit.py`
5. v0.2.0 CLI flags (`--format`, `--json` precedence, `--group-by-partition`)
"""

from __future__ import annotations

import ast
import json
import struct
from pathlib import Path

import pytest

from parquet_preflight.audit import (
    MB,
    _build_partition_rollups,
    _extract_hive_partition,
    evaluate_entries,
)
from parquet_preflight.cli import main
from parquet_preflight.formatters import (
    format_audit_github_summary,
    format_write_plan_github_summary,
)
from parquet_preflight.models import FileEntry
from parquet_preflight.write_plan import GB, plan_write


def _write_fake_parquet(path: Path, payload_bytes: int, footer_bytes: int = 256) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    trailer = struct.pack("<I", footer_bytes) + b"PAR1"
    path.write_bytes(b"PAR1" + (b"x" * payload_bytes) + (b"f" * footer_bytes) + trailer)


# ---------------------------------------------------------------------------
# 1. _extract_hive_partition
# ---------------------------------------------------------------------------


class TestExtractHivePartition:
    def test_value_containing_equals_signs(self):
        assert _extract_hive_partition("lake/token=abc==/dt=2026-01-01") == (
            "token=abc==/dt=2026-01-01"
        )

    def test_leading_equals_segment_is_ignored(self):
        assert _extract_hive_partition("=foo") == "(unpartitioned)"
        assert _extract_hive_partition("lake/=foo/dt=2026-01-01") == "dt=2026-01-01"

    def test_windows_backslashes_normalized(self):
        assert _extract_hive_partition(r"year=2026\month=01\day=01") == (
            "year=2026/month=01/day=01"
        )

    def test_empty_segments_and_slashes(self):
        assert _extract_hive_partition("///") == "(unpartitioned)"
        assert _extract_hive_partition("") == "(unpartitioned)"
        assert _extract_hive_partition("lake//year=2026///month=01//") == "year=2026/month=01"

    def test_mixed_partitioned_and_unpartitioned_segments(self):
        assert _extract_hive_partition("warehouse/db/tbl/year=2026/tmp/region=us-east") == (
            "year=2026/region=us-east"
        )
        assert _extract_hive_partition("warehouse/db/tbl/raw") == "(unpartitioned)"

    def test_deeply_nested_hive_partitions(self):
        prefix = "/".join(f"lvl{i}=val{i}" for i in range(8))
        assert _extract_hive_partition(prefix) == prefix


# ---------------------------------------------------------------------------
# 2. _build_partition_rollups
# ---------------------------------------------------------------------------


class TestBuildPartitionRollups:
    def test_top_n_zero_returns_empty(self):
        entries = [
            FileEntry(path="a/dt=2026-01-01/p0.parquet", prefix="a/dt=2026-01-01/", size_bytes=MB)
        ]
        assert _build_partition_rollups(entries, threshold_bytes=64 * MB, top_n=0) == []

    def test_top_n_one_returns_single_worst(self):
        entries = [
            FileEntry(path="p/dt=1/a.parquet", prefix="p/dt=1/", size_bytes=MB),
            FileEntry(path="p/dt=2/a.parquet", prefix="p/dt=2/", size_bytes=MB),
            FileEntry(path="p/dt=2/b.parquet", prefix="p/dt=2/", size_bytes=MB),
        ]
        rollups = _build_partition_rollups(entries, threshold_bytes=64 * MB, top_n=1)
        assert len(rollups) == 1
        assert rollups[0].prefix == "dt=2"
        assert rollups[0].small_file_count == 2

    def test_tie_breaking_uses_small_ratio_then_file_count(self):
        # All three partitions have small_file_count == 2.
        # dt=high_ratio: 2/2 small (1.0)
        # dt=mid_many:   2/4 small (0.5, count=4)
        # dt=mid_few:    2/3 small (0.6667, count=3)
        entries = [
            FileEntry(path="a", prefix="dt=high_ratio/", size_bytes=MB),
            FileEntry(path="b", prefix="dt=high_ratio/", size_bytes=MB),
            FileEntry(path="c", prefix="dt=mid_few/", size_bytes=MB),
            FileEntry(path="d", prefix="dt=mid_few/", size_bytes=MB),
            FileEntry(path="e", prefix="dt=mid_few/", size_bytes=128 * MB),
            FileEntry(path="f", prefix="dt=mid_many/", size_bytes=MB),
            FileEntry(path="g", prefix="dt=mid_many/", size_bytes=MB),
            FileEntry(path="h", prefix="dt=mid_many/", size_bytes=128 * MB),
            FileEntry(path="i", prefix="dt=mid_many/", size_bytes=128 * MB),
        ]
        rollups = _build_partition_rollups(entries, threshold_bytes=64 * MB, top_n=10)
        assert [r.prefix for r in rollups] == ["dt=high_ratio", "dt=mid_few", "dt=mid_many"]

    def test_unpartitioned_fallback_groups_entries_together(self):
        entries = [
            FileEntry(path="a.parquet", prefix="/", size_bytes=MB),
            FileEntry(path="b.parquet", prefix="plain/subdir", size_bytes=2 * MB),
        ]
        rollups = _build_partition_rollups(entries, threshold_bytes=64 * MB, top_n=5)
        assert len(rollups) == 1
        assert rollups[0].prefix == "(unpartitioned)"
        assert rollups[0].file_count == 2
        assert rollups[0].small_file_count == 2

    def test_very_large_file_counts(self):
        entries = [
            FileEntry(
                path=f"dt=2026-01-{(i % 20) + 1:02d}/p-{i}.parquet",
                prefix=f"dt=2026-01-{(i % 20) + 1:02d}/",
                size_bytes=512 * 1024,
            )
            for i in range(5000)
        ]
        rollups = _build_partition_rollups(entries, threshold_bytes=64 * MB, top_n=5)
        assert len(rollups) == 5
        assert all(r.file_count == 250 for r in rollups)
        assert all(r.small_file_count == 250 for r in rollups)


# ---------------------------------------------------------------------------
# 3. GitHub summary Markdown formatters
# ---------------------------------------------------------------------------


class TestGitHubSummaryFormatters:
    def test_audit_github_summary_escapes_pipe_and_backticks_in_table_cells(self):
        entries = [
            FileEntry(
                path="p/region=a|b`c/part-0.parquet",
                prefix="region=a|b`c/",
                size_bytes=MB,
            )
        ]
        res = evaluate_entries(
            target="s3://bucket/a|b`c/",
            source="s3",
            entries=entries,
            min_mb=64.0,
            max_small_ratio=0.3,
            group_by_partition=True,
        )
        md = format_audit_github_summary(res)
        # Check table rows do not gain extra unescaped '|' delimiters.
        target_row = next(line for line in md.splitlines() if line.startswith("| Target |"))
        assert target_row.replace(r"\|", "").count("|") == 3
        part_row = next(line for line in md.splitlines() if "region=" in line)
        assert part_row.replace(r"\|", "").count("|") == 6

    def test_audit_github_summary_pass_warn_fail_and_empty_sections(self):
        # PASS with no reasons/recommendations and no footer stats.
        pass_res = evaluate_entries(
            target="s3://b/clean/",
            source="s3",
            entries=[
                FileEntry(path="s3://b/clean/p.parquet", prefix="clean/", size_bytes=128 * MB)
            ],
            min_mb=64.0,
            max_small_ratio=0.3,
        )
        pass_md = format_audit_github_summary(pass_res)
        assert "`PASS`" in pass_md
        assert "**Findings:**" not in pass_md
        assert "**Recommendations:**" not in pass_md
        assert "Footer overhead" not in pass_md

        # WARN
        warn_res = evaluate_entries(
            target="s3://b/warn/",
            source="s3",
            entries=[
                FileEntry(path=f"s3://b/warn/s{i}.parquet", prefix="warn/", size_bytes=5 * MB)
                for i in range(4)
            ]
            + [
                FileEntry(path=f"s3://b/warn/b{i}.parquet", prefix="warn/", size_bytes=128 * MB)
                for i in range(6)
            ],
            min_mb=64.0,
            max_small_ratio=0.3,
        )
        warn_md = format_audit_github_summary(warn_res)
        assert "`WARN`" in warn_md
        assert "**Findings:**" in warn_md
        assert "**Recommendations:**" in warn_md

        # FAIL
        fail_res = evaluate_entries(
            target="s3://b/fail/",
            source="s3",
            entries=[
                FileEntry(path=f"s3://b/fail/{i}.parquet", prefix="fail/", size_bytes=1024)
                for i in range(10)
            ],
            min_mb=64.0,
            max_small_ratio=0.3,
        )
        fail_md = format_audit_github_summary(fail_res)
        assert "`FAIL`" in fail_md
        assert "**Findings:**" in fail_md
        assert "**Recommendations:**" in fail_md

    def test_audit_github_summary_includes_footer_stats_when_present(self, tmp_path: Path, capsys):
        _write_fake_parquet(tmp_path / "tiny.parquet", payload_bytes=2048, footer_bytes=2048)
        code = main(["audit", str(tmp_path), "--min-mb", "1", "--format", "github-summary"])
        assert code == 1
        out = capsys.readouterr().out
        assert "| Footer overhead (sampled) |" in out
        assert "avg 49.9%" in out

    def test_write_plan_github_summary_with_and_without_commits_per_sec(self):
        no_burst = plan_write(total_bytes=10 * GB, partitions=80, target_file_mb=128.0)
        md_no_burst = format_write_plan_github_summary(no_burst)
        assert "Risk: `LOW`" in md_no_burst
        assert "Est. commit burst" not in md_no_burst

        with_burst = plan_write(
            total_bytes=20 * MB,
            partitions=2000,
            target_file_mb=128.0,
            slots=1600,
            estimated_task_seconds=2.0,
        )
        md_burst = format_write_plan_github_summary(with_burst)
        assert "Risk: `HIGH`" in md_burst
        assert "Est. commit burst" in md_burst
        assert "800.0 PUT/s" in md_burst


# ---------------------------------------------------------------------------
# 4. PySpark compaction hint escaping in audit.py
# ---------------------------------------------------------------------------


class TestPySparkHintAdversarial:
    def test_s3_uri_with_and_without_trailing_slash(self):
        entries = [FileEntry(path="s3://b/t/p.parquet", prefix="t/", size_bytes=1024)]
        for uri in ("s3://b/t/", "s3://b/t"):
            res = evaluate_entries(uri, "s3", entries, min_mb=1.0)
            hints = [r for r in res.recommendations if r.startswith("PySpark hint: ")]
            assert len(hints) == 1
            code = hints[0].removeprefix("PySpark hint: ")
            ast.parse(code)
            assert uri in code

    @pytest.mark.parametrize(
        "target",
        [
            r"C:\data\new\table",
            'data"quoted/table',
        ],
    )
    def test_pyspark_hint_is_valid_python_for_windows_and_quoted_paths(self, target: str):
        entries = [FileEntry(path=f"{target}/p.parquet", prefix="/", size_bytes=1024)]
        res = evaluate_entries(target, "local", entries, min_mb=1.0)
        hints = [r for r in res.recommendations if r.startswith("PySpark hint: ")]
        assert len(hints) == 1
        code = hints[0].removeprefix("PySpark hint: ")
        tree = ast.parse(code)
        # Ensure the parsed string literal round-trips to the exact target string.
        consts = [
            n.value
            for n in ast.walk(tree)
            if isinstance(n, ast.Constant) and isinstance(n.value, str)
        ]
        assert target in consts


# ---------------------------------------------------------------------------
# 5. CLI v0.2.0 flag combinations
# ---------------------------------------------------------------------------


class TestCLIv02Adversarial:
    def test_conflicting_json_and_format_github_summary_exits_2(self, tmp_path: Path, capsys):
        _write_fake_parquet(tmp_path / "big.parquet", payload_bytes=2 * MB, footer_bytes=128)
        code = main(
            [
                "audit",
                str(tmp_path),
                "--min-mb",
                "1",
                "--format",
                "github-summary",
                "--json",
            ]
        )
        assert code == 2
        assert "Cannot combine --json" in capsys.readouterr().err

        code_wp = main(
            [
                "write-plan",
                "--total-gb",
                "10",
                "--partitions",
                "80",
                "--format",
                "github-summary",
                "--json",
            ]
        )
        assert code_wp == 2
        assert "Cannot combine --json" in capsys.readouterr().err

    def test_invalid_format_exits_2(self):
        with pytest.raises(SystemExit) as exc_info:
            main(["audit", ".", "--format", "xml"])
        assert exc_info.value.code == 2

        with pytest.raises(SystemExit) as exc_info_wp:
            main(["write-plan", "--total-gb", "1", "--partitions", "10", "--format", "csv"])
        assert exc_info_wp.value.code == 2

    def test_group_by_partition_with_pass_verdict(self, tmp_path: Path, capsys):
        _write_fake_parquet(
            tmp_path / "dt=2026-01-01" / "big.parquet",
            payload_bytes=2 * MB,
            footer_bytes=128,
        )
        code = main(
            [
                "audit",
                str(tmp_path),
                "--min-mb",
                "1",
                "--group-by-partition",
            ]
        )
        assert code == 0
        out = capsys.readouterr().out
        assert "[PASS]" in out
        assert "Hive partition rollups:" in out
        assert "dt=2026-01-01" in out

    def test_group_by_partition_with_json(self, tmp_path: Path, capsys):
        _write_fake_parquet(
            tmp_path / "dt=2026-01-01" / "p0.parquet",
            payload_bytes=2 * MB,
            footer_bytes=128,
        )
        _write_fake_parquet(
            tmp_path / "dt=2026-01-02" / "p1.parquet",
            payload_bytes=2 * MB,
            footer_bytes=128,
        )
        code = main(
            [
                "audit",
                str(tmp_path),
                "--min-mb",
                "1",
                "--group-by-partition",
                "--json",
            ]
        )
        assert code == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["verdict"] == "PASS"
        assert payload["schema_version"] == "1"
        assert len(payload["partition_rollups"]) == 2
        assert sorted(p["prefix"] for p in payload["partition_rollups"]) == [
            "dt=2026-01-01",
            "dt=2026-01-02",
        ]
