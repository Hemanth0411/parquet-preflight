"""Tests for v0.2.0 features: Hive partition rollups, PySpark hint, github-summary, project URLs."""

import json
import struct
from pathlib import Path

from parquet_preflight.audit import MB, _extract_hive_partition, evaluate_entries
from parquet_preflight.cli import main
from parquet_preflight.models import SCHEMA_VERSION, FileEntry


def _write_fake_parquet(path: Path, payload_bytes: int, footer_bytes: int = 256) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    trailer = struct.pack("<I", footer_bytes) + b"PAR1"
    path.write_bytes(b"PAR1" + (b"x" * payload_bytes) + (b"f" * footer_bytes) + trailer)


def test_extract_hive_partition():
    assert _extract_hive_partition("lake/events/year=2026/month=01/") == "year=2026/month=01"
    assert _extract_hive_partition("raw\\dt=2026-01-01\\region=ap-south-1") == (
        "dt=2026-01-01/region=ap-south-1"
    )
    assert _extract_hive_partition("flat/prefix/") == "(unpartitioned)"
    assert _extract_hive_partition("/") == "(unpartitioned)"


def test_partition_rollups_and_pyspark_hint():
    entries = [
        FileEntry(
            path=f"s3://b/events/dt=2026-01-01/p-{i}.parquet",
            prefix="events/dt=2026-01-01/",
            size_bytes=512 * 1024,
        )
        for i in range(4)
    ] + [
        FileEntry(
            path="s3://b/events/dt=2026-01-02/p-0.parquet",
            prefix="events/dt=2026-01-02/",
            size_bytes=128 * MB,
        )
    ]
    res = evaluate_entries(
        "s3://b/events/",
        "s3",
        entries,
        min_mb=64.0,
        max_small_ratio=0.3,
        group_by_partition=True,
    )
    assert res.verdict == "FAIL"
    assert len(res.partition_rollups) == 2
    assert res.partition_rollups[0].prefix == "dt=2026-01-01"
    assert res.partition_rollups[0].small_file_count == 4
    assert any("PySpark hint:" in r and "coalesce(" in r for r in res.recommendations)


def test_cli_audit_github_summary_with_partition_rollups(tmp_path: Path, capsys):
    for i in range(3):
        _write_fake_parquet(tmp_path / "dt=2026-01-01" / f"p-{i}.parquet", payload_bytes=2048)
    _write_fake_parquet(tmp_path / "dt=2026-01-02" / "p-0.parquet", payload_bytes=1024 * 1024)

    code = main(
        [
            "audit",
            str(tmp_path),
            "--min-mb",
            "1",
            "--group-by-partition",
            "--format",
            "github-summary",
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "### parquet-preflight audit" in out
    assert "#### Hive partition rollups" in out
    assert "`dt=2026-01-01`" in out
    assert "| Metric | Value |" in out


def test_cli_write_plan_github_summary(capsys):
    code = main(
        [
            "write-plan",
            "--total-gb",
            "0.02",
            "--partitions",
            "2000",
            "--slots",
            "1000",
            "--task-seconds",
            "2",
            "--format",
            "github-summary",
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "### parquet-preflight write-plan" in out
    assert "Est. commit burst" in out
    assert "HIGH" in out


def test_pyproject_has_urls_for_pypi():
    pyproject_path = Path(__file__).resolve().parent.parent / "pyproject.toml"
    text = pyproject_path.read_text(encoding="utf-8")
    assert "[project.urls]" in text
    for key in ("Homepage", "Repository", "Documentation", "Issues"):
        assert f"{key} =" in text


def test_json_output_includes_schema_version(tmp_path: Path, capsys):
    _write_fake_parquet(tmp_path / "p-0.parquet", payload_bytes=2048)

    code_audit = main(["audit", str(tmp_path), "--format", "json"])
    assert code_audit in (0, 1)
    audit_payload = json.loads(capsys.readouterr().out)
    assert audit_payload["schema_version"] == SCHEMA_VERSION

    code_plan = main(["write-plan", "--total-gb", "0.02", "--partitions", "2000", "--json"])
    assert code_plan == 0
    plan_payload = json.loads(capsys.readouterr().out)
    assert plan_payload["schema_version"] == SCHEMA_VERSION
