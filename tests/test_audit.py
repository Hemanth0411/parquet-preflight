"""Tests for Parquet small-file audit logic."""

import struct
from pathlib import Path

import pytest

from parquet_preflight.audit import MB, evaluate_entries, run_audit
from parquet_preflight.models import FileEntry
from parquet_preflight.scanner import PreflightError


def _write_fake_parquet(path: Path, payload_bytes: int, footer_bytes: int = 512) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    trailer = struct.pack("<I", footer_bytes) + b"PAR1"
    path.write_bytes(b"PAR1" + (b"a" * payload_bytes) + (b"f" * footer_bytes) + trailer)


def test_healthy_files_pass():
    entries = [
        FileEntry(path=f"s3://b/t/part-{i}.parquet", prefix="t/", size_bytes=128 * MB)
        for i in range(10)
    ]
    res = evaluate_entries("s3://b/t/", "s3", entries, min_mb=64.0, max_small_ratio=0.3)
    assert res.verdict == "PASS"
    assert res.small_file_count == 0
    assert res.small_file_ratio == 0.0


def test_many_tiny_files_fail():
    entries = [
        FileEntry(path=f"s3://b/t/part-{i}.parquet", prefix="t/", size_bytes=10 * 1024)
        for i in range(1200)
    ]
    res = evaluate_entries("s3://b/t/", "s3", entries, min_mb=64.0, max_small_ratio=0.3)
    assert res.verdict == "FAIL"
    assert res.small_file_count == 1200
    assert any("503 SlowDown" in r for r in res.reasons)
    assert res.recommendations


def test_small_ratio_warn_on_small_count():
    entries = [
        FileEntry(path=f"local/p-{i}.parquet", prefix="/", size_bytes=5 * MB) for i in range(6)
    ] + [
        FileEntry(path=f"local/big-{i}.parquet", prefix="/", size_bytes=128 * MB) for i in range(4)
    ]
    res = evaluate_entries("local/", "local", entries, min_mb=64.0, max_small_ratio=0.3)
    assert res.verdict == "WARN"
    assert res.small_file_count == 6
    assert res.small_file_ratio == 0.6


def test_local_audit_samples_footer_overhead(tmp_path: Path):
    # Tiny file where footer is ~60% of total file size.
    _write_fake_parquet(
        tmp_path / "dt=2026-01-01" / "part-0.parquet", payload_bytes=4000, footer_bytes=6000
    )
    _write_fake_parquet(
        tmp_path / "dt=2026-01-01" / "part-1.parquet", payload_bytes=4000, footer_bytes=6000
    )

    res = run_audit(str(tmp_path), min_mb=1.0, max_small_ratio=0.3)
    assert res.source == "local"
    assert res.file_count == 2
    assert res.footer_stats is not None
    assert res.footer_stats.valid_parquet_files == 2
    assert res.footer_stats.avg_footer_overhead_pct > 55.0
    assert res.worst_prefixes[0].prefix == "dt=2026-01-01"


def test_empty_directory_raises_preflight_error(tmp_path: Path):
    with pytest.raises(PreflightError, match="No matching Parquet files"):
        run_audit(str(tmp_path))
