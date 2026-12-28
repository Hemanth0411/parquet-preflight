"""Adversarial synthetic tests for parquet-preflight v0.1.0.

Covers boundary conditions, malformed inputs, mocked S3 error paths, audit verdict
edges, write-plan validation, and CLI contract checks.
"""

from __future__ import annotations

import io
import json
import struct
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from parquet_preflight.audit import MB, evaluate_entries, run_audit
from parquet_preflight.cli import main
from parquet_preflight.footer import parse_footer_length, read_local_footer_length
from parquet_preflight.models import FileEntry
from parquet_preflight.scanner import (
    PreflightError,
    parse_s3_uri,
    read_footer_length,
    read_s3_footer_length,
    scan_local,
    scan_s3,
)
from parquet_preflight.write_plan import GB, plan_write


def _write_fake_parquet(
    path: Path,
    payload_bytes: int,
    footer_bytes: int = 256,
    magic: bytes = b"PAR1",
) -> int:
    """Write a synthetic Parquet file and return its total size in bytes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    trailer = struct.pack("<I", footer_bytes) + magic
    blob = b"PAR1" + (b"x" * payload_bytes) + (b"f" * footer_bytes) + trailer
    path.write_bytes(blob)
    return len(blob)


def _make_fake_botocore_module() -> tuple[types.ModuleType, types.ModuleType]:
    """Create a lightweight fake botocore.exceptions module for offline S3 tests."""
    exc_mod = types.ModuleType("botocore.exceptions")
    exc_mod.BotoCoreError = type("BotoCoreError", (Exception,), {})
    exc_mod.ClientError = type("ClientError", (Exception,), {})
    exc_mod.NoCredentialsError = type("NoCredentialsError", (Exception,), {})
    botocore_mod = types.ModuleType("botocore")
    botocore_mod.exceptions = exc_mod
    return botocore_mod, exc_mod


# ---------------------------------------------------------------------------
# 1. Footer parsing & local file edge cases
# ---------------------------------------------------------------------------


class TestFooterAdversarial:
    @pytest.mark.parametrize("size", [0, 4, 7])
    def test_short_files_return_none(self, tmp_path: Path, size: int):
        f = tmp_path / f"short_{size}.parquet"
        f.write_bytes(b"PAR1"[:size] if size <= 4 else b"a" * size)
        assert read_local_footer_length(str(f), size) is None
        assert parse_footer_length(f.read_bytes(), size) is None

    def test_eight_byte_file_with_zero_footer_len(self, tmp_path: Path):
        trailer = struct.pack("<I", 0) + b"PAR1"
        f = tmp_path / "minimal.parquet"
        f.write_bytes(trailer)
        assert len(trailer) == 8
        assert parse_footer_length(trailer, 8) == 0
        assert read_local_footer_length(str(f), 8) == 0

    def test_footer_len_equals_file_size_minus_8_is_valid(self, tmp_path: Path):
        file_size = 108
        footer_len = file_size - 8  # exact upper bound
        blob = b"f" * footer_len + struct.pack("<I", footer_len) + b"PAR1"
        f = tmp_path / "exact_max_footer.parquet"
        f.write_bytes(blob)
        assert parse_footer_length(blob[-8:], file_size) == footer_len
        assert read_local_footer_length(str(f), file_size) == footer_len

    def test_footer_len_equals_file_size_minus_7_overflows_to_none(self, tmp_path: Path):
        file_size = 108
        footer_len = file_size - 7  # off-by-one overflow
        trailer = struct.pack("<I", footer_len) + b"PAR1"
        blob = b"x" * (file_size - 8) + trailer
        f = tmp_path / "overflow_footer.parquet"
        f.write_bytes(blob)
        assert parse_footer_length(trailer, file_size) is None
        assert read_local_footer_length(str(f), file_size) is None

    @pytest.mark.parametrize(
        "bad_magic",
        [b"PAR0", b"par1", b"PAR2", b"\x00\x00\x00\x00", b"PAR"],
    )
    def test_corrupted_or_truncated_magic_returns_none(self, bad_magic: bytes):
        trailer = struct.pack("<I", 16) + bad_magic
        assert parse_footer_length(trailer, 128) is None

    def test_uint32_max_footer_len_returns_none(self):
        trailer = struct.pack("<I", 0xFFFFFFFF) + b"PAR1"
        assert parse_footer_length(trailer, 1024 * 1024) is None

    def test_file_size_smaller_than_8_with_valid_trailer_bytes_returns_none(self):
        trailer = struct.pack("<I", 0) + b"PAR1"
        assert parse_footer_length(trailer, 7) is None

    def test_binary_garbage_file_returns_none(self, tmp_path: Path):
        garbage = bytes(range(256)) * 4
        f = tmp_path / "garbage.parquet"
        f.write_bytes(garbage)
        assert read_local_footer_length(str(f), len(garbage)) is None

    def test_missing_local_file_returns_none(self, tmp_path: Path):
        missing = tmp_path / "does_not_exist.parquet"
        assert read_local_footer_length(str(missing), 1024) is None


# ---------------------------------------------------------------------------
# 2. Scanner edge cases (local + mocked S3)
# ---------------------------------------------------------------------------


class TestScannerAdversarial:
    def test_uppercase_parquet_extension_is_matched(self, tmp_path: Path):
        _write_fake_parquet(tmp_path / "DATA.PARQUET", payload_bytes=128)
        _write_fake_parquet(tmp_path / "Mixed.ParQuEt", payload_bytes=128)
        entries = scan_local(str(tmp_path))
        names = sorted(Path(e.path).name for e in entries)
        assert names == ["DATA.PARQUET", "Mixed.ParQuEt"]

    def test_include_all_skips_underscore_and_hidden_files(self, tmp_path: Path):
        (tmp_path / "_SUCCESS").write_bytes(b"")
        (tmp_path / "_committed_123").write_bytes(b"")
        (tmp_path / ".hidden").write_bytes(b"secret")
        (tmp_path / ".part.parquet.crc").write_bytes(b"crc")
        (tmp_path / "part-0000").write_bytes(b"data")
        _write_fake_parquet(tmp_path / "part-0001.parquet", payload_bytes=64)

        default_entries = scan_local(str(tmp_path), include_all=False)
        assert [Path(e.path).name for e in default_entries] == ["part-0001.parquet"]

        all_entries = scan_local(str(tmp_path), include_all=True)
        assert sorted(Path(e.path).name for e in all_entries) == ["part-0000", "part-0001.parquet"]

    def test_single_file_target(self, tmp_path: Path):
        single = tmp_path / "only.parquet"
        size = _write_fake_parquet(single, payload_bytes=512, footer_bytes=128)
        entries = scan_local(str(single))
        assert len(entries) == 1
        assert entries[0].path == str(single)
        assert entries[0].size_bytes == size
        assert entries[0].prefix == str(tmp_path)

    def test_deeply_nested_hive_partitions(self, tmp_path: Path):
        rel = Path("year=2026") / "month=01" / "day=01" / "hour=23"
        _write_fake_parquet(tmp_path / rel / "part-0.parquet", payload_bytes=256)
        entries = scan_local(str(tmp_path))
        assert len(entries) == 1
        assert entries[0].prefix == str(rel)

    def test_max_files_cap_positive(self, tmp_path: Path):
        for i in range(10):
            _write_fake_parquet(tmp_path / f"part-{i:02d}.parquet", payload_bytes=64)
        entries = scan_local(str(tmp_path), max_files=3)
        assert len(entries) == 3

    def test_max_files_zero_returns_empty_list(self, tmp_path: Path):
        for i in range(3):
            _write_fake_parquet(tmp_path / f"part-{i}.parquet", payload_bytes=64)
        entries = scan_local(str(tmp_path), max_files=0)
        assert entries == []

    def test_parse_s3_uri_rejects_bad_schemes(self):
        for bad in ["http://bucket/prefix", "s3://", "s3:///only-prefix", "not-a-uri"]:
            with pytest.raises(PreflightError, match="Invalid S3 URI"):
                parse_s3_uri(bad)

    def test_scan_s3_empty_contents_returns_empty_list(self):
        fake_paginator = MagicMock()
        fake_paginator.paginate.return_value = [{"IsTruncated": False}]
        fake_client = MagicMock()
        fake_client.get_paginator.return_value = fake_paginator
        botocore_mod, exc_mod = _make_fake_botocore_module()

        with (
            patch.dict(
                sys.modules,
                {"botocore": botocore_mod, "botocore.exceptions": exc_mod},
            ),
            patch("parquet_preflight.scanner._make_s3_client", return_value=fake_client),
        ):
            entries, client = scan_s3("s3://demo-bucket/empty/")

        assert client is fake_client
        assert entries == []

    @pytest.mark.parametrize(
        "exc_name,match_text",
        [
            ("NoCredentialsError", "No AWS credentials"),
            ("ClientError", "S3 error while scanning"),
            ("BotoCoreError", "S3 error while scanning"),
        ],
    )
    def test_scan_s3_errors_raise_preflight_error(self, exc_name: str, match_text: str):
        botocore_mod, exc_mod = _make_fake_botocore_module()
        exc_cls = getattr(exc_mod, exc_name)

        fake_paginator = MagicMock()
        fake_paginator.paginate.side_effect = exc_cls("boom")
        fake_client = MagicMock()
        fake_client.get_paginator.return_value = fake_paginator

        with (
            patch.dict(
                sys.modules,
                {"botocore": botocore_mod, "botocore.exceptions": exc_mod},
            ),
            patch("parquet_preflight.scanner._make_s3_client", return_value=fake_client),
            pytest.raises(PreflightError, match=match_text),
        ):
            scan_s3("s3://demo-bucket/data/")

    def test_scan_s3_without_botocore_raises_preflight_error(self):
        with (
            patch.dict(sys.modules, {"botocore": None, "botocore.exceptions": None}),
            pytest.raises(PreflightError, match="boto3"),
        ):
            scan_s3("s3://demo-bucket/data/")

    def test_scan_s3_max_files_zero_returns_empty_list(self):
        fake_paginator = MagicMock()
        fake_paginator.paginate.return_value = [
            {"Contents": [{"Key": "prefix/part-0.parquet", "Size": 1024}]}
        ]
        fake_client = MagicMock()
        fake_client.get_paginator.return_value = fake_paginator
        botocore_mod, exc_mod = _make_fake_botocore_module()

        with (
            patch.dict(
                sys.modules,
                {"botocore": botocore_mod, "botocore.exceptions": exc_mod},
            ),
            patch("parquet_preflight.scanner._make_s3_client", return_value=fake_client),
        ):
            entries, _ = scan_s3("s3://demo-bucket/prefix/", max_files=0)

        assert entries == []

    def test_read_s3_footer_length_returns_none_on_client_error(self):
        botocore_mod, exc_mod = _make_fake_botocore_module()
        fake_client = MagicMock()
        fake_client.get_object.side_effect = exc_mod.ClientError("AccessDenied")

        with patch.dict(
            sys.modules,
            {"botocore": botocore_mod, "botocore.exceptions": exc_mod},
        ):
            assert read_s3_footer_length(fake_client, "s3://demo/part.parquet", 1024) is None

    def test_read_s3_footer_length_returns_none_for_small_file_without_get_object(self):
        fake_client = MagicMock()
        assert read_s3_footer_length(fake_client, "s3://demo/tiny.parquet", 7) is None
        fake_client.get_object.assert_not_called()

    def test_read_s3_footer_length_returns_none_when_body_shorter_than_8_bytes(self):
        fake_client = MagicMock()
        fake_client.get_object.return_value = {"Body": io.BytesIO(b"PAR1")}
        assert read_s3_footer_length(fake_client, "s3://demo/short.parquet", 1024) is None

    def test_read_footer_length_s3_without_client_returns_none(self):
        entry = FileEntry(path="s3://demo/part.parquet", prefix="/", size_bytes=1024)
        assert read_footer_length(entry, s3_client=None) is None


# ---------------------------------------------------------------------------
# 3. Audit edge cases
# ---------------------------------------------------------------------------


class TestAuditAdversarial:
    def test_max_small_ratio_boundaries(self):
        # 5 small (10 MB) + 5 large (128 MB) => small_ratio = 0.5
        entries = [
            FileEntry(path=f"p/small-{i}.parquet", prefix="p/", size_bytes=10 * MB)
            for i in range(5)
        ] + [
            FileEntry(path=f"p/large-{i}.parquet", prefix="p/", size_bytes=128 * MB)
            for i in range(5)
        ]

        # Exact equality small_ratio == max_small_ratio -> PASS
        res_eq = evaluate_entries("p/", "local", entries, min_mb=64.0, max_small_ratio=0.5)
        assert res_eq.small_file_ratio == 0.5
        assert res_eq.verdict == "PASS"

        # max_small_ratio = 0.0 with 0 small files -> PASS
        large_only = [e for e in entries if e.size_bytes >= 64 * MB]
        res_zero = evaluate_entries("p/", "local", large_only, min_mb=64.0, max_small_ratio=0.0)
        assert res_zero.verdict == "PASS"

        # max_small_ratio = 1.0 with all small (non-tiny) files -> PASS
        small_only = [e for e in entries if e.size_bytes < 64 * MB]
        res_one = evaluate_entries("p/", "local", small_only, min_mb=64.0, max_small_ratio=1.0)
        assert res_one.verdict == "PASS"

    @pytest.mark.parametrize("bad_min_mb", [0.0, -1.0, -64.0])
    def test_invalid_min_mb_raises_preflight_error(self, bad_min_mb: float):
        entries = [FileEntry(path="a.parquet", prefix="/", size_bytes=128 * MB)]
        with pytest.raises(PreflightError, match="--min-mb"):
            evaluate_entries("p/", "local", entries, min_mb=bad_min_mb)

    def test_nan_min_mb_raises_preflight_error(self):
        entries = [FileEntry(path="a.parquet", prefix="/", size_bytes=128 * MB)]
        with pytest.raises(PreflightError, match="--min-mb"):
            evaluate_entries("p/", "local", entries, min_mb=float("nan"))

    @pytest.mark.parametrize("bad_ratio", [-0.01, -1.0, 1.01, 2.0, float("nan")])
    def test_invalid_max_small_ratio_raises_preflight_error(self, bad_ratio: float):
        entries = [FileEntry(path="a.parquet", prefix="/", size_bytes=128 * MB)]
        with pytest.raises(PreflightError, match="--max-small-ratio"):
            evaluate_entries("p/", "local", entries, max_small_ratio=bad_ratio)

    def test_single_huge_file_passes(self):
        entries = [FileEntry(path="huge.parquet", prefix="/", size_bytes=50 * GB)]
        res = evaluate_entries("huge.parquet", "local", entries)
        assert res.verdict == "PASS"
        assert res.file_count == 1
        assert res.min_bytes == res.median_bytes == res.avg_bytes == res.max_bytes == 50 * GB
        assert res.buckets[-1].label == ">= 256 MB"
        assert res.buckets[-1].count == 1

    def test_1000_tiny_files_fail_even_with_max_small_ratio_1(self):
        entries = [
            FileEntry(path=f"t/{i}.parquet", prefix="t/", size_bytes=1024) for i in range(1000)
        ]
        res = evaluate_entries("t/", "local", entries, min_mb=1.0, max_small_ratio=1.0)
        assert res.verdict == "FAIL"
        assert any("503 SlowDown" in r for r in res.reasons)

    def test_footer_overhead_threshold_25_0_vs_24_9(self, tmp_path: Path):
        # Use files >= 1 MB so tiny-file rules do not mask the footer overhead threshold.
        # total = 4 (hdr) + payload + footer + 8 (trailer) = 2,000,000 bytes (~1.91 MB).
        # Exact 25.0%: footer = 500,000 => payload = 1,499,988.
        exact_25 = tmp_path / "exact25"
        _write_fake_parquet(exact_25 / "a.parquet", payload_bytes=1_499_988, footer_bytes=500_000)
        res_25 = run_audit(str(exact_25), min_mb=1.0, max_small_ratio=1.0, sample_footers=10)
        assert res_25.footer_stats is not None
        assert res_25.footer_stats.avg_footer_overhead_pct == 25.0
        assert res_25.verdict == "WARN"
        assert any("footer overhead" in r for r in res_25.reasons)

        # Exact 24.9%: footer = 498,000 => payload = 1,501,988.
        under_25 = tmp_path / "under25"
        _write_fake_parquet(under_25 / "a.parquet", payload_bytes=1_501_988, footer_bytes=498_000)
        res_249 = run_audit(str(under_25), min_mb=1.0, max_small_ratio=1.0, sample_footers=10)
        assert res_249.footer_stats is not None
        assert res_249.footer_stats.avg_footer_overhead_pct == 24.9
        assert res_249.verdict == "PASS"

    def test_sample_footers_zero_returns_none(self, tmp_path: Path):
        _write_fake_parquet(tmp_path / "a.parquet", payload_bytes=1024, footer_bytes=512)
        res = run_audit(str(tmp_path), min_mb=0.001, max_small_ratio=1.0, sample_footers=0)
        assert res.footer_stats is None

    def test_top_prefixes_limit(self):
        entries = [
            FileEntry(path=f"p{i}/a.parquet", prefix=f"p{i}/", size_bytes=1 * MB) for i in range(10)
        ]
        res = evaluate_entries("root/", "local", entries, top_prefixes=3)
        assert len(res.worst_prefixes) == 3

    def test_top_prefixes_negative_does_not_slice_from_end(self):
        entries = [
            FileEntry(path=f"p{i}/a.parquet", prefix=f"p{i}/", size_bytes=1 * MB) for i in range(10)
        ]
        with pytest.raises(PreflightError):
            evaluate_entries("root/", "local", entries, top_prefixes=-1)

    def test_median_vs_avg_on_skewed_sizes(self):
        # 9 tiny files of 1000 bytes + 1 huge file of 100 MB.
        entries = [
            FileEntry(path=f"s/{i}.parquet", prefix="s/", size_bytes=1000) for i in range(9)
        ] + [FileEntry(path="s/huge.parquet", prefix="s/", size_bytes=100 * MB)]
        res = evaluate_entries("s/", "local", entries, min_mb=64.0, max_small_ratio=0.3)
        assert res.median_bytes == 1000.0
        assert res.avg_bytes > 10 * MB
        assert res.median_bytes < res.avg_bytes / 1000


# ---------------------------------------------------------------------------
# 4. Write-plan & CLI edge cases
# ---------------------------------------------------------------------------


class TestWritePlanAndCLIAdversarial:
    @pytest.mark.parametrize(
        "extra_args",
        [
            ["--total-gb", "0", "--partitions", "10"],
            ["--total-gb", "-5", "--partitions", "10"],
            ["--total-gb", "1", "--partitions", "0"],
            ["--total-gb", "1", "--partitions", "-3"],
            ["--total-gb", "1", "--partitions", "10", "--target-mb", "0"],
            ["--total-gb", "1", "--partitions", "10", "--target-mb", "-16"],
            ["--total-gb", "1", "--partitions", "10", "--slots", "0"],
            ["--total-gb", "1", "--partitions", "10", "--slots", "-4"],
            ["--total-gb", "1", "--partitions", "10", "--task-seconds", "0"],
            ["--total-gb", "1", "--partitions", "10", "--task-seconds", "-2"],
            ["--rows", "0", "--row-bytes", "100", "--partitions", "10"],
            ["--rows", "-100", "--row-bytes", "100", "--partitions", "10"],
            ["--rows", "1000", "--row-bytes", "0", "--partitions", "10"],
            ["--rows", "1000", "--row-bytes", "-10", "--partitions", "10"],
        ],
    )
    def test_write_plan_zero_or_negative_values_exit_2(self, extra_args: list[str], capsys):
        code = main(["write-plan", *extra_args])
        assert code == 2
        assert "error:" in capsys.readouterr().err

    def test_write_plan_nan_total_gb_exits_2(self, capsys):
        code = main(["write-plan", "--total-gb", "nan", "--partitions", "10"])
        assert code == 2
        assert "error:" in capsys.readouterr().err

    def test_write_plan_rows_without_row_bytes_exits_2(self, capsys):
        code = main(["write-plan", "--rows", "100000", "--partitions", "10"])
        assert code == 2
        assert "--row-bytes" in capsys.readouterr().err

    def test_write_plan_total_gb_and_rows_mutually_exclusive(self):
        with pytest.raises(SystemExit) as exc_info:
            main(["write-plan", "--total-gb", "1", "--rows", "1000", "--partitions", "10"])
        assert exc_info.value.code == 2

    def test_slots_less_than_vs_greater_than_partitions(self):
        # slots < partitions => capped at slots
        res_capped = plan_write(
            total_bytes=10 * GB,
            partitions=100,
            slots=20,
            estimated_task_seconds=2.0,
        )
        assert res_capped.estimated_commits_per_sec == 10.0  # 20 / 2.0

        # slots > partitions => capped at partitions
        res_limited = plan_write(
            total_bytes=10 * GB,
            partitions=100,
            slots=500,
            estimated_task_seconds=2.0,
        )
        assert res_limited.estimated_commits_per_sec == 50.0  # 100 / 2.0

    def test_fail_on_risk_medium_vs_high(self, capsys):
        # ~500 MB / 100 partitions = 5 MB/file => MEDIUM risk
        base = ["write-plan", "--total-gb", "0.5", "--partitions", "100", "--json"]
        assert main([*base, "--fail-on-risk", "high"]) == 0
        payload_high = json.loads(capsys.readouterr().out)
        assert payload_high["risk"] == "MEDIUM"

        assert main([*base, "--fail-on-risk", "medium"]) == 1
        payload_med = json.loads(capsys.readouterr().out)
        assert payload_med["risk"] == "MEDIUM"

    def test_json_validity_on_every_audit_verdict(self, tmp_path: Path, capsys):
        # PASS
        pass_dir = tmp_path / "pass"
        _write_fake_parquet(pass_dir / "big.parquet", payload_bytes=2 * MB, footer_bytes=256)
        assert main(["audit", str(pass_dir), "--min-mb", "1", "--json"]) == 0
        pass_data = json.loads(capsys.readouterr().out)
        assert pass_data["verdict"] == "PASS"

        # WARN (footer overhead >= 25%)
        warn_dir = tmp_path / "warn"
        _write_fake_parquet(warn_dir / "a.parquet", payload_bytes=2000, footer_bytes=2000)
        assert (
            main(
                [
                    "audit",
                    str(warn_dir),
                    "--min-mb",
                    "0.001",
                    "--max-small-ratio",
                    "1.0",
                    "--json",
                ]
            )
            == 0
        )
        warn_data = json.loads(capsys.readouterr().out)
        assert warn_data["verdict"] == "WARN"

        # FAIL
        fail_dir = tmp_path / "fail"
        _write_fake_parquet(fail_dir / "tiny.parquet", payload_bytes=100, footer_bytes=100)
        assert main(["audit", str(fail_dir), "--min-mb", "1", "--json"]) == 1
        fail_data = json.loads(capsys.readouterr().out)
        assert fail_data["verdict"] == "FAIL"

    def test_non_ascii_and_spaces_in_local_directory_names(self, tmp_path: Path, capsys):
        weird_dir = tmp_path / "data dir" / "region=café_日本語"
        _write_fake_parquet(weird_dir / "part 0.parquet", payload_bytes=2 * MB, footer_bytes=128)
        code = main(["audit", str(tmp_path / "data dir"), "--min-mb", "1", "--json"])
        assert code == 0
        payload = json.loads(capsys.readouterr().out)
        assert payload["file_count"] == 1
        assert payload["verdict"] == "PASS"
        assert "café_日本語" in payload["worst_prefixes"][0]["prefix"]
