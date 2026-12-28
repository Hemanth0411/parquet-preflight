"""End-to-end CLI tests (exit codes, JSON output, error handling)."""

import json
import struct
from pathlib import Path

from parquet_preflight.cli import main


def _write_fake_parquet(path: Path, payload_bytes: int, footer_bytes: int = 256) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    trailer = struct.pack("<I", footer_bytes) + b"PAR1"
    path.write_bytes(b"PAR1" + (b"x" * payload_bytes) + (b"f" * footer_bytes) + trailer)


def test_cli_audit_warn_json_and_fail_on_warn(tmp_path: Path, capsys):
    # 3 small files (< 1 MB) + 2 healthy files (>= 1 MB) => 60% small ratio => WARN.
    for i in range(3):
        _write_fake_parquet(tmp_path / f"small-{i}.parquet", payload_bytes=2048, footer_bytes=2048)
    for i in range(2):
        _write_fake_parquet(
            tmp_path / f"ok-{i}.parquet", payload_bytes=1024 * 1024, footer_bytes=512
        )

    code = main(["audit", str(tmp_path), "--min-mb", "1", "--max-small-ratio", "0.5", "--json"])
    assert code == 0  # WARN without --fail-on-warn

    payload = json.loads(capsys.readouterr().out)
    assert payload["file_count"] == 5
    assert payload["verdict"] == "WARN"
    assert payload["footer_stats"]["valid_parquet_files"] == 5

    code_strict = main(
        ["audit", str(tmp_path), "--min-mb", "1", "--max-small-ratio", "0.5", "--fail-on-warn"]
    )
    assert code_strict == 1


def test_cli_audit_fail_on_all_tiny(tmp_path: Path, capsys):
    for i in range(5):
        _write_fake_parquet(tmp_path / f"tiny-{i}.parquet", payload_bytes=2048, footer_bytes=2048)

    code = main(["audit", str(tmp_path), "--min-mb", "1", "--json"])
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["verdict"] == "FAIL"


def test_cli_write_plan_rows_high_risk(capsys):
    code = main(
        [
            "write-plan",
            "--rows",
            "100000",
            "--row-bytes",
            "100",
            "--partitions",
            "2000",
            "--slots",
            "1500",
            "--task-seconds",
            "2",
            "--fail-on-risk",
            "high",
            "--json",
        ]
    )
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["risk"] == "HIGH"
    assert payload["recommended_coalesce"] == 1


def test_cli_write_plan_text_output(capsys):
    code = main(
        [
            "write-plan",
            "--total-gb",
            "0.02",
            "--partitions",
            "2000",
            "--slots",
            "1500",
            "--task-seconds",
            "2",
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "parquet-preflight write-plan  [RISK: HIGH]" in out
    assert "Recommended coalesce: 1" in out
    assert "Est. commit burst:" in out


def test_cli_missing_path_returns_2(capsys):
    code = main(["audit", "nonexistent_dir_xyz_123"])
    assert code == 2
    assert "error:" in capsys.readouterr().err
