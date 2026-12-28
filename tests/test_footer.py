"""Tests for zero-dependency Parquet footer parsing."""

import struct
from pathlib import Path

from parquet_preflight.footer import parse_footer_length, read_local_footer_length


def _make_fake_parquet(data_bytes: int, footer_bytes: int) -> bytes:
    header = b"PAR1"
    body = b"x" * data_bytes
    footer = b"f" * footer_bytes
    trailer = struct.pack("<I", footer_bytes) + b"PAR1"
    return header + body + footer + trailer


def test_parse_valid_trailer():
    blob = _make_fake_parquet(data_bytes=4096, footer_bytes=2048)
    assert parse_footer_length(blob[-8:], len(blob)) == 2048


def test_parse_invalid_magic():
    bad_trailer = struct.pack("<I", 100) + b"NOPE"
    assert parse_footer_length(bad_trailer, 500) is None


def test_parse_footer_larger_than_file():
    bad_trailer = struct.pack("<I", 9999) + b"PAR1"
    assert parse_footer_length(bad_trailer, 500) is None


def test_read_local_footer_length(tmp_path: Path):
    target = tmp_path / "sample.parquet"
    blob = _make_fake_parquet(data_bytes=1024, footer_bytes=1500)
    target.write_bytes(blob)

    assert read_local_footer_length(str(target), len(blob)) == 1500

