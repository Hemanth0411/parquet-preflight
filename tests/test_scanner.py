"""Tests for URI parsing and mocked S3 scanning (no live AWS required)."""

import io
import struct
import sys
import types
from unittest.mock import MagicMock, patch

import pytest

from parquet_preflight.scanner import (
    PreflightError,
    is_s3_uri,
    parse_s3_uri,
    read_s3_footer_length,
    scan_s3,
)


def test_is_s3_uri():
    assert is_s3_uri("s3://bucket/prefix/") is True
    assert is_s3_uri("./local/dir") is False


def test_parse_s3_uri_valid():
    assert parse_s3_uri("s3://my-bucket/path/to/data/") == ("my-bucket", "path/to/data/")
    assert parse_s3_uri("s3://my-bucket") == ("my-bucket", "")


def test_parse_s3_uri_invalid():
    with pytest.raises(PreflightError, match="Invalid S3 URI"):
        parse_s3_uri("s3:///no-bucket")


def test_scan_s3_paginates_and_filters_parquet():
    fake_paginator = MagicMock()
    fake_paginator.paginate.return_value = [
        {
            "Contents": [
                {"Key": "lake/dt=2026-01-01/", "Size": 0},
                {"Key": "lake/dt=2026-01-01/_SUCCESS", "Size": 0},
                {"Key": "lake/dt=2026-01-01/part-0.parquet", "Size": 10240},
            ]
        },
        {
            "Contents": [
                {"Key": "lake/dt=2026-01-02/part-1.parquet", "Size": 20480},
            ]
        },
    ]
    fake_client = MagicMock()
    fake_client.get_paginator.return_value = fake_paginator

    # Provide a lightweight fake botocore.exceptions so tests pass even without boto3 installed.
    fake_exc_mod = types.ModuleType("botocore.exceptions")
    fake_exc_mod.BotoCoreError = type("BotoCoreError", (Exception,), {})
    fake_exc_mod.ClientError = type("ClientError", (Exception,), {})
    fake_exc_mod.NoCredentialsError = type("NoCredentialsError", (Exception,), {})
    fake_botocore = types.ModuleType("botocore")
    fake_botocore.exceptions = fake_exc_mod

    with (
        patch.dict(
            sys.modules,
            {"botocore": fake_botocore, "botocore.exceptions": fake_exc_mod},
        ),
        patch("parquet_preflight.scanner._make_s3_client", return_value=fake_client),
    ):
        entries, client = scan_s3("s3://demo-bucket/lake/")

    assert client is fake_client
    assert len(entries) == 2
    assert entries[0].path == "s3://demo-bucket/lake/dt=2026-01-01/part-0.parquet"
    assert entries[0].prefix == "lake/dt=2026-01-01/"
    assert entries[0].size_bytes == 10240
    assert entries[1].path == "s3://demo-bucket/lake/dt=2026-01-02/part-1.parquet"


def test_read_s3_footer_length_range_get():
    trailer = struct.pack("<I", 4096) + b"PAR1"
    fake_client = MagicMock()
    fake_client.get_object.return_value = {"Body": io.BytesIO(trailer)}

    length = read_s3_footer_length(fake_client, "s3://demo/table/part-0.parquet", 10240)
    assert length == 4096
    fake_client.get_object.assert_called_once_with(
        Bucket="demo",
        Key="table/part-0.parquet",
        Range="bytes=-8",
    )
