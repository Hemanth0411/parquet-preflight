"""Local filesystem and Amazon S3 scanners for Parquet files.

Designed to work with zero extra installs in AWS CloudShell, where `boto3`
and IAM credentials are already present in the environment.
"""

from __future__ import annotations

import contextlib
import os
from urllib.parse import urlparse

from parquet_preflight.footer import parse_footer_length, read_local_footer_length
from parquet_preflight.models import FileEntry


class PreflightError(RuntimeError):
    """User-facing error (bad input, missing boto3, auth failure, etc.)."""


def is_s3_uri(target: str) -> bool:
    return target.startswith("s3://")


def parse_s3_uri(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    bucket = parsed.netloc
    prefix = parsed.path.lstrip("/")
    if parsed.scheme != "s3" or not bucket:
        raise PreflightError(f"Invalid S3 URI: {uri!r}. Expected s3://bucket/prefix.")
    return bucket, prefix


def _matches_parquet(name: str, include_all: bool) -> bool:
    if include_all:
        base = os.path.basename(name)
        return not base.startswith("_") and not base.startswith(".")
    return name.lower().endswith(".parquet")


def scan_local(
    root_path: str,
    include_all: bool = False,
    max_files: int | None = None,
) -> list[FileEntry]:
    if not os.path.exists(root_path):
        raise PreflightError(f"Local path does not exist: {root_path}")

    entries: list[FileEntry] = []

    if max_files is not None and max_files <= 0:
        return entries

    if os.path.isfile(root_path):
        try:
            size = os.path.getsize(root_path)
        except OSError as exc:
            raise PreflightError(f"Could not read file size for {root_path}: {exc}") from exc
        parent = os.path.dirname(root_path) or "."
        entries.append(FileEntry(path=root_path, prefix=parent, size_bytes=size))
        return entries

    for dirpath, _dirnames, filenames in os.walk(root_path):
        filenames.sort()
        for fname in filenames:
            if not _matches_parquet(fname, include_all):
                continue
            full = os.path.join(dirpath, fname)
            try:
                size = os.path.getsize(full)
            except OSError:
                continue
            rel_prefix = os.path.relpath(dirpath, root_path)
            if rel_prefix == ".":
                rel_prefix = "/"
            entries.append(FileEntry(path=full, prefix=rel_prefix, size_bytes=size))
            if max_files is not None and len(entries) >= max_files:
                return entries

    return entries


def _make_s3_client(profile: str | None = None, region: str | None = None):
    try:
        import boto3
        from botocore.config import Config
    except ImportError as exc:
        raise PreflightError(
            "Scanning s3:// URIs requires boto3. "
            "Install it with `pip install 'parquet-preflight[s3]'` "
            "(or run inside AWS CloudShell, where boto3 is preinstalled)."
        ) from exc

    session_kwargs = {}
    if profile:
        session_kwargs["profile_name"] = profile
    if region:
        session_kwargs["region_name"] = region

    session = boto3.session.Session(**session_kwargs)
    config = Config(
        retries={"max_attempts": 10, "mode": "adaptive"},
        connect_timeout=5,
        read_timeout=30,
    )
    return session.client("s3", config=config)


def scan_s3(
    uri: str,
    include_all: bool = False,
    max_files: int | None = None,
    profile: str | None = None,
    region: str | None = None,
) -> tuple[list[FileEntry], object]:
    """List matching objects under an S3 prefix and return (entries, s3_client)."""
    bucket, prefix = parse_s3_uri(uri)
    client = _make_s3_client(profile=profile, region=region)
    if max_files is not None and max_files <= 0:
        return [], client

    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    paginator = client.get_paginator("list_objects_v2")

    entries: list[FileEntry] = []
    try:
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if key.endswith("/"):
                    continue
                if not _matches_parquet(key, include_all):
                    continue
                parent = key.rsplit("/", 1)[0] + "/" if "/" in key else "/"
                entries.append(
                    FileEntry(
                        path=f"s3://{bucket}/{key}",
                        prefix=parent,
                        size_bytes=int(obj["Size"]),
                    )
                )
                if max_files is not None and len(entries) >= max_files:
                    return entries, client
    except NoCredentialsError as exc:
        raise PreflightError(
            "No AWS credentials found. Configure credentials, pass --profile, "
            "or run inside AWS CloudShell."
        ) from exc
    except (ClientError, BotoCoreError) as exc:
        raise PreflightError(f"S3 error while scanning {uri}: {exc}") from exc

    return entries, client


def read_s3_footer_length(client, s3_uri: str, file_size_bytes: int) -> int | None:
    """Read the last 8 bytes of an S3 object via a single Range GET."""
    if file_size_bytes < 8:
        return None
    bucket, key = parse_s3_uri(s3_uri)
    try:
        from botocore.exceptions import BotoCoreError, ClientError

        caught: tuple[type[BaseException], ...] = (BotoCoreError, ClientError, OSError)
    except ImportError:
        caught = (OSError,)

    try:
        resp = client.get_object(Bucket=bucket, Key=key, Range="bytes=-8")
        with contextlib.closing(resp["Body"]) as body:
            trailer = body.read()
    except caught:
        return None
    return parse_footer_length(trailer, file_size_bytes)


def read_footer_length(entry: FileEntry, s3_client=None) -> int | None:
    if is_s3_uri(entry.path):
        if s3_client is None:
            return None
        return read_s3_footer_length(s3_client, entry.path, entry.size_bytes)
    return read_local_footer_length(entry.path, entry.size_bytes)
