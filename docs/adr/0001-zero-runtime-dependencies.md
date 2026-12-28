# ADR 0001: Zero required runtime dependencies

- **Status:** Accepted
- **Date:** 2026-12-28

## Context

Users run data preflight checks across very different environments: laptops, minimal CI containers, Airflow workers, and AWS CloudShell. Requiring heavy compiled dependencies (such as `pyarrow` or `duckdb`) slows installation and can break on restricted or older Python images.

## Decision

Keep core `dependencies = []` in `pyproject.toml`, targeting Python `>=3.9`. Import `boto3` lazily only when scanning `s3://` URIs, and expose it as an optional extra (`parquet-preflight[s3]`).

## Consequences

- `pip install parquet-preflight` finishes in under a second and works cleanly inside AWS CloudShell where `boto3` is already installed.
- Local and `write-plan` workflows work completely offline with stdlib only.
- Richer columnar inspection (e.g., skew or nested list stats) is deferred to an optional extra in a future minor release.
