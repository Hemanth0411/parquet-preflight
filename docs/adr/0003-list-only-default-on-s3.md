# ADR 0003: Default to LIST-only on S3 (0 Range GETs)

- **Status:** Accepted
- **Date:** 2026-12-28

## Context

Auditing an S3 prefix with thousands of objects should not unexpectedly issue thousands of `GetObject` calls, increase request costs, or trigger throttling on a prefix that may already be hot.

## Decision

Default `--sample-footers` to `0` for `s3://` URIs (LIST-only) and to `20` for local directories (where 8-byte reads are free). Users opt in to S3 footer sampling explicitly via `--sample-footers N`.

## Consequences

- Default S3 audits stay fast, cheap, and require only `s3:ListBucket`.
- Local audits automatically surface Parquet footer overhead without extra flags.
- Users can still inspect S3 footer overhead on the smallest `N` files when desired.
