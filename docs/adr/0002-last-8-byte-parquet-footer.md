# ADR 0002: Measure Parquet footer overhead from the last 8 bytes

- **Status:** Accepted
- **Date:** 2026-12-28

## Context

Tiny Parquet files suffer from high metadata-to-data overhead, where a large share of each file is just the footer. Reading full Parquet schemas normally requires `pyarrow` or a similar heavy library.

## Decision

Read only the final 8 bytes of a Parquet file: a 4-byte little-endian unsigned integer (`footer_length`) followed by the 4-byte ASCII magic marker `PAR1`. Validate that `footer_length <= file_size - 8`.

## Consequences

- Exact footer byte size and overhead percentage are available with zero extra dependencies.
- Works locally with a single `seek(-8, 2)` and on S3 with a single `Range: bytes=-8` GET request.
- Does not parse column schemas or row-group stats (out of scope for v0.1).
