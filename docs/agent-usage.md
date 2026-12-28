# Using `parquet-preflight` with Coding Agents

`parquet-preflight` is designed so coding agents (Claude Code, Codex, Cursor, Antigravity, etc.) can get deterministic Parquet sizing and burst-risk checks without guessing or writing ad-hoc scripts.

Copy the snippet below into your project's `CLAUDE.md`, `AGENTS.md`, or `.cursor/rules/`.

## Copy-paste snippet

```markdown
## Parquet & Spark preflight checks

Before changing Spark write partitioning, recommending cluster resizing, or diagnosing slow Parquet reads/S3 `503 SlowDown` errors, run `parquet-preflight` with `--json` (read-only, zero runtime deps):

- Pre-write sizing check (works for Glue, EMR, Databricks, Trino, or local Spark):
  ```bash
  parquet-preflight write-plan --total-gb <GB> --partitions <N> --slots <SLOTS> --task-seconds <SEC> --json
  ```
  (Or use `--rows <COUNT> --row-bytes <AVG_BYTES>` instead of `--total-gb`.)

- Existing layout audit (local paths or Amazon S3; LIST-only on S3 by default):
  ```bash
  parquet-preflight audit <path-or-s3-uri> --group-by-partition --json
  ```
  Add `--sample-footers 10` on S3 only when footer overhead checks are needed (performs 8-byte `Range` GETs on the smallest files).

### Reading the output

- JSON output includes `"schema_version": "1"`.
- Exit codes:
  - `0`: `PASS` (or `WARN` without `--fail-on-warn`, or `write-plan` below `--fail-on-risk`)
  - `1`: `FAIL` (or `WARN` with `--fail-on-warn`, or `write-plan` meeting `--fail-on-risk`)
  - `2`: Invalid input, missing `boto3`, missing AWS credentials, or S3 error
- `write-plan` is a heuristic (`min(partitions, slots) / task_seconds` and target file size math), not a cloud-provider SLA guarantee.
- For CI PR comments, use `--format github-summary` instead of `--json`.
- On Delta/Iceberg tables with auto-optimization or `OPTIMIZE`, prefer table-native compaction for ongoing maintenance and use `write-plan` as a quick pre-write check.
```

## Scope notes

- **`write-plan`** is storage-agnostic and works for any Spark engine (AWS Glue, EMR, Databricks, Trino, local).
- **`audit`** intentionally supports local paths and Amazon S3 only, keeping runtime dependencies at zero (no Azure/ADLS SDK bundled).
- **`--json`** returns structured output with `"schema_version": "1"` so automated scripts and agents can detect future schema changes safely.
