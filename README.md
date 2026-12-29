<div align="center">

# parquet-preflight

Read-only, zero-dependency CLI for catching Parquet small-file problems, footer bloat, and S3 `503 SlowDown` burst risks before running Spark, Glue, Athena, or Trino jobs.

[![PyPI version](https://img.shields.io/pypi/v/parquet-preflight)](https://pypi.org/project/parquet-preflight/)
[![Python versions](https://img.shields.io/pypi/pyversions/parquet-preflight)](https://pypi.org/project/parquet-preflight/)
[![CI](https://github.com/Hemanth0411/parquet-preflight/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/Hemanth0411/parquet-preflight/actions/workflows/ci-cd.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/Hemanth0411/parquet-preflight/blob/main/LICENSE)

</div>

## Why this exists

- **Small files slow scans and risk S3 `503 SlowDown`**: high object counts add listing and GET overhead, and unthrottled parallel commits can overwhelm a prefix before S3 auto-scales.
- **Footer bloat adds up fast**: tiny Parquet files often carry metadata footers that consume a large share of total file size. Optional 8-byte trailer sampling measures this without downloading whole files.
- **Deterministic for CI and coding agents**: predictable exit codes (`0`, `1`, `2`) and `--json` output make it easy to gate pipelines and feed structured results to automated checks.
- **Zero runtime dependencies, CloudShell ready**: pure Python (`>=3.9`) with no required packages. On AWS CloudShell, it automatically reuses the preinstalled `boto3` and active IAM session.

## Install

```bash
# Local audits and write-plan (zero dependencies)
pip install parquet-preflight

# With Amazon S3 support (not needed inside AWS CloudShell)
pip install "parquet-preflight[s3]"
```

### AWS CloudShell

Open AWS CloudShell from the AWS Management Console and run:

```bash
pip install parquet-preflight
parquet-preflight audit s3://your-bucket/your-prefix/
```

No access keys or `--profile` flags are needed in CloudShell. The CLI uses your active IAM credentials and the preinstalled `boto3`.

## Usage

**Scope:** `write-plan` is pure math and works for any Spark engine (AWS Glue, EMR, Databricks, Trino, or local). `audit` stays zero-dependency for local paths and Amazon S3 only (no Azure/ADLS SDK bundled).

### `audit`: inspect local or S3 Parquet file sizes

```bash
# Local directory (samples the 20 smallest files for footer overhead by default)
parquet-preflight audit ./data --min-mb 64 --max-small-ratio 0.30

# Amazon S3 prefix (LIST-only by default to stay fast and cheap)
parquet-preflight audit s3://example-bucket/events/

# S3 prefix with 8-byte Range GET footer sampling on the 10 smallest files
parquet-preflight audit s3://example-bucket/events/ --sample-footers 10

# Group small-file rollups by Hive partition keys (key=value)
parquet-preflight audit s3://example-bucket/events/ --group-by-partition
```

Example output:

```text
parquet-preflight audit  [FAIL]
Target:      s3://example-bucket/events/ (s3)
Files:       2,400
Total size:  24.00 MB
File size:   min 4.10 KB | median 9.80 KB | avg 10.24 KB | max 28.40 KB
Small files: 2,400 / 2,400 (100.0%) below 64 MB [limit: 30%]

Size distribution:
  < 1 MB       2,400  100.0%    24.00 MB  ####################
  1-10 MB          0    0.0%        0 B
  10-64 MB         0    0.0%        0 B
  64-256 MB        0    0.0%        0 B
  >= 256 MB        0    0.0%        0 B

Findings:
  - 2400 of 2400 files (100%) are under 1 MB; high risk of slow scans and S3 503 SlowDown on read/write bursts.

Recommendations:
  - Compact to ~1 file(s) targeting ~128 MB each (e.g., coalesce/repartition before write, or run a compaction job).
  - PySpark hint: spark.read.parquet("s3://example-bucket/events/").coalesce(1).write.mode("overwrite").parquet("s3://example-bucket/events-compacted")
  - Avoid inheriting a large shuffle.partitions count directly at write time.
```

Non-`PASS` audits also include a copy-pasteable PySpark `coalesce(N)` compaction hint for the audited target.

#### `audit` options

| Option | Default | Description |
| --- | --- | --- |
| `target` | required | Local path or S3 URI (`./data` or `s3://bucket/prefix/`). |
| `--min-mb` | `64` | Files smaller than this size (MB) count as small files. |
| `--max-small-ratio` | `0.30` | Allowed ratio of small files (`0.0` to `1.0`) before warning or failing. |
| `--include-all` | off | Include all non-hidden files instead of only `*.parquet`. |
| `--max-files` | none | Stop scanning after `N` files (useful for large S3 prefixes). |
| `--sample-footers` | `20` local / `0` S3 | Number of smallest files to read the last 8 bytes from for footer overhead. |
| `--top-prefixes` | `5` | Number of small-file hotspot prefixes to display. |
| `--group-by-partition` | off | Aggregate small-file counts and ratios by Hive partition keys (`key=value`). |
| `--profile` | none | Optional AWS CLI profile name for S3 scans. |
| `--region` | none | Optional AWS region name for S3 scans. |
| `--fail-on-warn` | off | Exit with code `1` on `WARN` as well as `FAIL`. |
| `--format` | `text` | Output format: `text`, `json`, or `github-summary`. |
| `--json` | off | Emit machine-readable JSON output (alias for `--format json`). |

### `write-plan`: check a Spark/Parquet write before running it

```bash
# Estimate from total output size
parquet-preflight write-plan --total-gb 0.02 --partitions 2000 --slots 1500 --task-seconds 2

# Estimate from row count and average Parquet bytes per row
parquet-preflight write-plan --rows 150000 --row-bytes 180 --partitions 2000 --target-mb 128
```

Example output:

```text
parquet-preflight write-plan  [RISK: HIGH]
Note: Heuristic estimate (not an AWS service guarantee).
Dataset size:         20.48 MB
Planned partitions:   2,000
Predicted avg file:   0.010 MB
Target file size:     128 MB
Recommended coalesce: 1 (~20.5 MB/file)
Est. commit burst:    ~750.0 PUT/s (slots=1500, task=2s)

Findings:
  - Writing 2000 files at ~0.010 MB each creates extreme small-file and metadata overhead.
  - Estimated commit burst rate is ~750 PUT/s to one prefix; high risk of S3 503 SlowDown before prefix auto-scaling reacts.

Recommendations:
  - Use coalesce(1) before write to target ~20.5 MB per file (reduces files from 2000 to 1).
```

> **Note:** `write-plan` is a heuristic sanity check based on `min(partitions, slots) / task_seconds` and target file size math. It is not an AWS service guarantee.

#### `write-plan` options

| Option | Default | Description |
| --- | --- | --- |
| `--total-gb` | required* | Estimated total output size in GB. |
| `--rows` | required* | Estimated output row count (use with `--row-bytes`). |
| `--row-bytes` | none | Estimated average Parquet bytes per row (required when using `--rows`). |
| `--partitions` | required | Planned write partition count (e.g., `spark.sql.shuffle.partitions`). |
| `--target-mb` | `128` | Target Parquet file size in MB. |
| `--slots` | none | Concurrent writer task slots (for commit burst estimate). |
| `--task-seconds` | none | Estimated seconds per write task (used with `--slots` for PUT/s estimate). |
| `--fail-on-risk` | none | Exit with code `1` if risk meets or exceeds `medium` or `high`. |
| `--format` | `text` | Output format: `text`, `json`, or `github-summary`. |
| `--json` | off | Emit machine-readable JSON output (alias for `--format json`). |

*\*Provide either `--total-gb` or `--rows` (mutually exclusive).*

## Using with CI & Coding Agents

Pass `--json` to get stable, structured output (including `"schema_version": "1"`), use `--format github-summary` for GitHub Actions job summaries, and rely on exit codes for flow control:

```bash
# Gate a pipeline step or pull request check on S3 layout health
parquet-preflight audit s3://example-bucket/events/ --group-by-partition --fail-on-warn --json > audit.json

# Gate a Spark write config change before deployment
parquet-preflight write-plan --total-gb 0.5 --partitions 4000 --fail-on-risk high --json

# Write Markdown summary directly to GitHub Actions job summary
parquet-preflight audit s3://example-bucket/events/ --group-by-partition --format github-summary >> "$GITHUB_STEP_SUMMARY"
```

For a copy-paste snippet for `CLAUDE.md`, `AGENTS.md`, or `.cursor/rules/`, see [Agent Usage Guide](https://github.com/Hemanth0411/parquet-preflight/blob/main/docs/agent-usage.md).

### Exit codes

| Code | Meaning |
| --- | --- |
| `0` | `PASS` (or `WARN` without `--fail-on-warn`; or `write-plan` below `--fail-on-risk`) |
| `1` | `FAIL` (or `WARN` with `--fail-on-warn`; or `write-plan` meeting `--fail-on-risk`) |
| `2` | Invalid input, missing `boto3`, missing AWS credentials, or S3 error |

## Docs & ADRs

- [Agent Usage Guide](https://github.com/Hemanth0411/parquet-preflight/blob/main/docs/agent-usage.md): copy-paste snippet for `CLAUDE.md`, `AGENTS.md`, and Cursor rules.
- [Architecture](https://github.com/Hemanth0411/parquet-preflight/blob/main/docs/architecture.md): package layout, data flow, and safety model.
- [AWS CloudShell Guide](https://github.com/Hemanth0411/parquet-preflight/blob/main/docs/cloudshell.md): running read-only audits directly from your browser.
- [Architecture Decision Records (ADRs)](https://github.com/Hemanth0411/parquet-preflight/tree/main/docs/adr):
  - [0001: Zero runtime dependencies](https://github.com/Hemanth0411/parquet-preflight/blob/main/docs/adr/0001-zero-runtime-dependencies.md)
  - [0002: Last 8-byte Parquet footer sampling](https://github.com/Hemanth0411/parquet-preflight/blob/main/docs/adr/0002-last-8-byte-parquet-footer.md)
  - [0003: LIST-only default on S3](https://github.com/Hemanth0411/parquet-preflight/blob/main/docs/adr/0003-list-only-default-on-s3.md)
  - [0004: Heuristic write-plan](https://github.com/Hemanth0411/parquet-preflight/blob/main/docs/adr/0004-heuristic-write-plan.md)
  - [0005: Hive partition rollups and GitHub summary output](https://github.com/Hemanth0411/parquet-preflight/blob/main/docs/adr/0005-hive-partition-rollups-and-github-summary.md)

## Roadmap

Shipped in `v0.2.0`:

- Partition-aware `audit` summaries via `--group-by-partition` (Hive `key=value` rollups).
- GitHub Actions summary output via `--format github-summary` on both `audit` and `write-plan`.
- Copy-pasteable PySpark `coalesce(N)` compaction hint on non-`PASS` audits.

Further features will be driven by real user issues and feedback.

## Development

```bash
git clone https://github.com/Hemanth0411/parquet-preflight
cd parquet-preflight
pip install -e ".[dev]"
pytest
```

## License

MIT License. See [LICENSE](https://github.com/Hemanth0411/parquet-preflight/blob/main/LICENSE).
