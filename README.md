# parquet-preflight

Zero-dependency preflight CLI for catching **Parquet small-file problems**, **metadata footer overhead**, and **S3 `503 SlowDown` burst risks** before running Spark, Glue, Athena, or Trino jobs.

- **Zero required dependencies** (pure Python `>=3.9`).
- **AWS CloudShell ready** — automatically uses the preinstalled `boto3` and your logged-in IAM session with no extra setup.
- **Deterministic exit codes & `--json` output** — built for CI gates, Airflow pre-run checks, and automated coding agents.
- **Read-only** — lists objects and optionally reads the last 8 bytes of a Parquet file to measure footer length.

---

## Install

```bash
# Local audits + write-plan (zero dependencies)
pip install parquet-preflight

# With S3 support (not needed in AWS CloudShell, where boto3 is preinstalled)
pip install "parquet-preflight[s3]"
```

### Run inside AWS CloudShell

Open **AWS CloudShell** from the top bar of the AWS Management Console:

```bash
pip install parquet-preflight
parquet-preflight audit s3://your-bucket/your-prefix/
```

No access keys or `--profile` flags needed — CloudShell provides your active IAM credentials and `boto3` automatically.

---

## Commands

### 1. `audit` — Inspect local or S3 Parquet file sizes

```bash
# Local directory (samples up to 20 smallest files for Parquet footer overhead)
parquet-preflight audit ./data --min-mb 64 --max-small-ratio 0.30

# Amazon S3 prefix (LIST-only by default to stay fast and cheap)
parquet-preflight audit s3://my-bucket/lakehouse/table/

# S3 prefix with 8-byte Range GET footer sampling on the 10 smallest files
parquet-preflight audit s3://my-bucket/lakehouse/table/ --sample-footers 10

# CI / Airflow gate mode
parquet-preflight audit s3://my-bucket/lakehouse/table/ --fail-on-warn --json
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
  - Avoid inheriting a large shuffle.partitions count directly at write time.
```

### 2. `write-plan` — Check a Spark/Parquet write before executing it

```bash
# Using estimated total size
parquet-preflight write-plan --total-gb 0.02 --partitions 2000 --slots 1500 --task-seconds 2

# Using row count and average Parquet bytes/row
parquet-preflight write-plan --rows 150000 --row-bytes 180 --partitions 2000 --target-mb 128

# Fail CI if heuristic risk is HIGH
parquet-preflight write-plan --total-gb 0.5 --partitions 4000 --fail-on-risk high --json
```

> **Note:** `write-plan` uses a simple heuristic (`min(partitions, slots) / task_seconds` and target file size math). It is a preflight sanity check, not an AWS service guarantee.

---

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | `PASS` (or `WARN` without `--fail-on-warn`) |
| `1` | `FAIL` (or `WARN` with `--fail-on-warn`, or `write-plan` meeting `--fail-on-risk`) |
| `2` | Invalid input, missing `boto3`, missing AWS credentials, or S3 error |

---

## Development

```bash
git clone https://github.com/Hemanth0411/parquet-preflight
cd parquet-preflight
pip install -e ".[dev]"
pytest
```

## License

MIT
