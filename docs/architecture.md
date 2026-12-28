# Architecture

`parquet-preflight` is a small, read-only, zero-dependency Python CLI designed to run anywhere Python `>=3.9` exists (laptops, CI runners, Airflow workers, and AWS CloudShell).

## Data flow

```text
CLI (cli.py)
 ├── audit
 │    ├── scanner.py (local os.walk | lazy boto3 S3 list_objects_v2)
 │    ├── footer.py  (optional last-8-byte PAR1 trailer read)
 │    ├── audit.py   (size buckets, prefix hotspots, verdict & exit code)
 │    └── formatters.py (human table | --json)
 └── write-plan
      ├── write_plan.py (heuristic file-size, PUT/s burst, coalesce(N))
      └── formatters.py (human table | --json)
```

## Module boundaries

| Module | Responsibility | External deps |
| --- | --- | --- |
| `models.py` | Frozen dataclasses for results (`AuditResult`, `WritePlanResult`, etc.) | stdlib only |
| `footer.py` | Parse Parquet 8-byte trailer (`uint32 LE` + `PAR1`) | stdlib only |
| `scanner.py` | Discover local or S3 objects; read 8-byte S3 trailer via Range GET | lazy `boto3` for S3 |
| `audit.py` | Size distribution, prefix hotspots, verdict (`PASS` / `WARN` / `FAIL`) | stdlib only |
| `write_plan.py` | Heuristic pre-write file-size & commit-burst check | stdlib only |
| `formatters.py` | Plain terminal output and JSON serialization | stdlib only |
| `cli.py` | `argparse` interface and deterministic exit codes (`0`, `1`, `2`) | stdlib only |

## Agentic IDE / automation compatibility

- Non-interactive, zero prompts, zero config files required.
- Deterministic exit codes: `0` pass (or warn without strict flag), `1` fail (or warn with `--fail-on-warn`), `2` invalid input / auth / S3 error.
- `--json` returns stable, flat-nested dictionaries directly consumable by CI scripts, Airflow sensors, and coding agents.
