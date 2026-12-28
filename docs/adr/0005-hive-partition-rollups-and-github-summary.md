# ADR 0005: Hive partition rollups and GitHub Actions summary output

- **Status:** Accepted
- **Date:** 2026-12-28

## Context

Real data-lake tables often use Hive-style partition paths (`year=2026/month=01/day=01/`). While `worst_prefixes` lists raw parent directories, operators also want to group small-file metrics strictly by partition key/value pairs and surface results cleanly inside CI pull requests or job summaries without adding dependencies.

## Decision

1. Add opt-in `--group-by-partition` to `audit`, extracting `key=value` path segments into `AuditResult.partition_rollups` (default empty to preserve compact v0.1 output).
2. Add `--format github-summary` to both `audit` and `write-plan`, emitting compact Markdown tables ready to append to `$GITHUB_STEP_SUMMARY`, while keeping `--json` as an alias for `--format json`.
3. Include a copy-pasteable PySpark `coalesce(N)` compaction hint in `audit` recommendations whenever `verdict != "PASS"`.

## Consequences

- Zero new runtime dependencies.
- Backward-compatible with all `v0.1.x` flags and exit codes.
- CI pipelines get readable PR/run summaries with no extra parser scripts.
