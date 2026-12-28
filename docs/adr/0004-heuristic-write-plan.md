# ADR 0004: Frame write-plan as a transparent heuristic

- **Status:** Accepted
- **Date:** 2026-12-28

## Context

Real S3 `503 SlowDown` throttling depends on prefix partitioning history, auto-scaling state, concurrent readers/writers, and network throughput. Pretending to predict exact S3 throttling thresholds from three CLI flags would be dishonest.

## Decision

Implement `write-plan` using explicit, easy-to-audit formulas (`total_mb / partitions` for average file size, `min(partitions, slots) / task_seconds` for estimated PUT/s burst rate, and `ceil(total_mb / target_mb)` for recommended `coalesce(N)`), and label its output as a heuristic estimate.

## Consequences

- Engineers get an immediate, repeatable sanity check that catches obvious partition mistakes before running a cluster.
- No hidden magic constants or overstated guarantees.
