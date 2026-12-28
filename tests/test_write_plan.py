"""Tests for heuristic write-plan diagnostics."""

from parquet_preflight.write_plan import GB, MB, plan_write


def test_small_output_many_partitions_is_high_risk():
    # ~20 MB written across 2000 partitions with 2000 slots finishing in 2s.
    res = plan_write(
        total_bytes=20 * MB,
        partitions=2000,
        target_file_mb=128.0,
        slots=2000,
        estimated_task_seconds=2.0,
    )
    assert res.risk == "HIGH"
    assert res.recommended_coalesce == 1
    assert res.estimated_commits_per_sec == 1000.0
    assert any("503 SlowDown" in r for r in res.reasons)


def test_healthy_write_plan_is_low_risk():
    res = plan_write(
        total_bytes=10 * GB,
        partitions=80,
        target_file_mb=128.0,
        slots=80,
        estimated_task_seconds=15.0,
    )
    assert res.risk == "LOW"
    assert res.estimated_avg_file_mb == 128.0
    assert res.recommended_coalesce == 80
    assert res.estimated_commits_per_sec is not None
    assert res.estimated_commits_per_sec < 10.0


def test_huge_single_file_is_medium_risk():
    res = plan_write(total_bytes=5 * GB, partitions=1, target_file_mb=128.0)
    assert res.risk == "MEDIUM"
    assert res.recommended_coalesce == 40
    assert any("repartition(40)" in r for r in res.recommendations)

