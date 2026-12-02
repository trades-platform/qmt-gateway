"""Unit tests for benchmark statistics computation (T-WEB-07, §6.4)."""

from __future__ import annotations

import pytest

pytestmark = [pytest.mark.web]
pytest.importorskip("fastapi")

from qmt_gateway.web.bench import compute_stats  # noqa: E402


def test_bench_stats_nearest_rank_and_zero_wall_guard() -> None:
    st = compute_stats(list(range(1, 101)), 1_000_000)
    assert st is not None
    assert st.n == 100
    assert st.min_us == 1
    assert st.max_us == 100
    assert st.avg_us == 50.5
    assert st.p50_us == 50
    assert st.p90_us == 90
    assert st.p95_us == 95
    assert st.p99_us == 99
    assert st.ops_per_s == 100.0
    assert st.stddev_us > 0

    st_zero_wall = compute_stats([5], 0)
    assert st_zero_wall is not None
    assert st_zero_wall.n == 1
    assert st_zero_wall.min_us == 5
    assert st_zero_wall.max_us == 5
    assert st_zero_wall.p50_us == 5
    assert st_zero_wall.p99_us == 5
    assert st_zero_wall.stddev_us == 0.0
    assert st_zero_wall.ops_per_s == 1_000_000.0

    assert compute_stats([], 0) is None
    assert compute_stats([], 1_000_000) is None
