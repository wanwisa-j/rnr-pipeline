import json
import os
import sys
import time

import pytest

from conftest import make_output
from rnr_pipeline import estimate
from rnr_pipeline.config import Config
from rnr_pipeline.engine import _run_with_budget, plan_budget
from rnr_pipeline.engines import get_engine
from rnr_pipeline.lock import Locked, run_lock


def test_model_reproduces_the_two_measured_runs():
    assert estimate.model_seconds(40_104) == pytest.approx(51, abs=1.5)         # Ang Thong 2026, measured 51 s
    assert estimate.model_seconds(565_318) == pytest.approx(2053, abs=5)        # Ubon 2026, measured 2,053 s
    assert estimate.model_seconds(565_318) > 2.5 * 565.318 * 1.27               # a linear model would be ~3x too low


def test_budget_formula_and_clamps():
    b = estimate.budget_seconds(565_029)
    assert b == int(estimate.OVERHEAD_S + estimate.model_seconds(int(565_029 * 1.2)) * estimate.SAFETY)
    assert b > 2053 * 1.5                                                        # the real Ubon run fits with margin
    assert estimate.budget_seconds(10) == estimate.MIN_BUDGET_S                  # tiny province -> floor
    assert estimate.budget_seconds(None) == estimate.MAX_BUDGET_S                # unknown size -> ceiling
    assert estimate.budget_seconds(50_000_000) == estimate.MAX_BUDGET_S
    assert estimate.budget_seconds(100_000, retry_factor=2) > estimate.budget_seconds(100_000)


def test_rows_hint_prefers_latest_year_not_after_target(tmp_path):
    for y, n in ((2024, 3), (2025, 2), (2026, 1), (2027, 3)):   # row count per year (make_output supports up to 3)
        d = tmp_path / str(y); d.mkdir()
        make_output(d / f"rnr_x_{y}_filter0.25rai_grid_database.geoparquet", year=y, ids=tuple(range(1, n + 1)))
    assert estimate.rows_hint("x", 2026, [str(tmp_path)]) == 1      # newest year <= target (2027 ignored)
    assert estimate.rows_hint("x", 2025, [str(tmp_path)]) == 2
    assert estimate.rows_hint("nope", 2026, [str(tmp_path)]) is None


def test_speed_scale_learns_from_own_runs_only_when_enough_samples(tmp_path):
    p = tmp_path / "s.jsonl"
    assert estimate.speed_scale(estimate.load_stats(p, "v2.0")) == 1.0
    m = estimate.model_seconds(100_000)
    for k in (1.0, 2.0, 3.0):                                                   # 1x, 2x, 3x slower than the model
        estimate.record(p, engine="v2.0", province="a", year=2026, rows=100_000, seconds=m * k, status="success")
    estimate.record(p, engine="v2.0", province="b", year=2026, rows=100_000, seconds=99999, status="timeout")   # ignored
    estimate.record(p, engine="v1.0", province="c", year=2026, rows=100_000, seconds=1, status="success")       # other engine
    estimate.record(p, engine="v2.0", province="tiny", year=2026, rows=100, seconds=500, status="success")      # too small
    assert estimate.speed_scale(estimate.load_stats(p, "v2.0")) == pytest.approx(3.0)      # 75th percentile of 1x/2x/3x


def test_plan_budget_override_and_hint(tmp_path):
    e = get_engine(engine_id="v2.0")
    assert plan_budget(Config(timeout_override_s=123, logs_dir=str(tmp_path)), e, "Ang Thong", 2026)[0] == 123
    d = tmp_path / "2026"; d.mkdir()
    make_output(d / "rnr_angthong_2026_filter0.25rai_grid_database.geoparquet", year=2026)
    cfg = Config(logs_dir=str(tmp_path / "l"), rows_hint_roots=[str(tmp_path)], output_root=str(tmp_path / "none"))
    b, rows, _ = plan_budget(cfg, e, "Ang Thong", 2026)
    assert rows == 3 and b == estimate.MIN_BUDGET_S


def test_timeout_kills_the_whole_process_group(tmp_path):
    marker = tmp_path / "child_alive"
    code = ("import subprocess,sys,time;"
            f"subprocess.Popen([sys.executable,'-c',\"import time,pathlib;[ (pathlib.Path(r'{marker}').write_text(str(time.time())),time.sleep(0.2)) for _ in range(200)]\"]);"
            "time.sleep(60)")
    t0 = time.time()
    rc, timed_out = _run_with_budget([sys.executable, "-c", code], tmp_path / "l.log", dict(os.environ), 2)
    assert timed_out and rc is None and time.time() - t0 < 30
    time.sleep(1.0); m1 = marker.stat().st_mtime if marker.exists() else 0
    time.sleep(1.0); m2 = marker.stat().st_mtime if marker.exists() else 0
    assert m1 == m2, "grandchild kept running after the timeout"


def test_finished_process_reports_returncode(tmp_path):
    rc, timed_out = _run_with_budget([sys.executable, "-c", "raise SystemExit(3)"], tmp_path / "l.log", dict(os.environ), 30)
    assert (rc, timed_out) == (3, False)


def test_lock_blocks_second_runner_and_releases(tmp_path):
    with run_lock(tmp_path, "v2.0_x_2026", max_age_s=3600) as p:
        assert p.exists()
        with pytest.raises(Locked):
            with run_lock(tmp_path, "v2.0_x_2026", max_age_s=3600):
                pass
        with run_lock(tmp_path, "v2.0_other_2026", max_age_s=3600):      # different key is free
            pass
    assert not p.exists()
    with run_lock(tmp_path, "v2.0_x_2026", max_age_s=3600):               # free again after release
        pass


def test_lock_released_on_error_and_stale_reclaimed(tmp_path):
    with pytest.raises(ValueError):
        with run_lock(tmp_path, "k", max_age_s=3600):
            raise ValueError("boom")
    assert not (tmp_path / "k.lock").exists()
    import socket
    (tmp_path / "k.lock").write_text(json.dumps({"host": socket.gethostname(), "pid": 2 ** 22 + 12345, "start": time.time()}))
    with run_lock(tmp_path, "k", max_age_s=3600):                          # same host, dead pid -> stale
        pass
    (tmp_path / "k.lock").write_text(json.dumps({"host": "other-host", "pid": 1, "start": time.time() - 99999}))
    with run_lock(tmp_path, "k", max_age_s=3600):                          # other host but older than max_age -> stale
        pass
    (tmp_path / "k.lock").write_text(json.dumps({"host": "other-host", "pid": 1, "start": time.time()}))
    with pytest.raises(Locked):                                           # other host, fresh -> respected
        with run_lock(tmp_path, "k", max_age_s=3600):
            pass


def test_speed_scale_never_below_one_and_uses_a_high_percentile(tmp_path):
    p = tmp_path / "s.jsonl"
    m = estimate.model_seconds(100_000)
    for k in (0.2, 0.3, 0.25, 0.3):                          # fast small provinces must NOT shrink the budget
        estimate.record(p, engine="e", province="a", year=2026, rows=100_000, seconds=m * k, status="success")
    assert estimate.speed_scale(estimate.load_stats(p, "e")) == 1.0
    for k in (1.0, 1.5, 4.0, 4.0):                           # contention-slowed runs raise it (75th percentile)
        estimate.record(p, engine="e2", province="a", year=2026, rows=100_000, seconds=m * k, status="success")
    assert estimate.speed_scale(estimate.load_stats(p, "e2")) == pytest.approx(4.0)


def test_budget_grows_with_parallel_jobs():
    one, four = estimate.budget_seconds(120_000), estimate.budget_seconds(120_000, parallel_jobs=4)
    assert four > 3 * (one - estimate.OVERHEAD_S)
    assert estimate.budget_seconds(120_000, parallel_jobs=0) == one          # nonsense job counts are treated as 1
