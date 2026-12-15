"""Per-province run budget, estimated instead of a fixed timeout.

budget = clamp(overhead + model(rows) * scale * safety, min, max),   model(n) = A*n + B*n^2   (n = rows/1000)
* rows   — size hint of the latest known output of that province (parquet footer only, no data read)
           x (1 + growth); unknown province -> the maximum budget
* model  — NOT linear: the rice-difference step grows faster than the row count. A and B are the exact fit of
           two measured v2.0 runs: Ang Thong 2026 (40,104 rows, 51 s) and Ubon Ratchathani 2026 (565,318 rows,
           2,053 s; 1,219 s of it in the rice-difference step). A linear 1.27 s/1k predicted 12 min for Ubon.
* scale  — median(actual / model) of our own recorded runs of the same engine (logs/runtime_stats.jsonl) once
           there are >= MIN_SAMPLES, otherwise 1.0
"""
from __future__ import annotations

import glob
import json
import re
import statistics
import time
from pathlib import Path

import pyarrow.parquet as pq

MODEL_A = 1.091             # s per thousand rows
MODEL_B = 0.00449           # s per thousand rows squared
MIN_SAMPLES = 3
OVERHEAD_S = 180            # python start, API round trips, NDWI overlay, VRTs
SAFETY = 2.0
GROWTH = 0.20
MIN_BUDGET_S = 600
MAX_BUDGET_S = 4 * 3600


def rows_hint(province_slug: str, year: int, roots: list[str]) -> int | None:
    """Rows of the newest known output of this province: same year first, then earlier years (footers only)."""
    best = None
    for root in roots:
        for f in glob.glob(f"{root}/**/rnr_{province_slug}_*_filter0.25rai_grid_database.geoparquet", recursive=True):
            m = re.search(r"_(\d{4})_filter", f)
            if not m or int(m.group(1)) > year:
                continue
            try:
                n = pq.ParquetFile(f).metadata.num_rows
            except Exception:
                continue
            key = (int(m.group(1)), n)
            if best is None or key > best:
                best = key
    return best[1] if best else None


def load_stats(path: Path, engine_id: str) -> list[dict]:
    if not path.exists():
        return []
    out = []
    for ln in path.read_text().splitlines():
        try:
            r = json.loads(ln)
        except json.JSONDecodeError:
            continue
        if (r.get("engine") == engine_id and r.get("status") == "success" and r.get("rows", 0) >= 5000
                and r.get("kind", "full") == "full"):      # delta runs (subset + a full API read) do not follow the size model
            out.append(r)
    return out


def model_seconds(rows: int) -> float:
    n = rows / 1000
    return MODEL_A * n + MODEL_B * n * n


def speed_scale(stats: list[dict]) -> float:
    """How much slower than the model this machine really is: 75th percentile of actual / model, never below 1.
    (A floor of 1 matters: the first fast runs of small provinces must not shrink the budget of a big one —
    that is how Chiang Mai got a 898 s budget and was killed twice on 2026-12-08.)"""
    if len(stats) >= MIN_SAMPLES:
        ratios = sorted(r["seconds"] / model_seconds(r["rows"]) for r in stats)
        return max(1.0, ratios[min(len(ratios) - 1, int(0.75 * len(ratios)))])
    return 1.0


def budget_seconds(rows: int | None, scale: float = 1.0, *, retry_factor: float = 1.0, parallel_jobs: int = 1) -> int:
    """parallel_jobs: provinces running at the same time share the same cores; a run with N jobs can be ~N x
    slower than alone (Chiang Mai: 13 min alone vs killed after 45 min with 4 jobs)."""
    if rows is None:
        return MAX_BUDGET_S
    est = OVERHEAD_S + model_seconds(int(rows * (1 + GROWTH))) * scale * SAFETY * retry_factor * max(1, parallel_jobs)
    return int(min(max(est, MIN_BUDGET_S), MAX_BUDGET_S))


def record(path: Path, **row) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as f:
        f.write(json.dumps({"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), **row}) + "\n")
