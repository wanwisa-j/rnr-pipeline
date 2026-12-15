"""Run summary + manifest of a `delta` run — what this run used and what it did (same idea as drought's season_daily summary and
manifest.json: the version lives HERE and in the config, not in the tables).

summary  : printed by `delta` as {"summary": ..., "provinces": [...]}; Dagster shows it as the asset's metadata.
manifest : the same summary written to <output-root>/_state/<year>/manifests/<ts>.json so a run can be traced without Dagster's history.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import urllib.parse
from pathlib import Path
from zoneinfo import ZoneInfo

from .config import PROJECT_ROOT, Config

NOTEWORTHY = ("failed", "locked", "invalid")
BANGKOK = ZoneInfo("Asia/Bangkok")                  # same clock as the Dagster step (the container itself runs in UTC)


def pipeline_commit() -> str | None:
    """Short git hash of the repo that runs: RNR_GIT_SHA (set by scripts/rnr_delta_host.sh; the image has no git), else .git/HEAD."""
    sha = (os.environ.get("RNR_GIT_SHA") or "").strip()
    if sha:
        return sha
    try:
        head = (PROJECT_ROOT / ".git" / "HEAD").read_text().strip()
        if head.startswith("ref:"):
            head = (PROJECT_ROOT / ".git" / head.split(None, 1)[1]).read_text().strip()
        return head[:7] or None
    except OSError:
        return None


def layer_info(path: str | None, cap: int = 50_000) -> dict | None:
    """When the external layer (building / water / canopy vectors) was last changed: newest top-level file mtime."""
    if not path or not os.path.isdir(path):
        return {"path": path, "newest_file": None, "files": None} if path else None
    newest, n = 0.0, 0
    with os.scandir(path) as it:
        for e in it:
            n += 1
            if n > cap:
                break
            try:
                newest = max(newest, e.stat().st_mtime)
            except OSError:
                pass
    return {"path": path, "files": n, "newest_file": dt.datetime.fromtimestamp(newest).isoformat(timespec="seconds") if newest else None}


def engine_entry_sha(engine) -> str | None:
    for f in engine.files:
        if f.get("file") == engine.entry:
            return f.get("sha256")
    return None


def repaired_from_log(log_path) -> int:
    """`repaired_invalid_geometry.count` of the engine summary printed in its log (0 when absent)."""
    try:
        text = Path(log_path).read_text(errors="replace")
    except (OSError, TypeError):
        return 0
    m = re.search(r'"repaired_invalid_geometry":\s*\{\s*"count":\s*(\d+)', text)
    return int(m.group(1)) if m else 0


def _db_target(db_access: str) -> dict:
    base = os.environ.get("RNR_SERVICE_URL") or os.environ.get("COMMON_DB_API_BASE_URL") or ""
    host = urllib.parse.urlsplit(base).netloc.rsplit("@", 1)[-1] if base else None     # never a user / password
    return {"access": db_access, "service": host, "table": "rice_insurance.rnr"}


def build_summary(cfg: Config, engine, year: int, results: list[dict], *, plan_only: bool, apply_requested: bool, db_access: str,
                  jobs: int, started: float, finished: float) -> dict:
    def total(key):
        return sum(int(r.get(key) or 0) for r in results)

    def n(status):
        return sum(1 for r in results if r.get("status") == status)

    failed = sorted(r["province"] for r in results if r.get("status") in NOTEWORTHY)
    modes = {m: sum(1 for r in results if r.get("registry_mode") == m) for m in ("fingerprint", "geometry")}
    written = sum(int((r.get("db") or {}).get("written") or 0) for r in results if (r.get("db") or {}).get("applied"))
    return {
        "year": int(year),
        "as_of": dt.datetime.fromtimestamp(started, BANGKOK).date().isoformat(),
        "started_at": dt.datetime.fromtimestamp(started, BANGKOK).isoformat(timespec="seconds"),
        "finished_at": dt.datetime.fromtimestamp(finished, BANGKOK).isoformat(timespec="seconds"),
        "seconds": round(finished - started),
        "version": engine.id, "version_tag": engine.version_tag, "engine_sha256": engine_entry_sha(engine),
        "pipeline_commit": pipeline_commit(), "ran_on": os.environ.get("RNR_HOST_NAME") or None, "jobs": jobs,
        "inputs": {"ndwi_years": list(cfg.ndwi_years), "ndwi_source": cfg.ndwi_source,
                   "building": layer_info(cfg.building_grid_folder), "water": layer_info(cfg.water_grid_folder),
                   "canopy": layer_info(cfg.canopy_grid_folder)},
        "registry_mode": modes,
        "plan_only": bool(plan_only), "apply_requested": bool(apply_requested), "db": _db_target(db_access),
        "provinces_total": len(results), "processed": n("success"), "up_to_date": n("unchanged"), "planned": n("planned"),
        "failed": failed,
        "plots_total": total("new") + total("changed") + total("unchanged"),
        "new": total("new"), "changed": total("changed"), "removed": total("removed"), "unchanged": total("unchanged"),
        "to_process": total("to_process"), "dropped_by_engine": total("dropped_by_engine"),
        "repaired_invalid_geometry": total("repaired_invalid_geometry"),
        "db_rows_written": written, "db_pending": total("db_pending"),
    }


def noteworthy(results: list[dict]) -> list[dict]:
    """Provinces worth showing: something to process, a problem, or DB work still owed."""
    keep = ("province", "status", "new", "changed", "removed", "to_process", "registry_mode", "seconds", "dropped_by_engine",
            "repaired_invalid_geometry", "db_pending", "detail")
    out = []
    for r in results:
        if r.get("status") in NOTEWORTHY or (r.get("to_process") or 0) or (r.get("removed") or 0) or (r.get("db_pending") or 0):
            row = {k: r[k] for k in keep if r.get(k) is not None}
            if (r.get("db") or {}).get("applied"):
                row["db_written"] = r["db"].get("written")
            out.append(row)
    return out


def write_manifest(output_root: str | Path, year: int, summary: dict, results: list[dict]) -> Path:
    d = Path(output_root) / "_state" / str(year) / "manifests"
    d.mkdir(parents=True, exist_ok=True)
    p = d / (dt.datetime.fromisoformat(summary["started_at"]).strftime("%Y%m%d_%H%M%S") + ".json")
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps({"summary": summary, "provinces": noteworthy(results)}, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, p)
    return p
