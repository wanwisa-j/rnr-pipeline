"""Delta rule — which plots of a province-year must be (re)processed.

Rule (same idea as the drought pipeline's phase 0; decided 2026-12-15):
  NEW       activity_id not seen before                         -> process
  CHANGED   outline (geometry hash) or type (parcel <-> buffer)  -> process again
            changed since the last processing                      (a buffer resize counts: for a buffer plot the
                                                                    output IS the buffer polygon)
  REMOVED   in our state but no longer in agriculturist_registration
            -> follow the registry: drop it from our output and (when the DB write is enabled) from rice_insurance.rnr
  UNCHANGED -> nothing
Engine family change (version_tag) or no state at all -> everything is NEW (a full province run).

State = <output-root>/_state/<year>/<slug>.parquet (one row per plot we processed: activity_id, geometry_type,
geom_hash, in_output, family, processed_at). It tracks what the OUTPUT FILE was built from, not what the DB holds
(a whole-file `sync-db` is idempotent and catches the DB up).
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
import json
import os
import shutil
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyarrow.parquet as pq
import shapely
from shapely.geometry import shape

from . import estimate
from .config import Config
from .engine import build_command, engine_output_path, execute_engine, guard_output_root
from .engines import get_engine
from .lock import Locked, run_lock
from .naming import province_slug
from .sync import sync_file
from .validate import ValidationError, read_output, validate_frame

API_PATH = "/api/v1/rice_insurance/agriculturist_registration/stream"
DEFAULT_API = "http://172.23.68.71:3001"
STATE_COLS = ["activity_id", "geometry_type", "geom_hash", "in_output", "family", "processed_at"]


# ------------------------------------------------------------------ registry (API)
def api_base() -> str:
    return os.environ.get("COMMON_DB_API_BASE_URL", DEFAULT_API).rstrip("/")


def geom_hash(g) -> str:
    return hashlib.md5(shapely.to_wkb(shapely.normalize(g))).hexdigest()


def _features(payload: bytes) -> list:
    text = payload.decode("utf-8", errors="replace")
    try:
        data = json.loads(text)
    except json.JSONDecodeError:                                   # NDJSON fallback (the engine's parser does the same)
        data = [json.loads(ln) for ln in text.splitlines() if ln.strip()]
    if isinstance(data, dict):
        if "features" in data:
            return data["features"]
        inner = data.get("data")
        if isinstance(inner, dict) and "features" in inner:
            return inner["features"]
        return inner if isinstance(inner, list) else []
    return data


def fetch_registry(province: str, year: int, *, base: str | None = None, timeout: int = 300,
                   opener=urllib.request.urlopen) -> pd.DataFrame:
    """activity_id, geometry_type, geom_hash of every plot of the province-year (parcel call + buffer call, like the engine)."""
    rows = []
    for gtype in ("parcel", "buffer"):
        q = urllib.parse.urlencode({"province_name": province, "year_ad": str(year),
                                    "response_format": "geojson", "geometry_type": gtype})
        with opener(f"{base or api_base()}{API_PATH}?{q}", timeout=timeout) as r:
            payload = r.read()
        for f in _features(payload):
            props, g = (f.get("properties") or {}), f.get("geometry")
            if props.get("activity_id") is None or not g:
                continue
            rows.append((str(props["activity_id"]), gtype, geom_hash(shape(g))))
    df = pd.DataFrame(rows, columns=["activity_id", "geometry_type", "geom_hash"])
    dup = df[df.activity_id.duplicated(keep=False)]
    if len(dup):
        raise ValueError(f"{dup.activity_id.nunique()} activity_id appear in both the parcel and the buffer set "
                         f"(e.g. {list(dup.activity_id.unique()[:3])})")
    return df


# ------------------------------------------------------------------ state
def state_path(output_root: str | Path, year: int, province: str) -> Path:
    return Path(output_root) / "_state" / str(year) / f"{province_slug(province)}.parquet"


def load_state(path: Path) -> pd.DataFrame | None:
    return pd.read_parquet(path) if Path(path).exists() else None


def save_state(path: Path, df: pd.DataFrame) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    df[STATE_COLS].to_parquet(tmp, index=False)
    os.replace(tmp, path)


def bootstrap_state(output_file: Path, cache_dir: Path, province: str, year: int, family: str) -> pd.DataFrame | None:
    """State for a province that was processed BEFORE this rule existed: the output file says which plots came out and
    the engine's DOAE cache (<out-root>/_cache_doae) says which outlines they were built from (the cache holds the
    plots exactly as fetched; its hash equals the API hash for valid geometry — checked on real data 2026-12-15).
    Returns None when the cache or the output is missing / inconsistent (-> full run)."""
    output_file = Path(output_file)
    if not output_file.exists():
        return None
    ids_out = {str(i) for i in pq.read_table(output_file, columns=["activity_id"]).column(0).to_pylist()}
    rows = []
    for gt in ("parcel", "buffer"):
        cp = Path(cache_dir) / f"{province_slug(province)}_{year}_{gt}_aid_geom.parquet"
        if not cp.exists():
            return None
        g = gpd.read_parquet(cp)
        rows += [(str(a), gt, geom_hash(geom)) for a, geom in zip(g.activity_id, g.geometry)]
    df = pd.DataFrame(rows, columns=["activity_id", "geometry_type", "geom_hash"])
    if not ids_out <= set(df.activity_id):                          # output holds plots the cache does not know
        return None
    df["in_output"] = df.activity_id.isin(ids_out)
    df["family"] = family
    df["processed_at"] = "bootstrap"
    return df


# ------------------------------------------------------------------ the rule
@dataclass
class Plan:
    new: list[str] = field(default_factory=list)
    changed: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    unchanged: int = 0
    full_rebuild: bool = False
    reason: str = ""

    @property
    def todo(self) -> list[str]:
        return sorted(set(self.new) | set(self.changed))

    def counts(self) -> dict:
        return {"new": len(self.new), "changed": len(self.changed), "removed": len(self.removed),
                "unchanged": self.unchanged, "to_process": len(self.todo), "full_rebuild": self.full_rebuild,
                "reason": self.reason}


def classify(registry: pd.DataFrame, state: pd.DataFrame | None, family: str) -> Plan:
    if state is None or len(state) == 0:
        return Plan(new=sorted(registry.activity_id), full_rebuild=True, reason="no state: full province run")
    if (state["family"] != family).any():
        return Plan(new=sorted(registry.activity_id), full_rebuild=True,
                    reason=f"engine family changed ({sorted(set(state['family']))} -> {family}): full province run")
    m = registry.merge(state[["activity_id", "geometry_type", "geom_hash"]], on="activity_id", how="outer",
                       suffixes=("", "_s"), indicator=True)
    new = m[m["_merge"] == "left_only"].activity_id
    removed = m[m["_merge"] == "right_only"].activity_id
    both = m[m["_merge"] == "both"]
    diff = both[(both.geom_hash != both.geom_hash_s) | (both.geometry_type != both.geometry_type_s)]
    return Plan(new=sorted(new), changed=sorted(diff.activity_id), removed=sorted(removed),
                unchanged=int(len(both) - len(diff)), reason="delta against the stored state")


def update_state(state: pd.DataFrame | None, registry: pd.DataFrame, processed: set[str], removed: set[str],
                 in_output: set[str], family: str, ts: str) -> pd.DataFrame:
    keep = (state[~state.activity_id.isin(processed | removed)] if state is not None
            else pd.DataFrame(columns=STATE_COLS))
    reg = registry[registry.activity_id.isin(processed)].copy()
    reg["in_output"] = reg.activity_id.isin(in_output)
    reg["family"] = family
    reg["processed_at"] = ts
    return pd.concat([keep[STATE_COLS], reg[STATE_COLS]], ignore_index=True)


# ------------------------------------------------------------------ output merge
def merge_outputs(existing: Path | None, delta: Path | None, drop_ids: set[str], out_tmp: Path) -> Path:
    """existing output minus `drop_ids`, plus the delta output; written to `out_tmp` (caller validates, then renames)."""
    parts = []
    if existing is not None and Path(existing).exists():
        g = gpd.read_parquet(existing)
        parts.append(g[~g.activity_id.astype(str).isin(drop_ids)])
    if delta is not None and Path(delta).exists():
        parts.append(gpd.read_parquet(delta))
    if not parts:
        raise ValueError("nothing to merge")
    res = pd.concat(parts, ignore_index=True)
    res["geometry_nonrice"] = gpd.GeoSeries(res["geometry_nonrice"].values, crs="EPSG:4326")
    gdf = gpd.GeoDataFrame(res, geometry="geometry_rice", crs="EPSG:4326")
    Path(out_tmp).parent.mkdir(parents=True, exist_ok=True)
    gdf.to_parquet(out_tmp)
    return Path(out_tmp)



# ------------------------------------------------------------------ DB hand-over bookkeeping
# The state records what the OUTPUT FILE has processed. What the DB has received is tracked separately: ids whose
# upsert/delete has not reached the DB yet (gate closed, dry-run, DB error) wait in <slug>.dbpending.json and are
# sent by the next run that applies to the DB -- even when nothing else changed. Otherwise a blocked sync would
# be forgotten because the state already says "processed".
def pending_path(sp: Path) -> Path:
    return sp.with_suffix(".dbpending.json")


def load_pending(sp: Path) -> dict:
    try:
        d = json.loads(pending_path(sp).read_text())
        return {"upsert": set(map(str, d.get("upsert", []))), "delete": set()}      # deletes are never sent (see run_delta)
    except (OSError, ValueError):
        return {"upsert": set(), "delete": set()}


def save_pending(sp: Path, pend: dict) -> None:
    p = pending_path(sp)
    if not pend["upsert"] and not pend["delete"]:
        p.unlink(missing_ok=True)
        return
    tmp = p.with_name(p.name + ".tmp")
    tmp.write_text(json.dumps({"upsert": sorted(pend["upsert"]), "delete": sorted(pend["delete"])}))
    os.replace(tmp, p)


def _hand_over(res: dict, sp: Path, pend: dict, db, main_out: Path, year: int, ok_status: str) -> dict:
    """Send the pending upserts/deletes to the DB. On success the pending file is cleared; on any failure it is kept."""
    try:
        res["db"] = sync_file(db, main_out, year, apply=True, only_ids=pend["upsert"], delete_ids=pend["delete"])
    except Exception as exc:                                              # write gate closed, connection lost, ...
        save_pending(sp, pend)
        return {**res, "status": "failed", "detail": f"{type(exc).__name__}: {exc}", "db_pending": len(pend["upsert"]) + len(pend["delete"])}
    save_pending(sp, {"upsert": set(), "delete": set()})
    return {**res, "status": ok_status}


# ------------------------------------------------------------------ one province-year
def run_delta(cfg: Config, province: str, year: int, *, plan_only: bool = False, db=None, apply_db: bool = False,
              allow_prod_output: bool = False, parallel_jobs: int = 1, keep_work: bool = False,
              fetch=fetch_registry, execute=None) -> dict:
    guard_output_root(cfg.output_root, allow_prod_output)
    engine = get_engine(cfg)
    if engine.kind != "single-province" or not engine.supports_only_ids:
        raise ValueError(f"engine {engine.id} cannot run a delta (needs --only-ids: v2.3_local or later)")
    execute = execute or execute_engine
    slug, family = province_slug(province), engine.version_tag
    main_out = engine_output_path(cfg, engine, province, year)
    sp = state_path(cfg.output_root, year, province)
    base = {"province": province, "year": year, "engine": engine.id}
    try:
        with run_lock(Path(cfg.output_root) / "_locks", f"{engine.id}_{slug}_{year}",
                      max_age_s=estimate.MAX_BUDGET_S * 2 + 600):
            t0 = time.time()
            registry = fetch(province, year)
            state = load_state(sp)
            bootstrapped = False
            if state is None:
                state = bootstrap_state(main_out, Path(cfg.output_root) / "_cache_doae", province, year, family)
                bootstrapped = state is not None
            plan = classify(registry, state, family)
            ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
            plan_file = Path(cfg.output_root) / "_state" / str(year) / "plans" / f"{slug}_{ts}.json"
            plan_file.parent.mkdir(parents=True, exist_ok=True)
            plan_file.write_text(json.dumps({**base, "registry_plots": len(registry), "bootstrapped_state": bootstrapped,
                                             **plan.counts(), "new_ids": plan.new, "changed_ids": plan.changed,
                                             "removed_ids": plan.removed}))
            res = {**base, **plan.counts(), "registry_plots": len(registry), "bootstrapped_state": bootstrapped,
                   "plan_file": str(plan_file)}
            if plan_only:
                return {**res, "status": "planned"}
            if not plan.todo and not plan.removed:
                if bootstrapped:
                    save_state(sp, state)
                pend = load_pending(sp)
                if db is not None and apply_db and (pend["upsert"] or pend["delete"]) and main_out.exists():
                    return _hand_over(res, sp, pend, db, main_out, year, "unchanged")
                if pend["upsert"] or pend["delete"]:
                    res["db_pending"] = len(pend["upsert"]) + len(pend["delete"])
                return {**res, "status": "unchanged"}

            work = Path(cfg.output_root) / "_delta" / f"{slug}_{year}_{ts}"
            work.mkdir(parents=True, exist_ok=True)
            dcfg = dataclasses.replace(cfg, output_root=str(work))        # fresh DOAE cache: the run reads the API anew
            delta_out = None
            if plan.todo:
                ids_file = None
                if not plan.full_rebuild:
                    ids_file = work / "ids.txt"
                    ids_file.write_text("\n".join(plan.todo) + "\n")
                cmd = build_command(dcfg, engine, province, year, only_ids=ids_file)
                scale = estimate.speed_scale(estimate.load_stats(Path(cfg.logs_dir) / "runtime_stats.jsonl", engine.id))
                rows = len(plan.todo) + int(0.3 * len(registry))          # the subset + the full API read
                budget = int(cfg.timeout_override_s) if cfg.timeout_override_s else \
                    estimate.budget_seconds(rows, scale, parallel_jobs=parallel_jobs)
                delta_out = engine_output_path(dcfg, engine, province, year)
                r = execute(dcfg, engine, province, year, cmd, delta_out, budget, rows, parallel_jobs,
                            kind="full" if plan.full_rebuild else "delta", tag="" if plan.full_rebuild else "_delta")
                if r.status != "success":
                    return {**res, "status": "failed", "detail": r.detail, "log": r.log, "work": str(work)}
                res["log"] = r.log

            drop = set(plan.changed) | set(plan.removed) | set(plan.new)
            existing = None if plan.full_rebuild else (main_out if main_out.exists() else None)
            tmp = main_out.parent / (main_out.name + ".tmp")
            merge_outputs(existing, delta_out, drop, tmp)
            try:
                gdf = read_output(tmp)
                validate_frame(gdf, year)
            except (ValidationError, Exception):
                tmp.unlink(missing_ok=True)
                raise
            os.replace(tmp, main_out)                                     # the old output stays until the new one is valid
            out_ids = set(gdf.activity_id.astype(str))
            dropped_by_engine = set(plan.todo) - out_ids                  # e.g. empty/invalid geometry: not in the output
            save_state(sp, update_state(state, registry, set(plan.todo), set(plan.removed), out_ids, family, ts))
            res.update(status="success", output=str(main_out), rows=len(out_ids), dropped_by_engine=len(dropped_by_engine),
                       seconds=round(time.time() - t0, 1))
            pend = load_pending(sp)
            pend["upsert"] |= set(plan.todo) - dropped_by_engine
            # Rows of removed / engine-dropped plots are NOT deleted from rnr (decision 2026-12-15: flood filters by the
            # registry itself); they only leave our output file. sync_file(delete_ids=...) stays available, unused here.
            if db is not None and apply_db:
                res = _hand_over(res, sp, pend, db, main_out, year, "success")
            else:
                save_pending(sp, pend)                                    # not sent: a later --apply run will send it
                if db is not None:
                    res["db"] = sync_file(db, main_out, year, apply=False, only_ids=pend["upsert"], delete_ids=pend["delete"])
            if not keep_work:
                shutil.rmtree(work, ignore_errors=True)
            return res
    except Locked as exc:
        return {**base, "status": "locked", "detail": str(exc)}
