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

Two ways to read the registry (same answer, different cost):
  geometry     parcel + buffer streams with every geometry, hashed here          (~26 min for the whole country)
  fingerprint  ONE fields-only search per province: geometry_type + area + centroid computed by the server
               (no geometry transfer; ~9 min sequential for the whole country), then geometry ONLY for the new / changed
               plots, handed to the engine as its DOAE cache. Needs a seeded state (every row has its fingerprint):
               `auto` seeds it during a geometry run and switches by itself. Verified 2026-12-16: the fingerprint of the
               old shape differs for 16/16 plots whose shape changed and for 0/47 that did not (Ranong). The date columns
               (update_act_date, update_date, parcel_update_date) do NOT move when a buffer is resized, so they are not used.

State = <output-root>/_state/<year>/<slug>.parquet (one row per plot we processed: activity_id, geometry_type,
geom_hash, fp_area, fp_clng, fp_clat, in_output, family, processed_at). It tracks what the OUTPUT FILE was built from, not what the DB holds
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
import numpy as np
import pyarrow.parquet as pq
import shapely
from shapely.geometry import shape

from . import estimate
from .config import Config
from .engine import build_command, engine_output_path, execute_engine, guard_output_root
from .engines import get_engine
from .lock import Locked, run_lock
from .naming import province_slug
from .provinces import thai_name
from .summary import repaired_from_log
from .sync import sync_file
from .validate import ValidationError, read_output, validate_frame

API_PATH = "/api/v1/rice_insurance/agriculturist_registration/stream"
DEFAULT_API = "http://172.23.68.71:3001"
FP_COLS = ["fp_area", "fp_clng", "fp_clat"]
STATE_COLS = ["activity_id", "geometry_type", "geom_hash", *FP_COLS, "in_output", "family", "processed_at"]
REG_RESOURCE = "rice_insurance/agriculturist_registrations"     # generic resource: province_name is the THAI name
FP_FIELDS = ["activity_id", "geometry_type", "area", "centroid_lng", "centroid_lat"]
FP_REL_TOL = 1e-9                                               # area (deg2), relative
FP_ABS_TOL = 1e-9                                               # centroid, degrees (~0.1 mm)
GEOM_DECIMALS = 9                                               # the stream's GeoJSON rounds coordinates to 9 decimals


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


def _client(base: str | None = None):
    from common_db_client import CommonDbClient
    return CommonDbClient(base or api_base(), batch_size=1000, timeout=300.0)


def fetch_fingerprints(province: str, year: int, *, client=None) -> pd.DataFrame:
    """activity_id, geometry_type, fp_area, fp_clng, fp_clat of every plot of the province-year — one fields-only search,
    no geometry. area / centroid are computed by the server from the stored shape, so the same shape gives the same numbers."""
    client = client or _client()
    rows = list(client.search(REG_RESOURCE, {"year_ad": str(year), "province_name": thai_name(province)}, fields=FP_FIELDS))
    df = pd.DataFrame(rows, columns=FP_FIELDS).rename(columns={"area": "fp_area", "centroid_lng": "fp_clng",
                                                                "centroid_lat": "fp_clat"})
    df = df[df.fp_area.notna()].copy()                              # no shape = not a plot for us (as in the geometry read)
    df["activity_id"] = df.activity_id.astype(str)
    df["geometry_type"] = np.where(df.geometry_type == "parcel", "parcel", "buffer")   # anything but a parcel is a buffer
    for c in FP_COLS:
        df[c] = df[c].astype(float)
    dup = df[df.activity_id.duplicated(keep=False)]
    if len(dup):
        raise ValueError(f"{dup.activity_id.nunique()} activity_id appear more than once (e.g. {list(dup.activity_id.unique()[:3])})")
    return df.reset_index(drop=True)


def _round_geom(g):
    return shapely.transform(g, lambda c: np.round(c, GEOM_DECIMALS))


def fetch_geometries(province: str, year: int, ids, *, client=None, chunk: int = 1000) -> pd.DataFrame:
    """activity_id, geometry_type, geometry of just these plots (EWKB from the search, rounded like the stream's GeoJSON)."""
    client = client or _client()
    ids, rows = [str(i) for i in ids], []
    for i in range(0, len(ids), chunk):
        f = {"year_ad": str(year), "province_name": thai_name(province), "activity_ids": ids[i:i + chunk]}
        for r in client.search(REG_RESOURCE, f, fields=["activity_id", "geometry_type", "geom"]):
            if r.get("geom"):
                g = _round_geom(shapely.from_wkb(bytes.fromhex(r["geom"])))
                rows.append((str(r["activity_id"]), "parcel" if r.get("geometry_type") == "parcel" else "buffer", g))
    return pd.DataFrame(rows, columns=["activity_id", "geometry_type", "geometry"])


def write_engine_cache(cache_dir: Path, province: str, year: int, geoms: pd.DataFrame, repair=None) -> None:
    """The files the engine's fetch_doae() reads instead of calling the API (<slug>_<year>_<gtype>_aid_geom.parquet),
    holding only the plots to process. `repair` = the engine's own repair_geometries, so the engine sees what it would
    have built from the stream itself."""
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    for gt in ("parcel", "buffer"):
        sub = geoms[geoms.geometry_type == gt]
        g = gpd.GeoDataFrame({"activity_id": sub.activity_id.astype(str).values}, geometry=list(sub.geometry), crs="EPSG:4326")
        if len(g) and repair is not None:
            g = repair(g, f"doae_{gt}")
        g = g[["activity_id", "geometry"]] if len(g) else gpd.GeoDataFrame(
            {"activity_id": pd.Series([], dtype=str)}, geometry=gpd.GeoSeries([], crs="EPSG:4326"))
        if len(g) and g.activity_id.duplicated().any():
            g = g.dissolve(by="activity_id", as_index=False)
        g.to_parquet(cache_dir / f"{province_slug(province)}_{year}_{gt}_aid_geom.parquet")


def _engine_repair(engine):
    """repair_geometries(grid_size=None) of the engine's own helper module."""
    import importlib.util
    spec = importlib.util.spec_from_file_location("_rnr_engine_circle", Path(engine.dir) / "rnr_processing_circle.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return lambda g, name: mod.repair_geometries(g, grid_size=None, name=name)


# ------------------------------------------------------------------ state
def state_path(output_root: str | Path, year: int, province: str) -> Path:
    return Path(output_root) / "_state" / str(year) / f"{province_slug(province)}.parquet"


def _with_fp(df: pd.DataFrame) -> pd.DataFrame:
    for c in FP_COLS:
        if c not in df.columns:
            df[c] = np.nan
    return df


def load_state(path: Path) -> pd.DataFrame | None:
    return _with_fp(pd.read_parquet(path)) if Path(path).exists() else None


def save_state(path: Path, df: pd.DataFrame) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    _with_fp(df)[STATE_COLS].to_parquet(tmp, index=False)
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
    df = _with_fp(df)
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
    if "geom_hash" not in registry.columns:                         # fingerprint read (no geometry hash)
        m = registry.merge(state[["activity_id", "geometry_type", *FP_COLS]], on="activity_id", how="outer",
                           suffixes=("", "_s"), indicator=True)
        both = m[m["_merge"] == "both"]
        a, a_s = both.fp_area.values, both.fp_area_s.values
        moved = ~(np.abs(a - a_s) <= FP_REL_TOL * np.maximum(np.abs(a), np.abs(a_s)))          # NaN in state -> moved
        moved |= ~(np.abs(both.fp_clng.values - both.fp_clng_s.values) <= FP_ABS_TOL)
        moved |= ~(np.abs(both.fp_clat.values - both.fp_clat_s.values) <= FP_ABS_TOL)
        diff = both[moved | (both.geometry_type != both.geometry_type_s).values]
        reason = "delta against the stored state (fingerprint)"
    else:
        m = registry.merge(state[["activity_id", "geometry_type", "geom_hash"]], on="activity_id", how="outer",
                           suffixes=("", "_s"), indicator=True)
        both = m[m["_merge"] == "both"]
        diff = both[(both.geom_hash != both.geom_hash_s) | (both.geometry_type != both.geometry_type_s)]
        reason = "delta against the stored state"
    new = m[m["_merge"] == "left_only"].activity_id
    removed = m[m["_merge"] == "right_only"].activity_id
    return Plan(new=sorted(new), changed=sorted(diff.activity_id), removed=sorted(removed),
                unchanged=int(len(both) - len(diff)), reason=reason)


def seed_fingerprints(state: pd.DataFrame | None, registry: pd.DataFrame, plan: Plan) -> tuple[pd.DataFrame | None, bool]:
    """Geometry run: plots that did not change (same hash) get the registry's CURRENT fingerprint in the state, so that the
    next run can use the fingerprint read. Returns (state, whether anything was filled)."""
    if state is None or not set(FP_COLS) <= set(registry.columns) or registry.fp_area.isna().all():
        return state, False
    todo = set(plan.todo)
    cur = registry[~registry.activity_id.isin(todo)].set_index("activity_id")[FP_COLS]
    state = state.copy().set_index("activity_id")
    fill = state.index.intersection(cur.index)
    need = fill[state.loc[fill, "fp_area"].isna().values]
    if len(need):
        state.loc[need, FP_COLS] = cur.loc[need, FP_COLS].values
    return state.reset_index(), bool(len(need))


def update_state(state: pd.DataFrame | None, registry: pd.DataFrame, processed: set[str], removed: set[str],
                 in_output: set[str], family: str, ts: str) -> pd.DataFrame:
    keep = (_with_fp(state)[lambda d: ~d.activity_id.isin(processed | removed)] if state is not None
            else pd.DataFrame(columns=STATE_COLS))
    reg = registry[registry.activity_id.isin(processed)].copy()
    for c in ("geom_hash", *FP_COLS):
        if c not in reg.columns:
            reg[c] = np.nan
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
              fetch=fetch_registry, execute=None, registry_mode: str = "auto",
              fetch_fp=fetch_fingerprints, fetch_geoms=fetch_geometries, repair=None) -> dict:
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
            state = load_state(sp)
            bootstrapped = False
            if state is None:
                state = bootstrap_state(main_out, Path(cfg.output_root) / "_cache_doae", province, year, family)
                bootstrapped = state is not None
            # fingerprint read needs a seeded state of the same engine family; `geometry` forces the full read
            seeded = (state is not None and len(state) > 0 and bool(state[FP_COLS].notna().all().all())
                      and not (state["family"] != family).any())
            fast = registry_mode != "geometry" and seeded
            if fast:
                registry = fetch_fp(province, year)
            else:
                registry = fetch(province, year)                              # geometry hash of every plot
                try:                                                          # + fingerprints, to seed / start the fast mode
                    registry = registry.merge(fetch_fp(province, year)[["activity_id", *FP_COLS]], on="activity_id", how="left")
                except Exception as exc:                                      # noqa: BLE001 - the geometry read alone is enough
                    print(f"[{province}] fingerprint read failed ({type(exc).__name__}: {exc}); geometry mode only",
                          file=__import__("sys").stderr, flush=True)
            plan = classify(registry, state, family)
            state, newly_seeded = (seed_fingerprints(state, registry, plan) if not fast else (state, False))
            ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
            plan_file = Path(cfg.output_root) / "_state" / str(year) / "plans" / f"{slug}_{ts}.json"
            plan_file.parent.mkdir(parents=True, exist_ok=True)
            plan_file.write_text(json.dumps({**base, "registry_plots": len(registry), "bootstrapped_state": bootstrapped,
                                             "registry_mode": "fingerprint" if fast else "geometry", **plan.counts(), "new_ids": plan.new, "changed_ids": plan.changed,
                                             "removed_ids": plan.removed}))
            res = {**base, **plan.counts(), "registry_plots": len(registry), "bootstrapped_state": bootstrapped,
                   "registry_mode": "fingerprint" if fast else "geometry", "plan_file": str(plan_file)}
            if plan_only:
                return {**res, "status": "planned"}
            if not plan.todo and not plan.removed:
                if bootstrapped or newly_seeded:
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
            todo = plan.todo
            if todo and fast:                                              # geometry of ONLY these plots -> the engine's cache
                geoms = fetch_geoms(province, year, todo)
                todo = sorted(set(todo) & set(geoms.activity_id))          # a plot that vanished meanwhile is skipped
                hashes = dict(zip(geoms.activity_id, (geom_hash(g) for g in geoms.geometry)))
                registry = registry.copy()
                registry["geom_hash"] = registry.activity_id.map(hashes)
                if todo:
                    write_engine_cache(work / "_cache_doae", province, year, geoms[geoms.activity_id.isin(todo)],
                                       repair if repair is not None else _engine_repair(engine))
            if todo:
                ids_file = None
                if not plan.full_rebuild:
                    ids_file = work / "ids.txt"
                    ids_file.write_text("\n".join(todo) + "\n")
                cmd = build_command(dcfg, engine, province, year, only_ids=ids_file)
                scale = estimate.speed_scale(estimate.load_stats(Path(cfg.logs_dir) / "runtime_stats.jsonl", engine.id))
                rows = len(todo) + (0 if fast else int(0.3 * len(registry)))   # the subset (+ the full API read unless cached)
                budget = int(cfg.timeout_override_s) if cfg.timeout_override_s else \
                    estimate.budget_seconds(rows, scale, parallel_jobs=parallel_jobs)
                delta_out = engine_output_path(dcfg, engine, province, year)
                r = execute(dcfg, engine, province, year, cmd, delta_out, budget, rows, parallel_jobs,
                            kind="full" if plan.full_rebuild else "delta", tag="" if plan.full_rebuild else "_delta")
                if r.status != "success":
                    return {**res, "status": "failed", "detail": r.detail, "log": r.log, "work": str(work)}
                res["log"] = r.log
                res["repaired_invalid_geometry"] = repaired_from_log(r.log)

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
            dropped_by_engine = set(todo) - out_ids                  # e.g. empty/invalid geometry: not in the output
            save_state(sp, update_state(state, registry, set(todo), set(plan.removed), out_ids, family, ts))
            res.update(status="success", output=str(main_out), rows=len(out_ids), dropped_by_engine=len(dropped_by_engine),
                       seconds=round(time.time() - t0, 1))
            pend = load_pending(sp)
            pend["upsert"] |= set(todo) - dropped_by_engine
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
