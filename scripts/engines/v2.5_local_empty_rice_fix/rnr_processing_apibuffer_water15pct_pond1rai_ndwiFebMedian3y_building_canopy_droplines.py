#!/usr/bin/env python3
"""[v2.3_local = v2.2_local + --only-ids (delta run) + no-parcel path]
[v2.2_local = v2.0 + TWO local patches (ours, not the owner's): (1) safe_difference() around the per-parcel difference in step 5, (2) rice difference done part-by-part in rnr_processing.py (v2.0: 1,219 s on Ubon, never finished on Amnat Charoen); see PATCH_*.diff]
RNR full processing = permanent-water (rnr_pw main version) + building & canopy (rnr_processing.py)
+ drop line slivers after all cuts  (user 2026-12-04).

VERSION "rnr_apibuffer_water15pct_pond1rai_ndwiFebMedian3y_building_canopy_droplines"
= rnr_processing_apibuffer_water15pct_pond1rai_ndwiFebMedian3y_building_canopy.py + step 4.5 (that file unchanged).

Neither source script is modified; both are imported:
  pw = rnr_pw_apibuffer_water15pct_pond1rai_ndwiFebMedian3y.py   (API fetch parcel/buffer, NDWI store, helpers)
  rp = rnr_processing.py                                           (select_feature, canopy >= 0.25 rai filter,
                                                                    STRtree rice difference, area, output schema)
Flow (per province / year)
  1. DOAE API, 2 calls: geometry_type=parcel and geometry_type=buffer (activity_id + geometry).
  2. buffer -> nothing is cut; whole parcel = rice in the final output.
  3. parcel -> permanent water (same rules as the pw main version):
       3.1 water (04_Water_Vector/03_Grid) inside the parcel, water % of the parcel, pond = connected water part
       3.2 water >= 15 %  -> every pond to the NDWI check
       3.3 water <  15 %  -> pond >= 1 rai to the NDWI check, pond < 1 rai cut directly
       3.4 NDWI Feb median per year (02_NDWI_Feb_Median/<year>), 3 years (default 2022 2023 2024)
       3.5 pond median NDWI >= 0.2 in >= 2 of 3 years -> cut; else returned to rice
     -> nothing is written here; the water-cut parcel goes on to step 4
  4. parcel -> building + canopy exactly as rnr_processing.py (per EASE grid: feature ∩ DOAE parcel;
     canopy pieces kept only if >= 0.25 rai), subtracted from the water-cut parcel.
     (water is NOT taken again from rnr_processing; water comes only from step 3)
  4.5 Drop line slivers (only parcels where something was cut; buffers untouched):
       the rice (Multi)Polygon is split into its polygon parts; a part that is a "line" -- narrower than W
       everywhere, i.e. buffer(-W/2) in UTM metres is empty -- is removed (goes to non-rice).
       The remaining parts are kept with their ORIGINAL coordinates (no buffer / difference / reshaping).
       Default W = 2 m (--line-width).  Done before any area calculation; reported as line_parts / line_rai.
       (buffer(0) does not remove them: they are valid polygons with a real but tiny width.)
  5. Export as rnr_processing.py:  rnr_<prov>_<year>_filter0.25rai_grid_database.geoparquet
       activity_id, project_year, predicted_rice_area, predicted_nonrice_area, probability_rice,
       probability_nonrice, geometry_rice (active), geometry_nonrice     -- EPSG:4326, areas in rai
     Only this geoparquet is written; the summary (counts / rai by step) is printed to the log.
     --write-ponds additionally writes the pond QA geoparquet (off by default).
All geometry ops are done in EPSG:4326 on the original parcel boundaries (no simplification, no reprojection of
the parcels); UTM is used only for areas, as in rnr_processing.py.

conda py3.12, needs network (DOAE API; Planetary Computer only if an NDWI grid-year is missing):
  python rnr_processing_apibuffer_water15pct_pond1rai_ndwiFebMedian3y_building_canopy_droplines.py --province "Ang Thong"
"""
import argparse
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed

HERE = os.path.dirname(os.path.abspath(__file__))


def _load(name, fn):
    sp = importlib.util.spec_from_file_location(name, os.path.join(HERE, fn))
    m = importlib.util.module_from_spec(sp)
    sys.modules[name] = m          # picklable for worker processes
    sp.loader.exec_module(m)
    return m


pw = _load("pw_main", "rnr_pw_apibuffer_water15pct_pond1rai_ndwiFebMedian3y.py")
rp = _load("rnr_processing", "rnr_processing.py")

import geopandas as gpd  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import rasterio  # noqa: E402
import shapely  # noqa: E402
from shapely.wkb import loads as wkb_loads  # noqa: E402

VERSION = "rnr_apibuffer_water15pct_pond1rai_ndwiFebMedian3y_building_canopy_droplines"
DEFAULT_OUT_ROOT = "/fs2/angkanap/22_RNR_Pipeline/01_output"
BUILDING_DIR = "/fs2/angkanap/11_RNR_77_Provinces_Extent10km/02_Building_Vector/03_Grid"
CANOPY_DIR = "/fs2/angkanap/11_RNR_77_Provinces_Extent10km/03_Canopy_Vector/04_Grid"
tlog = pw.tlog


# ---------------------------------------------------------------- step 4 worker (building + canopy per grid)
def select_feature_safe(doae_grid, path, name=""):
    """rp.select_feature, but an overlay with NO intersection returns an empty layer.
    (rp.select_feature raises KeyError in that case because result[empty mask] selects columns; inside
    rnr_processing._build_grid_cache_worker that exception drops the whole grid's non-rice mask.)"""
    try:
        return rp.select_feature(doae_grid, path, name=name)
    except KeyError:
        return gpd.GeoDataFrame({"geometry": []}, geometry="geometry", crs="EPSG:4326")


def building_canopy_worker(args):
    """rnr_processing._build_grid_cache_worker without water: (building ∪ canopy>=0.25rai) ∩ DOAE parcels of one fid."""
    fid, wkb_path, out_path, bdir, cdir = args
    df = pd.read_parquet(wkb_path)
    df = df[df.fid == fid]
    g = gpd.GeoDataFrame({"activity_id": df.activity_id.values},
                         geometry=[wkb_loads(bytes(b)) for b in df.geom_wkb], crs="EPSG:4326")
    fn = f"fid_{fid}_clipped_merge.parquet"
    parts, info = [], {}
    bld = select_feature_safe(g, os.path.join(bdir, fn), name=f"fid {fid} building")
    info["building_pieces"] = len(bld)
    if len(bld):
        parts.append(bld[["geometry"]])
    can = select_feature_safe(g, os.path.join(cdir, fn), name=f"fid {fid} canopy")
    info["canopy_pieces"] = len(can)
    if len(can):
        can = can.copy()
        can["area_rai"] = rp.calculate_area_rai(can)
        can = can[can.area_rai >= rp.CANOPY_MIN_AREA_RAI]
        info["canopy_pieces_ge025"] = len(can)
        if len(can):
            parts.append(can[["geometry"]])
    if not parts:
        return fid, None, info
    m = shapely.union_all(pd.concat(parts).geometry.values)
    if m is None or m.is_empty:
        return fid, None, info
    gpd.GeoDataFrame({"geometry": [m]}, crs="EPSG:4326").to_parquet(out_path)
    return fid, out_path, info


def drop_line_parts(geoms, utm, width):
    """Remove polygon parts narrower than `width` m everywhere; keep the other parts exactly as they are."""
    parts, idx = shapely.get_parts(np.asarray(geoms, dtype=object), return_index=True)
    poly = shapely.get_type_id(parts) == 3
    pu = gpd.GeoSeries(list(parts), crs=4326).to_crs(utm).values      # projected copy, only for the width test
    line = ~poly | shapely.is_empty(shapely.buffer(shapely.make_valid(pu), -width / 2.0, join_style="mitre"))
    out = np.array(geoms, dtype=object).copy()
    for i in np.unique(idx[line]):
        keep = parts[(idx == i) & ~line]
        out[i] = (shapely.Polygon() if len(keep) == 0 else keep[0] if len(keep) == 1
                  else shapely.MultiPolygon(list(keep)))
    return out, int(line.sum()), float(shapely.area(pu[line]).sum() / pw.RAI)


# ---------------------------------------------------------------- LOCAL PATCH (v2.1_local, not the owner's)
ROBUST_FALLBACKS = []          # (activity_id, step) for every parcel that needed a fallback
def rice_frame(rice_p, B):
    """[v2.5_local] activity_id + geometry of every rice part (parcel rice + whole buffers), possibly EMPTY.
    v2.4 indexed rice_p[["activity_id", "geometry"]] directly: when every parcel of the run is covered by masks (a delta of one plot
    that is all canopy, Surat Thani 2026-12-18) rice_p is an empty frame WITHOUT those columns and the run died with a KeyError.
    A fully masked parcel is simply a plot without rice (rice 0, the whole parcel non-rice), as in a full-province run."""
    cols = ["activity_id", "geometry"]
    parts = [x[cols] for x in (rice_p, B) if x is not None and len(x)]
    if parts:
        return pd.concat(parts, ignore_index=True)
    return pd.DataFrame({"activity_id": pd.Series([], dtype=str), "geometry": pd.Series([], dtype=object)})


REPAIRED_INVALID = []          # [v2.4_local] (activity_id, column) for every output geometry repaired with make_valid


def repair_invalid(geoms, ids, column, empty):
    """[v2.4_local] Every geometry written to the output must be VALID: the common-db-service rejects an invalid one
    (HTTP 422, the whole batch). The safe_difference fallbacks can return a result that is computed but not valid
    (Phichit 2026: 'Holes are nested'). Only the invalid ones are repaired (make_valid, polygon parts kept); valid
    geometries are untouched. Every repair is listed in the summary. Returns a new object array."""
    out = np.array(geoms, dtype=object)
    for i in np.where(~shapely.is_valid(out))[0]:
        fixed = rp._to_polygon_geom(shapely.make_valid(out[i]))
        out[i] = fixed if fixed is not None and not fixed.is_empty else empty
        REPAIRED_INVALID.append((str(ids[i]), column))
    return out


def safe_difference(o, r, aid=None):
    """shapely.difference(o, r), but a GEOS TopologyException on one parcel no longer kills the whole province.
    v2.0 raised on e.g. Phichit 2026 ("Ring edge missing") after ~8 min of work. Fallback chain, each step only
    after the previous one raised: (1) make_valid both, (2) make_valid + buffer(0), (3) make_valid + set_precision
    1e-9 deg (~0.1 mm). Every fallback is counted and listed in the summary; if all fail the error names the parcel."""
    try:
        return shapely.difference(o, r)
    except shapely.errors.GEOSException as first:
        err = first
    for step in ("make_valid", "buffer0", "precision_1e-9"):
        try:
            a, b = shapely.make_valid(o), shapely.make_valid(r)
            if step == "buffer0":
                a, b = shapely.buffer(a, 0), shapely.buffer(b, 0)
            elif step == "precision_1e-9":
                a, b = shapely.set_precision(a, 1e-9), shapely.set_precision(b, 1e-9)
            out = shapely.difference(a, b)
            ROBUST_FALLBACKS.append((str(aid), step))
            return out
        except shapely.errors.GEOSException as e:
            err = e
    raise RuntimeError(f"difference failed for activity_id={aid} after all fallbacks: {err}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--province", required=True, help="DOAE API province name, e.g. 'Ang Thong'")
    ap.add_argument("--year", type=int, default=2025)
    ap.add_argument("--out-root", default=DEFAULT_OUT_ROOT)
    ap.add_argument("--ndwi-root", default=pw.DEFAULT_NDWI_ROOT)
    ap.add_argument("--ndwi-years", type=int, nargs=3, default=pw.NDWI_YEARS)
    ap.add_argument("--ndwi-workers", type=int, default=4)
    ap.add_argument("--ndwi-threads", type=int, default=6)
    ap.add_argument("--workers", type=int, default=6, help="building/canopy per-grid workers")
    ap.add_argument("--write-ponds", action="store_true", help="also write the pond QA geoparquet")
    ap.add_argument("--line-width", type=float, default=2.0, help="4.5: rice parts narrower than this (m) are dropped")
    ap.add_argument("--only-ids", default=None, help="[v2.3_local] text file, one activity_id per line: process ONLY these plots (delta run)")
    a = ap.parse_args()
    T = time.time()
    years = sorted(a.ndwi_years)
    slug = a.province.lower().replace("_", "").replace(" ", "")
    od = os.path.join(a.out_root, VERSION, str(a.year))
    tmp = os.path.join(od, "_tmp", slug)
    cache_dir = os.path.join(a.out_root, "_cache_doae")
    stack_dir = os.path.join(a.ndwi_root, "_stack")
    for d in (od, tmp, cache_dir, stack_dir):
        os.makedirs(d, exist_ok=True)
    out_fp = os.path.join(od, f"rnr_{slug}_{a.year}_filter0.25rai_grid_database.geoparquet")

    # 1. DOAE parcel + buffer --------------------------------------------------------------------------
    t0 = time.time()
    parts = []
    for gtype in ("parcel", "buffer"):
        g = pw.fetch_doae(a.province, a.year, gtype, cache_dir, slug)
        g["geometry_type"] = gtype
        tlog(f"1. API geometry_type={gtype}: {len(g):,} parcels")
        parts.append(g)
    D = gpd.GeoDataFrame(pd.concat(parts, ignore_index=True), geometry="geometry", crs=4326)
    dup = D.activity_id[D.activity_id.duplicated()]
    if len(dup):
        raise SystemExit(f"{len(dup)} activity_id in both parcel and buffer, e.g. {list(dup[:5])}")
    if a.only_ids:                                   # [v2.3_local] delta run: only the plots the wrapper selected
        keep = set(open(a.only_ids).read().split())
        n_all = len(D)
        D = D[D.activity_id.isin(keep)].reset_index(drop=True)
        tlog(f"1. --only-ids: {len(D):,} of {n_all:,} plots selected ({len(keep):,} ids requested)")
        if len(D) == 0:
            raise SystemExit("--only-ids matched no plot of this province/year")
    D["geometry"] = [pw.poly_only(shapely.make_valid(g)) for g in D.geometry]
    D["doae_area"] = rp.calculate_area_rai(D).values
    utm = rp.get_utm_crs(D.total_bounds)
    isp = (D.geometry_type == "parcel").values
    P = D[isp].reset_index(drop=True)
    tlog(f"1. DOAE {a.province} {a.year}: {len(D):,} parcels, {D.doae_area.sum():,.0f} rai | "
         f"2. buffer {int((~isp).sum()):,} (whole parcel rice) | parcel {len(P):,} -> water, building, canopy", t0)

    if len(P):
        # 3.1 water in parcel, ponds (EPSG:4326 geometry, UTM areas) -------------------------------------
        t0 = time.time()
        G = gpd.read_file(pw.DEFAULT_GRID_PATH).to_crs(4326)
        G["fid"] = G["fid"].astype(int)
        G = G[G.intersects(shapely.box(*P.total_bounds))]
        G = G[G.intersects(pw.union(list(P.geometry.envelope)))].reset_index(drop=True)
        W = []
        for f in G.fid:
            p = os.path.join(pw.DEFAULT_WATER_DIR, f"fid_{f}_clipped_merge.parquet")
            if os.path.exists(p):
                w = gpd.read_parquet(p)
                W.append(w[["geometry"]].set_crs(4326, allow_override=True) if w.crs is None else w[["geometry"]].to_crs(4326))
        W = gpd.GeoDataFrame(pd.concat(W, ignore_index=True), crs=4326)
        W["geometry"] = shapely.make_valid(W.geometry.values)
        tree = shapely.STRtree(W.geometry.values)
        ip, iw = tree.query(P.geometry.values, predicate="intersects")
        inter = shapely.intersection(P.geometry.values[ip], W.geometry.values[iw])
        water = {i: pw.poly_only(pw.union(list(s))) for i, s in pd.Series(list(inter)).groupby(ip)}
        p_area_utm = P.geometry.to_crs(utm).area.values
        keys = list(water)
        w_area_utm = gpd.GeoSeries([water[i] for i in keys], crs=4326).to_crs(utm).area.values
        wpct = np.zeros(len(P))
        wpct[keys] = np.where(p_area_utm[keys] > 0, w_area_utm / np.maximum(p_area_utm[keys], 1e-9) * 100, 0)
        rows = [(P.activity_id.iat[i], k + 1, pond, wpct[i]) for i in keys for k, pond in enumerate(pw.polys(water[i]))]
        PD = gpd.GeoDataFrame(rows, columns=["activity_id", "pond_no", "geometry", "water_pct"], geometry="geometry", crs=4326)
        PD["pond_rai"] = PD.geometry.to_crs(utm).area.values / pw.RAI
        tlog(f"3.1 water: {len(W):,} water polygons in {len(G)} grids | parcels with water {len(water):,} / {len(P):,} "
             f"| ponds {len(PD):,}", t0)

        # 3.2 / 3.3 ----------------------------------------------------------------------------------------
        PD["rule"] = np.where(PD.water_pct >= pw.WATER_PCT_THR, "water>=15%",
                              np.where(PD.pond_rai >= pw.POND_RAI_THR, "pond>=1rai", "pond<1rai"))
        PD["checked"] = PD.rule != "pond<1rai"
        tlog(f"3.2/3.3 ponds: {PD.rule.value_counts().to_dict()}")

        # 3.4 NDWI (yearly store, build missing grid-years) -----------------------------------------------
        t0 = time.time()
        chk = PD[PD.checked]
        need = G[G.intersects(pw.union(list(chk.geometry.envelope)))] if len(chk) else G.iloc[0:0]
        jobs = [(int(f), shapely.to_wkb(g), a.ndwi_root, y, a.ndwi_threads) for f, g in zip(need.fid, need.geometry)
                for y in years]
        tifs = {}
        with ProcessPoolExecutor(a.ndwi_workers) as ex:
            for k, fut in enumerate(as_completed([ex.submit(pw.build_ndwi_grid, j) for j in jobs]), 1):
                gid, y, tif, info = fut.result()
                tifs[(gid, y)] = tif
                if info:
                    v = info[y]
                    tlog(f"   NDWI grid {gid} {y} [{k}/{len(jobs)}] {v['used']}/{v['items']}sc,{v['valid_px_pct']}%px "
                         f"{info['sec']}s")
        by_epsg = {}
        for (gid, y), tif in tifs.items():
            with rasterio.open(tif) as s:
                by_epsg.setdefault(s.crs.to_epsg(), {}).setdefault(y, []).append(tif)
        vrts, tag = {}, f"{slug}_{years[0]}_{years[-1]}"
        for e, byy in by_epsg.items():
            yv = []
            for y in years:
                v = os.path.join(stack_dir, f"_{tag}_{e}_{y}.vrt")
                subprocess.run(["gdalbuildvrt", "-q", "-overwrite", v] + sorted(byy[y]), check=True)
                yv.append(v)
            v = os.path.join(stack_dir, f"_{tag}_{e}.vrt")
            subprocess.run(["gdalbuildvrt", "-q", "-overwrite", "-separate", v] + yv, check=True)
            vrts[e] = rasterio.open(v)
        tlog(f"3.4 NDWI ready: {len(need)} grids x {len(years)} years, EPSG {sorted(vrts)}", t0)

        # 3.5 decisions --------------------------------------------------------------------------------------
        t0 = time.time()
        meds = np.full((len(PD), len(years)), np.nan)
        npx = np.zeros(len(PD), dtype=int)
        for e, src in vrts.items():
            sub = PD[PD.checked]
            for idx, g in zip(sub.index, sub.geometry.to_crs(e)):
                n, m = pw.pond_ndwi(src, g)
                if n >= npx[idx]:
                    npx[idx], meds[idx] = n, m
        for k, y in enumerate(years):
            PD[f"ndwi_{y}"] = np.round(meds[:, k], 4)
        PD["n_px"] = npx
        PD["n_years_ge_thr"] = (np.nan_to_num(meds, nan=-9) >= pw.NDWI_THR).sum(1)
        PD["decision"] = np.select([~PD.checked, PD.n_years_ge_thr >= pw.NDWI_MIN_YEARS, PD.n_px == 0],
                                   ["cut_small_pond", "cut_ndwi_water", "rice_ndwi_nopixel"], "rice_ndwi_dry")
        PD["cut"] = PD.decision.str.startswith("cut")
        tlog(f"3.5 decisions: {PD.decision.value_counts().to_dict()}", t0)

        # water-cut parcel (in memory only)
        cutg = PD[PD.cut].groupby("activity_id").geometry.apply(lambda s: pw.union(list(s)))
        pg = P.geometry.values.copy()
        has = P.activity_id.isin(cutg.index).values
        pg[has] = [pw.poly_only(shapely.difference(g, cutg[aid])) for g, aid in zip(pg[has], P.activity_id.values[has])]
        P_w = gpd.GeoDataFrame({"activity_id": P.activity_id.values, "doae_area": P.doae_area.values},
                               geometry=list(pg), crs=4326)
        tlog(f"3.x water cut applied to {int(has.sum()):,} parcels (not written)")

        # 4. building + canopy (rnr_processing method, parcel rows only) ---------------------------------
        t0 = time.time()
        J = gpd.sjoin(P[["activity_id", "geometry"]], G[["fid", "geometry"]], how="inner", predicate="intersects")
        wkb_path = os.path.join(tmp, "_parcel_with_fid_wkb.parquet")
        pd.DataFrame({"activity_id": J.activity_id.values, "fid": J.fid.astype(int).values,
                      "geom_wkb": [bytes(g.wkb) for g in J.geometry]}).to_parquet(wkb_path)
        fids = sorted(J.fid.astype(int).unique())
        wargs = [(f, wkb_path, os.path.join(tmp, f"fid_{f}_building_canopy025.parquet"), BUILDING_DIR, CANOPY_DIR)
                 for f in fids]
        masks, bc = [], {"building_pieces": 0, "canopy_pieces": 0, "canopy_pieces_ge025": 0}
        with ProcessPoolExecutor(a.workers) as ex:
            for fut in as_completed([ex.submit(building_canopy_worker, w) for w in wargs]):
                fid, path, info = fut.result()
                for k_, v_ in (info or {}).items():
                    bc[k_] += v_
                if path:
                    masks.append(gpd.read_parquet(path)[["geometry"]])
        M = (gpd.GeoDataFrame(pd.concat(masks, ignore_index=True), geometry="geometry", crs=4326) if masks
             else gpd.GeoDataFrame({"geometry": []}, geometry="geometry", crs=4326))
        tlog(f"4. building/canopy masks: {len(M)} grids of {len(fids)} | {bc}", t0)

        t0 = time.time()
        rice_p = rp.rice_difference_strtree_vectorized(P_w, M)
        tlog(f"4. rice (parcel) = water-cut parcel - building - canopy: {len(rice_p):,} rows", t0)

        # 4.5 drop line slivers on parcels where something was cut ----------------------------------------
        t0 = time.time()
        rg = rice_p.geometry.values.copy()
        o = P.set_index("activity_id").geometry.reindex(rice_p.activity_id).values
        cut_any = np.abs(shapely.area(rg) - shapely.area(o)) > 1e-14
        sl = {"parcels_checked": int(cut_any.sum()), "line_parts": 0, "line_rai": 0.0}
        if cut_any.any():
            new, n_l, a_l = drop_line_parts(rg[cut_any], utm, a.line_width)
            rg[cut_any] = new
            sl.update(line_parts=n_l, line_rai=round(a_l, 3))
        rice_p = rice_p.copy()
        rice_p["geometry"] = list(rg)
        rice_p = rice_p[[rp._is_valid_polygon_geom(g) for g in rice_p.geometry]]
        tlog(f"4.5 drop line parts (< {a.line_width} m wide): {sl}", t0)

    else:                                            # [v2.3_local] no parcel plot selected: nothing to cut, buffer plots are whole rice
        tlog("3-4.5 skipped: no parcel plots in this run (buffer plots are whole parcel = rice)")
        PD = gpd.GeoDataFrame({"activity_id": [], "pond_no": [], "geometry": [], "water_pct": [], "pond_rai": [],
                               "rule": [], "checked": [], "decision": [], "cut": []}, geometry="geometry", crs=4326)
        PD["cut"] = PD["cut"].astype(bool)
        bc = {"building_pieces": 0, "canopy_pieces": 0, "canopy_pieces_ge025": 0}
        sl = {"parcels_checked": 0, "line_parts": 0, "line_rai": 0.0}
        rice_p = gpd.GeoDataFrame({"activity_id": [], "geometry": []}, geometry="geometry", crs=4326)

    # 5. final output (rnr_processing schema) ---------------------------------------------------------
    t0 = time.time()
    B = D[~isp]
    rice = rice_frame(rice_p, B)                                                      # [v2.5_local]
    base = D[["activity_id", "doae_area", "geometry"]].merge(
        rice.rename(columns={"geometry": "_rice"}), on="activity_id", how="left")
    hr = base._rice.notna().values
    orig = np.array(base.geometry, dtype=object)
    rg = np.array([g if h else None for g, h in zip(base._rice, hr)], dtype=object)
    non = np.array([rp._to_polygon_geom(safe_difference(o, r, aid)) if h else o
                    for aid, o, r, h in zip(base.activity_id.values, orig, rg, hr)], dtype=object)
    empty = shapely.Polygon()
    rg = np.array([g if rp._is_valid_polygon_geom(g) else empty for g in rg], dtype=object)
    non = np.array([g if rp._is_valid_polygon_geom(g) else empty for g in non], dtype=object)
    rg = repair_invalid(rg, base.activity_id.values, "geometry_rice", empty)          # [v2.4_local]
    non = repair_invalid(non, base.activity_id.values, "geometry_nonrice", empty)     # [v2.4_local]
    ra = np.zeros(len(base))
    na = np.zeros(len(base))
    ok_r = ~shapely.is_empty(rg)
    ok_n = ~shapely.is_empty(non)
    if ok_r.any():
        ra[ok_r] = rp.calculate_area_rai(gpd.GeoDataFrame(geometry=list(rg[ok_r]), crs=4326)).values
    if ok_n.any():
        na[ok_n] = rp.calculate_area_rai(gpd.GeoDataFrame(geometry=list(non[ok_n]), crs=4326)).values
    rnr = pd.DataFrame({
        "activity_id": base.activity_id.values,
        "project_year": int(a.year),
        "predicted_rice_area": ra,
        "predicted_nonrice_area": na,
        "probability_rice": np.nan,
        "probability_nonrice": np.nan,
        "geometry_rice": rg,
        "geometry_nonrice": non,
    })
    rnr["geometry_nonrice"] = gpd.GeoSeries(rnr.geometry_nonrice, crs=4326)
    rnr_gdf = gpd.GeoDataFrame(rnr, geometry="geometry_rice", crs="EPSG:4326")
    rnr_gdf.to_parquet(out_fp)
    if a.write_ponds:
        PD.drop(columns="cut").to_parquet(out_fp.replace(".geoparquet", "_ponds_qa.geoparquet"))
    shutil.rmtree(tmp, ignore_errors=True)
    tlog(f"5. written {out_fp}", t0)

    # validation / summary ----------------------------------------------------------------------------
    doae_rai = float(base.doae_area.sum())
    gt = D.set_index("activity_id").geometry_type.reindex(rnr.activity_id).values
    water_cut_rai = float(PD.loc[PD.cut, "pond_rai"].sum())
    summ = {
        "version": VERSION, "province": a.province, "year": a.year,
        "rules": {"water_pct_thr_ge": pw.WATER_PCT_THR, "pond_rai_thr_ge": pw.POND_RAI_THR, "ndwi_years": years,
                  "ndwi_thr_ge": pw.NDWI_THR, "ndwi_min_years": pw.NDWI_MIN_YEARS,
                  "canopy_min_area_rai": rp.CANOPY_MIN_AREA_RAI, "buffer": "whole parcel rice, nothing cut"},
        "parcels": int(len(rnr)), "unique_activity_id": int(rnr.activity_id.nunique()),
        "buffer": int((gt == "buffer").sum()), "parcel": int((gt == "parcel").sum()),
        "ponds": int(len(PD)), "ponds_rule": PD.rule.value_counts().to_dict(),
        "ponds_decision": PD.decision.value_counts().to_dict(),
        "pond_rai_by_decision": PD.groupby("decision").pond_rai.sum().round(2).to_dict(),
        "building_canopy": bc,
        "doae_rai": round(doae_rai, 2),
        "rice_rai": round(float(ra.sum()), 2),
        "nonrice_rai": round(float(na.sum()), 2),
        "nonrice_water_rai": round(water_cut_rai, 2),
        "nonrice_building_canopy_rai": round(float(na.sum()) - water_cut_rai - sl["line_rai"], 2),
        "buffer_rai": round(float(base.doae_area.values[gt == "buffer"].sum()), 2),
        "buffer_nonrice_rai": round(float(na[gt == "buffer"].sum()), 4),
        "area_diff_rai": round(doae_rai - float(ra.sum() + na.sum()), 4),
        "drop_lines": {"width_m": a.line_width, **sl},
        "repaired_invalid_geometry": {"count": len(REPAIRED_INVALID), "ids": [[a_, c_] for a_, c_ in REPAIRED_INVALID]},   # [v2.4_local]
        "robust_difference_fallbacks": {"count": len(ROBUST_FALLBACKS), "by_step": {k: sum(1 for _, x in ROBUST_FALLBACKS if x == k) for k in sorted({x for _, x in ROBUST_FALLBACKS})}, "activity_ids": [a_ for a_, _ in ROBUST_FALLBACKS][:50]},
        "minutes": round((time.time() - T) / 60, 1),
    }
    print(json.dumps(summ, indent=1, ensure_ascii=False))
    if summ["unique_activity_id"] != summ["parcels"]:
        print("[WARNING] unique activity_id != rows", flush=True)


if __name__ == "__main__":
    main()
