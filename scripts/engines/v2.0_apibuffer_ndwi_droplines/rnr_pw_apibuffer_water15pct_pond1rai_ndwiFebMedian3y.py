#!/usr/bin/env python3
"""RNR permanent-water cut, version "pw_apibuffer_water15pct_pond1rai_ndwiFebMedian3y" (user 2026-12-04).

= rnr_pw_circleskip_water15pct_pond1rai_ndwiFebMedian3y.py, but geometry_type comes from the DOAE API itself:
the API accepts the query parameter geometry_type=parcel | buffer (omitted = both).  The two sets are fetched
separately: "parcel" -> permanent-water analysis (step 3), "buffer" -> appended afterwards as whole-parcel rice
(step 2.1).  No shape (roundness) test.  (Ang Thong 2025: API buffer set == roundness set, 9,113 / 9,113.)

Separate version: rnr_processing.py, rnr_processing_circle.py and the circleskip version are NOT modified
(rnr_processing_circle.py is only imported for the geojson parser and geometry repair).

Flow (per province, DOAE year 2025 by default)
  1. Input  DOAE rice parcels from the API, keep activity_id + geometry:
       call 1  geometry_type=parcel  (drawn polygons)            -> step 3
       call 2  geometry_type=buffer  (circle around a GPS point) -> step 2.1
  2. geometry_type column = the API query value ("parcel" / "buffer").
     2.1 buffer -> no permanent-water analysis, the whole parcel is rice.
  3. parcel -> permanent-water analysis
     3.1 water = water_v1 (11_RNR_77_Provinces_Extent10km/04_Water_Vector/03_Grid) inside the parcel;
         water_pct = water area / parcel area * 100.  Pond = one connected water polygon inside the parcel.
     3.2 water_pct >= 15 %  -> every pond goes to the NDWI check (3.4)
     3.3 water_pct <  15 %  -> pond >= 1 rai goes to the NDWI check (3.4); pond < 1 rai is cut directly
     3.4 NDWI = Sentinel-2 L2A February MEDIAN composite per pixel (all clear Feb scenes), years 2022, 2023, 2024
     3.5 pond median NDWI (pixel centres inside the pond) >= 0.2 in >= 2 of 3 years -> water, cut;
         otherwise (incl. no pixel / no clear data) -> returned to rice
     3.6 export the processed rice parcels
  Only water is cut (no building / canopy), as specified.

Outputs  <out-root>/<VERSION>/<year>/
  rnr_<prov>_<year>_<VERSION>.geoparquet        one row per activity_id (geometry_rice active, EPSG:4326)
  rnr_<prov>_<year>_<VERSION>_ponds.geoparquet  one row per pond (QA: size, checked, NDWI per year, decision)
  rnr_<prov>_<year>_<VERSION>.gpkg              layers parcels_rice, ponds (for QGIS)
  rnr_<prov>_<year>_<VERSION>_summary.json
NDWI composites = yearly pipeline store (shared by all provinces / later years), one file per grid per year:
  22_RNR_Pipeline/02_NDWI_Feb_Median/<ndwi year>/grids/fid_<g>_ndwi_feb_median_<ndwi year>.tif
  int16 NDWI*10000, 1 band, nodata -32768 (+ _nobs.tif clear-scene count).  Missing grids are built on demand;
  a whole country year can be pre-built with build_ndwi_feb_median_thailand.py --years <y>.
  --ndwi-years picks the 3 years used in 3.5 (default 2022 2023 2024).
  (2026-12-04: storage changed from one 3-band 2022_2024 file per grid to per-year files; rules unchanged.)

conda py3.12, needs network (DOAE API + Planetary Computer):
  python rnr_pw_apibuffer_water15pct_pond1rai_ndwiFebMedian3y.py --province "Ang Thong" --year 2025
"""
import argparse
import importlib.util
import json
import os
import subprocess
import time
import urllib.parse
import urllib.request
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed

os.environ.setdefault("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")
os.environ.setdefault("CPL_VSIL_CURL_ALLOWED_EXTENSIONS", ".tif,.TIF,.tiff")
os.environ.setdefault("GDAL_HTTP_MAX_RETRY", "5")
os.environ.setdefault("GDAL_HTTP_RETRY_DELAY", "2")

import geopandas as gpd  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import rasterio  # noqa: E402
import requests  # noqa: E402
import shapely  # noqa: E402
from rasterio.enums import Resampling  # noqa: E402
from rasterio.features import geometry_mask  # noqa: E402
from rasterio.transform import from_origin  # noqa: E402
from rasterio.vrt import WarpedVRT  # noqa: E402
from rasterio.windows import Window, from_bounds  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
_sp = importlib.util.spec_from_file_location("rnr_circle", os.path.join(HERE, "rnr_processing_circle.py"))
rc = importlib.util.module_from_spec(_sp)
_sp.loader.exec_module(rc)

VERSION = "pw_apibuffer_water15pct_pond1rai_ndwiFebMedian3y"
API_URL = "http://172.23.68.71:3001/api/v1/rice_insurance/agriculturist_registration/stream"
WATER_PCT_THR = 15.0          # 3.2  >= 15 %
POND_RAI_THR = 1.0            # 3.3  >= 1 rai
NDWI_YEARS = [2022, 2023, 2024]
NDWI_THR = 0.2                # 3.5  >= 0.2
NDWI_MIN_YEARS = 2            # 3.5  2 of 3 years
RAI = 1600.0
RES = 10.0
NDWI_NODATA = -32768
CLOUD_SCL = [0, 1, 2, 3, 8, 9, 10, 11]
MAX_CLOUD = 80
STAC = "https://planetarycomputer.microsoft.com/api/stac/v1"
DEFAULT_OUT_ROOT = "/fs2/angkanap/22_RNR_Pipeline/01_output"
DEFAULT_GRID_PATH = ("/fs2/geodata/tiling_schemes/EASE-Grids/Thailand/Thailand_ease_grid_12.5km/"
                     "Thailand_ease_grid_12.5km.shp")
DEFAULT_WATER_DIR = "/fs2/angkanap/11_RNR_77_Provinces_Extent10km/04_Water_Vector/03_Grid"
DEFAULT_NDWI_ROOT = "/fs2/angkanap/22_RNR_Pipeline/02_NDWI_Feb_Median"


def ndwi_tif(root, year, gid):
    return os.path.join(root, str(year), "grids", f"fid_{gid}_ndwi_feb_median_{year}.tif")


def tlog(msg, t0=None):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}" + (f"  ({time.time() - t0:.0f}s)" if t0 else ""), flush=True)


def polys(g):
    """Valid polygon parts of any geometry."""
    out, stack = [], [g]
    while stack:
        x = stack.pop()
        if x is None or x.is_empty:
            continue
        t = shapely.get_type_id(x)
        if t == 3:
            if x.is_valid:
                out.append(x)
            else:
                stack.extend(shapely.get_parts(shapely.make_valid(x)))
        elif t in (6, 7):
            stack.extend(shapely.get_parts(x))
    return out


def union(gs):
    gs = [g for g in gs if g is not None and not g.is_empty]
    if not gs:
        return shapely.Polygon()
    try:
        return shapely.union_all(gs)
    except shapely.errors.GEOSException:
        return shapely.union_all([shapely.make_valid(g) for g in gs], grid_size=0.01)


def poly_only(g):
    p = polys(g)
    return shapely.union_all(p) if p else shapely.Polygon()


# ---------------------------------------------------------------- NDWI February median composite
def pc_token():
    for i in range(5):
        try:
            r = requests.get("https://planetarycomputer.microsoft.com/api/sas/v1/token/sentinel-2-l2a", timeout=60)
            r.raise_for_status()
            return r.json()["token"]
        except Exception:
            time.sleep(5 * (i + 1))
    raise RuntimeError("cannot get Planetary Computer token")


def read_warped(url, epsg, transform, shp):
    for i in range(3):
        try:
            with rasterio.open(url) as src, WarpedVRT(src, crs=f"EPSG:{epsg}", transform=transform, width=shp[1],
                                                      height=shp[0], resampling=Resampling.nearest, nodata=0) as v:
                return v.read(1)
        except Exception:
            if i == 2:
                raise
            time.sleep(3 * (i + 1))


def scene_ndwi(item, tok, epsg, transform, shp):
    a = item.assets
    if not all(k in a for k in ("B03", "B08", "SCL")):
        return None
    s = lambda h: f"{h}{'&' if '?' in h else '?'}{tok}"  # noqa: E731
    scl = read_warped(s(a["SCL"].href), epsg, transform, shp)
    clear = (scl > 0) & ~np.isin(scl, CLOUD_SCL)
    if not clear.any():
        return None
    g = read_warped(s(a["B03"].href), epsg, transform, shp).astype("float32")
    n = read_warped(s(a["B08"].href), epsg, transform, shp).astype("float32")
    try:   # processing baseline >= 04.00 (from 2022-01-25): reflectance = (DN - 1000) / 10000
        off = 1000.0 if float(item.properties.get("s2:processing_baseline", "0")) >= 4.0 else 0.0
    except ValueError:
        off = 0.0
    g, n = g - off, n - off
    clear &= (g > 0) & (n > 0)
    return np.where(clear, (g - n) / (g + n + 1e-6), np.nan).astype("float32")


def build_ndwi_grid(args):
    """One EASE grid, one year: per pixel MEDIAN NDWI of all clear February scenes of that year."""
    gid, geom_wkb, root, y, threads = args
    tif = ndwi_tif(root, y, gid)
    if os.path.exists(tif):
        return gid, y, tif, None
    os.makedirs(os.path.dirname(tif), exist_ok=True)
    from pystac_client import Client
    t0 = time.time()
    geom = shapely.from_wkb(geom_wkb)
    epsg = 32600 + int((geom.centroid.x + 180) // 6) + 1
    gu = gpd.GeoSeries([geom], crs=4326).to_crs(epsg).iloc[0]
    minx, miny, maxx, maxy = gu.bounds
    minx, miny = np.floor(minx / RES) * RES - RES, np.floor(miny / RES) * RES - RES
    maxx, maxy = np.ceil(maxx / RES) * RES + RES, np.ceil(maxy / RES) * RES + RES
    shp = (int(round((maxy - miny) / RES)), int(round((maxx - minx) / RES)))
    transform = from_origin(minx, maxy, RES, RES)
    client, tok = Client.open(STAC), pc_token()
    out = np.full((1,) + shp, NDWI_NODATA, dtype="int16")
    nobs = np.zeros((1,) + shp, dtype="uint8")
    info = {}
    for yi in (0,):
        end = 29 if y % 4 == 0 else 28
        items = list(client.search(collections=["sentinel-2-l2a"], intersects=geom.__geo_interface__,
                                   datetime=f"{y}-02-01T00:00:00Z/{y}-02-{end}T23:59:59Z",
                                   query={"eo:cloud_cover": {"lt": MAX_CLOUD}}).items())
        stack = []
        with ThreadPoolExecutor(threads) as ex:
            for f in as_completed([ex.submit(scene_ndwi, it, tok, epsg, transform, shp) for it in items]):
                try:
                    nd = f.result()
                except Exception:
                    continue
                if nd is not None and np.isfinite(nd).any():
                    stack.append(nd)
        if stack:
            st = np.stack(stack)
            cnt = np.isfinite(st).sum(0)
            with np.errstate(all="ignore"):
                import warnings
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", RuntimeWarning)
                    med = np.nanmedian(st, axis=0)
            ok = cnt > 0
            out[yi][ok] = np.clip(np.round(med[ok] * 10000), -10000, 10000).astype("int16")
            nobs[yi] = np.minimum(cnt, 255).astype("uint8")
            del st
        info[y] = {"items": len(items), "used": len(stack), "valid_px_pct": round(float((nobs[yi] > 0).mean() * 100), 1)}
    prof = dict(driver="GTiff", width=shp[1], height=shp[0], crs=f"EPSG:{epsg}", transform=transform,
                compress="deflate", tiled=True, blockxsize=256, blockysize=256)
    tmp = tif + ".part"
    with rasterio.open(tmp, "w", count=1, dtype="int16", nodata=NDWI_NODATA, **prof) as d:
        d.write(out)
        d.set_band_description(1, f"ndwi_feb_median_{y}")
    with rasterio.open(tif.replace(".tif", "_nobs.tif"), "w", count=1, dtype="uint8", **prof) as d:
        d.write(nobs)
    os.replace(tmp, tif)
    info["sec"] = round(time.time() - t0)
    return gid, y, tif, info


def pond_ndwi(src, geom):
    """Median NDWI per year of the pixels whose centre lies inside geom -> (n_px, [m_y1, m_y2, m_y3])."""
    w = from_bounds(*geom.bounds, src.transform).round_offsets().round_lengths()
    w = Window(w.col_off - 1, w.row_off - 1, w.width + 2, w.height + 2)
    a = src.read(window=w, boundless=True, fill_value=NDWI_NODATA)
    m = ~geometry_mask([geom], a.shape[1:], src.window_transform(w), all_touched=False)
    meds = []
    for k in range(a.shape[0]):
        v = a[k][m]
        v = v[v != NDWI_NODATA]
        meds.append(float(np.median(v)) / 10000 if len(v) else np.nan)
    return int(m.sum()), meds


# ---------------------------------------------------------------- DOAE API
def fetch_doae(province, year, gtype, cache_dir, slug):
    """One API call with geometry_type=<gtype>; keeps activity_id + geometry only (cached as parquet)."""
    cp = os.path.join(cache_dir, f"{slug}_{year}_{gtype}_aid_geom.parquet")
    if os.path.exists(cp):
        g = gpd.read_parquet(cp)
    else:
        q = {"province_name": province, "year_ad": str(year), "response_format": "geojson", "geometry_type": gtype}
        with urllib.request.urlopen(f"{API_URL}?{urllib.parse.urlencode(q)}", timeout=rc.DOAE_API_TIMEOUT) as r:
            g = rc.parse_geojson_features_to_gdf(r.read(), crs="EPSG:4326")
        if len(g) == 0:
            return gpd.GeoDataFrame({"activity_id": [], "geometry": []}, geometry="geometry", crs=4326)
        g = rc.repair_geometries(g, grid_size=None, name=f"doae_{gtype}")
        g = g[["activity_id", "geometry"]]
        g = g.dissolve(by="activity_id", as_index=False) if g.activity_id.duplicated().any() else g
        g.to_parquet(cp)                       # only activity_id + geometry kept (no personal fields)
    g["activity_id"] = g["activity_id"].astype(str)
    return g


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--province", default="Ang Thong", help="DOAE API province name")
    ap.add_argument("--year", type=int, default=2025, help="DOAE year (AD)")
    ap.add_argument("--out-root", default=DEFAULT_OUT_ROOT)
    ap.add_argument("--grid-path", default=DEFAULT_GRID_PATH)
    ap.add_argument("--water-dir", default=DEFAULT_WATER_DIR)
    ap.add_argument("--ndwi-root", default=DEFAULT_NDWI_ROOT)
    ap.add_argument("--ndwi-years", type=int, nargs=3, default=NDWI_YEARS, help="3 NDWI years for 3.5")
    ap.add_argument("--ndwi-workers", type=int, default=4)
    ap.add_argument("--ndwi-threads", type=int, default=6)
    a = ap.parse_args()
    T = time.time()
    slug = a.province.lower().replace(" ", "")
    od = os.path.join(a.out_root, VERSION, str(a.year))
    years = sorted(a.ndwi_years)
    stack_dir = os.path.join(a.ndwi_root, "_stack")
    cache_dir = os.path.join(a.out_root, "_cache_doae")
    for d in (od, stack_dir, cache_dir):
        os.makedirs(d, exist_ok=True)
    base = os.path.join(od, f"rnr_{slug}_{a.year}_{VERSION}")

    # 1. DOAE parcels (API): call 1 parcel, call 2 buffer ----------------------------------------------
    t0 = time.time()
    parts = []
    for gtype in ("parcel", "buffer"):
        g = fetch_doae(a.province, a.year, gtype, cache_dir, slug)
        g["geometry_type"] = gtype
        tlog(f"1. API geometry_type={gtype}: {len(g):,} parcels")
        parts.append(g)
    D = gpd.GeoDataFrame(pd.concat(parts, ignore_index=True), geometry="geometry", crs=4326)
    dup = D.activity_id[D.activity_id.duplicated()]
    if len(dup):
        raise SystemExit(f"{len(dup)} activity_id are in both parcel and buffer, e.g. {list(dup[:5])}")
    utm = rc.get_utm_crs(D.total_bounds)
    DU = D.to_crs(utm)
    DU["geometry"] = [poly_only(shapely.make_valid(g)) for g in DU.geometry]
    D["doae_area"] = DU.geometry.area.values / RAI
    tlog(f"1. DOAE {a.province} {a.year}: {len(D):,} parcels, {D.doae_area.sum():,.0f} rai, UTM {utm.to_epsg()}", t0)

    # 2. geometry_type (from the API query) -----------------------------------------------------------
    tlog(f"2. geometry_type: buffer {int((D.geometry_type == 'buffer').sum()):,} | "
         f"parcel {int((D.geometry_type == 'parcel').sum()):,}  -> buffer = whole parcel rice (2.1)")

    # 3.1 water in parcel, ponds ---------------------------------------------------------------------
    t0 = time.time()
    G = gpd.read_file(a.grid_path).to_crs(4326)
    G["fid"] = G["fid"].astype(int)
    G = G[G.intersects(shapely.box(*D.total_bounds))]
    G = G[G.intersects(union(list(D.geometry.envelope)))]
    W = []
    for f in G.fid:
        p = os.path.join(a.water_dir, f"fid_{f}_clipped_merge.parquet")
        if os.path.exists(p):
            w = gpd.read_parquet(p)
            W.append(w[["geometry"]].set_crs(4326, allow_override=True) if w.crs is None else w[["geometry"]].to_crs(4326))
    W = gpd.GeoDataFrame(pd.concat(W, ignore_index=True), crs=4326).to_crs(utm)
    W["geometry"] = shapely.make_valid(W.geometry.values)
    P = DU[DU.geometry_type == "parcel"].reset_index(drop=True)
    tree = shapely.STRtree(W.geometry.values)
    ip, iw = tree.query(P.geometry.values, predicate="intersects")
    inter = shapely.intersection(P.geometry.values[ip], W.geometry.values[iw])
    by = pd.Series(list(inter)).groupby(ip)
    water = {i: poly_only(union(list(s))) for i, s in by}
    rows = []
    wpct = np.zeros(len(P))
    for i, wg in water.items():
        pa = P.geometry.iat[i].area
        wpct[i] = wg.area / pa * 100 if pa > 0 else 0
        for k, pond in enumerate(polys(wg)):
            rows.append((P.activity_id.iat[i], k + 1, pond, pond.area / RAI, wpct[i]))
    P["water_pct"] = wpct
    PD = gpd.GeoDataFrame(rows, columns=["activity_id", "pond_no", "geometry", "pond_rai", "water_pct"],
                          geometry="geometry", crs=utm)
    tlog(f"3.1 water: {len(W):,} water polygons in {len(G)} grids | parcels with water {len(water):,} / {len(P):,} "
         f"| ponds {len(PD):,}", t0)

    # 3.2 / 3.3 which ponds go to NDWI ------------------------------------------------------------------
    PD["rule"] = np.where(PD.water_pct >= WATER_PCT_THR, "water>=15%",
                          np.where(PD.pond_rai >= POND_RAI_THR, "pond>=1rai", "pond<1rai"))
    PD["checked"] = PD.rule != "pond<1rai"
    tlog(f"3.2/3.3 ponds: {PD.rule.value_counts().to_dict()}")

    # 3.4 NDWI Feb median 2022-2024 composites --------------------------------------------------------
    t0 = time.time()
    chk = PD[PD.checked]
    need = G[G.intersects(union(list(chk.to_crs(4326).geometry.envelope)))] if len(chk) else G.iloc[0:0]
    jobs = [(int(f), shapely.to_wkb(g), a.ndwi_root, y, a.ndwi_threads)
            for f, g in zip(need.fid, need.geometry) for y in years]
    tifs = {}
    with ProcessPoolExecutor(a.ndwi_workers) as ex:
        for k, fut in enumerate(as_completed([ex.submit(build_ndwi_grid, j) for j in jobs]), 1):
            gid, y, tif, info = fut.result()
            tifs[(gid, y)] = tif
            if info:
                v = info[y]
                tlog(f"   NDWI grid {gid} {y} [{k}/{len(jobs)}] {v['used']}/{v['items']}sc,{v['valid_px_pct']}%px "
                     f"{info['sec']}s")
    by_epsg = {}    # epsg -> year -> [tif]
    for (gid, y), tif in tifs.items():
        with rasterio.open(tif) as s:
            by_epsg.setdefault(s.crs.to_epsg(), {}).setdefault(y, []).append(tif)
    vrts = {}
    tag = f"{slug}_{years[0]}_{years[-1]}"
    for e, byy in by_epsg.items():
        yv = []
        for y in years:   # per-year mosaic, then stack the years as bands 1..3
            v = os.path.join(stack_dir, f"_{tag}_{e}_{y}.vrt")
            subprocess.run(["gdalbuildvrt", "-q", "-overwrite", v] + sorted(byy[y]), check=True)
            yv.append(v)
        v = os.path.join(stack_dir, f"_{tag}_{e}.vrt")
        subprocess.run(["gdalbuildvrt", "-q", "-overwrite", "-separate", v] + yv, check=True)
        vrts[e] = rasterio.open(v)
    tlog(f"3.4 NDWI composites ready: {len(need)} grids x {len(years)} years, EPSG {sorted(vrts)}", t0)

    # 3.5 per-pond median, decision --------------------------------------------------------------------
    t0 = time.time()
    meds = np.full((len(PD), len(years)), np.nan)
    npx = np.zeros(len(PD), dtype=int)
    for e, src in vrts.items():
        sub = PD[PD.checked]
        gg = sub.geometry if utm.to_epsg() == e else sub.geometry.to_crs(e)
        for idx, g in zip(sub.index, gg):
            n, m = pond_ndwi(src, g)
            if n >= npx[idx]:
                npx[idx], meds[idx] = n, m
    for k, y in enumerate(years):
        PD[f"ndwi_{y}"] = np.round(meds[:, k], 4)
    PD["n_px"] = npx
    PD["n_years_ge_thr"] = (np.nan_to_num(meds, nan=-9) >= NDWI_THR).sum(1)
    PD["decision"] = np.select(
        [~PD.checked, PD.n_years_ge_thr >= NDWI_MIN_YEARS, PD.n_px == 0],
        ["cut_small_pond", "cut_ndwi_water", "rice_ndwi_nopixel"], "rice_ndwi_dry")
    PD["cut"] = PD.decision.str.startswith("cut")
    tlog(f"3.5 decisions: {PD.decision.value_counts().to_dict()}", t0)

    # 3.6 rice parcels ------------------------------------------------------------------------------------
    t0 = time.time()
    cutg = PD[PD.cut].groupby("activity_id").geometry.apply(lambda s: union(list(s)))
    DU = DU.set_index("activity_id")
    rice, non = [], []
    for aid, g, gt in zip(DU.index, DU.geometry, DU.geometry_type):
        c = cutg.get(aid) if gt == "parcel" else None
        if c is None or c.is_empty:
            rice.append(g)
            non.append(shapely.Polygon())
        else:
            rice.append(poly_only(shapely.difference(g, c)))
            non.append(poly_only(shapely.intersection(g, c)))
    rice, non = np.array(rice, dtype=object), np.array(non, dtype=object)
    wp = P.set_index("activity_id").water_pct
    npond = PD.groupby("activity_id").size()
    ncut = PD[PD.cut].groupby("activity_id").size()
    out = pd.DataFrame({
        "activity_id": DU.index.values,
        "project_year": a.year,
        "geometry_type": DU.geometry_type.values,
        "doae_area": D.set_index("activity_id").loc[DU.index, "doae_area"].values,
        "water_pct": wp.reindex(DU.index).fillna(0).round(2).values,
        "n_ponds": npond.reindex(DU.index).fillna(0).astype(int).values,
        "n_ponds_cut": ncut.reindex(DU.index).fillna(0).astype(int).values,
        "predicted_rice_area": shapely.area(rice) / RAI,
        "predicted_nonrice_area": shapely.area(non) / RAI,
    })
    out["geometry_rice"] = gpd.GeoSeries(rice, crs=utm).to_crs(4326).values
    out["geometry_nonrice"] = gpd.GeoSeries(non, crs=utm).to_crs(4326).values
    out = gpd.GeoDataFrame(out, geometry="geometry_rice", crs=4326)
    out.to_parquet(base + ".geoparquet")
    PDo = PD.to_crs(4326)
    PDo.to_parquet(base + "_ponds.geoparquet")
    gp = base + ".gpkg"
    if os.path.exists(gp):
        os.remove(gp)
    out.drop(columns="geometry_nonrice").to_file(gp, layer="parcels_rice", driver="GPKG")
    PDo.drop(columns="cut").to_file(gp, layer="ponds", driver="GPKG")
    tlog(f"3.6 written {base}.geoparquet (+ _ponds, .gpkg)", t0)

    ok = out.geometry_type == "parcel"
    summ = {
        "version": VERSION, "province": a.province, "year": a.year, "geometry_type_source": "DOAE API query geometry_type=parcel|buffer",
        "rules": {"water_pct_thr_ge": WATER_PCT_THR, "pond_rai_thr_ge": POND_RAI_THR, "ndwi_years": years,
                  "ndwi_composite": "Sentinel-2 L2A February per-pixel median of clear scenes",
                  "ndwi_thr_ge": NDWI_THR, "ndwi_min_years": NDWI_MIN_YEARS},
        "parcels": int(len(out)), "buffer": int((~ok).sum()), "parcel": int(ok.sum()),
        "parcels_with_water": int((out.n_ponds > 0).sum()),
        "parcels_water_ge15": int((out.water_pct >= WATER_PCT_THR).sum()),
        "parcels_with_cut": int((out.n_ponds_cut > 0).sum()),
        "ponds": int(len(PD)), "ponds_rule": PD.rule.value_counts().to_dict(),
        "ponds_decision": PD.decision.value_counts().to_dict(),
        "pond_rai_by_decision": PD.groupby("decision").pond_rai.sum().round(2).to_dict(),
        "doae_rai": round(float(out.doae_area.sum()), 2),
        "rice_rai": round(float(out.predicted_rice_area.sum()), 2),
        "nonrice_rai": round(float(out.predicted_nonrice_area.sum()), 2),
        "buffer_rai": round(float(out.loc[~ok, "doae_area"].sum()), 2),
        "minutes": round((time.time() - T) / 60, 1),
    }
    json.dump(summ, open(base + "_summary.json", "w"), indent=1, ensure_ascii=False)
    print(json.dumps(summ, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
