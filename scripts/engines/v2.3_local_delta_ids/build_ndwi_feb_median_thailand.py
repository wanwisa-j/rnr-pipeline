#!/usr/bin/env python3
"""Yearly pipeline: Sentinel-2 February NDWI median composite for ALL of Thailand, one year at a time (user 2026-12-04).

Same composite as step 3.4 of rnr_pw_apibuffer_water15pct_pond1rai_ndwiFebMedian3y.py: it imports that script and
calls its build_ndwi_grid() unchanged (Planetary Computer sentinel-2-l2a, February, eo:cloud_cover < 80, SCL mask,
BOA offset, per-pixel nanmedian, int16 x10000, one tif per EASE 12.5 km grid per year in the grid's UTM).

Grids = every EASE 12.5 km grid fid that has a water file in 04_Water_Vector/03_Grid (3,720).
Store = 22_RNR_Pipeline/02_NDWI_Feb_Median/
          <year>/grids/fid_<g>_ndwi_feb_median_<year>.tif (+ _nobs.tif)
          <year>/vrt/thailand_ndwi_feb_median_<year>_<epsg>.vrt     (one per UTM zone, for QGIS)
          logs/grid_stats.csv                                       (scenes used / valid % per grid & year)
          logs/build_<years>.log
Resumable: grid-years whose tif already exists are skipped.  Next year:  --years 2025

  python build_ndwi_feb_median_thailand.py --years 2022 2023 2024 [--workers 4] [--threads 6]
"""
import argparse
import csv
import glob
import importlib.util
import os
import subprocess
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed

HERE = os.path.dirname(os.path.abspath(__file__))
_sp = importlib.util.spec_from_file_location(
    "pw_main", os.path.join(HERE, "rnr_pw_apibuffer_water15pct_pond1rai_ndwiFebMedian3y.py"))
pw = importlib.util.module_from_spec(_sp)
sys.modules["pw_main"] = pw   # so worker processes can unpickle build_ndwi_grid
_sp.loader.exec_module(pw)

import geopandas as gpd  # noqa: E402
import rasterio  # noqa: E402
import shapely  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--years", type=int, nargs="+", required=True)
    ap.add_argument("--root", default=pw.DEFAULT_NDWI_ROOT)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--threads", type=int, default=6)
    ap.add_argument("--limit", type=int, default=0, help="only the first N missing grid-years (test)")
    a = ap.parse_args()
    ldir = os.path.join(a.root, "logs")
    os.makedirs(ldir, exist_ok=True)

    have_water = {int(os.path.basename(p).split("_")[1])
                  for p in glob.glob(os.path.join(pw.DEFAULT_WATER_DIR, "fid_*_clipped_merge.parquet"))}
    G = gpd.read_file(pw.DEFAULT_GRID_PATH).to_crs(4326)
    G["fid"] = G["fid"].astype(int)
    G = G[G.fid.isin(have_water)].sort_values("fid")
    geom = dict(zip(G.fid, G.geometry))
    todo = [(f, y) for y in a.years for f in G.fid if not os.path.exists(pw.ndwi_tif(a.root, y, f))]
    pw.tlog(f"years {a.years} | grids {len(G):,} | grid-years done {len(G) * len(a.years) - len(todo):,} "
            f"| to build {len(todo):,}")
    if a.limit:
        todo = todo[:a.limit]

    stats = os.path.join(ldir, "grid_stats.csv")
    new = not os.path.exists(stats)
    t0, fails = time.time(), []
    with open(stats, "a", newline="") as fh, ProcessPoolExecutor(a.workers) as ex:
        w = csv.writer(fh)
        if new:
            w.writerow(["fid", "year", "scenes_found", "scenes_used", "valid_px_pct", "sec"])
        futs = {ex.submit(pw.build_ndwi_grid, (int(f), shapely.to_wkb(geom[f]), a.root, y, a.threads)): (f, y)
                for f, y in todo}
        for k, fut in enumerate(as_completed(futs), 1):
            f, y = futs[fut]
            try:
                _, _, _, info = fut.result()
            except Exception as e:  # keep going; retried on the next run
                fails.append((f, y))
                pw.tlog(f"   grid {f} {y} FAILED: {type(e).__name__}: {e}")
                continue
            if info:
                v = info[y]
                w.writerow([f, y, v["items"], v["used"], v["valid_px_pct"], info["sec"]])
                fh.flush()
            el = time.time() - t0
            if k % 25 == 0 or k == len(futs):
                pw.tlog(f"   {k:,}/{len(futs):,} grid-years  {el / 60:.0f} min  "
                        f"ETA {el / k * (len(futs) - k) / 60:.0f} min  fails {len(fails)}")

    for y in a.years:
        vdir = os.path.join(a.root, str(y), "vrt")
        os.makedirs(vdir, exist_ok=True)
        by_epsg = {}
        for t in sorted(glob.glob(os.path.join(a.root, str(y), "grids", f"fid_*_ndwi_feb_median_{y}.tif"))):
            with rasterio.open(t) as s:
                by_epsg.setdefault(s.crs.to_epsg(), []).append(t)
        for e, fl in by_epsg.items():
            v = os.path.join(vdir, f"thailand_ndwi_feb_median_{y}_{e}.vrt")
            lst = v + ".txt"
            open(lst, "w").write("\n".join(fl))
            subprocess.run(["gdalbuildvrt", "-q", "-overwrite", "-input_file_list", lst, v], check=True)
            os.remove(lst)
            pw.tlog(f"VRT {v}: {len(fl):,} grids")
    pw.tlog(f"done. failed grid-years: {len(fails)} {fails[:50]}  (re-run to retry)")


if __name__ == "__main__":
    main()
