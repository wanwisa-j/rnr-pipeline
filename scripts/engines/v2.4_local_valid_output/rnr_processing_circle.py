"""rnr_processing_circle.py = copy of rnr_processing.py (original NOT modified) + circle-buffer parcels kept whole (2026-12-01).

DOAE parcels without a drawn polygon come from the API as a circle buffer around a GPS point (r ~ 69.6 m, ~9.5 rai).
The API does not return the DOAE "geojson" field, so circles are detected from the parcel shape:
    roundness 4*pi*Area / Perimeter^2 of the full DOAE parcel (UTM) > CIRCLE_IPQ_THR (0.995)
    OR (roundness of its convex hull > 0.995 AND parcel fills > 98 % of the hull)   (circle with a small edge notch)
Checked on Roi Et 2025 (file that still has "geojson"): matches "geojson empty" for 4,573 / 4,603 parcels.
Circle parcel (user 2026-12-01): NOT cut by water / building / canopy -> whole circle is rice:
    geometry_rice = original DOAE geometry, predicted_rice_area = doae_area,
    geometry_nonrice = empty, predicted_nonrice_area = 0
Output columns are the SAME as rnr_processing.py (no extra columns).
Other differences from rnr_processing.py:
  * output file  rnr_<prov>_<year>_filter0.25rai_grid_database_circle.geoparquet  (does not overwrite the original)
  * temp dir     _tmp_rnr_circle  (DOAE cache _cache_doae is shared: same API data)
"""
import argparse
import contextlib
import datetime
import gc
import json
import math
import os
import re
import sys
import time
import traceback
import urllib.parse
import urllib.request
from concurrent.futures import ProcessPoolExecutor, as_completed

try:
    import psutil as _psutil
    _HAS_PSUTIL = True
except ImportError:
    _psutil = None
    _HAS_PSUTIL = False

import geopandas as gpd
import numpy as np
import pandas as pd
from pyproj import CRS
from pyproj.aoi import AreaOfInterest
from pyproj.database import query_utm_crs_info
import shapely as _shapely
from shapely.geometry import Polygon, shape
from shapely.ops import unary_union
from shapely.prepared import prep as _prep_geom
from shapely.wkb import loads as wkb_loads

try:
    from shapely import make_valid
    _HAS_MAKE_VALID = True
except ImportError:
    try:
        from shapely.validation import make_valid
        _HAS_MAKE_VALID = True
    except ImportError:
        _HAS_MAKE_VALID = False

try:
    from shapely import set_precision
    _HAS_SET_PRECISION = True
except ImportError:
    _HAS_SET_PRECISION = False

# ==========================================================
# CONSTANTS / DEFAULT PATHS
# ==========================================================
DEFAULT_OUTPUT_ROOT = "fs2/geodata/rnr"
DEFAULT_GRID_PATH = (
    "fs2/geodata/tiling_schemes/EASE-Grids/Thailand/"
    "Thailand_ease_grid_12.5km/Thailand_ease_grid_12.5km.shp"
)
DEFAULT_BUILDING_GRID_FOLDER = (
    "fs2/angkanap/11_RNR_77_Provinces_Extent10km/02_Building_Vector/03_Grid"
)
DEFAULT_WATER_GRID_FOLDER = (
    "fs2/angkanap/11_RNR_77_Provinces_Extent10km/04_Water_Vector/03_Grid"
)
DEFAULT_CANOPY_GRID_FOLDER = (
    "fs2/angkanap/11_RNR_77_Provinces_Extent10km/03_Canopy_Vector/04_Grid"
)
DOAE_API_TIMEOUT = 300
CIRCLE_IPQ_THR = 0.995   # parcel roundness above this = circle buffer made from a point
CANOPY_MIN_AREA_RAI = 0.25
DEFAULT_PROVINCE_LIST_DIR = (
    "fs6/tgia_data/20260205/02_output/00_exported_by_province_year"
)

# ==========================================================
# PATH RESOLVER  (/fs2 <-> /workspaces/fs2, /fs6 <-> /workspaces/fs6)
# ==========================================================
_FS_ROOT_PAIRS = [
    ("/fs2", "/workspaces/fs2"),
    ("/fs6", "/workspaces/fs6"),
]


def resolve_path(raw_path):
    """Return first existing path from raw_path or its /workspaces/... alternative.

    Also handles relative paths like 'fs2/...' by trying '/fs2/...' and
    '/workspaces/fs2/...'.
    """
    if not raw_path:
        return raw_path
    if os.path.exists(raw_path):
        return raw_path
    if not os.path.isabs(raw_path):
        # Relative: try /raw_path and /workspaces/raw_path
        for prefix in ("/", "/workspaces/"):
            candidate = prefix + raw_path
            if os.path.exists(candidate):
                return candidate
        return raw_path
    # Absolute: try /workspaces swap and vice-versa
    for src, dst in _FS_ROOT_PAIRS:
        if raw_path.startswith(src):
            alt = dst + raw_path[len(src):]
            if os.path.exists(alt):
                return alt
        elif raw_path.startswith(dst):
            alt = src + raw_path[len(dst):]
            if os.path.exists(alt):
                return alt
    return raw_path


# ==========================================================
# PROVINCE NAME NORMALIZATION & DISCOVERY
# ==========================================================
# Parquet filenames use historical/alternative romanizations that differ
# from the RTGS names the DOAE API expects. This dict corrects them.
# Key  = uppercase filename token (underscores kept).
# Value = API province name.
_PROVINCE_NAME_CORRECTIONS = {
    "AMNAJ_CHAROEN":          "Amnat Charoen",
    "BUNG_KAN":               "Bueng Kan",
    "BURIRUM":                "Buri Ram",
    "CHIANGRAI":              "Chiang Rai",
    "KAMPAENG_PHET":          "Kamphaeng Phet",
    "MAHASARAKHAM":           "Maha Sarakham",
    "NAKHON_PRATHOM":         "Nakhon Pathom",
    "PHITSANU_LOK":           "Phitsanulok",
    "PHRA_NAKHON_SI_AYUDHYA": "Phra Nakhon Si Ayutthaya",
    "PRACHUAP_KHILIKHAN":     "Prachuap Khiri Khan",
    "SAKAEO":                 "Sa Kaeo",
    "SAMUT_PRAKARN":          "Samut Prakan",
    "SAMUT_SONGKHAM":         "Samut Songkhram",
    "SISAKET":                "Si Sa Ket",
}

_DOAE_PARQUET_RE = re.compile(
    r"^doae_agriculturist_registration_(\d{4})_([A-Z][A-Z0-9_]*)_\d{8}\.parquet$"
)


def normalize_province_name(raw_key):
    """Convert filename-encoded province key to DOAE API province name.

    Examples:
        KALASIN              -> Kalasin
        NAKHON_RATCHASIMA    -> Nakhon Ratchasima
        AMNAJ_CHAROEN        -> Amnat Charoen  (via _PROVINCE_NAME_CORRECTIONS)
        PHRA_NAKHON_SI_AYUDHYA -> Phra Nakhon Si Ayutthaya
    """
    if raw_key in _PROVINCE_NAME_CORRECTIONS:
        return _PROVINCE_NAME_CORRECTIONS[raw_key]
    return raw_key.replace("_", " ").title()


def _province_slug(province):
    """Consistent slug used in output filenames (matches process_province_year)."""
    return province.lower().replace("_", "").replace(" ", "")


def discover_provinces(province_list_dir, year):
    """Scan directory for DOAE parquet files; return sorted list of API province names.

    File pattern: doae_agriculturist_registration_{year}_{PROVINCE}_{date}.parquet
    """
    province_list_dir = resolve_path(province_list_dir)
    if not os.path.isdir(province_list_dir):
        raise FileNotFoundError(
            f"province_list_dir not found: {province_list_dir}"
        )
    seen = set()
    for fname in os.listdir(province_list_dir):
        m = _DOAE_PARQUET_RE.match(fname)
        if m and int(m.group(1)) == int(year):
            seen.add(normalize_province_name(m.group(2)))
    return sorted(seen)


def check_output_exists(province, year, output_root):
    """Return (exists: bool, expected_path: str) for the expected RNR output file."""
    slug = _province_slug(province)
    output_name = f"rnr_{slug}_{year}_filter0.25rai_grid_database_circle.geoparquet"
    candidate = os.path.join(output_root, str(year), output_name)
    if os.path.exists(candidate):
        return True, candidate
    resolved = resolve_path(candidate)
    if os.path.exists(resolved):
        return True, resolved
    return False, candidate

# ==========================================================
# MEMORY HELPERS
# ==========================================================
def get_process_tree_rss_gb():
    """Return total RSS (GB) of this process and all its children.

    WARNING: on Linux with forked workers, RSS double-counts CoW shared pages.
    Prefer get_process_tree_memory_gb() or get_system_memory_gb() for gating.
    """
    if not _HAS_PSUTIL:
        return 0.0
    try:
        proc = _psutil.Process()
        mem = proc.memory_info().rss
        for child in proc.children(recursive=True):
            try:
                mem += child.memory_info().rss
            except (_psutil.NoSuchProcess, _psutil.AccessDenied):
                pass
        return mem / (1024 ** 3)
    except Exception:
        return 0.0


def get_process_tree_memory_gb(metric="auto"):
    """Return (total_gb, metric_used) for the process tree using PSS, USS, or RSS.

    PSS (Proportional Set Size) correctly apportions shared pages and does not
    double-count CoW memory in forked workers.  Falls back: pss -> uss -> rss.
    Returns (0.0, "unavailable") when psutil is absent.
    """
    if not _HAS_PSUTIL:
        return 0.0, "unavailable"

    if metric == "auto":
        fallback_order = ["pss", "uss", "rss"]
    elif metric in ("pss", "uss", "rss"):
        fallback_order = [metric, "uss", "rss"]
    else:
        fallback_order = ["pss", "uss", "rss"]

    # Deduplicate while preserving order.
    seen: set = set()
    fallback_order = [x for x in fallback_order if not (x in seen or seen.add(x))]  # type: ignore[func-returns-value]

    try:
        proc = _psutil.Process()
        all_procs = [proc] + proc.children(recursive=True)
        for m in fallback_order:
            try:
                total = 0
                for p in all_procs:
                    try:
                        if m in ("pss", "uss"):
                            info = p.memory_full_info()
                            total += getattr(info, m, 0) or 0
                        else:
                            total += p.memory_info().rss
                    except (_psutil.NoSuchProcess, _psutil.AccessDenied):
                        pass
                return total / (1024 ** 3), m
            except (AttributeError, PermissionError, OSError):
                continue
    except Exception:
        pass
    return 0.0, "error"


def get_system_memory_gb():
    """Return (total_gb, available_gb, used_gb) from psutil.virtual_memory()."""
    if not _HAS_PSUTIL:
        return 0.0, 0.0, 0.0
    try:
        vm = _psutil.virtual_memory()
        to_gb = 1.0 / (1024 ** 3)
        return vm.total * to_gb, vm.available * to_gb, vm.used * to_gb
    except Exception:
        return 0.0, 0.0, 0.0


def get_cgroup_memory_gb():
    """Return (limit_gb, current_gb) from cgroup v2 memory files, or (None, None)."""
    try:
        limit_path = "/sys/fs/cgroup/memory.max"
        current_path = "/sys/fs/cgroup/memory.current"
        if not (os.path.exists(limit_path) and os.path.exists(current_path)):
            return None, None
        with open(limit_path) as f:
            raw = f.read().strip()
        limit_bytes = None if raw.lower() == "max" else int(raw)
        with open(current_path) as f:
            current_bytes = int(f.read().strip())
        to_gb = 1.0 / (1024 ** 3)
        limit_gb = limit_bytes * to_gb if limit_bytes is not None else None
        return limit_gb, current_bytes * to_gb
    except Exception:
        return None, None


def cleanup_memory():
    """Release memory: run GC and advise the kernel to trim the malloc arena."""
    gc.collect()
    try:
        import ctypes
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def _get_effective_available_memory_gb():
    """Return effective available RAM (GB) = min(sys_avail, cgroup_avail if applicable)."""
    _, sys_avail, _ = get_system_memory_gb()
    cgroup_limit_gb, cgroup_current_gb = get_cgroup_memory_gb()
    avail = sys_avail
    if cgroup_limit_gb is not None and cgroup_current_gb is not None:
        cgroup_avail = max(0.0, cgroup_limit_gb - cgroup_current_gb)
        avail = min(avail, cgroup_avail)
    return avail


def wait_for_memory_budget(
    max_ram_gb,
    soft_ratio=0.92,
    poll_seconds=5,
    metric="auto",
    max_wait_seconds=600,
    min_free_ram_gb=10.0,
):
    """Block until memory pressure is below threshold, with deadlock prevention.

    Uses PSS/USS (not RSS) by default to avoid false positives from CoW shared
    pages in forked worker processes.  Also checks system available memory.

    When metric="system", gates purely on system/cgroup available memory and does
    not query the process tree at all (avoids confusion with CoW/shared pages).

    If max_wait_seconds elapses but system available >= min_free_ram_gb, logs a
    warning and returns rather than blocking forever.
    """
    if not _HAS_PSUTIL:
        return

    threshold = max_ram_gb * soft_ratio
    waited = 0.0

    while True:
        sys_total, sys_avail, sys_used = get_system_memory_gb()

        if metric == "system":
            # Gate on system/cgroup available memory only; skip process tree.
            effective_avail = _get_effective_available_memory_gb()
            over_budget = False
            system_tight = effective_avail < min_free_ram_gb
            used_metric = "system"
            tree_gb = 0.0
        else:
            tree_gb, used_metric = get_process_tree_memory_gb(metric=metric)

            # Determine whether the process tree is over-budget.
            if used_metric == "rss":
                # RSS over-counts CoW; only block if both RSS AND system are tight.
                over_budget = tree_gb >= threshold and (sys_avail < min_free_ram_gb if sys_avail > 0 else False)
                if tree_gb >= threshold and sys_avail >= min_free_ram_gb:
                    print(
                        f"[MEMORY-GUARD] tree_rss={tree_gb:.1f} GB >= threshold={threshold:.1f} GB "
                        f"but sys_avail={sys_avail:.1f} GB — RSS likely inflated by CoW shared pages; "
                        f"not blocking.",
                        flush=True,
                    )
                    return
            elif used_metric in ("pss", "uss"):
                over_budget = tree_gb >= threshold
            else:
                over_budget = False

            # Also gate on system available memory.
            system_tight = (sys_avail > 0) and (sys_avail < min_free_ram_gb)

        if not over_budget and not system_tight:
            return

        # Check max_wait_seconds to prevent infinite blocking.
        if waited >= max_wait_seconds:
            if sys_avail >= min_free_ram_gb:
                print(
                    f"[MEMORY-GUARD] max_wait_seconds={max_wait_seconds}s reached. "
                    f"sys_avail={sys_avail:.1f} GB >= min_free_ram_gb={min_free_ram_gb} GB. "
                    + (
                        f"tree_{used_metric}={tree_gb:.1f} GB may be inflated (CoW/shared). "
                        if metric != "system" else ""
                    )
                    + "Continuing.",
                    flush=True,
                )
                return
            # System is genuinely tight; keep waiting but log it clearly.
            print(
                f"[MEMORY-GUARD] max_wait_seconds={max_wait_seconds}s reached but "
                f"sys_avail={sys_avail:.1f} GB < min_free_ram_gb={min_free_ram_gb} GB. "
                f"Still waiting (genuine memory pressure).",
                flush=True,
            )

        if metric == "system":
            effective_avail = _get_effective_available_memory_gb()
            print(
                f"[MEMORY-GUARD] metric=system effective_avail={effective_avail:.1f} GB "
                f"< min_free_ram_gb={min_free_ram_gb} GB, waited={waited:.0f}s; "
                f"waiting before launching next task",
                flush=True,
            )
        else:
            print(
                f"[MEMORY-GUARD] tree_{used_metric}={tree_gb:.1f} GB / {max_ram_gb} GB "
                f"(threshold={threshold:.1f} GB), "
                f"sys_avail={sys_avail:.1f} GB, waited={waited:.0f}s; "
                f"waiting before launching next task",
                flush=True,
            )
        time.sleep(poll_seconds)
        waited += poll_seconds


def auto_select_workers(
    max_ram_gb,
    estimated_per_worker_gb=8.0,
    memory_soft_ratio=0.9,
    min_free_ram_gb=10.0,
):
    """Return a safe worker count based on CPU count, system RAM, and cgroup limits.

    Budget = min(sys_avail - reserve, cgroup_avail - reserve, max_ram_gb * soft_ratio).
    Hard cap: min(cpu_count, 12).  Geospatial overlays are RAM-heavy; never pick
    workers based on CPU alone.
    """
    cpu_cap = min(os.cpu_count() or 1, 12)

    if not _HAS_PSUTIL:
        print("[CONFIG] auto-selected workers=1 (psutil unavailable)", flush=True)
        return 1

    sys_total, sys_avail, sys_used = get_system_memory_gb()
    cgroup_limit_gb, cgroup_current_gb = get_cgroup_memory_gb()

    sys_budget = max(0.0, sys_avail - min_free_ram_gb)
    max_ram_budget = max_ram_gb * memory_soft_ratio

    cgroup_avail_gb = None
    cgroup_budget = None
    if cgroup_limit_gb is not None and cgroup_current_gb is not None:
        cgroup_avail_gb = max(0.0, cgroup_limit_gb - cgroup_current_gb)
        cgroup_budget = max(0.0, cgroup_avail_gb - min_free_ram_gb)

    budgets = [sys_budget, max_ram_budget]
    if cgroup_budget is not None:
        budgets.append(cgroup_budget)
    ram_budget = min(budgets)

    workers = max(1, min(cpu_cap, int(ram_budget / estimated_per_worker_gb)))

    print(
        f"[CONFIG] auto-selected workers={workers} "
        f"cpu_cap={cpu_cap} "
        f"ram_budget_gb={ram_budget:.1f} "
        f"estimated_per_worker_gb={estimated_per_worker_gb:.1f} "
        f"sys_avail_gb={sys_avail:.1f} "
        f"cgroup_limit_gb={cgroup_limit_gb} "
        f"cgroup_avail_gb={cgroup_avail_gb} "
        f"max_ram_soft_budget_gb={max_ram_budget:.1f}",
        flush=True,
    )
    return workers


# ==========================================================
# TIMER HELPERS
# ==========================================================
_start_time = None


def tic():
    global _start_time
    _start_time = time.time()


def tac():
    t_sec = round(time.time() - _start_time)
    (t_min, t_sec) = divmod(t_sec, 60)
    (t_hour, t_min) = divmod(t_min, 60)
    print(f"Time passed: {t_hour}h:{t_min}m:{t_sec}s", flush=True)


def _elapsed(t0):
    return f"{time.time() - t0:.1f}s"


# ==========================================================
# LOGGING HELPER
# ==========================================================
def log(tag, province, year, **kwargs):
    parts = [f"province={province}", f"year={year}"]
    for k, v in kwargs.items():
        parts.append(f"{k}={v}")
    print(f"[{tag}] " + ", ".join(parts), flush=True)


# ==========================================================
# GEOMETRY HELPERS  (used for DOAE I/O; not for overlay)
# ==========================================================
def meter_to_degree_grid_size(target_meter=0.01, reference_lat=None):
    """Convert a meter-scale precision target to an approximate degree grid_size.

    For latitude:  degree_lat = target_meter / 111_320
    For longitude: degree_lon = target_meter / (111_320 × cos(reference_lat))

    Returns the minimum of the two (most conservative: finer grid, less snapping).
    reference_lat defaults to 15.0° (central Thailand) when not provided.

    For target_meter=0.01 at lat~15°:
      degree_lat ≈ 8.98e-8,  degree_lon ≈ 9.30e-8  →  returns ~8.98e-8
    """
    if reference_lat is None:
        reference_lat = 15.0
    lat_rad = math.radians(abs(reference_lat))
    degree_lat = target_meter / 111_320.0
    cos_lat = math.cos(lat_rad)
    degree_lon = target_meter / (111_320.0 * cos_lat) if cos_lat > 1e-10 else degree_lat
    return min(degree_lat, degree_lon)


def choose_precision_grid_size(
    crs,
    target_meter_grid_size=0.01,
    geographic_strategy="meter_equivalent",
    reference_lat=None,
    debug=False,
    name="",
):
    """Return a safe grid_size for shapely.set_precision based on CRS unit.

    - crs is None          → None (no snapping)
    - Projected/meter CRS  → target_meter_grid_size (e.g. 0.01 m)
    - Geographic CRS:
        geographic_strategy="none"             → None (no snap)
        geographic_strategy="meter_equivalent" → meter_to_degree_grid_size(
                                                     target_meter_grid_size, reference_lat)
                                                 (~9e-8 deg for 0.01 m at lat~15°)
    - CRS parse error      → None with debug warning

    Expected outputs:
        EPSG:32647 + target_meter_grid_size=0.01  → 0.01
        EPSG:4326  + target_meter_grid_size=0.01  → ~8.98e-8 (meter_equivalent)
        EPSG:4326  + geographic_strategy="none"   → None
    """
    label = f" [{name}]" if name else ""
    if crs is None:
        if debug:
            print(
                f"  [GEOM-PRECISION]{label} crs=None → grid_size=None (no CRS, no snap)",
                flush=True,
            )
        return None
    try:
        parsed = CRS.from_user_input(crs)
        crs_id = parsed.to_epsg() or parsed.name

        if parsed.is_geographic:
            if geographic_strategy == "none":
                gs = None
                reason = "strategy=none"
            else:
                gs = meter_to_degree_grid_size(
                    target_meter=target_meter_grid_size,
                    reference_lat=reference_lat,
                )
                reason = (
                    f"meter_equivalent target_meter={target_meter_grid_size} "
                    f"reference_lat={reference_lat or 15.0:.2f}"
                )
            if debug:
                print(
                    f"  [GEOM-PRECISION]{label} crs={crs_id} type=geographic "
                    f"selected_grid_size={gs} {reason}",
                    flush=True,
                )
            return gs

        if parsed.is_projected:
            if debug:
                print(
                    f"  [GEOM-PRECISION]{label} crs={crs_id} type=projected "
                    f"selected_grid_size={target_meter_grid_size} unit=metre",
                    flush=True,
                )
            return target_meter_grid_size

        # Compound or unknown CRS — don't risk snapping.
        if debug:
            print(
                f"  [GEOM-PRECISION]{label} crs={crs_id} type=unknown → grid_size=None",
                flush=True,
            )
        return None
    except Exception as exc:
        if debug:
            print(
                f"  [GEOM-PRECISION]{label} CRS parse error: {exc} → grid_size=None",
                flush=True,
            )
        return None


def repair_geometry(geom, grid_size=None, crs=None):
    """Repair a single shapely geometry.

    crs is optional; when provided and grid_size >= 1e-4, a safety check blocks
    snapping geographic CRS coordinates at kilometre-scale precision.
    """
    if geom is None:
        return None
    try:
        if _HAS_MAKE_VALID:
            geom = make_valid(geom)
        if not geom.is_valid:
            geom = geom.buffer(0)
        if grid_size is not None and _HAS_SET_PRECISION:
            # Safety check: block large grid_size on geographic CRS.
            if crs is not None and grid_size >= 1e-4:
                try:
                    parsed = CRS.from_user_input(crs)
                    if parsed.is_geographic:
                        raise ValueError(
                            f"Unsafe precision grid_size={grid_size} for geographic CRS "
                            f"{parsed.to_epsg() or parsed.name}. "
                            f"0.01 degree is roughly kilometer-scale. Use meter-equivalent "
                            f"degree grid size around 1e-7 for 1 cm precision."
                        )
                except ValueError:
                    raise
                except Exception:
                    pass
            try:
                snapped = set_precision(geom, grid_size=grid_size)
                if snapped is not None and not snapped.is_empty:
                    geom = snapped
            except ValueError:
                raise
            except Exception:
                pass
    except ValueError:
        raise
    except Exception:
        try:
            geom = geom.buffer(0)
        except Exception:
            return None
    return geom


def repair_geometries(gdf, grid_size=None, drop_invalid=True, name="", debug=False):
    """Repair all geometries in a GeoDataFrame. Preserves CRS.

    grid_size controls shapely.set_precision snapping:
        None (default) — no snapping; all coordinates preserved (safest).
        "auto"         — selects grid_size via choose_precision_grid_size():
                         geographic CRS (e.g. EPSG:4326) → ~8.98e-8 deg
                           (meter_equivalent of 0.01 m using bounds centre latitude).
                         projected/meter CRS (e.g. EPSG:32647) → 0.01 m.
                         CRS missing → None.
        float          — explicit value; raises ValueError if >= 1e-4 on a
                         geographic CRS to prevent kilometre-scale snapping.
    """
    if gdf is None or len(gdf) == 0:
        return gdf
    original_crs = gdf.crs

    # Resolve "auto" and guard against unsafe geographic snapping.
    if grid_size == "auto":
        # Derive a representative latitude from the data bounds for degree→meter conversion.
        try:
            bounds = gdf.total_bounds  # (minx, miny, maxx, maxy)
            ref_lat = (bounds[1] + bounds[3]) / 2.0 if not any(
                v != v for v in bounds  # NaN check
            ) else None
        except Exception:
            ref_lat = None
        effective_grid_size = choose_precision_grid_size(
            original_crs,
            reference_lat=ref_lat,
            debug=debug,
            name=name,
        )
    elif grid_size is not None and grid_size >= 1e-4:
        # Explicit large value: block if CRS is geographic.
        try:
            parsed_crs = CRS.from_user_input(original_crs) if original_crs is not None else None
            if parsed_crs is not None and parsed_crs.is_geographic:
                raise ValueError(
                    f"Unsafe precision grid_size={grid_size} for geographic CRS "
                    f"{parsed_crs.to_epsg() or parsed_crs.name}. "
                    f"0.01 degree is roughly kilometer-scale. Use meter-equivalent "
                    f"degree grid size around 1e-7 for 1 cm precision."
                )
        except ValueError:
            raise
        except Exception:
            pass
        effective_grid_size = grid_size
    else:
        effective_grid_size = grid_size

    before = len(gdf)

    mask = gdf.geometry.apply(lambda g: g is not None and not g.is_empty)
    gdf = gdf.loc[mask].copy()

    gdf["geometry"] = gdf.geometry.apply(
        lambda g: repair_geometry(g, grid_size=effective_grid_size, crs=original_crs)
    )

    mask = gdf.geometry.apply(lambda g: g is not None and not g.is_empty)
    gdf = gdf.loc[mask].copy()

    if drop_invalid:
        gdf = gdf[gdf.geometry.is_valid].copy()

    if original_crs is not None:
        gdf = gdf.set_crs(original_crs, allow_override=True)

    after = len(gdf)
    if debug:
        label = f" [{name}]" if name else ""
        print(f"  repair_geometries{label}: {before} -> {after} (dropped {before - after})")

    return gdf


_POLY_TYPES = {"Polygon", "MultiPolygon"}

# Activity ID used as a canary to detect geometry distortion (e.g. coordinate snapping).
# Stored as string to match the API response column dtype.
_CANARY_AID = "242224676"


def _check_geometry_for_aid(gdf, label, aid=_CANARY_AID, geom_col="geometry"):
    """Log bounds and area for a specific activity_id to detect snapping distortion."""
    if "activity_id" not in gdf.columns:
        return
    rows = gdf[gdf["activity_id"] == aid]
    if len(rows) == 0:
        print(f"  [GEOM-CHECK] {label}: activity_id={aid} not found", flush=True)
        return
    g = rows.iloc[0][geom_col] if geom_col in rows.columns else rows.iloc[0].geometry
    if g is None or (hasattr(g, "is_empty") and g.is_empty):
        print(f"  [GEOM-CHECK] {label}: activity_id={aid} null/empty", flush=True)
        return
    b = g.bounds
    area = g.area
    print(
        f"  [GEOM-CHECK] {label}: activity_id={aid} "
        f"bounds=({b[0]:.8f},{b[1]:.8f},{b[2]:.8f},{b[3]:.8f}) area_deg2={area:.3e}",
        flush=True,
    )


def keep_polygonal_geometries(gdf, name="", debug=False):
    """Drop non-polygonal geometry types."""
    if gdf is None or len(gdf) == 0:
        return gdf
    before = len(gdf)
    mask = gdf.geometry.apply(
        lambda g: g is not None and not g.is_empty and g.geom_type in _POLY_TYPES
    )
    gdf = gdf.loc[mask].copy()
    after = len(gdf)
    if debug and before != after:
        label = f" [{name}]" if name else ""
        print(
            f"  keep_polygonal{label}: {before} -> {after} "
            f"(dropped {before - after} non-poly)"
        )
    return gdf


# ==========================================================
# CRS / AREA HELPERS
# ==========================================================
def get_utm_crs(src_bbox):
    utm_list = query_utm_crs_info(
        datum_name="WGS 84",
        area_of_interest=AreaOfInterest(
            west_lon_degree=src_bbox[0],
            south_lat_degree=src_bbox[1],
            east_lon_degree=src_bbox[2],
            north_lat_degree=src_bbox[3],
        ),
    )
    return CRS.from_epsg(utm_list[0].code)


def calculate_area_rai(gdf):
    """Return area Series in rai (m² / 1600), safe for empty input."""
    if gdf is None or len(gdf) == 0:
        idx = gdf.index if gdf is not None else []
        return pd.Series(dtype=float, index=idx)
    if gdf.crs is None:
        gdf = gdf.set_crs("EPSG:4326")
    bounds = gdf.total_bounds
    if np.any(np.isnan(bounds)):
        return pd.Series(0.0, index=gdf.index)
    utm_crs = get_utm_crs(bounds)
    gdf_utm = gdf.to_crs(utm_crs)
    return gdf_utm.geometry.area / 1600


def compute_circle_geoms(doae_gdf):
    """Return GeoDataFrame [activity_id, geometry] (EPSG:4326) of the circle-buffer parcels only.

    Roundness 4*pi*A/P^2 on the full DOAE parcel in UTM (rows of the same activity_id unioned first);
    > CIRCLE_IPQ_THR -> circle made by buffering a GPS point.
    """
    g = doae_gdf[["activity_id", "geometry"]]
    if g["activity_id"].duplicated().any():
        g = g.dissolve(by="activity_id", as_index=False)
    bounds = g.total_bounds
    if len(g) == 0 or np.any(np.isnan(bounds)):
        return g.iloc[0:0][["activity_id", "geometry"]]
    gu = g.to_crs(get_utm_crs(bounds)).geometry
    per = gu.length.values
    area = gu.area.values
    ipq = np.where(per > 0, 4 * np.pi * area / np.where(per > 0, per, 1) ** 2, 0.0)
    hull = gu.convex_hull
    hper, harea = hull.length.values, hull.area.values
    hipq = np.where(hper > 0, 4 * np.pi * harea / np.where(hper > 0, hper, 1) ** 2, 0.0)
    fill = np.where(harea > 0, area / np.where(harea > 0, harea, 1), 0.0)
    is_circ = (ipq > CIRCLE_IPQ_THR) | ((hipq > CIRCLE_IPQ_THR) & (fill > 0.98))
    return g.loc[is_circ, ["activity_id", "geometry"]].reset_index(drop=True)


# ==========================================================
# DOAE FETCH HELPERS
# ==========================================================
def parse_geojson_features_to_gdf(payload_bytes, crs="EPSG:4326", debug=False):
    """Parse raw API payload bytes into a GeoDataFrame.

    Handles FeatureCollection, nested data, raw list, and NDJSON.
    Geometry dicts converted via shapely.geometry.shape().
    """
    empty = gpd.GeoDataFrame({"geometry": []}, geometry="geometry", crs=crs)
    text = payload_bytes.decode("utf-8", errors="replace")

    data = None
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        ndjson_features = []
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                ndjson_features.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        if not ndjson_features:
            print("  [WARNING] Could not parse payload as JSON or NDJSON")
            return empty
        data = ndjson_features

    if isinstance(data, list):
        features = data
    elif isinstance(data, dict):
        if debug:
            print(f"  Response top-level keys: {list(data.keys())}")
        if "features" in data:
            features = data["features"]
        elif "data" in data:
            inner = data["data"]
            if isinstance(inner, dict) and "features" in inner:
                features = inner["features"]
            elif isinstance(inner, list):
                features = inner
            else:
                features = []
        else:
            features = []
    else:
        features = []

    if not features:
        return empty

    if debug:
        print(f"  Found {len(features)} raw features")
        first = features[0]
        print(f"  First feature Python type: {type(first).__name__}")
        if isinstance(first, dict):
            print(f"  First feature keys: {list(first.keys())}")
            print(f"  First geometry Python type: {type(first.get('geometry')).__name__}")

    records = []
    skipped = 0
    for feat in features:
        if not isinstance(feat, dict):
            skipped += 1
            continue
        props = feat.get("properties") or {}
        geom_dict = feat.get("geometry")
        if not geom_dict:
            skipped += 1
            continue
        try:
            records.append({**props, "geometry": shape(geom_dict)})
        except Exception as exc:
            if debug:
                print(f"  [SKIP] geometry parse error: {exc}")
            skipped += 1

    if debug:
        print(f"  Converted {len(records)} geometries, skipped {skipped}")

    if not records:
        return empty
    return gpd.GeoDataFrame(records, geometry="geometry", crs=crs)


def fetch_doae_database(province, year, debug=False):
    """Fetch DOAE from API. Returns GeoDataFrame in EPSG:4326."""
    base_url = (
        "http://172.23.68.71:3001"
        "/api/v1/rice_insurance/agriculturist_registration/stream"
    )
    params = {
        "province_name": province,
        "year_ad": str(year),
        "response_format": "geojson",
    }
    url = f"{base_url}?{urllib.parse.urlencode(params)}"
    print(f"  Fetching DOAE: province={province}, year={year}", flush=True)
    if debug:
        print(f"  URL: {url}")

    empty_gdf = gpd.GeoDataFrame({"geometry": []}, geometry="geometry", crs="EPSG:4326")

    try:
        start = time.time()
        with urllib.request.urlopen(url, timeout=DOAE_API_TIMEOUT) as resp:
            payload = resp.read()
        gdf = parse_geojson_features_to_gdf(payload, crs="EPSG:4326", debug=debug)
        if len(gdf) == 0:
            print(f"  [WARNING] No valid features for {province} {year}")
            return empty_gdf
        gdf["province_name_query"] = province
        gdf["year_ad_query"] = year
        elapsed = time.time() - start
        print(f"  Fetched {len(gdf):,} rows in {elapsed:.2f}s", flush=True)
        if debug:
            print(gdf.head())
        return gdf
    except Exception as e:
        print(f"  [ERROR] DOAE fetch failed: {e}")
        if debug:
            traceback.print_exc()
        return empty_gdf


# ==========================================================
# SELECT-FEATURE HELPER  (module-level so workers can pickle it)
# ==========================================================
def select_feature(doae_grid, feature_path, debug=False, name=""):
    """Intersect feature parquet with DOAE GeoDataFrame for one grid fid.

    Returns a GeoDataFrame with only a 'geometry' column (EPSG:4326),
    containing the actual intersection geometries (feature ∩ DOAE).
    Never returns raw grid or raw feature polygons.
    """
    empty = gpd.GeoDataFrame({"geometry": []}, geometry="geometry", crs="EPSG:4326")
    if not os.path.exists(feature_path):
        return empty
    try:
        feat_gdf = gpd.read_parquet(feature_path)
    except Exception as e:
        if debug:
            print(f"    [{name}] read error: {e}", flush=True)
        return empty
    if feat_gdf is None or len(feat_gdf) == 0:
        return empty

    # Normalise CRS
    if feat_gdf.crs is None:
        feat_gdf = feat_gdf.set_crs("EPSG:4326")
    else:
        feat_gdf = feat_gdf.to_crs("EPSG:4326")

    feat_gdf = feat_gdf[["geometry"]].copy()

    # Repair geometries
    if _HAS_MAKE_VALID:
        feat_gdf["geometry"] = feat_gdf.geometry.apply(
            lambda g: make_valid(g) if g is not None else None
        )
    feat_gdf = feat_gdf[
        feat_gdf.geometry.apply(
            lambda g: g is not None and not g.is_empty and g.geom_type in _POLY_TYPES
        )
    ].copy()

    n_before = len(feat_gdf)
    if debug:
        print(f"    [{name}] rows before overlay: {n_before}", flush=True)
    if len(feat_gdf) == 0:
        return empty

    # Intersection: feature ∩ DOAE parcels in this fid
    try:
        result = gpd.overlay(
            feat_gdf,
            doae_grid[["geometry"]],
            how="intersection",
            keep_geom_type=True,
        )
    except Exception as e:
        if debug:
            print(f"    [{name}] overlay error: {e}", flush=True)
        return empty

    result = result[
        result.geometry.apply(
            lambda g: g is not None and not g.is_empty and g.geom_type in _POLY_TYPES
        )
    ].copy()

    n_after = len(result)
    if debug:
        print(f"    [{name}] rows after overlay: {n_after}", flush=True)
    return result[["geometry"]]


# ==========================================================
# PER-GRID NON-RICE CACHE WORKER
# Must be a module-level function so ProcessPoolExecutor can pickle it.
# ==========================================================
def _build_grid_cache_worker(args):
    """Build non-rice feature cache for one EASE grid fid using GeoPandas overlay.

    Returns the output cache path on success, or None if nothing to write.
    Cache contains exactly the intersection of (building ∪ water ∪ canopy) with DOAE.
    """
    (
        number,
        doae_wkb_parquet_path,
        feature_output_path,
        building_path,
        water_path,
        canopy_path,
        debug,
    ) = args

    if os.path.exists(feature_output_path):
        return feature_output_path

    try:
        # Load DOAE rows for this fid from the shared WKB parquet
        fid_int = int(number)
        doae_fid_df = pd.read_parquet(doae_wkb_parquet_path)
        doae_fid_df = doae_fid_df[
            (doae_fid_df["fid"] == fid_int) & doae_fid_df["geom_wkb"].notna()
        ].copy()

        if len(doae_fid_df) == 0:
            return None

        doae_geoms = [wkb_loads(bytes(b)) for b in doae_fid_df["geom_wkb"]]
        doae_grid = gpd.GeoDataFrame(
            {"activity_id": doae_fid_df["activity_id"].values},
            geometry=doae_geoms,
            crs="EPSG:4326",
        )
        doae_grid = doae_grid[
            doae_grid.geometry.apply(lambda g: g is not None and not g.is_empty)
        ].copy()
        if len(doae_grid) == 0:
            return None

        # No simplification of any geometry in this pipeline.
        # Boundary fidelity is required; performance optimisations must not
        # alter coordinates or boundaries of DOAE parcels, feature masks,
        # or any intermediate/final geometry.

        parts = []

        # --- Building: feature ∩ DOAE ---
        bld = select_feature(doae_grid, building_path, debug=debug, name=f"fid {number} building")
        if len(bld) > 0:
            parts.append(bld[["geometry"]])

        # --- Water: feature ∩ DOAE ---
        wat = select_feature(doae_grid, water_path, debug=debug, name=f"fid {number} water")
        if len(wat) > 0:
            parts.append(wat[["geometry"]])

        # --- Canopy: feature ∩ DOAE, area filter ---
        can_raw = select_feature(doae_grid, canopy_path, debug=debug, name=f"fid {number} canopy")
        if len(can_raw) > 0:
            can_raw = can_raw.copy()
            can_raw["area_rai"] = calculate_area_rai(can_raw)
            n_can_before = len(can_raw)
            can_raw = can_raw[can_raw["area_rai"] >= CANOPY_MIN_AREA_RAI].copy()
            n_can_after = len(can_raw)
            if debug:
                print(
                    f"    [fid {number}] canopy area filter: "
                    f"{n_can_before} -> {n_can_after} (>={CANOPY_MIN_AREA_RAI} rai)",
                    flush=True,
                )
            if len(can_raw) > 0:
                parts.append(can_raw[["geometry"]])

        if not parts:
            return None

        # Combine all non-rice parts and merge into a single geometry for this fid.
        # No simplification: exact feature boundaries must be preserved.
        combined = gpd.GeoDataFrame(
            pd.concat(parts, ignore_index=True),
            geometry="geometry",
            crs="EPSG:4326",
        )
        combined = combined[
            combined.geometry.apply(
                lambda g: g is not None and not g.is_empty and g.geom_type in _POLY_TYPES
            )
        ].copy()
        if len(combined) == 0:
            return None

        merged_geom = unary_union(combined.geometry.tolist())
        if merged_geom is None or merged_geom.is_empty:
            return None

        cache_gdf = gpd.GeoDataFrame({"geometry": [merged_geom]}, crs="EPSG:4326")

        if debug:
            cache_bounds = tuple(round(b, 5) for b in merged_geom.bounds)
            cache_area_rai = calculate_area_rai(cache_gdf).iloc[0]
            doae_area_rai = calculate_area_rai(doae_grid).sum()
            print(
                f"    [fid {number}] cache geom_type={merged_geom.geom_type}, "
                f"bounds={cache_bounds}, area_rai={cache_area_rai:.3f}",
                flush=True,
            )
            if cache_area_rai > doae_area_rai * 1.05:
                print(
                    f"    [WARNING] fid {number}: cache area_rai ({cache_area_rai:.2f}) "
                    f"> DOAE area_rai ({doae_area_rai:.2f}) — possible grid polygon leakage!",
                    flush=True,
                )

        cache_gdf.to_parquet(feature_output_path)
        if debug:
            print(f"    [fid {number}] wrote cache: {feature_output_path}", flush=True)
        return feature_output_path

    except Exception as e:
        if debug:
            print(f"    [fid {number}] worker ERROR: {e}", flush=True)
            traceback.print_exc()
        return None


# ==========================================================
# PROVINCE-LEVEL MERGE HELPER
# ==========================================================
def hierarchical_unary_union(geoms, batch_size=16):
    """Union a list of geometries in log-depth batches to avoid one huge dissolve."""
    geoms = [g for g in geoms if g is not None and not g.is_empty]
    if not geoms:
        return Polygon()
    level = geoms
    while len(level) > 1:
        next_level = []
        for i in range(0, len(level), batch_size):
            u = unary_union(level[i : i + batch_size])
            if u is not None and not u.is_empty:
                next_level.append(u)
        level = next_level if next_level else level[:1]
    return level[0] if level else Polygon()


# ==========================================================
# VECTORIZED GEOMETRY HELPERS  (shapely 2.0 ufuncs)
# ==========================================================
def _is_valid_polygon_geom(g):
    return g is not None and not g.is_empty and g.geom_type in _POLY_TYPES


def _to_polygon_geom(g):
    """Return g as Polygon/MultiPolygon; extract polygon parts from GeometryCollection."""
    if g is None or g.is_empty:
        return None
    if g.geom_type in _POLY_TYPES:
        return g
    polys = [s for s in getattr(g, "geoms", []) if s.geom_type in _POLY_TYPES]
    if not polys:
        return None
    return unary_union(polys) if len(polys) > 1 else polys[0]


def difference_against_mask(gdf, mask_geom, keep_cols, debug_label=""):
    """Return gdf rows with geometry replaced by geometry.difference(mask_geom).

    Uses shapely 2.0 vectorised ufunc — ~10–100× faster than a Python loop.
    Mathematically equivalent to gpd.overlay(gdf, mask_gdf, how='difference').
    Drops rows whose result is null/empty/non-polygon.
    """
    if mask_geom is None or mask_geom.is_empty:
        return gdf[list(keep_cols) + [gdf.geometry.name]].copy()

    geoms_arr = np.array(gdf.geometry)
    diff_arr = _shapely.difference(geoms_arr, mask_geom)
    cleaned = [_to_polygon_geom(g) for g in diff_arr]

    out = gdf[list(keep_cols)].copy()
    out["geometry"] = cleaned
    out = gpd.GeoDataFrame(out, geometry="geometry", crs=gdf.crs)
    out = out[out.geometry.apply(_is_valid_polygon_geom)].copy()
    if debug_label:
        print(
            f"  [{debug_label}] difference: {len(gdf):,} → {len(out):,} rows",
            flush=True,
        )
    return out


def intersection_against_mask(gdf, mask_geom, keep_cols, debug_label=""):
    """Return gdf rows with geometry replaced by geometry.intersection(mask_geom).

    Uses shapely 2.0 vectorised ufunc.
    Mathematically: DOAE ∩ nonrice_mask == DOAE − (DOAE − nonrice_mask) == DOAE − rice.
    Drops rows whose result is null/empty/non-polygon.
    """
    if mask_geom is None or mask_geom.is_empty:
        # Return empty GDF preserving column dtypes
        return gdf.iloc[0:0][list(keep_cols) + [gdf.geometry.name]].copy()

    geoms_arr = np.array(gdf.geometry)
    inter_arr = _shapely.intersection(geoms_arr, mask_geom)
    cleaned = [_to_polygon_geom(g) for g in inter_arr]

    out = gdf[list(keep_cols)].copy()
    out["geometry"] = cleaned
    out = gpd.GeoDataFrame(out, geometry="geometry", crs=gdf.crs)
    out = out[out.geometry.apply(_is_valid_polygon_geom)].copy()
    if debug_label:
        print(
            f"  [{debug_label}] intersection: {len(gdf):,} → {len(out):,} rows",
            flush=True,
        )
    return out


# ==========================================================
# RICE DIFFERENCE: STRtree-VECTORIZED ENGINE
#
# Benchmark (compare outputs should match within tolerance):
#   python scripts/rnr_processing.py --province Kalasin --year 2025 \
#       --limit-grids 2 --rice-diff-engine overlay
#   python scripts/rnr_processing.py --province Kalasin --year 2025 \
#       --limit-grids 2 --rice-diff-engine strtree-vectorized
# ==========================================================
def rice_difference_strtree_vectorized(doae_base, merged_feature_gdf, debug=False):
    """Compute rice geometry as DOAE minus all non-rice masks via STRtree + shapely ops.

    Mathematically equivalent to gpd.overlay(doae_base, merged_feature_gdf, how='difference').
    Sequential mask subtraction:  A \\ (B ∪ C) == (A \\ B) \\ C  — correct even when masks overlap.

    Returns GeoDataFrame columns ["activity_id", "doae_area", "geometry"], CRS EPSG:4326.
    Rows fully covered by masks are dropped; final merge fills predicted_rice_area=0 for them.
    """
    t0 = time.time()
    n_doae = len(doae_base)
    n_masks = len(merged_feature_gdf)

    if debug:
        mem_before, mem_metric = get_process_tree_memory_gb()
        print(
            f"  [RICE-DIFF] strtree-vectorized start: doae_rows={n_doae:,}, "
            f"mask_rows={n_masks:,}, mem_before={mem_before:.2f} GB ({mem_metric})",
            flush=True,
        )
    else:
        print(
            f"  [RICE-DIFF] strtree-vectorized: doae_rows={n_doae:,}, mask_rows={n_masks:,}",
            flush=True,
        )

    doae_base = doae_base.reset_index(drop=True)
    orig_geoms = np.array(doae_base.geometry, dtype=object)
    current_geoms = orig_geoms.copy()

    if n_masks == 0:
        valid_arr = np.array([_is_valid_polygon_geom(g) for g in current_geoms])
        out = gpd.GeoDataFrame(
            {
                "activity_id": doae_base["activity_id"].values[valid_arr],
                "doae_area": doae_base["doae_area"].values[valid_arr],
            },
            geometry=list(current_geoms[valid_arr]),
            crs="EPSG:4326",
        )
        print(
            f"  [RICE-DIFF] strtree-vectorized (no masks): {n_doae:,} → {len(out):,} rows, "
            f"elapsed={time.time()-t0:.1f}s",
            flush=True,
        )
        return out

    # STRtree built on original geometry positions (conservative — never misses real intersections).
    tree = _shapely.STRtree(orig_geoms)

    total_candidates = 0
    masks_processed = 0

    for mask_geom in merged_feature_gdf.geometry:
        if mask_geom is None or mask_geom.is_empty or mask_geom.geom_type not in _POLY_TYPES:
            continue
        candidate_idxs = tree.query(mask_geom, predicate="intersects")
        total_candidates += len(candidate_idxs)
        masks_processed += 1
        for idx in candidate_idxs:
            cur = current_geoms[idx]
            if cur is None or cur.is_empty:
                continue
            diff = _shapely.difference(cur, mask_geom)
            current_geoms[idx] = _to_polygon_geom(diff)

    valid_arr = np.array([_is_valid_polygon_geom(g) for g in current_geoms])
    out = gpd.GeoDataFrame(
        {
            "activity_id": doae_base["activity_id"].values[valid_arr],
            "doae_area": doae_base["doae_area"].values[valid_arr],
        },
        geometry=list(current_geoms[valid_arr]),
        crs="EPSG:4326",
    )

    n_out = len(out)
    elapsed = time.time() - t0

    if debug:
        mem_after, mem_metric2 = get_process_tree_memory_gb()
        print(
            f"  [RICE-DIFF] strtree-vectorized done: masks_processed={masks_processed:,}, "
            f"total_candidates={total_candidates:,}, rows_out={n_out:,} (from {n_doae:,}), "
            f"elapsed={elapsed:.1f}s, mem_after={mem_after:.2f} GB ({mem_metric2})",
            flush=True,
        )
    else:
        print(
            f"  [RICE-DIFF] strtree-vectorized done: masks_processed={masks_processed:,}, "
            f"candidates={total_candidates:,}, rows_out={n_out:,}, elapsed={elapsed:.1f}s",
            flush=True,
        )

    return out


# ==========================================================
# SAFE OVERLAY WRAPPER
# ==========================================================
def safe_overlay(left, right, how, keep_geom_type=True, debug_label=""):
    """Thin wrapper around gpd.overlay with error reporting."""
    try:
        result = gpd.overlay(left, right, how=how, keep_geom_type=keep_geom_type)
        if debug_label:
            print(
                f"  [{debug_label}] overlay {how}: {len(left):,} → {len(result):,} rows",
                flush=True,
            )
        return result
    except Exception as e:
        if debug_label:
            print(f"  [WARN] overlay {debug_label} failed: {e}", flush=True)
        return left.iloc[0:0].copy()


# ==========================================================
# PROVINCE-LEVEL PARALLEL WORKER  (module-level so it's picklable)
# ==========================================================
def _run_province_year_worker(args_tuple):
    """Run process_province_year in a worker process, stdout/stderr -> log file.

    Args:
        args_tuple: (province, year, log_path, process_kwargs)

    Returns:
        (province, year, status, detail, elapsed_seconds)
        status in ("success", "skip", "failed")
    """
    province, year, log_path, process_kwargs = args_tuple
    t0 = time.time()
    try:
        os.makedirs(os.path.dirname(log_path), exist_ok=True)
        with open(log_path, "w", buffering=1) as log_f:
            with contextlib.redirect_stdout(log_f), contextlib.redirect_stderr(log_f):
                try:
                    output_fp = process_province_year(
                        province=province,
                        year=year,
                        **process_kwargs,
                    )
                    return (province, year, "success", output_fp, time.time() - t0)
                except ValueError as exc:
                    return (province, year, "skip", str(exc), time.time() - t0)
                except Exception as exc:
                    traceback.print_exc()
                    return (province, year, "failed", str(exc), time.time() - t0)
    except Exception as exc:
        return (province, year, "failed", f"worker setup error: {exc}", time.time() - t0)


# ==========================================================
# PROVINCE / YEAR PROCESSOR
# ==========================================================
def process_province_year(
    province,
    year,
    output_root,
    grid_path,
    building_grid_folder,
    water_grid_folder,
    canopy_grid_folder,
    limit_grids=None,
    debug=False,
    workers=1,
    max_ram_gb=100.0,
    use_doae_cache=True,
    force_cache_rebuild=False,
    memory_metric="auto",
    memory_soft_ratio=0.92,
    memory_poll_seconds=5,
    memory_max_wait_seconds=600,
    min_free_ram_gb=10.0,
    rice_diff_engine="strtree-vectorized",
    rice_diff_workers=1,
    rice_diff_chunk_size=50000,
):
    """Process a single province/year pair. Returns output file path."""
    t_total = time.time()

    province_slug = province.lower().replace("_", "").replace(" ", "")
    output_dir = os.path.join(output_root, str(year))
    tmp_dir = os.path.join(output_dir, "_tmp_rnr_circle", province_slug)
    doae_cache_dir = os.path.join(output_dir, "_cache_doae")
    os.makedirs(output_dir, exist_ok=True)
    os.makedirs(tmp_dir, exist_ok=True)
    os.makedirs(doae_cache_dir, exist_ok=True)

    output_name = (
        f"rnr_{province_slug}_{year}_filter0.25rai_grid_database_circle.geoparquet"
    )
    output_fp = os.path.join(output_dir, output_name)

    # ----------------------------------------------------------
    # A. Fetch or load cached DOAE
    # _geomfix_v2: old caches used set_precision(grid_size=0.01) which
    # snapped small parcels into coarse 0.01-degree boxes.  New suffix
    # ensures stale caches are never loaded.
    # ----------------------------------------------------------
    t0 = time.time()
    doae_cache_path = os.path.join(
        doae_cache_dir, f"{province_slug}_{year}_geomfix_v2.parquet"
    )

    if use_doae_cache and os.path.exists(doae_cache_path) and not force_cache_rebuild:
        print(f"  [DOAE] Loading from cache: {doae_cache_path}", flush=True)
        doae_gdf = gpd.read_parquet(doae_cache_path)
        if doae_gdf.crs is None:
            doae_gdf = doae_gdf.set_crs("EPSG:4326")
        print(f"  [DOAE] {len(doae_gdf):,} rows loaded ({_elapsed(t0)})", flush=True)
        _check_geometry_for_aid(doae_gdf, "doae_cache_load")
    else:
        doae_gdf = fetch_doae_database(province, year, debug=debug)
        if len(doae_gdf) == 0:
            raise ValueError("No DOAE data returned")
        _check_geometry_for_aid(doae_gdf, "doae_raw_api")
        # grid_size=None: preserve original parcel geometry; never snap in EPSG:4326.
        doae_gdf = repair_geometries(doae_gdf, grid_size=None, name="doae_raw", debug=debug)
        if len(doae_gdf) == 0:
            raise ValueError("All DOAE geometries invalid after repair")
        _check_geometry_for_aid(doae_gdf, "doae_after_repair")
        if use_doae_cache:
            doae_gdf.to_parquet(doae_cache_path)
            print(f"  [DOAE] Cached to {doae_cache_path}", flush=True)
            _check_geometry_for_aid(doae_gdf, "doae_cache_write")

    print(f"  [STAGE] fetch/load DOAE: {_elapsed(t0)}", flush=True)

    # ----------------------------------------------------------
    # B. Original DOAE area in rai
    # ----------------------------------------------------------
    t0 = time.time()
    doae_gdf["doae_area"] = calculate_area_rai(doae_gdf)
    print(f"  [STAGE] calculate DOAE area: {_elapsed(t0)}", flush=True)

    # B2. Circle-buffer flag (parcel made by buffering a GPS point; API has no "geojson" field)
    t0 = time.time()
    circle_gdf = compute_circle_geoms(doae_gdf)
    print(f"  [STAGE] circle flag: {len(circle_gdf):,} / {doae_gdf['activity_id'].nunique():,} "
          f"parcels are circle buffers -> kept whole as rice ({_elapsed(t0)})", flush=True)

    # ----------------------------------------------------------
    # C. Grid membership (GeoPandas sjoin — lightweight, done once)
    # ----------------------------------------------------------
    t0 = time.time()
    grid = gpd.read_file(grid_path).to_crs("EPSG:4326")

    doae_slim = doae_gdf[["activity_id", "doae_area", "geometry"]].copy()
    doae_joined = gpd.sjoin(
        doae_slim,
        grid[["fid", "geometry"]],
        how="inner",
        predicate="intersects",
    )
    for _col in ["index_right", "geometry_right"]:
        if _col in doae_joined.columns:
            doae_joined = doae_joined.drop(columns=[_col])
    doae_gdf = doae_joined

    if len(doae_gdf) == 0:
        raise ValueError("No DOAE parcels intersect the grid")

    if debug:
        print(f"  [DEBUG] sjoin active geom col = {doae_gdf.geometry.name}")
        print(f"  [DEBUG] sjoin geom types = {doae_gdf.geometry.geom_type.value_counts().to_dict()}")
        print(f"  [DEBUG] fid count = {doae_gdf['fid'].nunique()}")

    grid_list = doae_gdf["fid"].astype(int).unique().tolist()
    if limit_grids is not None:
        grid_list = grid_list[:limit_grids]
        print(f"  [DEBUG] Limiting to {limit_grids} grid(s)", flush=True)

    print(
        f"  [STAGE] grid membership: {_elapsed(t0)} ({len(grid_list)} fids)",
        flush=True,
    )

    # ----------------------------------------------------------
    # D. Write DOAE-with-fid as WKB parquet for workers to read
    # ----------------------------------------------------------
    t0 = time.time()
    doae_wkb_path = os.path.join(tmp_dir, "_doae_with_fid_wkb.parquet")
    doae_wkb_df = doae_gdf[["activity_id", "doae_area", "fid"]].copy()
    doae_wkb_df["geom_wkb"] = doae_gdf.geometry.apply(
        lambda g: bytes(g.wkb) if g is not None and not g.is_empty else None
    )
    doae_wkb_df.to_parquet(doae_wkb_path)
    print(f"  [STAGE] write DOAE WKB parquet: {_elapsed(t0)}", flush=True)

    # ----------------------------------------------------------
    # E. Per-grid non-rice feature cache (parallel via ProcessPoolExecutor)
    # ----------------------------------------------------------
    t0 = time.time()

    worker_args = []
    for number in grid_list:
        fn = f"fid_{number}_clipped_merge.parquet"
        # v7_nosimplify: exact feature boundaries, no geometry simplification.
        #   Previous versions (v2–v6) applied simplify() to DOAE clip or merged mask.
        #   v7_nosimplify preserves all coordinates; do not reuse older cache files.
        feature_output_path = os.path.join(tmp_dir, f"fid_{number}_nonrice_feature_v7_nosimplify.parquet")
        worker_args.append((
            number,
            doae_wkb_path,
            feature_output_path,
            os.path.join(building_grid_folder, fn),
            os.path.join(water_grid_folder, fn),
            os.path.join(canopy_grid_folder, fn),
            debug,
        ))

    feature_paths = []
    cache_hits = 0
    cache_writes = 0

    if workers > 1:
        print(
            f"  [MEMORY] workers={workers}, max_ram_gb={max_ram_gb} GB, "
            f"soft_threshold={max_ram_gb * memory_soft_ratio:.1f} GB, "
            f"metric={memory_metric}, max_wait={memory_max_wait_seconds}s, "
            f"min_free_ram={min_free_ram_gb} GB",
            flush=True,
        )
        with ProcessPoolExecutor(max_workers=workers) as pool:
            # pending maps future -> {fid, already_existed, path}
            # already_existed is captured before submission so hit/write counting is correct.
            pending = {}
            arg_iter = iter(worker_args)
            exhausted = False

            def _submit(a):
                already = os.path.exists(a[2])
                wait_for_memory_budget(
                    max_ram_gb,
                    soft_ratio=memory_soft_ratio,
                    poll_seconds=memory_poll_seconds,
                    metric=memory_metric,
                    max_wait_seconds=memory_max_wait_seconds,
                    min_free_ram_gb=min_free_ram_gb,
                )
                f = pool.submit(_build_grid_cache_worker, a)
                pending[f] = {"fid": a[0], "already_existed": already, "path": a[2]}

            # Seed the pool: submit up to workers initial jobs, checking RAM first.
            while len(pending) < workers and not exhausted:
                try:
                    _submit(next(arg_iter))
                except StopIteration:
                    exhausted = True

            # Drain: each time a future completes, optionally submit one more.
            while pending:
                for future in as_completed(pending):
                    meta = pending.pop(future)
                    fid_num = meta["fid"]
                    try:
                        result = future.result()
                        if result:
                            feature_paths.append(result)
                            if meta["already_existed"]:
                                cache_hits += 1
                            else:
                                cache_writes += 1
                    except Exception as exc:
                        print(f"  [WARN] fid {fid_num} worker failed: {exc}", flush=True)

                    cleanup_memory()
                    tree_gb, used_metric = get_process_tree_memory_gb(metric=memory_metric)
                    tree_rss = get_process_tree_rss_gb()
                    sys_total, sys_avail, sys_used = get_system_memory_gb()
                    try:
                        n_children = len(_psutil.Process().children(recursive=True)) if _HAS_PSUTIL else -1
                    except Exception:
                        n_children = -1
                    print(
                        f"  [MEMORY] fid {fid_num} done: "
                        f"tree_{used_metric}={tree_gb:.1f} GB, "
                        f"tree_rss={tree_rss:.1f} GB, "
                        f"sys_used={sys_used:.1f} GB, "
                        f"sys_avail={sys_avail:.1f} GB, "
                        f"children={n_children}",
                        flush=True,
                    )
                    # Use the safe metric (PSS/USS) for the hard limit; RSS may over-count.
                    safe_gb = tree_gb if used_metric in ("pss", "uss") else sys_used
                    if safe_gb > max_ram_gb and not pending:
                        raise MemoryError(
                            f"[MEMORY-GUARD] {used_metric}={safe_gb:.1f} GB exceeds "
                            f"--max-ram-gb {max_ram_gb} GB after a single task; "
                            f"reduce --workers or raise --max-ram-gb."
                        )

                    # Submit next job only after checking memory.
                    if not exhausted:
                        try:
                            _submit(next(arg_iter))
                        except StopIteration:
                            exhausted = True
                    break  # Re-enter as_completed with the updated pending dict.
        # Pool has fully shut down; release forked-process memory.
        cleanup_memory()
    else:
        for a in worker_args:
            fid_num = a[0]
            expected = a[2]
            already_existed = os.path.exists(expected)
            result = _build_grid_cache_worker(a)
            if result:
                feature_paths.append(result)
                if already_existed:
                    cache_hits += 1
                else:
                    cache_writes += 1
            cleanup_memory()
            tree_gb, used_metric = get_process_tree_memory_gb(metric=memory_metric)
            _, sys_avail, sys_used = get_system_memory_gb()
            safe_gb = tree_gb if used_metric in ("pss", "uss") else sys_used
            if safe_gb > max_ram_gb:
                raise MemoryError(
                    f"[MEMORY-GUARD] {used_metric}={safe_gb:.1f} GB exceeds "
                    f"--max-ram-gb {max_ram_gb} GB after processing fid {fid_num}; "
                    f"reduce --workers or raise --max-ram-gb."
                )

    print(
        f"  [STAGE] per-grid cache: {_elapsed(t0)} "
        f"(hits={cache_hits}, writes={cache_writes}, paths={len(feature_paths)})",
        flush=True,
    )

    # ----------------------------------------------------------
    # F. Build doae_in_grids — deduplicated, restricted to processed fids
    # ----------------------------------------------------------
    t0 = time.time()
    grid_list_set = set(grid_list)
    doae_in_grids = (
        doae_gdf[doae_gdf["fid"].isin(grid_list_set)][
            ["activity_id", "doae_area", "geometry"]
        ]
        .drop_duplicates(subset=["activity_id"])
        .reset_index(drop=True)
    )
    if debug:
        print(
            f"  [DEBUG] doae_in_grids rows (deduplicated): {len(doae_in_grids):,}",
            flush=True,
        )
    print(f"  [STAGE] build doae_in_grids: {_elapsed(t0)}", flush=True)

    # ----------------------------------------------------------
    # G. Read feature GeoDataFrames and build merged_feature_gdf
    # ----------------------------------------------------------
    t0 = time.time()
    print("  [STAGE-START] merge feature GeoDataFrame", flush=True)
    merged_list = []
    cache_load_errors = 0
    for fp in feature_paths:
        try:
            tmp_gdf = gpd.read_parquet(fp)
            if len(tmp_gdf) > 0:
                merged_list.append(tmp_gdf[["geometry"]])
        except Exception as exc:
            cache_load_errors += 1
            if debug:
                print(f"  [WARN] could not load {fp}: {exc}", flush=True)

    if merged_list:
        merged_feature_gdf = gpd.GeoDataFrame(
            pd.concat(merged_list, ignore_index=True),
            geometry="geometry",
            crs="EPSG:4326",
        )
        merged_feature_gdf = repair_geometries(
            merged_feature_gdf, name="merged_features", debug=debug
        )
        merged_feature_gdf = keep_polygonal_geometries(
            merged_feature_gdf, name="merged_features", debug=debug
        )
        # Keep per-fid rows (already DOAE-clipped); gpd.overlay R-tree
        # finds only the 1-2 fid geometries overlapping each parcel, so
        # dissolving into one huge province polygon would destroy that advantage.
        merged_feature_gdf = merged_feature_gdf.reset_index(drop=True)
    else:
        merged_feature_gdf = gpd.GeoDataFrame(
            {"geometry": []}, geometry="geometry", crs="EPSG:4326"
        )

    has_nonrice = len(merged_feature_gdf) > 0
    print(
        f"  [STAGE-END] merge feature GeoDataFrame: {_elapsed(t0)} "
        f"({len(merged_feature_gdf)} rows, {cache_load_errors} errors, has_nonrice={has_nonrice})",
        flush=True,
    )

    # ----------------------------------------------------------
    # I. Rice = DOAE − merged non-rice features
    #    strtree-vectorized (default): STRtree + shapely ufunc, no gpd.overlay
    #    overlay (fallback/debug):     original gpd.overlay path + dissolve
    # ----------------------------------------------------------
    t0 = time.time()
    print(
        f"  [STAGE-START] rice overlay difference (engine={rice_diff_engine})", flush=True
    )
    doae_base = doae_in_grids[["activity_id", "geometry", "doae_area"]].copy()
    if has_nonrice:
        if rice_diff_engine == "strtree-vectorized":
            rice_gdf = rice_difference_strtree_vectorized(
                doae_base, merged_feature_gdf, debug=debug
            )
        else:
            # overlay engine: original single-process gpd.overlay path
            rice_raw = safe_overlay(
                doae_base,
                merged_feature_gdf[["geometry"]],
                how="difference",
                debug_label="rice" if debug else "",
            )
            # J. Dissolve rice by activity_id (overlay engine only)
            t1 = time.time()
            print("  [STAGE-START] dissolve rice (overlay engine)", flush=True)
            if len(rice_raw) > 0:
                rice_gdf = (
                    rice_raw
                    .dissolve(by="activity_id", aggfunc={"doae_area": "first"}, as_index=False)
                    [["activity_id", "doae_area", "geometry"]]
                )
            else:
                rice_gdf = rice_raw[["activity_id", "doae_area", "geometry"]].copy()
            print(f"  [STAGE-END] dissolve rice: {_elapsed(t1)}", flush=True)
    else:
        rice_gdf = doae_base[["activity_id", "doae_area", "geometry"]].copy()
    print(
        f"  [STAGE-END] rice overlay difference: {_elapsed(t0)} ({len(rice_gdf):,} rows)",
        flush=True,
    )

    # ----------------------------------------------------------
    # K. Nonrice = DOAE − rice  (vectorised per-row attribute join)
    # Each DOAE parcel pairs with exactly its own rice geometry by activity_id,
    # so a spatial join is unnecessary.  Attribute-merge + shapely vectorised
    # difference avoids the quadratic spatial-join overhead of gpd.overlay.
    # ----------------------------------------------------------
    t0 = time.time()
    print("  [STAGE-START] nonrice overlay difference", flush=True)
    if has_nonrice and len(rice_gdf) > 0:
        # Left-join: every DOAE parcel gets its rice geometry (or NaN if fully non-rice)
        nonrice_df = (
            doae_base[["activity_id", "geometry"]]
            .merge(
                rice_gdf[["activity_id", "geometry"]].rename(
                    columns={"geometry": "_rice_geom"}
                ),
                on="activity_id",
                how="left",
            )
        )
        has_rice = nonrice_df["_rice_geom"].notna()
        doae_arr = np.array(nonrice_df["geometry"])
        rice_arr = np.array(
            nonrice_df["_rice_geom"].where(has_rice, nonrice_df["geometry"])
        )
        nonrice_geoms = np.where(
            has_rice.values,
            _shapely.difference(doae_arr, rice_arr),
            doae_arr,
        )
        cleaned = [_to_polygon_geom(g) for g in nonrice_geoms]
        nonrice_raw = gpd.GeoDataFrame(
            {"activity_id": nonrice_df["activity_id"].values},
            geometry=cleaned,
            crs="EPSG:4326",
        )
        nonrice_raw = nonrice_raw[
            nonrice_raw.geometry.apply(_is_valid_polygon_geom)
        ].copy()
    else:
        nonrice_raw = gpd.GeoDataFrame(
            {"activity_id": [], "geometry": []}, geometry="geometry", crs="EPSG:4326"
        )
    print(
        f"  [STAGE-END] nonrice overlay difference: {_elapsed(t0)} ({len(nonrice_raw):,} rows)",
        flush=True,
    )

    # ----------------------------------------------------------
    # L. Dissolve nonrice by activity_id
    # ----------------------------------------------------------
    t0 = time.time()
    print("  [STAGE-START] dissolve nonrice", flush=True)
    if len(nonrice_raw) > 0:
        nonrice_gdf = (
            nonrice_raw
            .dissolve(by="activity_id", as_index=False)
            [["activity_id", "geometry"]]
        )
    else:
        nonrice_gdf = nonrice_raw.copy()
    print(f"  [STAGE-END] dissolve nonrice: {_elapsed(t0)}", flush=True)

    # ----------------------------------------------------------
    # M. Area calculation (GeoPandas / UTM projection)
    # ----------------------------------------------------------
    t0 = time.time()
    rice_valid_mask = rice_gdf.geometry.apply(lambda g: g is not None and not g.is_empty)
    nonrice_valid_mask = nonrice_gdf.geometry.apply(lambda g: g is not None and not g.is_empty)

    rice_gdf["predicted_rice_area"] = 0.0
    if rice_valid_mask.any():
        rice_areas = calculate_area_rai(rice_gdf[rice_valid_mask].reset_index(drop=True))
        rice_gdf.loc[rice_valid_mask, "predicted_rice_area"] = rice_areas.values

    nonrice_gdf["predicted_nonrice_area"] = 0.0
    if nonrice_valid_mask.any():
        nonrice_areas = calculate_area_rai(
            nonrice_gdf[nonrice_valid_mask].reset_index(drop=True)
        )
        nonrice_gdf.loc[nonrice_valid_mask, "predicted_nonrice_area"] = nonrice_areas.values
    print(f"  [STAGE] area calculation: {_elapsed(t0)}", flush=True)

    # ----------------------------------------------------------
    # N. Final merge → output schema
    # ----------------------------------------------------------
    t0 = time.time()
    doae_unique = doae_in_grids[["activity_id", "doae_area"]].copy()

    rnr = (
        doae_unique
        .merge(
            rice_gdf[["activity_id", "geometry", "predicted_rice_area"]],
            on="activity_id",
            how="left",
        )
        .rename(columns={"geometry": "geometry_rice"})
    )
    rnr = rnr.merge(
        nonrice_gdf[["activity_id", "geometry", "predicted_nonrice_area"]],
        on="activity_id",
        how="left",
    ).rename(columns={"geometry": "geometry_nonrice"})

    rnr["predicted_rice_area"] = rnr["predicted_rice_area"].fillna(0)
    rnr["predicted_nonrice_area"] = rnr["predicted_nonrice_area"].fillna(0)
    rnr["geometry_rice"] = rnr["geometry_rice"].where(rnr["geometry_rice"].notna(), Polygon())
    rnr["geometry_nonrice"] = rnr["geometry_nonrice"].where(
        rnr["geometry_nonrice"].notna(), Polygon()
    )
    rnr["project_year"] = int(year)
    rnr["probability_rice"] = np.nan
    rnr["probability_nonrice"] = np.nan
    # Circle-buffer parcels: no cut at all -> whole original circle is rice
    is_circ = rnr["activity_id"].isin(circle_gdf["activity_id"])
    if is_circ.any():
        cg = circle_gdf.set_index("activity_id").geometry
        rnr.loc[is_circ, "geometry_rice"] = rnr.loc[is_circ, "activity_id"].map(cg).values
        rnr.loc[is_circ, "predicted_rice_area"] = rnr.loc[is_circ, "doae_area"].values
        rnr.loc[is_circ, "predicted_nonrice_area"] = 0.0
        rnr.loc[is_circ, "geometry_nonrice"] = pd.Series([Polygon()] * int(is_circ.sum()),
                                                         index=rnr.index[is_circ], dtype=object)
    print(f"  [CIRCLE] {int(is_circ.sum()):,} circle parcels in output kept whole as rice", flush=True)

    rnr = rnr[[
        "activity_id",
        "project_year",
        "predicted_rice_area",
        "predicted_nonrice_area",
        "probability_rice",
        "probability_nonrice",
        "geometry_rice",
        "geometry_nonrice",
    ]]

    rnr_gdf = gpd.GeoDataFrame(rnr, geometry="geometry_rice", crs="EPSG:4326")

    if debug:
        rice_types = rnr_gdf["geometry_rice"].apply(
            lambda g: g.geom_type if (g is not None and not g.is_empty) else "null/empty"
        ).value_counts()
        print(f"  [DEBUG] geometry_rice types: {rice_types.to_dict()}", flush=True)
        nonrice_types = rnr_gdf["geometry_nonrice"].apply(
            lambda g: g.geom_type if (g is not None and not g.is_empty) else "null/empty"
        ).value_counts()
        print(f"  [DEBUG] geometry_nonrice types: {nonrice_types.to_dict()}", flush=True)

    rnr_gdf.to_parquet(output_fp)
    print(f"  [STAGE] final merge + write: {_elapsed(t0)}", flush=True)

    # Canary geometry check: compare output vs source DOAE for a known parcel.
    _check_geometry_for_aid(rnr_gdf, "output_geometry_rice", geom_col="geometry_rice")
    _check_geometry_for_aid(rnr_gdf, "output_geometry_nonrice", geom_col="geometry_nonrice")
    _check_geometry_for_aid(doae_in_grids, "source_doae_geometry")

    # ----------------------------------------------------------
    # Validation report
    # ----------------------------------------------------------
    unique_ids = rnr_gdf["activity_id"].nunique()
    total_rows = len(rnr_gdf)
    total_doae_area = doae_unique["doae_area"].sum()
    total_rice_area = rnr_gdf["predicted_rice_area"].sum()
    total_nonrice_area = rnr_gdf["predicted_nonrice_area"].sum()
    area_sum = total_rice_area + total_nonrice_area
    area_diff = total_doae_area - area_sum

    print(f"\n  === VALIDATION REPORT ===", flush=True)
    print(f"  DOAE rows after grid membership:    {len(doae_gdf):,}", flush=True)
    print(f"  Unique activity_id (doae_in_grids): {len(doae_unique):,}", flush=True)
    print(f"  Grid fids processed:                {len(grid_list)}", flush=True)
    print(f"  Feature cache hits:                 {cache_hits}", flush=True)
    print(f"  Feature cache writes:               {cache_writes}", flush=True)
    print(f"  Final rows:                         {total_rows:,}", flush=True)
    print(f"  Unique activity_id (output):        {unique_ids:,}", flush=True)
    print(f"  Final rows == unique activity_id:   {total_rows == unique_ids}", flush=True)
    print(f"  Total doae_area:                    {total_doae_area:.2f} rai", flush=True)
    print(f"  Total predicted_rice_area:          {total_rice_area:.2f} rai", flush=True)
    print(f"  Total predicted_nonrice_area:       {total_nonrice_area:.2f} rai", flush=True)
    print(f"  Total rice + nonrice:               {area_sum:.2f} rai", flush=True)
    print(f"  Difference from doae_area:          {area_diff:.2f} rai", flush=True)
    pct_diff = (abs(area_diff) / total_doae_area * 100) if total_doae_area > 0 else 0.0
    print(f"  Percentage difference:              {pct_diff:.3f}%", flush=True)
    print(f"  Total elapsed:                      {_elapsed(t_total)}", flush=True)

    if unique_ids != total_rows:
        print(
            f"  [WARNING] unique activity_id ({unique_ids}) != total rows ({total_rows})",
            flush=True,
        )

    return output_fp


# ==========================================================
# ARGPARSE
# ==========================================================
def parse_args():
    parser = argparse.ArgumentParser(
        description="RNR processing: compute rice/non-rice areas from DOAE data."
    )
    parser.add_argument(
        "--provinces",
        nargs="+",
        default=["Kalasin"],
        metavar="PROVINCE",
        help="One or more province names",
    )
    parser.add_argument(
        "--years", nargs="+", default=["2025"], metavar="YEAR",
        help="One or more years (default: 2025)",
    )
    parser.add_argument(
        "--output-root", default=DEFAULT_OUTPUT_ROOT,
        help=f"Root output directory (default: {DEFAULT_OUTPUT_ROOT})",
    )
    parser.add_argument("--debug", action="store_true", help="Print extra debug details")
    parser.add_argument(
        "--limit-grids", type=int, default=None, metavar="N",
        help="Limit grids per province/year (debugging only)",
    )
    parser.add_argument("--grid-path", default=DEFAULT_GRID_PATH)
    parser.add_argument("--building-grid-folder", default=DEFAULT_BUILDING_GRID_FOLDER)
    parser.add_argument("--water-grid-folder", default=DEFAULT_WATER_GRID_FOLDER)
    parser.add_argument("--canopy-grid-folder", default=DEFAULT_CANOPY_GRID_FOLDER)
    parser.add_argument(
        "--workers", type=int, default=None,
        help=(
            "Parallel workers for per-grid cache build. "
            "Omit to auto-select based on available RAM."
        ),
    )
    parser.add_argument(
        "--max-ram-gb", type=float, default=None, metavar="GB",
        help=(
            "Maximum total RAM budget in GB for this process tree "
            "(default: RNR_MAX_RAM_GB env var, or 100.0). "
            "Requires psutil."
        ),
    )
    parser.add_argument(
        "--doae-cache", dest="doae_cache", action="store_true", default=True,
        help="Cache DOAE API response as GeoParquet (default: enabled)",
    )
    parser.add_argument(
        "--no-doae-cache", dest="doae_cache", action="store_false",
        help="Disable DOAE cache",
    )
    parser.add_argument(
        "--force-cache-rebuild", action="store_true", default=False,
        help="Rebuild DOAE + fid-level feature caches even if they exist",
    )
    parser.add_argument(
        "--memory-metric",
        choices=["auto", "pss", "uss", "rss", "system"],
        default="auto",
        help=(
            "Memory metric used by the memory guard. "
            "'auto' prefers PSS > USS > RSS. "
            "'system' gates on system available memory only (ignores process tree). "
            "Default: auto"
        ),
    )
    parser.add_argument(
        "--memory-soft-ratio", type=float, default=0.92, metavar="RATIO",
        help="Fraction of --max-ram-gb used as the soft threshold (default: 0.92)",
    )
    parser.add_argument(
        "--memory-poll-seconds", type=float, default=5.0, metavar="SEC",
        help="Polling interval in seconds while waiting for memory to drop (default: 5)",
    )
    parser.add_argument(
        "--memory-max-wait-seconds", type=float, default=600.0, metavar="SEC",
        help=(
            "Maximum seconds to wait in the memory guard before proceeding "
            "if system RAM is healthy (default: 600)"
        ),
    )
    parser.add_argument(
        "--min-free-ram-gb", type=float, default=10.0, metavar="GB",
        help=(
            "Minimum system free RAM (GB) required before submitting a new task. "
            "Also used as the 'healthy' threshold when max_wait_seconds is reached. "
            "Default: 10.0"
        ),
    )
    parser.add_argument(
        "--rice-diff-engine",
        choices=["strtree-vectorized", "overlay"],
        default="strtree-vectorized",
        dest="rice_diff_engine",
        help=(
            "Engine for rice difference computation. "
            "'strtree-vectorized': STRtree + shapely ufunc (fast, default). "
            "'overlay': original gpd.overlay single-process path (slow, for debug/comparison)."
        ),
    )
    parser.add_argument(
        "--rice-diff-workers", type=int, default=1, dest="rice_diff_workers", metavar="N",
        help="Workers for rice difference (default: 1; reserved for future chunked multiprocessing)",
    )
    parser.add_argument(
        "--rice-diff-chunk-size", type=int, default=50000, dest="rice_diff_chunk_size",
        metavar="N",
        help="Chunk size for rice difference batching (default: 50000)",
    )

    # ----- Province-level parallelism -----
    parser.add_argument(
        "--parallel-provinces", action="store_true", default=False,
        help="Run multiple provinces concurrently via ProcessPoolExecutor.",
    )
    parser.add_argument(
        "--province-workers", type=int, default=None, metavar="N",
        help=(
            "Number of provinces to run in parallel. "
            "Omit to auto-calculate from --max-ram-gb and --ram-per-province-gb."
        ),
    )
    parser.add_argument(
        "--ram-per-province-gb", type=float, default=18.0, metavar="GB",
        help="Estimated RAM per province job for auto province-worker calculation (default: 18).",
    )
    parser.add_argument(
        "--reserve-ram-gb", type=float, default=10.0, metavar="GB",
        help="RAM (GB) to keep reserved when calculating province workers (default: 10).",
    )

    # ----- Province discovery -----
    parser.add_argument(
        "--province-list-dir", default=None, metavar="DIR",
        help=(
            "Directory of DOAE parquet files for province auto-discovery. "
            "Overrides --provinces when set."
        ),
    )
    parser.add_argument(
        "--year", type=int, default=None, metavar="YEAR",
        help=(
            "Single year to filter in discovery mode (used with --province-list-dir). "
            "Falls back to --years[0] when not specified."
        ),
    )

    # ----- Province filters -----
    parser.add_argument(
        "--exclude-province", nargs="+", default=[], metavar="PROVINCE",
        help="Exclude these provinces from the run list (case/format insensitive via slug).",
    )
    parser.add_argument(
        "--include-province", nargs="+", default=[], metavar="PROVINCE",
        help="Only include these provinces (useful for testing a subset).",
    )

    # ----- Skip / force -----
    parser.add_argument(
        "--skip-existing", dest="skip_existing", action="store_true", default=True,
        help="Skip provinces whose output already exists (default: enabled).",
    )
    parser.add_argument(
        "--no-skip-existing", dest="skip_existing", action="store_false",
        help="Disable skip-existing; rerun even if output already exists.",
    )
    parser.add_argument(
        "--force", "--overwrite", dest="force", action="store_true", default=False,
        help="Force rerun even if output exists (overrides --skip-existing).",
    )

    # ----- Dry-run & fail-fast -----
    parser.add_argument(
        "--dry-run", action="store_true", default=False,
        help="Print which provinces would run or skip without running anything.",
    )
    parser.add_argument(
        "--fail-fast", action="store_true", default=False,
        help="Stop all processing as soon as any province fails.",
    )

    return parser.parse_args()


# ==========================================================
# MAIN
# ==========================================================
def main():
    args = parse_args()

    # ---- Resolve max_ram_gb: CLI > env > hardcoded default ----
    max_ram_gb = args.max_ram_gb
    if max_ram_gb is None:
        env_val = os.environ.get("RNR_MAX_RAM_GB")
        max_ram_gb = float(env_val) if env_val else 100.0

    # ---- Resolve file system paths ----
    output_root = resolve_path(args.output_root)
    grid_path = resolve_path(args.grid_path)
    building_grid_folder = resolve_path(args.building_grid_folder)
    water_grid_folder = resolve_path(args.water_grid_folder)
    canopy_grid_folder = resolve_path(args.canopy_grid_folder)

    # ---- Province / year list ----
    if args.province_list_dir is not None:
        filter_year = args.year if args.year is not None else int(args.years[0])
        try:
            discovered = discover_provinces(args.province_list_dir, filter_year)
        except FileNotFoundError as exc:
            print(f"[ERROR] {exc}", flush=True)
            sys.exit(1)

        # Apply --include-province / --exclude-province (slug-based, format-insensitive)
        if args.include_province:
            inc_slugs = {_province_slug(p) for p in args.include_province}
            discovered = [p for p in discovered if _province_slug(p) in inc_slugs]
        if args.exclude_province:
            exc_slugs = {_province_slug(p) for p in args.exclude_province}
            discovered = [p for p in discovered if _province_slug(p) not in exc_slugs]

        provinces = discovered
        years = [str(filter_year)]
        print(
            f"[DISCOVER] province_list_dir={args.province_list_dir} year={filter_year} "
            f"discovered={len(provinces)} provinces",
            flush=True,
        )
    else:
        provinces = args.provinces
        years = args.years

    # ---- Per-grid workers (within each province) ----
    workers = args.workers
    if workers is None:
        workers = auto_select_workers(max_ram_gb)
        print(
            f"[CONFIG] --workers not set; auto-selected workers={workers} based on available RAM",
            flush=True,
        )

    # ---- Province-level workers ----
    use_province_parallel = args.parallel_provinces and len(provinces) > 1
    province_workers = None
    if use_province_parallel:
        province_workers = args.province_workers
        if province_workers is None:
            available_ram = max(0.0, max_ram_gb - args.reserve_ram_gb)
            by_ram = max(1, int(available_ram / args.ram_per_province_gb))
            by_cpu = min(os.cpu_count() or 1, 16)
            province_workers = max(1, min(by_ram, by_cpu))
        print(
            f"[CONFIG] parallel_provinces=True province_workers={province_workers} "
            f"max_ram_gb={max_ram_gb} ram_per_province_gb={args.ram_per_province_gb} "
            f"reserve_ram_gb={args.reserve_ram_gb}",
            flush=True,
        )
        if workers > 2:
            print(
                f"[WARNING] --workers={workers} with --parallel-provinces may "
                f"over-commit RAM/CPU. Consider --workers 1 or --workers 2 when "
                f"running many provinces in parallel.",
                flush=True,
            )

    print(
        f"[CONFIG] max_ram_gb={max_ram_gb} GB, workers={workers}, "
        f"memory_metric={args.memory_metric}, "
        f"memory_soft_ratio={args.memory_soft_ratio}, "
        f"memory_poll_seconds={args.memory_poll_seconds}, "
        f"memory_max_wait_seconds={args.memory_max_wait_seconds}, "
        f"min_free_ram_gb={args.min_free_ram_gb}",
        flush=True,
    )
    print(
        f"[CONFIG] rice_diff_engine={args.rice_diff_engine}, "
        f"rice_diff_workers={args.rice_diff_workers}, "
        f"rice_diff_chunk_size={args.rice_diff_chunk_size}",
        flush=True,
    )
    if not _HAS_PSUTIL:
        print(
            "[CONFIG] WARNING: psutil not installed — memory monitoring disabled. "
            "Install with: pip install psutil",
            flush=True,
        )

    # ---- Shared kwargs for process_province_year ----
    process_kwargs = dict(
        output_root=output_root,
        grid_path=grid_path,
        building_grid_folder=building_grid_folder,
        water_grid_folder=water_grid_folder,
        canopy_grid_folder=canopy_grid_folder,
        limit_grids=args.limit_grids,
        debug=args.debug,
        workers=workers,
        max_ram_gb=max_ram_gb,
        use_doae_cache=args.doae_cache,
        force_cache_rebuild=args.force_cache_rebuild or args.force,
        memory_metric=args.memory_metric,
        memory_soft_ratio=args.memory_soft_ratio,
        memory_poll_seconds=args.memory_poll_seconds,
        memory_max_wait_seconds=args.memory_max_wait_seconds,
        min_free_ram_gb=args.min_free_ram_gb,
        rice_diff_engine=args.rice_diff_engine,
        rice_diff_workers=args.rice_diff_workers,
        rice_diff_chunk_size=args.rice_diff_chunk_size,
    )

    # ---- Build job list; check skip-existing ----
    successful = []
    skipped = []
    failed = []
    run_jobs = []

    all_jobs = [(p, y) for p in provinces for y in years]
    skip_check = args.skip_existing and not args.force

    for province, year in all_jobs:
        if skip_check:
            exists, output_fp = check_output_exists(province, year, output_root)
            if exists:
                if args.dry_run:
                    print(
                        f"[DRY-RUN] [SKIP] province={province} year={year} "
                        f"reason=output_exists path={output_fp}",
                        flush=True,
                    )
                else:
                    print(
                        f"[SKIP] province={province} year={year} "
                        f"reason=output_exists path={output_fp}",
                        flush=True,
                    )
                skipped.append((province, year, f"output_exists: {output_fp}"))
                continue
        if args.dry_run:
            print(f"[DRY-RUN] will run: province={province} year={year}", flush=True)
        run_jobs.append((province, year))

    if args.dry_run:
        print(
            f"\n[DRY-RUN] year={years[0] if len(years) == 1 else years} "
            f"total={len(all_jobs)} will_run={len(run_jobs)} skip={len(skipped)}",
            flush=True,
        )
        print("\n=== SUMMARY (DRY RUN) ===", flush=True)
        print(f"Would run:  {len(run_jobs)}")
        print(f"Would skip: {len(skipped)}")
        return

    tic()

    if use_province_parallel and province_workers and len(run_jobs) > 1:
        # ---- Province-level parallel execution ----
        log_dir = "/tmp/rnr2026_logs"
        os.makedirs(log_dir, exist_ok=True)
        batch_ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")

        worker_args = []
        for province, year in run_jobs:
            slug = _province_slug(province)
            log_path = os.path.join(log_dir, f"rnr_{year}_{slug}_{batch_ts}.log")
            worker_args.append((province, int(year), log_path, process_kwargs))

        print(
            f"[PARALLEL] submitting {len(worker_args)} province jobs "
            f"province_workers={province_workers}",
            flush=True,
        )

        with ProcessPoolExecutor(max_workers=province_workers) as pool:
            futures = {pool.submit(_run_province_year_worker, a): a for a in worker_args}
            try:
                for future in as_completed(futures):
                    meta = futures[future]
                    prov_name, yr, log_path = meta[0], meta[1], meta[2]
                    try:
                        p, y, status, detail, elapsed = future.result()
                        if status == "success":
                            print(
                                f"[SUCCESS] province={p} year={y} "
                                f"elapsed={elapsed:.0f}s output={detail}",
                                flush=True,
                            )
                            successful.append((p, str(y), detail))
                        elif status == "skip":
                            print(
                                f"[SKIP] province={p} year={y} reason={detail}",
                                flush=True,
                            )
                            skipped.append((p, str(y), detail))
                        else:
                            print(
                                f"[ERROR] province={p} year={y} "
                                f"elapsed={elapsed:.0f}s error={detail}",
                                flush=True,
                            )
                            print(f"  Log: {log_path}", flush=True)
                            failed.append((p, str(y), detail))
                            if args.fail_fast:
                                print("[FAIL-FAST] cancelling remaining jobs", flush=True)
                                for f in futures:
                                    f.cancel()
                                break
                    except Exception as exc:
                        print(
                            f"[ERROR] province={prov_name} year={yr} "
                            f"executor error: {exc}",
                            flush=True,
                        )
                        failed.append((prov_name, str(yr), str(exc)))
                        if args.fail_fast:
                            for f in futures:
                                f.cancel()
                            break
            except KeyboardInterrupt:
                print(
                    "\n[INTERRUPT] KeyboardInterrupt — shutting down province workers...",
                    flush=True,
                )
                try:
                    pool.shutdown(wait=False, cancel_futures=True)
                except TypeError:
                    pool.shutdown(wait=False)
                raise
    else:
        # ---- Sequential execution (original behaviour) ----
        for province, year in run_jobs:
            log("START", province, year)
            try:
                output_fp = process_province_year(
                    province=province,
                    year=year,
                    **process_kwargs,
                )
                log("SUCCESS", province, year, output=output_fp)
                successful.append((province, year, output_fp))
            except ValueError as exc:
                log("SKIP", province, year, reason=str(exc))
                skipped.append((province, year, str(exc)))
            except Exception as exc:
                log("ERROR", province, year, error=str(exc))
                if args.debug:
                    traceback.print_exc()
                failed.append((province, year, str(exc)))
            finally:
                cleanup_memory()
            if args.fail_fast and failed:
                print(
                    f"[FAIL-FAST] stopping after failure of {province}",
                    flush=True,
                )
                break

    tac()

    print("\n=== SUMMARY ===", flush=True)
    print(f"Successful: {len(successful)}")
    for p, y, fp in successful:
        print(f"  {p} {y} -> {fp}")
    print(f"Skipped:    {len(skipped)}")
    for p, y, reason in skipped:
        print(f"  {p} {y}: {reason}")
    print(f"Failed:     {len(failed)}")
    for p, y, err in failed:
        print(f"  {p} {y}: {err}")


if __name__ == "__main__":
    main()
