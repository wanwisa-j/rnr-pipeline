"""Province / output naming. Must match the engine (_province_slug, output_name)."""
from __future__ import annotations

from pathlib import Path

ENGINE_TAG = "filter0.25rai"   # part of the engine's output filename (both v1 and v2)


def province_slug(province: str) -> str:
    """Slug used by the engine in output filenames: 'Nakhon Ratchasima' -> 'nakhonratchasima'."""
    return province.lower().replace("_", "").replace(" ", "")


def db_province_name(province: str) -> str:
    """Upper-case slug (AMNATCHAROEN) — drought_* convention; NOT stored in rice_insurance.rnr (key has no province)."""
    return province_slug(province).upper()


def output_path(output_root: str | Path, province: str, year: int, subdir: str | None = None) -> Path:
    """<root>/[<subdir>/]<year>/rnr_<slug>_<year>_filter0.25rai_grid_database.geoparquet
    v1 writes straight under <root>; v2 writes under <root>/<version_tag>/."""
    base = Path(output_root) / subdir if subdir else Path(output_root)
    return base / str(year) / f"rnr_{province_slug(province)}_{year}_{ENGINE_TAG}_grid_database.geoparquet"
