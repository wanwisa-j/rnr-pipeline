"""Validate an engine output geoparquet before it is trusted or synced."""
from __future__ import annotations

import geopandas as gpd
import shapely

REQUIRED = ["activity_id", "project_year", "predicted_rice_area", "predicted_nonrice_area",
            "probability_rice", "probability_nonrice", "geometry_rice", "geometry_nonrice"]
POLY = {"Polygon", "MultiPolygon"}


class ValidationError(ValueError):
    pass


def read_output(path) -> gpd.GeoDataFrame:
    return gpd.read_parquet(path)


def validate_frame(gdf, year: int) -> dict:
    """Return summary stats; raise ValidationError listing every problem found."""
    problems = []
    missing = [c for c in REQUIRED if c not in gdf.columns]
    if missing:
        raise ValidationError(f"missing columns: {missing}")
    if gdf["activity_id"].isna().any():
        problems.append("null activity_id")
    elif not gdf["activity_id"].astype(str).str.fullmatch(r"\d+").all():
        problems.append("non-numeric activity_id (DB column is BIGINT)")
    if gdf["activity_id"].duplicated().any():
        problems.append(f"{int(gdf['activity_id'].duplicated().sum())} duplicate activity_id")
    if (gdf["project_year"].astype(int) != int(year)).any():
        problems.append(f"project_year != {year}")
    for c in ("predicted_rice_area", "predicted_nonrice_area"):
        if gdf[c].isna().any() or (gdf[c] < 0).any():
            problems.append(f"{c} has null/negative values")
    for c in ("geometry_rice", "geometry_nonrice"):
        bad = gdf[c].map(lambda g: g is not None and not g.is_empty and g.geom_type not in POLY).sum()
        if bad:
            problems.append(f"{int(bad)} non-polygon geometries in {c}")
    if problems:
        raise ValidationError("; ".join(problems))
    # Validity is REPORTED, not enforced: PostGIS accepts invalid geometry, but the common-db API (PUT rnr)
    # rejects it ("never repaired"), and an invalid polygon breaks st_* functions downstream.
    inval = {c: int((~shapely.is_valid(gdf[c].values[~shapely.is_empty(gdf[c].values)])).sum())
             for c in ("geometry_rice", "geometry_nonrice")}
    return {
        "invalid_geometry_rice": inval["geometry_rice"], "invalid_geometry_nonrice": inval["geometry_nonrice"],
        "rows": int(len(gdf)),
        "rice_rai": float(gdf["predicted_rice_area"].sum()),
        "nonrice_rai": float(gdf["predicted_nonrice_area"].sum()),
    }
