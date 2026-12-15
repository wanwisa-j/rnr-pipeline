import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
from shapely.geometry import Polygon, box


def make_output(path, year=2026, ids=(1, 2, 3)):
    """Synthetic engine output with the engine's exact schema (incl. empty Polygon for 'no part')."""
    rows = {
        "activity_id": [str(i) for i in ids],   # real engine output: activity_id is a string
        "project_year": [year] * len(ids),
        "predicted_rice_area": [10.0, 0.0, 4.5][: len(ids)],
        "predicted_nonrice_area": [1.0, 5.0, 0.5][: len(ids)],
        "probability_rice": [np.nan] * len(ids),
        "probability_nonrice": [np.nan] * len(ids),
        "geometry_rice": [box(100, 15, 100.001, 15.001), Polygon(), box(100.1, 15, 100.101, 15.001)][: len(ids)],
        "geometry_nonrice": [box(100.001, 15, 100.002, 15.001), box(100, 15.1, 100.001, 15.101), Polygon()][: len(ids)],
    }
    gdf = gpd.GeoDataFrame(pd.DataFrame(rows), geometry="geometry_rice", crs="EPSG:4326")
    gdf["geometry_nonrice"] = gpd.GeoSeries(rows["geometry_nonrice"], crs="EPSG:4326")   # real: geometry dtype
    gdf.to_parquet(path)
    return gdf


@pytest.fixture
def out_file(tmp_path):
    p = tmp_path / "rnr_kalasin_2026_filter0.25rai_grid_database.geoparquet"
    make_output(p)
    return p
