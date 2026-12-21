import sys

import pytest

from rnr_pipeline.config import Config
from rnr_pipeline.engine import (build_command, engine_output_path, guard_output_root, prepare_ndwi_root,
                                 run_province)
from rnr_pipeline.engines import get_engine, load_manifest, verify
from rnr_pipeline.naming import db_province_name, output_path, province_slug


def test_slug_matches_engine_convention():
    assert province_slug("Nakhon Ratchasima") == "nakhonratchasima"
    assert province_slug("Ang Thong") == "angthong"
    assert db_province_name("Amnat Charoen") == "AMNATCHAROEN"


def test_output_path_v1_and_v2_layouts():
    assert output_path("/x", "Kalasin", 2026).as_posix() == "/x/2026/rnr_kalasin_2026_filter0.25rai_grid_database.geoparquet"
    v2 = get_engine(engine_id="v2.0")
    assert v2.version_tag and engine_output_path(Config(output_root="/x"), v2, "Ang Thong", 2026).as_posix() == \
        f"/x/{v2.version_tag}/2026/rnr_angthong_2026_filter0.25rai_grid_database.geoparquet"
    assert engine_output_path(Config(output_root="/x"), get_engine(engine_id="v1.0"), "Ang Thong", 2026).as_posix() == \
        "/x/2026/rnr_angthong_2026_filter0.25rai_grid_database.geoparquet"


def test_manifest_hashes_match_verbatim_copies():
    m = load_manifest()
    assert m["active"] == "v2.5_local"
    for eid in m["engines"]:
        bad = [f for f in verify(get_engine(engine_id=eid, manifest=m)) if not f["ok"]]
        assert not bad, f"{eid}: edited/missing engine files {bad}"


def test_v2_dir_is_self_contained():
    e = get_engine(engine_id="v2.0")
    for dep in ("rnr_pw_apibuffer_water15pct_pond1rai_ndwiFebMedian3y.py", "rnr_processing.py", "rnr_processing_circle.py"):
        assert (e.dir / dep).exists(), f"{dep} must sit beside the entry script (it is imported by file name)"


def test_prod_and_owner_output_refused():
    for bad in ("/fs2/geodata/rnr", "/fs2/geodata/rnr/2026", "/fs2/angkanap/22_RNR_Pipeline/01_output"):
        with pytest.raises(PermissionError):
            guard_output_root(bad)
    with pytest.raises(PermissionError):
        run_province(Config(output_root="/fs2/angkanap/22_RNR_Pipeline/01_output"), "Ang Thong", 2026, dry_run=True)
    guard_output_root("/fs2/geodata/rnr", allow_prod=True)
    guard_output_root("/tmp/test-result")


def test_v2_command_maps_cli(tmp_path):
    cfg = Config(output_root=str(tmp_path), ndwi_root=str(tmp_path / "n"), workers=3)
    cmd = build_command(cfg, get_engine(engine_id="v2.0"), "Ang Thong", 2026)
    assert cmd[0] == sys.executable and cmd[1].endswith("_droplines.py")
    assert cmd[cmd.index("--province") + 1] == "Ang Thong" and cmd[cmd.index("--year") + 1] == "2026"
    assert cmd[cmd.index("--out-root") + 1] == str(tmp_path) and "--output-root" not in cmd
    assert cmd[cmd.index("--ndwi-years") + 1:cmd.index("--ndwi-years") + 4] == ["2022", "2023", "2024"]
    with pytest.raises(ValueError, match="limit-grids"):
        build_command(cfg, get_engine(engine_id="v2.0"), "Ang Thong", 2026, limit_grids=2)


def test_v1_command_still_supported(tmp_path):
    cmd = build_command(Config(output_root=str(tmp_path)), get_engine(engine_id="v1.0"), "Kalasin", 2026, limit_grids=2)
    assert "--provinces" in cmd and "--output-root" in cmd and "--limit-grids" in cmd


def test_dry_run_writes_nothing(tmp_path):
    cfg = Config(output_root=str(tmp_path), logs_dir=str(tmp_path / "logs"), ndwi_root=str(tmp_path / "n"))
    r = run_province(cfg, "Ang Thong", 2026, dry_run=True)
    assert r.status == "dry-run" and not (tmp_path / "2026").exists() and not (tmp_path / "n").exists()


def test_existing_output_not_overwritten(tmp_path):
    cfg = Config(output_root=str(tmp_path))
    out = engine_output_path(cfg, get_engine(cfg), "Ang Thong", 2026); out.parent.mkdir(parents=True); out.write_bytes(b"x")
    assert run_province(cfg, "Ang Thong", 2026).status == "exists" and out.read_bytes() == b"x"


def test_prepare_ndwi_root_overlay_is_writable_and_owner_store_untouched(tmp_path):
    src = tmp_path / "store"
    for y in (2022, 2023):
        g = src / str(y) / "grids"; g.mkdir(parents=True)
        (g / f"fid_1_ndwi_feb_median_{y}.tif").write_bytes(b"x"); (g / f"fid_1_ndwi_feb_median_{y}_nobs.tif").write_bytes(b"x")
    old = tmp_path / "root" / "2022"; old.parent.mkdir(); old.symlink_to(src / "2022")        # older whole-year symlink layout
    cfg = Config(ndwi_source=str(src), ndwi_root=str(tmp_path / "root"), ndwi_years=[2022, 2023, 2024])
    missing = prepare_ndwi_root(cfg); root = tmp_path / "root"
    assert missing == [str(src / "2024" / "grids")]                      # reported, not invented
    for y in (2022, 2023):
        d = root / str(y) / "grids"
        assert d.is_dir() and not d.is_symlink() and not (root / str(y)).is_symlink()
        assert (d / f"fid_1_ndwi_feb_median_{y}.tif").is_symlink() and (d / f"fid_1_ndwi_feb_median_{y}_nobs.tif").is_symlink()
    (root / "2022" / "grids" / "fid_9_ndwi_feb_median_2022.tif").write_bytes(b"new")   # a built grid lands in OUR dir
    assert not (src / "2022" / "grids" / "fid_9_ndwi_feb_median_2022.tif").exists()
    assert prepare_ndwi_root(cfg) == missing                              # idempotent
    assert (root / "_stack").is_dir() and not (root / "_stack").is_symlink()


def _load_safe_difference():
    """Extract safe_difference() from the v2.1_local entry script via ast (no rasterio/network imports needed)."""
    import ast
    import shapely
    e = get_engine(engine_id="v2.1_local")
    src = e.script.read_text()
    fn = next(n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "safe_difference")
    ns = {"shapely": shapely, "ROBUST_FALLBACKS": []}
    exec(compile(ast.Module([fn], []), "safe_difference", "exec"), ns)
    return ns["safe_difference"], ns["ROBUST_FALLBACKS"]


def test_v2_1_patch_is_the_only_difference_from_v2_0():
    v20, v21 = get_engine(engine_id="v2.0"), get_engine(engine_id="v2.1_local")
    import hashlib
    h = lambda e: {f: hashlib.sha256((e.dir / f).read_bytes()).hexdigest() for f in [x["file"] for x in e.files]}
    a, b = h(v20), h(v21)
    assert [f for f in a if a[f] != b[f]] == [v21.entry]                 # exactly one file differs
    assert (v21.dir / "PATCH.diff").exists() and v21.version_tag == v20.version_tag


def test_safe_difference_survives_geos_topology_exception():
    import shapely
    from shapely.geometry import Polygon, box
    sd, fallbacks = _load_safe_difference()
    ok = sd(box(0, 0, 2, 2), box(1, 1, 3, 3), "ok")                       # normal case: no fallback, exact result
    assert ok.area == pytest.approx(3.0) and fallbacks == []
    bow = Polygon([(0, 0), (2, 2), (2, 0), (0, 2)])                        # invalid: plain shapely.difference raises
    with pytest.raises(shapely.errors.GEOSException):
        shapely.difference(bow, box(0.5, 0.5, 1.5, 1.5))
    out = sd(bow, box(0.5, 0.5, 1.5, 1.5), "123")
    assert out.is_valid and not out.is_empty and fallbacks and fallbacks[0][0] == "123"


def _load_rice_difference(engine_id):
    import importlib.util
    e = get_engine(engine_id=engine_id)
    spec = importlib.util.spec_from_file_location(f"_rp_{engine_id.replace('.', '_')}", e.dir / "rnr_processing.py")
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m.rice_difference_strtree_vectorized


def test_v2_2_rice_difference_equals_v1_0_on_random_geometry():
    """Same set operation, different evaluation order: compare areas and symmetric difference per parcel."""
    import geopandas as gpd
    import numpy as np
    from shapely.geometry import box, Point
    old, new = _load_rice_difference("v1.0"), _load_rice_difference("v2.2_local")
    rng = np.random.default_rng(7)
    parcels = [box(x, y, x + rng.uniform(.002, .01), y + rng.uniform(.002, .01))
               for x, y in zip(rng.uniform(100, 100.1, 400), rng.uniform(15, 15.1, 400))]
    base = gpd.GeoDataFrame({"activity_id": [str(i) for i in range(400)], "doae_area": [1.0] * 400},
                            geometry=parcels, crs="EPSG:4326")
    def mask(n, r):
        g = [Point(x, y).buffer(rng.uniform(.0005, r)) for x, y in zip(rng.uniform(100, 100.1, n), rng.uniform(15, 15.1, n))]
        from shapely.ops import unary_union
        return unary_union(g)                                            # one big union per "grid", like the engine
    masks = gpd.GeoDataFrame(geometry=[mask(60, .002), mask(60, .003), mask(30, .004)], crs="EPSG:4326")  # overlapping masks
    a, b = old(base, masks), new(base, masks)
    assert list(a.activity_id) == list(b.activity_id)                    # same parcels survive, same order
    sym = [x.symmetric_difference(y).area for x, y in zip(a.geometry, b.geometry)]
    assert max(sym) < 1e-12 and abs(a.geometry.area.sum() - b.geometry.area.sum()) < 1e-12
    assert 0 < a.geometry.area.sum() < base.geometry.area.sum()          # masks really removed something


def test_v2_2_rice_difference_handles_no_masks_and_no_overlap():
    import geopandas as gpd
    from shapely.geometry import box
    new = _load_rice_difference("v2.2_local")
    base = gpd.GeoDataFrame({"activity_id": ["1", "2"], "doae_area": [1.0, 1.0]},
                            geometry=[box(0, 0, 1, 1), box(5, 5, 6, 6)], crs="EPSG:4326")
    far = gpd.GeoDataFrame(geometry=[box(50, 50, 51, 51)], crs="EPSG:4326")
    empty = gpd.GeoDataFrame({"geometry": []}, geometry="geometry", crs="EPSG:4326")
    assert new(base, far).geometry.area.sum() == pytest.approx(2.0)
    assert new(base, empty).geometry.area.sum() == pytest.approx(2.0)


def _load_repair_invalid():
    """repair_invalid() of the v2.4_local entry script, extracted with ast (no rasterio / network imports needed)."""
    import ast
    import numpy as np
    import shapely
    e = get_engine(Config(engine="v2.4_local"))
    tree = ast.parse((e.dir / e.entry).read_text())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "repair_invalid")
    class _RP:
        @staticmethod
        def _to_polygon_geom(g):
            if g is None or g.is_empty:
                return None
            if g.geom_type in ("Polygon", "MultiPolygon"):
                return g
            polys = [p for p in getattr(g, "geoms", []) if p.geom_type in ("Polygon", "MultiPolygon")]
            return shapely.union_all(polys) if polys else None
    ns = {"np": np, "shapely": shapely, "rp": _RP, "REPAIRED_INVALID": []}
    exec(compile(ast.Module([fn], []), "repair", "exec"), ns)
    return ns["repair_invalid"], ns["REPAIRED_INVALID"]


def test_v2_4_repairs_only_the_invalid_output_geometries():
    import shapely
    from shapely.geometry import Polygon, box
    repair, log = _load_repair_invalid()
    good = box(0, 0, 1, 1)
    bowtie = Polygon([(0, 0), (2, 2), (2, 0), (0, 2), (0, 0)])         # self-intersecting: not valid
    assert not bowtie.is_valid
    empty = Polygon()
    out = repair([good, bowtie, empty], ["a", "b", "c"], "geometry_rice", empty)
    assert out[0].equals(good) and out[2].is_empty                     # valid and empty ones are untouched
    assert shapely.is_valid(out).all() and not out[1].is_empty and out[1].geom_type in ("Polygon", "MultiPolygon")
    assert log == [("b", "geometry_rice")]                             # only the repaired id is listed


def test_v2_4_keeps_the_state_family_and_output_name_of_v2_0():
    v20, v24 = get_engine(Config(engine="v2.0")), get_engine(Config(engine="v2.4_local"))
    assert v24.version_tag == v20.version_tag and v24.supports_only_ids
    assert (v24.dir / "PATCH_valid_output_vs_v2.3.diff").exists()


def _load_rice_frame():
    """rice_frame() of the v2.5_local entry script, extracted with ast (no rasterio / network imports needed)."""
    import ast
    import pandas as pd
    e = get_engine(Config(engine="v2.5_local"))
    tree = ast.parse((e.dir / e.entry).read_text())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "rice_frame")
    ns = {"pd": pd}
    exec(compile(ast.Module([fn], []), "rice_frame", "exec"), ns)
    return ns["rice_frame"]


def test_v2_5_a_run_whose_parcels_are_all_masked_has_an_empty_rice_set_and_does_not_crash():
    import geopandas as gpd
    import pandas as pd
    from shapely.geometry import box
    rice_frame = _load_rice_frame()
    buf = pd.DataFrame({"activity_id": ["b1"], "geometry": [box(0, 0, 1, 1)], "doae_area": [1.0]})
    # what the engine really had on 2026-12-18: rice difference gave 0 rows -> an empty frame WITHOUT the columns
    no_cols = gpd.GeoDataFrame()
    assert list(rice_frame(no_cols, buf).activity_id) == ["b1"]                          # buffers alone
    assert list(rice_frame(no_cols, buf.iloc[0:0]).columns) == ["activity_id", "geometry"]  # nothing at all: empty, but with columns
    assert len(rice_frame(no_cols, buf.iloc[0:0])) == 0
    parcel = gpd.GeoDataFrame({"activity_id": ["p1"], "geometry": [box(2, 2, 3, 3)], "extra": [1]}, geometry="geometry")
    assert sorted(rice_frame(parcel, buf).activity_id) == ["b1", "p1"]                    # the normal case is unchanged
    assert rice_frame(None, parcel).shape == (1, 2)


def test_v2_5_keeps_the_state_family_and_is_the_active_engine():
    v20, v25 = get_engine(Config(engine="v2.0")), get_engine(Config(engine="v2.5_local"))
    assert v25.version_tag == v20.version_tag and v25.supports_only_ids and (v25.dir / "PATCH_empty_rice_vs_v2.4.diff").exists()
    assert get_engine(Config()).id == "v2.5_local"
