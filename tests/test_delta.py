import datetime as dt_mod
import json
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import sqlalchemy as sa
from shapely.geometry import Polygon, box, mapping

from conftest import make_output
from rnr_pipeline import delta
from rnr_pipeline.config import Config
from rnr_pipeline.db import create_all, make_engine
from rnr_pipeline.engine import RunResult, engine_output_path
from rnr_pipeline.engines import get_engine
from rnr_pipeline.tables import rnr


def reg(rows):
    return pd.DataFrame(rows, columns=["activity_id", "geometry_type", "geom_hash"])


def st(rows, family="F"):
    d = pd.DataFrame(rows, columns=["activity_id", "geometry_type", "geom_hash"])
    d["in_output"] = True; d["family"] = family; d["processed_at"] = "t"
    return d


# ---------------------------------------------------------------- the rule
def test_classify_new_changed_removed_unchanged():
    state = st([("1", "parcel", "a"), ("2", "buffer", "b"), ("3", "parcel", "c"), ("4", "parcel", "d")])
    registry = reg([("1", "parcel", "a"),          # unchanged
                    ("2", "buffer", "B2"),         # buffer resized -> changed
                    ("3", "buffer", "c"),          # same outline hash but parcel -> buffer: changed
                    ("5", "parcel", "e")])         # new
    p = delta.classify(registry, state, "F")                                   # 4 is gone from the registry
    assert (p.new, p.changed, p.removed, p.unchanged) == (["5"], ["2", "3"], ["4"], 1)
    assert p.todo == ["2", "3", "5"] and not p.full_rebuild


def test_no_state_or_other_engine_family_means_full_run():
    registry = reg([("1", "parcel", "a"), ("2", "buffer", "b")])
    assert delta.classify(registry, None, "F").full_rebuild
    p = delta.classify(registry, st([("1", "parcel", "a")], family="OLD"), "F")
    assert p.full_rebuild and p.todo == ["1", "2"] and "engine family changed" in p.reason


def test_geom_hash_ignores_vertex_order_but_sees_a_real_change():
    a = box(0, 0, 1, 1)
    b = Polygon([(1, 1), (1, 0), (0, 0), (0, 1), (1, 1)])                      # same square, other start vertex/direction
    assert delta.geom_hash(a) == delta.geom_hash(b)
    assert delta.geom_hash(a) != delta.geom_hash(box(0, 0, 1, 1.0001))


def test_update_state_replaces_processed_drops_removed_and_flags_engine_dropped():
    state = st([("1", "parcel", "a"), ("2", "parcel", "b"), ("3", "parcel", "c")])
    registry = reg([("1", "parcel", "a"), ("2", "parcel", "B"), ("9", "parcel", "z")])
    new = delta.update_state(state, registry, processed={"2", "9"}, removed={"3"}, in_output={"2"}, family="F", ts="T2")
    got = new.set_index("activity_id")
    assert set(got.index) == {"1", "2", "9"}                                  # 3 left the registry
    assert got.loc["2", "geom_hash"] == "B" and got.loc["2", "processed_at"] == "T2"
    assert bool(got.loc["9", "in_output"]) is False                           # the engine dropped it: not requeued forever
    assert got.loc["1", "processed_at"] == "t"                                # untouched


def test_registry_fetch_parses_geojson_and_hashes(monkeypatch):
    def feat(aid, g): return {"type": "Feature", "properties": {"activity_id": aid}, "geometry": mapping(g)}
    payloads = {"parcel": {"features": [feat(1, box(0, 0, 1, 1)), {"type": "Feature", "properties": {"activity_id": 9}, "geometry": None}]},
                "buffer": {"data": {"features": [feat("2", box(5, 5, 6, 6))]}}}

    class R:
        def __init__(self, d): self.d = json.dumps(d).encode()
        def read(self): return self.d
        def __enter__(self): return self
        def __exit__(self, *a): pass

    def opener(url, timeout=None):
        return R(payloads["parcel" if "geometry_type=parcel" in url else "buffer"])
    df = delta.fetch_registry("X", 2026, base="http://h", opener=opener)
    assert sorted(df.activity_id) == ["1", "2"] and set(df.geometry_type) == {"parcel", "buffer"}
    payloads["buffer"]["data"]["features"].append(feat("1", box(0, 0, 1, 1)))
    with pytest.raises(ValueError, match="both the parcel and the buffer"):
        delta.fetch_registry("X", 2026, base="http://h", opener=opener)


# ---------------------------------------------------------------- state bootstrap from an existing run
def _cache(root, slug, year, gt, ids, geoms):
    d = Path(root) / "_cache_doae"; d.mkdir(parents=True, exist_ok=True)
    gpd.GeoDataFrame({"activity_id": ids}, geometry=geoms, crs=4326).to_parquet(d / f"{slug}_{year}_{gt}_aid_geom.parquet")


def test_bootstrap_state_from_output_and_cache(tmp_path):
    out = tmp_path / "out.geoparquet"; make_output(out, ids=(1, 2))
    _cache(tmp_path, "x", 2026, "parcel", ["1"], [box(0, 0, 1, 1)])
    _cache(tmp_path, "x", 2026, "buffer", ["2", "3"], [box(2, 2, 3, 3), box(4, 4, 5, 5)])
    s = delta.bootstrap_state(out, tmp_path / "_cache_doae", "X", 2026, "F")
    g = s.set_index("activity_id")
    assert set(g.index) == {"1", "2", "3"} and g.loc["2", "geometry_type"] == "buffer"
    assert bool(g.loc["3", "in_output"]) is False                              # in the registry but not in the output
    assert g.loc["1", "geom_hash"] == delta.geom_hash(box(0, 0, 1, 1))
    assert delta.bootstrap_state(tmp_path / "nope", tmp_path / "_cache_doae", "X", 2026, "F") is None
    _cache(tmp_path, "y", 2026, "parcel", ["1"], [box(0, 0, 1, 1)])           # buffer cache missing -> cannot certify
    assert delta.bootstrap_state(out, tmp_path / "_cache_doae", "Y", 2026, "F") is None


# ---------------------------------------------------------------- merge
def test_merge_outputs_drops_changed_keeps_rest_and_adds_delta(tmp_path):
    old = tmp_path / "old.geoparquet"; make_output(old, ids=(1, 2, 3))
    new = tmp_path / "new.geoparquet"; g = make_output(new, ids=(2, 7)); g.loc[0, "predicted_rice_area"] = 99.0; g.to_parquet(new)
    m = delta.merge_outputs(old, new, drop_ids={"2", "3"}, out_tmp=tmp_path / "m.tmp")
    r = gpd.read_parquet(m).set_index("activity_id")
    assert sorted(r.index) == ["1", "2", "7"] and r.loc["2", "predicted_rice_area"] == 99.0   # 3 removed, 2 replaced
    assert r.geometry_nonrice.dtype.name == "geometry" and r.crs.to_epsg() == 4326


# ---------------------------------------------------------------- the whole province-year, engine faked
def _cfg(tmp_path):
    return Config(output_root=str(tmp_path / "out"), logs_dir=str(tmp_path / "logs"), ndwi_root=str(tmp_path / "n"), engine="v2.3_local")


def _fake_exec(made):
    def execute(dcfg, engine, province, year, cmd, out, budget, rows, jobs, kind="full", tag=""):
        ids = None
        if "--only-ids" in cmd:
            ids = Path(cmd[cmd.index("--only-ids") + 1]).read_text().split()
        use = ids if ids is not None else made["all_ids"]
        out.parent.mkdir(parents=True, exist_ok=True)
        g = make_output(out, ids=tuple(int(i) for i in use if i in made["engine_keeps"]))
        g["predicted_rice_area"] = 50.0                                            # marks "computed by this run"
        g.to_parquet(out)
        made["calls"].append((kind, list(use)))
        return RunResult(province, year, "success", str(out), None, "")
    return execute


def test_run_delta_end_to_end_with_fake_engine(tmp_path):
    cfg = _cfg(tmp_path); engine = get_engine(cfg)
    main = engine_output_path(cfg, engine, "Ang Thong", 2026)
    main.parent.mkdir(parents=True); make_output(main, ids=(1, 2, 3))              # a previous run: plots 1,2,3
    _cache(cfg.output_root, "angthong", 2026, "parcel", ["1", "2"], [box(0, 0, 1, 1), box(1, 1, 2, 2)])
    _cache(cfg.output_root, "angthong", 2026, "buffer", ["3"], [box(3, 3, 4, 4)])
    # registry now: 1 unchanged, 2 moved, 3 gone, 4 new
    registry = reg([("1", "parcel", delta.geom_hash(box(0, 0, 1, 1))), ("2", "parcel", "MOVED"), ("4", "parcel", "N")])
    made = {"calls": [], "all_ids": ["1", "2", "4"], "engine_keeps": {"1", "2", "3", "4"}}
    r = delta.run_delta(cfg, "Ang Thong", 2026, fetch=lambda p, y: registry, execute=_fake_exec(made))
    assert r["status"] == "success" and (r["new"], r["changed"], r["removed"], r["unchanged"]) == (1, 1, 1, 1)
    assert made["calls"] == [("delta", ["2", "4"])]                                 # ONLY the new + changed plots ran
    out = gpd.read_parquet(main).set_index("activity_id")
    assert sorted(out.index) == ["1", "2", "4"]                                     # 3 removed with the registry
    assert out.loc["2", "predicted_rice_area"] == 50.0 and out.loc["4", "predicted_rice_area"] == 50.0
    assert out.loc["1", "predicted_rice_area"] == 10.0                              # untouched plot kept as it was
    s = delta.load_state(delta.state_path(cfg.output_root, 2026, "Ang Thong")).set_index("activity_id")
    assert sorted(s.index) == ["1", "2", "4"] and s.loc["2", "geom_hash"] == "MOVED"
    # the next day nothing changed -> no engine run at all
    made["calls"].clear()
    r2 = delta.run_delta(cfg, "Ang Thong", 2026, fetch=lambda p, y: registry, execute=_fake_exec(made))
    assert r2["status"] == "unchanged" and made["calls"] == []
    assert not list(Path(cfg.output_root, "_delta").glob("*"))                      # temp folder cleaned up


def test_run_delta_plan_only_writes_no_state_and_runs_nothing(tmp_path):
    cfg = _cfg(tmp_path)
    made = {"calls": [], "all_ids": [], "engine_keeps": set()}
    registry = reg([("1", "parcel", "a")])
    r = delta.run_delta(cfg, "Ang Thong", 2026, plan_only=True, fetch=lambda p, y: registry, execute=_fake_exec(made))
    assert r["status"] == "planned" and r["full_rebuild"] and made["calls"] == []
    assert not delta.state_path(cfg.output_root, 2026, "Ang Thong").exists()
    assert json.loads(Path(r["plan_file"]).read_text())["new_ids"] == ["1"]


def test_run_delta_failed_engine_leaves_output_and_state_untouched(tmp_path):
    cfg = _cfg(tmp_path); engine = get_engine(cfg)
    main = engine_output_path(cfg, engine, "Ang Thong", 2026); main.parent.mkdir(parents=True); make_output(main, ids=(1,))
    before = main.read_bytes()
    _cache(cfg.output_root, "angthong", 2026, "parcel", ["1"], [box(0, 0, 1, 1)])
    _cache(cfg.output_root, "angthong", 2026, "buffer", [], [])
    registry = reg([("1", "parcel", delta.geom_hash(box(0, 0, 1, 1))), ("2", "parcel", "N")])
    boom = lambda *a, **k: RunResult("Ang Thong", 2026, "failed", None, "log", "timeout")
    r = delta.run_delta(cfg, "Ang Thong", 2026, fetch=lambda p, y: registry, execute=boom)
    assert r["status"] == "failed" and main.read_bytes() == before
    assert not delta.state_path(cfg.output_root, 2026, "Ang Thong").exists()      # nothing recorded as processed


def test_run_delta_leaves_removed_rows_in_the_db(tmp_path):
    """Decision: rows of plots that left the registry stay in rnr (flood filters by the registry); only our output drops them."""
    cfg = _cfg(tmp_path); engine = get_engine(cfg)
    main = engine_output_path(cfg, engine, "Ang Thong", 2026); main.parent.mkdir(parents=True); make_output(main, ids=(1, 2, 3))
    _cache(cfg.output_root, "angthong", 2026, "parcel", ["1", "2", "3"], [box(i, i, i + 1, i + 1) for i in range(3)])
    _cache(cfg.output_root, "angthong", 2026, "buffer", [], [])
    eng = make_engine("sqlite://"); create_all(eng)
    from rnr_pipeline.sync import sync_file
    sync_file(eng, main, 2026, apply=True)                                           # DB already holds 1,2,3
    registry = reg([("1", "parcel", delta.geom_hash(box(0, 0, 1, 1))), ("2", "parcel", delta.geom_hash(box(1, 1, 2, 2)))])
    made = {"calls": [], "all_ids": [], "engine_keeps": set()}
    r = delta.run_delta(cfg, "Ang Thong", 2026, db=eng, apply_db=True, fetch=lambda p, y: registry, execute=_fake_exec(made))
    assert r["status"] == "success" and r["removed"] == 1 and made["calls"] == []
    assert sorted(gpd.read_parquet(main).activity_id) == ["1", "2"]                   # our output follows the registry
    with eng.connect() as c:
        ids = sorted(x for (x,) in c.execute(sa.select(rnr.c.activity_id)))
    assert ids == ["1", "2", "3"]                                                     # the rnr row of 3 is left alone


def test_delta_needs_an_engine_with_only_ids():
    with pytest.raises(ValueError, match="only-ids"):
        delta.run_delta(Config(engine="v2.0"), "X", 2026, fetch=lambda p, y: reg([]))


def test_ledger_appends_one_line_per_result_and_never_raises(tmp_path):
    from rnr_pipeline import ledger
    n = ledger.append(tmp_path, "delta", "v2.3_local", [{"province": "A", "year": 2026, "status": "planned", "new": 1, "new_ids": ["x"]},
                                                         {"province": "B", "year": 2026, "status": "failed", "detail": "boom"}])
    assert n == 2
    rows = [json.loads(x) for x in ledger.ledger_path(tmp_path).read_text().splitlines()]
    assert rows[0]["engine"] == "v2.3_local" and rows[0]["new"] == 1 and "new_ids" not in rows[0] and rows[1]["detail"] == "boom"
    blocked = tmp_path / "f"; blocked.write_text("x")
    assert ledger.append(blocked, "run", "e", [{"province": "A"}]) == 0


def test_shipped_config_loads_and_defaults_stay_inside_the_project():
    from rnr_pipeline.config import PROJECT_ROOT, load_config
    cfg = load_config()
    assert cfg.engine == "v2.4_local"
    assert cfg.output_root == str(PROJECT_ROOT / "test-result") and cfg.logs_dir == str(PROJECT_ROOT / "logs")
    assert cfg.ndwi_root == str(PROJECT_ROOT / "data" / "ndwi_root")


def test_config_sections_holding_only_comments_are_fine(tmp_path):
    from rnr_pipeline.config import load_config
    f = tmp_path / "c.yaml"; f.write_text("year: 2027\noutputs:\n  # nothing\nndwi:\nrun:\n")
    assert load_config(f).year == 2027


def test_a_blocked_db_sync_is_not_forgotten(tmp_path, monkeypatch):
    """The state says 'processed' once the OUTPUT is updated; the DB hand-over is tracked separately."""
    cfg = _cfg(tmp_path); engine = get_engine(cfg)
    main = engine_output_path(cfg, engine, "Ang Thong", 2026); main.parent.mkdir(parents=True); make_output(main, ids=(1, 2, 3))
    _cache(cfg.output_root, "angthong", 2026, "parcel", ["1", "2", "3"], [box(i, i, i + 1, i + 1) for i in range(3)])
    _cache(cfg.output_root, "angthong", 2026, "buffer", [], [])
    h = lambda i: delta.geom_hash(box(i, i, i + 1, i + 1))
    registry = reg([("1", "parcel", h(0)), ("2", "parcel", "MOVED"), ("4", "parcel", "N")])     # 2 changed, 3 removed, 4 new
    made = {"calls": [], "all_ids": ["1", "2", "4"], "engine_keeps": {"1", "2", "3", "4"}}
    sent = []

    def fake_sync(db, path, year, *, apply, only_ids=None, delete_ids=None, **kw):
        if not apply:
            return {"applied": False}
        if sent == [] and made.get("block"):
            raise PermissionError("gate closed")
        sent.append((sorted(only_ids), sorted(delete_ids)))
        return {"applied": True}
    monkeypatch.setattr(delta, "sync_file", fake_sync)
    made["block"] = True
    r = delta.run_delta(cfg, "Ang Thong", 2026, db=object(), apply_db=True, fetch=lambda p, y: registry, execute=_fake_exec(made))
    assert r["status"] == "failed" and "gate closed" in r["detail"] and r["db_pending"] == 2     # 2, 4 to upsert; 3 is never deleted
    sp = delta.state_path(cfg.output_root, 2026, "Ang Thong")
    assert delta.load_state(sp) is not None and sorted(gpd.read_parquet(main).activity_id) == ["1", "2", "4"]
    # nothing changed in the registry any more, the gate is open now: the pending ids still reach the DB
    made["block"] = False; made["calls"].clear()
    r2 = delta.run_delta(cfg, "Ang Thong", 2026, db=object(), apply_db=True, fetch=lambda p, y: registry, execute=_fake_exec(made))
    assert r2["status"] == "unchanged" and made["calls"] == [] and sent == [(["2", "4"], [])]
    assert not delta.pending_path(sp).exists()
    r3 = delta.run_delta(cfg, "Ang Thong", 2026, db=object(), apply_db=True, fetch=lambda p, y: registry, execute=_fake_exec(made))
    assert r3["status"] == "unchanged" and len(sent) == 1                                        # and only once


def test_a_file_only_run_leaves_the_db_work_pending(tmp_path):
    cfg = _cfg(tmp_path); engine = get_engine(cfg)
    main = engine_output_path(cfg, engine, "Ang Thong", 2026); main.parent.mkdir(parents=True); make_output(main, ids=(1,))
    _cache(cfg.output_root, "angthong", 2026, "parcel", ["1"], [box(0, 0, 1, 1)]); _cache(cfg.output_root, "angthong", 2026, "buffer", [], [])
    registry = reg([("1", "parcel", delta.geom_hash(box(0, 0, 1, 1))), ("2", "parcel", "N")])
    made = {"calls": [], "all_ids": ["1", "2"], "engine_keeps": {"1", "2"}}
    r = delta.run_delta(cfg, "Ang Thong", 2026, fetch=lambda p, y: registry, execute=_fake_exec(made))
    assert r["status"] == "success"
    assert delta.load_pending(delta.state_path(cfg.output_root, 2026, "Ang Thong"))["upsert"] == {"2"}


def test_province_list_falls_back_to_the_newest_earlier_export(monkeypatch, capsys):
    from rnr_pipeline import cli
    seen = {2025: ["Ang Thong", "Phuket"], 2024: ["Ang Thong"]}
    monkeypatch.setattr(cli, "discover_provinces", lambda d, y, cfg=None: seen.get(y, []))
    assert cli.discover_provinces_with_fallback("d", 2027, None) == ["Ang Thong", "Phuket"]
    assert "using 2025" in capsys.readouterr().err
    assert cli.discover_provinces_with_fallback("d", 2025, None) == ["Ang Thong", "Phuket"]
    monkeypatch.setattr(cli, "discover_provinces", lambda d, y, cfg=None: [])
    with pytest.raises(SystemExit, match="no provinces found"):
        cli.discover_provinces_with_fallback("d", 2027, None)


# ---------------------------------------------------------------- fingerprint read (2026-12-16)
def fpreg(rows):
    """registry from the fingerprint read: (id, type, area, clng, clat)"""
    return pd.DataFrame(rows, columns=["activity_id", "geometry_type", "fp_area", "fp_clng", "fp_clat"])


def fpst(rows, family="F"):
    d = pd.DataFrame(rows, columns=["activity_id", "geometry_type", "fp_area", "fp_clng", "fp_clat"])
    d["geom_hash"] = "h"; d["in_output"] = True; d["family"] = family; d["processed_at"] = "t"
    return d


def test_classify_by_fingerprint_sees_area_centroid_and_type_changes():
    state = fpst([("1", "parcel", 1e-6, 100.0, 10.0), ("2", "buffer", 4e-7, 99.0, 9.0), ("3", "parcel", 2e-6, 98.0, 8.0),
                  ("4", "parcel", 3e-6, 97.0, 7.0), ("5", "buffer", 1e-7, 96.0, 6.0)])
    registry = fpreg([("1", "parcel", 1e-6 * (1 + 1e-12), 100.0 + 1e-12, 10.0),     # float noise: unchanged
                      ("2", "buffer", 1.2e-7, 99.0, 9.0),                            # buffer resized: area moved
                      ("3", "parcel", 2e-6, 98.0, 8.001),                            # same area, centroid moved
                      ("4", "buffer", 3e-6, 97.0, 7.0),                              # parcel -> buffer
                      ("6", "parcel", 5e-6, 95.0, 5.0)])                             # new; 5 left the registry
    p = delta.classify(registry, state, "F")
    assert (p.new, p.changed, p.removed, p.unchanged) == (["6"], ["2", "3", "4"], ["5"], 1)
    assert "fingerprint" in p.reason


def test_a_state_row_without_fingerprint_counts_as_changed_not_silently_unchanged():
    state = fpst([("1", "parcel", np.nan, np.nan, np.nan)])
    p = delta.classify(fpreg([("1", "parcel", 1e-6, 100.0, 10.0)]), state, "F")
    assert p.changed == ["1"]


def test_seed_fingerprints_fills_only_unchanged_rows():
    state = fpst([("1", "parcel", np.nan, np.nan, np.nan), ("2", "parcel", np.nan, np.nan, np.nan),
                  ("3", "parcel", 9e-6, 1.0, 1.0)])
    registry = reg([("1", "parcel", "h"), ("2", "parcel", "CHANGED"), ("3", "parcel", "h")]).merge(
        fpreg([("1", "parcel", 1e-6, 100.0, 10.0), ("2", "parcel", 2e-6, 101.0, 11.0), ("3", "parcel", 7e-6, 5.0, 5.0)])
        [["activity_id", "fp_area", "fp_clng", "fp_clat"]], on="activity_id")
    plan = delta.classify(registry, state, "F")
    assert plan.changed == ["2"]
    out, filled = delta.seed_fingerprints(state, registry, plan)
    got = out.set_index("activity_id")
    assert filled and got.loc["1", "fp_area"] == 1e-6 and np.isnan(got.loc["2", "fp_area"]) and got.loc["3", "fp_area"] == 9e-6


class FakeSearch:
    """common_db_client.CommonDbClient.search() double: serves fields-only rows or geometry rows."""
    def __init__(self, rows): self.rows, self.calls = rows, []

    def search(self, resource, filter=None, *, fields=None, page_size=10000):
        self.calls.append((resource, dict(filter or {}), list(fields or [])))
        ids = set((filter or {}).get("activity_ids") or [r["activity_id"] for r in self.rows])
        for r in self.rows:
            if r["activity_id"] in ids:
                yield {k: v for k, v in r.items() if fields is None or k in fields}


def _ewkb(g):
    import shapely
    return shapely.to_wkb(shapely.set_srid(g, 4326), hex=True, include_srid=True)


def test_fetch_fingerprints_uses_the_thai_name_and_normalises():
    c = FakeSearch([{"activity_id": "1", "geometry_type": "parcel", "area": 1e-6, "centroid_lng": 98.0, "centroid_lat": 9.0},
                    {"activity_id": "2", "geometry_type": None, "area": 2e-6, "centroid_lng": 98.1, "centroid_lat": 9.1},
                    {"activity_id": "3", "geometry_type": "parcel", "area": None, "centroid_lng": None, "centroid_lat": None}])
    df = delta.fetch_fingerprints("Ranong", 2026, client=c)
    assert c.calls[0][1] == {"year_ad": "2026", "province_name": "ระนอง"}
    assert list(df.activity_id) == ["1", "2"] and list(df.geometry_type) == ["parcel", "buffer"]     # no shape dropped; not parcel = buffer
    assert set(delta.FP_COLS) <= set(df.columns)
    dup = FakeSearch([{"activity_id": "1", "geometry_type": "parcel", "area": 1.0, "centroid_lng": 1.0, "centroid_lat": 1.0}] * 2)
    with pytest.raises(ValueError, match="more than once"):
        delta.fetch_fingerprints("Ranong", 2026, client=dup)


def test_fetch_geometries_decodes_rounds_and_chunks():
    g = box(98.123456789012, 9.123456789012, 98.2, 9.2)
    c = FakeSearch([{"activity_id": str(i), "geometry_type": "buffer" if i else "parcel", "geom": _ewkb(g)} for i in range(5)])
    df = delta.fetch_geometries("Ranong", 2026, ["0", "1", "2", "3"], client=c, chunk=3)
    assert [len(call[1]["activity_ids"]) for call in c.calls] == [3, 1]                 # chunked by ids
    assert sorted(df.activity_id) == ["0", "1", "2", "3"] and df.set_index("activity_id").loc["0", "geometry_type"] == "parcel"
    x0 = df.geometry.iloc[0].bounds[0]
    assert x0 == round(98.123456789012, 9)                                                # rounded like the stream's GeoJSON


def test_engine_cache_holds_only_the_requested_plots_in_the_engines_file_names(tmp_path):
    geoms = pd.DataFrame({"activity_id": ["1", "2", "3"], "geometry_type": ["parcel", "buffer", "buffer"],
                          "geometry": [box(0, 0, 1, 1), box(2, 2, 3, 3), box(4, 4, 5, 5)]})
    seen = []
    delta.write_engine_cache(tmp_path / "_cache_doae", "Ang Thong", 2026, geoms, repair=lambda g, name: (seen.append(name), g)[1])
    p = gpd.read_parquet(tmp_path / "_cache_doae" / "angthong_2026_parcel_aid_geom.parquet")
    b = gpd.read_parquet(tmp_path / "_cache_doae" / "angthong_2026_buffer_aid_geom.parquet")
    assert list(p.activity_id) == ["1"] and sorted(b.activity_id) == ["2", "3"] and seen == ["doae_parcel", "doae_buffer"]
    delta.write_engine_cache(tmp_path / "c2", "Ang Thong", 2026, geoms[geoms.geometry_type == "buffer"], repair=None)
    empty = gpd.read_parquet(tmp_path / "c2" / "angthong_2026_parcel_aid_geom.parquet")   # no parcel to run: an empty, readable file
    assert len(empty) == 0 and "activity_id" in empty.columns


def _seeded_state(cfg, ids_fp, family):
    sp = delta.state_path(cfg.output_root, 2026, "Ang Thong")
    d = pd.DataFrame(ids_fp, columns=["activity_id", "geometry_type", "fp_area", "fp_clng", "fp_clat"])
    d["geom_hash"] = "h"; d["in_output"] = True; d["family"] = family; d["processed_at"] = "t"
    delta.save_state(sp, d)
    return sp


def test_run_delta_fast_mode_reads_no_geometry_except_for_the_plots_it_runs(tmp_path):
    cfg = _cfg(tmp_path); engine = get_engine(cfg)
    main = engine_output_path(cfg, engine, "Ang Thong", 2026); main.parent.mkdir(parents=True); make_output(main, ids=(1, 2, 3))
    sp = _seeded_state(cfg, [("1", "parcel", 1e-6, 98.0, 9.0), ("2", "parcel", 2e-6, 98.1, 9.1), ("3", "buffer", 3e-6, 98.2, 9.2)], engine.version_tag)
    registry = fpreg([("1", "parcel", 1e-6, 98.0, 9.0),            # unchanged
                      ("2", "parcel", 2.5e-6, 98.1, 9.1),          # changed (area)
                      ("4", "buffer", 4e-6, 98.3, 9.3)])           # new; 3 left the registry
    asked, cached = [], {}

    def no_geometry_read(*a, **k):
        raise AssertionError("the full geometry read must not run in fast mode")

    def geoms(province, year, ids):
        asked.append(list(ids))
        return pd.DataFrame({"activity_id": list(ids), "geometry_type": ["parcel" if i == "2" else "buffer" for i in ids],
                             "geometry": [box(int(i), int(i), int(i) + 1, int(i) + 1) for i in ids]})

    made = {"calls": [], "all_ids": [], "engine_keeps": {"1", "2", "3", "4"}}
    inner = _fake_exec(made)

    def execute(dcfg, engine_, province, year, cmd, out, budget, rows, jobs, kind="full", tag=""):
        for gt in ("parcel", "buffer"):
            cached[gt] = sorted(gpd.read_parquet(Path(dcfg.output_root) / "_cache_doae" / f"angthong_2026_{gt}_aid_geom.parquet").activity_id)
        return inner(dcfg, engine_, province, year, cmd, out, budget, rows, jobs, kind, tag)

    r = delta.run_delta(cfg, "Ang Thong", 2026, fetch=no_geometry_read, fetch_fp=lambda p, y: registry, fetch_geoms=geoms,
                        execute=execute, repair=lambda g, name: g)
    assert r["status"] == "success" and r["registry_mode"] == "fingerprint"
    assert (r["new"], r["changed"], r["removed"], r["unchanged"]) == (1, 1, 1, 1)
    assert asked == [["2", "4"]] and cached == {"parcel": ["2"], "buffer": ["4"]}        # geometry + cache: only the 2 plots
    assert made["calls"] == [("delta", ["2", "4"])]
    s = delta.load_state(sp).set_index("activity_id")
    assert sorted(s.index) == ["1", "2", "4"] and s.loc["2", "fp_area"] == 2.5e-6 and s.loc["4", "fp_area"] == 4e-6
    assert s.loc["2", "geom_hash"] != "h" and s.loc["1", "geom_hash"] == "h"             # hash of the fetched shape; old kept
    # the next day nothing moved: still no geometry read, no engine run
    made["calls"].clear(); asked.clear()
    r2 = delta.run_delta(cfg, "Ang Thong", 2026, fetch=no_geometry_read, fetch_fp=lambda p, y: registry[registry.activity_id != "3"],
                         fetch_geoms=geoms, execute=execute, repair=lambda g, name: g)
    assert r2["status"] == "unchanged" and made["calls"] == [] and asked == []


def test_first_geometry_run_seeds_the_fingerprints_then_the_fast_mode_takes_over(tmp_path):
    cfg = _cfg(tmp_path); engine = get_engine(cfg)
    main = engine_output_path(cfg, engine, "Ang Thong", 2026); main.parent.mkdir(parents=True); make_output(main, ids=(1, 2))
    _cache(cfg.output_root, "angthong", 2026, "parcel", ["1", "2"], [box(0, 0, 1, 1), box(1, 1, 2, 2)])
    _cache(cfg.output_root, "angthong", 2026, "buffer", [], [])
    geom_reg = reg([("1", "parcel", delta.geom_hash(box(0, 0, 1, 1))), ("2", "parcel", delta.geom_hash(box(1, 1, 2, 2)))])
    fps = fpreg([("1", "parcel", 1e-6, 98.0, 9.0), ("2", "parcel", 2e-6, 98.1, 9.1)])
    made = {"calls": [], "all_ids": [], "engine_keeps": set()}
    r = delta.run_delta(cfg, "Ang Thong", 2026, fetch=lambda p, y: geom_reg, fetch_fp=lambda p, y: fps, execute=_fake_exec(made))
    assert r["status"] == "unchanged" and r["registry_mode"] == "geometry"            # bootstrapped state has no fingerprint yet
    s = delta.load_state(delta.state_path(cfg.output_root, 2026, "Ang Thong"))
    assert s[delta.FP_COLS].notna().all().all()                                        # ...but it is saved with them now
    r2 = delta.run_delta(cfg, "Ang Thong", 2026, fetch=lambda p, y: (_ for _ in ()).throw(AssertionError("geometry read")),
                         fetch_fp=lambda p, y: fps, execute=_fake_exec(made))
    assert r2["registry_mode"] == "fingerprint" and r2["status"] == "unchanged"
    # --registry geometry forces the full read again
    r3 = delta.run_delta(cfg, "Ang Thong", 2026, registry_mode="geometry", fetch=lambda p, y: geom_reg, fetch_fp=lambda p, y: fps,
                         execute=_fake_exec(made))
    assert r3["registry_mode"] == "geometry"


def test_a_failing_fingerprint_read_does_not_break_the_geometry_run(tmp_path):
    cfg = _cfg(tmp_path); engine = get_engine(cfg)
    main = engine_output_path(cfg, engine, "Ang Thong", 2026); main.parent.mkdir(parents=True); make_output(main, ids=(1,))
    _cache(cfg.output_root, "angthong", 2026, "parcel", ["1"], [box(0, 0, 1, 1)]); _cache(cfg.output_root, "angthong", 2026, "buffer", [], [])
    def boom(p, y): raise RuntimeError("service down")
    r = delta.run_delta(cfg, "Ang Thong", 2026, fetch=lambda p, y: reg([("1", "parcel", delta.geom_hash(box(0, 0, 1, 1)))]),
                        fetch_fp=boom, execute=_fake_exec({"calls": [], "all_ids": [], "engine_keeps": set()}))
    assert r["status"] == "unchanged" and r["registry_mode"] == "geometry"


def test_every_discovered_province_has_a_thai_name():
    from rnr_pipeline.provinces import API_TO_THAI, thai_name
    assert len(API_TO_THAI) == 77
    assert thai_name("Ang Thong") == "อ่างทอง" and thai_name("NAKHON_RATCHASIMA") == "นครราชสีมา" and thai_name("Si Sa Ket") == "ศรีสะเกษ"
    with pytest.raises(KeyError):
        thai_name("Atlantis")


# ---------------------------------------------------------------- run summary + manifest
def _results():
    return [{"province": "A", "status": "success", "new": 2, "changed": 3, "removed": 1, "unchanged": 10, "to_process": 5,
             "registry_mode": "fingerprint", "seconds": 12.0, "dropped_by_engine": 1, "repaired_invalid_geometry": 1,
             "db": {"applied": True, "written": 5}},
            {"province": "B", "status": "unchanged", "new": 0, "changed": 0, "removed": 0, "unchanged": 90, "to_process": 0, "registry_mode": "fingerprint"},
            {"province": "C", "status": "failed", "detail": "boom", "registry_mode": "geometry", "db_pending": 4}]


def test_summary_says_what_ran_and_what_it_did(tmp_path, monkeypatch):
    from rnr_pipeline import summary
    monkeypatch.setenv("RNR_GIT_SHA", "abc1234"); monkeypatch.setenv("RNR_HOST_NAME", "odc-dev-13")
    monkeypatch.setenv("COMMON_DB_API_BASE_URL", "http://user:secret@172.23.68.71:3001/x")
    layer = tmp_path / "layer"; layer.mkdir(); (layer / "f.gpkg").write_text("x")
    cfg = Config(building_grid_folder=str(layer), water_grid_folder=None, canopy_grid_folder=str(tmp_path / "missing"))
    eng = get_engine(Config(engine="v2.4_local"))
    s = summary.build_summary(cfg, eng, 2026, _results(), plan_only=False, apply_requested=True, db_access="service", jobs=3,
                              started=1_797_000_000.0, finished=1_797_000_030.0)
    assert s["version"] == "v2.4_local" and s["version_tag"] and len(s["engine_sha256"]) == 64
    assert s["pipeline_commit"] == "abc1234" and s["ran_on"] == "odc-dev-13" and s["jobs"] == 3 and s["seconds"] == 30
    assert (s["provinces_total"], s["processed"], s["up_to_date"], s["failed"]) == (3, 1, 1, ["C"])
    assert (s["new"], s["changed"], s["removed"], s["plots_total"], s["to_process"]) == (2, 3, 1, 105, 5)
    assert (s["db_rows_written"], s["db_pending"], s["repaired_invalid_geometry"], s["dropped_by_engine"]) == (5, 4, 1, 1)
    assert s["registry_mode"] == {"fingerprint": 2, "geometry": 1} and s["apply_requested"] is True and s["plan_only"] is False
    assert s["as_of"] == "2026-12-11" and s["started_at"] == "2026-12-11T21:40:00+07:00"
    assert s["db"] == {"access": "service", "service": "172.23.68.71:3001", "table": "rice_insurance.rnr"}      # no credentials
    assert "secret" not in json.dumps(s)
    assert s["inputs"]["building"]["files"] == 1 and s["inputs"]["building"]["newest_file"] and s["inputs"]["water"] is None
    assert s["inputs"]["canopy"]["newest_file"] is None and s["inputs"]["ndwi_years"] == [2022, 2023, 2024]


def test_only_provinces_worth_a_look_are_listed_and_the_manifest_is_written(tmp_path):
    from rnr_pipeline import summary
    got = summary.noteworthy(_results())
    assert [r["province"] for r in got] == ["A", "C"] and got[0]["db_written"] == 5 and got[1]["detail"] == "boom"
    eng = get_engine(Config(engine="v2.4_local"))
    s = summary.build_summary(Config(), eng, 2026, _results(), plan_only=True, apply_requested=False, db_access="direct", jobs=1,
                              started=1_797_000_000.0, finished=1_797_000_001.0)
    p = summary.write_manifest(tmp_path, 2026, s, _results())
    assert p.parent == tmp_path / "_state" / "2026" / "manifests" and p.suffix == ".json"
    d = json.loads(p.read_text())
    assert d["summary"]["plan_only"] is True and [r["province"] for r in d["provinces"]] == ["A", "C"]


def test_repaired_count_is_read_from_the_engine_log(tmp_path):
    from rnr_pipeline import summary
    log = tmp_path / "e.log"; log.write_text('x\n "repaired_invalid_geometry": {\n  "count": 3,\n  "ids": []\n },')
    assert summary.repaired_from_log(log) == 3 and summary.repaired_from_log(tmp_path / "none.log") == 0 and summary.repaired_from_log(None) == 0


def test_delta_prints_summary_and_provinces_and_writes_the_manifest(tmp_path, monkeypatch, capsys):
    from rnr_pipeline import cli
    monkeypatch.setattr(delta, "run_delta", lambda cfg, pr, year, **kw: {"province": pr, "year": year, "status": "unchanged", "new": 0,
                        "changed": 0, "removed": 0, "unchanged": 7, "to_process": 0, "registry_mode": "fingerprint"})
    rc = cli.main(["--output-root", str(tmp_path / "out"), "delta", "--year", "2026", "--provinces", "Phuket", "Ranong", "--plan-only"])
    out = json.loads(capsys.readouterr().out)
    assert rc == 0 and set(out) == {"summary", "provinces"} and [p["province"] for p in out["provinces"]] == ["Phuket", "Ranong"]
    s = out["summary"]
    assert s["provinces_total"] == 2 and s["plan_only"] is True and s["unchanged"] == 14 and Path(s["manifest"]).exists()


def test_as_of_follows_the_bangkok_date_not_the_containers_utc_date():
    from rnr_pipeline import summary
    eng = get_engine(Config(engine="v2.4_local"))
    # 2026-12-15 20:30 UTC is already 2026-12-16 03:30 in Bangkok
    t = dt_mod.datetime(2026, 12, 15, 20, 30, tzinfo=dt_mod.timezone.utc).timestamp()
    s = summary.build_summary(Config(), eng, 2026, _results(), plan_only=False, apply_requested=False, db_access="direct", jobs=1, started=t, finished=t + 5)
    assert s["as_of"] == "2026-12-16" and s["started_at"].startswith("2026-12-16T03:30")
