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
