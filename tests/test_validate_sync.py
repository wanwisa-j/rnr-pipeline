import pytest
import sqlalchemy as sa

from conftest import make_output
from rnr_pipeline.db import create_all, make_engine
from rnr_pipeline.sync import WRITE_GATE_ENV, check_write_allowed, shares, sync_file
from rnr_pipeline.tables import rnr
from rnr_pipeline.validate import ValidationError, read_output, validate_frame


def test_validate_ok(out_file):
    s = validate_frame(read_output(out_file), 2026)
    assert s["rows"] == 3 and s["rice_rai"] == pytest.approx(14.5)


def test_validate_rejects_duplicates_wrong_year_non_numeric(out_file):
    g = read_output(out_file); g.loc[1, "activity_id"] = g.loc[0, "activity_id"]
    with pytest.raises(ValidationError, match="duplicate"):
        validate_frame(g, 2026)
    with pytest.raises(ValidationError, match="project_year"):
        validate_frame(read_output(out_file), 2025)
    g = read_output(out_file); g.loc[0, "activity_id"] = "abc"
    with pytest.raises(ValidationError, match="non-numeric"):
        validate_frame(g, 2026)


def test_shares_match_rnr_generation():       # flood-insurance-assessment rnr/generation.py
    assert shares(10.0, 1.0) == (0.9091, 0.0909)
    assert shares(0.0, 5.0) == (0.0, 1.0)
    assert shares(0.0, 0.0) == (0.0, 0.0)     # no area -> 0, not NaN


def test_dry_run_writes_nothing(out_file):
    eng = make_engine("sqlite://"); create_all(eng)
    assert sync_file(eng, out_file, 2026, apply=False)["applied"] is False
    with eng.connect() as c:
        assert c.execute(sa.select(sa.func.count()).select_from(rnr)).scalar() == 0


def test_apply_upsert_idempotent_shares_and_null_geometry(out_file):
    eng = make_engine("sqlite://"); create_all(eng)
    for _ in range(2):                        # re-run must not duplicate
        assert sync_file(eng, out_file, 2026, apply=True)["applied"]
    with eng.connect() as c:
        rows = c.execute(sa.select(rnr).order_by(rnr.c.activity_id)).mappings().all()
    assert len(rows) == 3 and rows[0]["project_year"] == 2026 and rows[0]["activity_id"] == "1"
    assert rows[0]["probability_rice"] == 0.9091 and rows[1]["probability_rice"] == 0.0     # computed, engine had NaN
    assert rows[1]["geometry_rice"] is None and rows[0]["geometry_rice"] is not None        # empty -> NULL
    assert rows[2]["geometry_nonrice"] is None


def test_upsert_updates_changed_values_and_keeps_other_years(tmp_path, out_file):
    eng = make_engine("sqlite://"); create_all(eng)
    old = tmp_path / "o.geoparquet"; make_output(old, year=2025, ids=(1,))   # same activity_id, other year
    sync_file(eng, old, 2025, apply=True); sync_file(eng, out_file, 2026, apply=True)
    g = make_output(tmp_path / "n.geoparquet"); g.loc[0, "predicted_rice_area"] = 99.0; g.to_parquet(tmp_path / "n.geoparquet")
    sync_file(eng, tmp_path / "n.geoparquet", 2026, apply=True)
    with eng.connect() as c:
        by = {(r.project_year, r.activity_id): r.predicted_rice_area for r in c.execute(sa.select(rnr))}
    assert by[(2026, "1")] == 99.0 and by[(2025, "1")] == 10.0 and len(by) == 4


def test_invalid_file_writes_nothing(tmp_path):
    eng = make_engine("sqlite://"); create_all(eng)
    bad = tmp_path / "b.geoparquet"; g = make_output(bad); g.loc[1, "activity_id"] = "1"; g.to_parquet(bad)
    with pytest.raises(ValidationError):
        sync_file(eng, bad, 2026, apply=True)
    with eng.connect() as c:
        assert c.execute(sa.select(sa.func.count()).select_from(rnr)).scalar() == 0


def test_postgres_write_gate_closed_by_default(monkeypatch):
    class E: dialect = type("D", (), {"name": "postgresql"})()
    monkeypatch.delenv(WRITE_GATE_ENV, raising=False)
    with pytest.raises(PermissionError):
        check_write_allowed(E())
    monkeypatch.setenv(WRITE_GATE_ENV, "1"); check_write_allowed(E())     # explicit opt-in only


def test_create_all_refused_off_sqlite():
    class E: dialect = type("D", (), {"name": "postgresql"})()
    with pytest.raises(RuntimeError, match="already exists"):
        create_all(E())


def test_real_output_schema_validates_readonly():
    """Smoke on one real engine output (read-only); skipped when /fs2 is not mounted."""
    import glob, os
    fs = sorted(glob.glob("/fs2/geodata/rnr/2026/rnr_*_2026_*.geoparquet"))
    if not fs:
        pytest.skip("no real output available")
    assert validate_frame(read_output(min(fs, key=os.path.getsize)), 2026)["rows"] > 0


def test_postgres_geometry_is_hex_ewkb_with_srid_4326():
    """The PostgreSQL path cannot be exercised on SQLite — found the hard way on a throwaway PostGIS."""
    from shapely.geometry import Polygon, box
    from rnr_pipeline.sync import _geom
    hx = _geom(box(100, 15, 100.001, 15.001), "postgresql")
    assert isinstance(hx, str) and hx.startswith("0103000020E6100000")          # polygon, SRID flag, 4326 (0x10E6)
    assert _geom(Polygon(), "postgresql") is None and _geom(None, "postgresql") is None
    assert isinstance(_geom(box(0, 0, 1, 1), "sqlite"), bytes)


def test_postgres_requires_copy_and_copy_requires_postgres(out_file):
    eng = make_engine("sqlite://"); create_all(eng)
    with pytest.raises(ValueError, match="needs PostgreSQL"):
        sync_file(eng, out_file, 2026, apply=True, method="copy")


def test_validate_reports_invalid_geometries_without_failing(tmp_path):
    from shapely.geometry import Polygon
    g = make_output(tmp_path / "x.geoparquet")
    g.loc[0, "geometry_rice"] = Polygon([(0, 0), (2, 2), (2, 0), (0, 2)])     # bow-tie = invalid
    s = validate_frame(g, 2026)
    assert s["invalid_geometry_rice"] == 1 and s["invalid_geometry_nonrice"] == 0 and s["rows"] == 3


# ---------------------------------------------------------------- common-db-service mode (db_access=service)
class FakeClient:
    """Stands in for common_db_client.CommonDbClient: records put() calls."""
    def __init__(self): self.calls = []

    def put(self, resource, items, **kw):
        items = list(items)
        self.calls.append((resource, items))
        return type("R", (), {"affected": len(items)})()


def test_service_mode_puts_rows_in_chunks_and_respects_the_gate(tmp_path, monkeypatch):
    import json
    from rnr_pipeline import sync
    f = tmp_path / "o.geoparquet"; make_output(f, ids=(1, 2, 3))
    monkeypatch.setattr(sync, "SERVICE_CHUNK", 2)
    c = FakeClient()
    monkeypatch.delenv("RNR_ALLOW_DB_WRITE", raising=False)
    dry = sync.sync_file(c, f, 2026, apply=False)
    assert dry["applied"] is False and c.calls == []                                  # dry run sends nothing
    with pytest.raises(PermissionError, match="common-db-service"):
        sync.sync_file(c, f, 2026, apply=True)
    monkeypatch.setenv("RNR_ALLOW_DB_WRITE", "1")
    r = sync.sync_file(c, f, 2026, apply=True)
    assert r["applied"] and r["written"] == 3 and r["method"] == "service"
    assert [len(items) for _, items in c.calls] == [2, 1] and {res for res, _ in c.calls} == {"rice_insurance/rnr"}
    row = c.calls[0][1][0]
    assert set(row) == set(sync.COLUMNS) and row["project_year"] == 2026 and isinstance(row["activity_id"], str)
    json.dumps(c.calls[0][1], allow_nan=False)                                        # JSON-safe: no NaN, no numpy
    assert isinstance(row["geometry_rice"], str) and row["geometry_rice"].startswith("0103")   # hex EWKB, as flood's put_rnr


def test_service_mode_only_ids_and_never_deletes(tmp_path, monkeypatch):
    from rnr_pipeline import sync
    f = tmp_path / "o.geoparquet"; make_output(f, ids=(1, 2, 3))
    monkeypatch.setenv("RNR_ALLOW_DB_WRITE", "1")
    c = FakeClient()
    r = sync.sync_file(c, f, 2026, apply=True, only_ids={"2"})
    assert r["written"] == 1 and [x["activity_id"] for x in c.calls[0][1]] == ["2"]
    with pytest.raises(ValueError, match="no delete verb"):
        sync.sync_file(c, f, 2026, apply=True, delete_ids={"9"})
