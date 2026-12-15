"""Sync one engine output (per province-year geoparquet) into the existing table rice_insurance.rnr.

Same contract as flood-insurance-assessment's rnr/store.py: one row per (project_year, activity_id),
upsert on that key, hex EWKB geometry, empty geometry stored as NULL, probability_* = area share.
One transaction per file. Dry-run by default; a non-SQLite database additionally needs
RNR_ALLOW_DB_WRITE=1 in the environment (mirrors the service's ALLOW_DB_WRITE gate).
"""
from __future__ import annotations

import csv
import io
import math
import os
import time
from pathlib import Path

import shapely
import sqlalchemy as sa
from sqlalchemy import text

from .tables import COLUMNS, rnr
from .validate import read_output, validate_frame

WRITE_GATE_ENV = "RNR_ALLOW_DB_WRITE"


def _geom(g, dialect: str):
    if g is None or g.is_empty:
        return None
    if dialect == "postgresql":     # hex EWKB casts straight into a PostGIS geometry column
        return shapely.to_wkb(shapely.set_srid(g, 4326), hex=True, include_srid=True)
    return shapely.to_wkb(g)


def shares(rice: float, nonrice: float) -> tuple[float, float]:
    """Area share of rice / non-rice, 4 decimals; (0, 0) when the parcel has no area (as rnr/generation.py)."""
    total = rice + nonrice
    if total <= 0:
        return 0.0, 0.0
    return round(rice / total, 4), round(nonrice / total, 4)


def build_rows(gdf, year: int, dialect: str) -> list[dict]:
    rows = []
    for r in gdf.itertuples(index=False):
        rice, nonrice = float(r.predicted_rice_area), float(r.predicted_nonrice_area)
        p_rice, p_non = shares(rice, nonrice)
        rows.append({
            "activity_id": str(r.activity_id), "project_year": int(year),
            "predicted_rice_area": rice, "predicted_nonrice_area": nonrice,
            "probability_rice": p_rice, "probability_nonrice": p_non,
            "geometry_rice": _geom(r.geometry_rice, dialect),
            "geometry_nonrice": _geom(r.geometry_nonrice, dialect),
        })
    return rows


def _upsert_stmt(dialect: str):
    if dialect == "postgresql":
        from sqlalchemy.dialects.postgresql import insert
    elif dialect == "sqlite":
        from sqlalchemy.dialects.sqlite import insert
    else:
        raise RuntimeError(f"unsupported dialect for sync: {dialect}")
    ins = insert(rnr)
    set_ = {c: getattr(ins.excluded, c) for c in COLUMNS if c not in ("activity_id", "project_year")}
    return ins.on_conflict_do_update(index_elements=["project_year", "activity_id"], set_=set_)


_STAGING = "_rnr_stg"


def _copy_upsert(conn: sa.Connection, rows: list[dict], batch: int) -> int:
    """PostgreSQL: COPY into a TEMP staging table, then INSERT ... ON CONFLICT DO UPDATE — the method
    flood-insurance-assessment's rnr/store.py uses (measured there ~14.7k rows/s vs ~8k via the API).
    The table name is unqualified: the connection's search_path must put `rice_insurance` first."""
    cols = ", ".join(COLUMNS)
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS if c not in ("activity_id", "project_year"))
    conn.execute(text(f"CREATE TEMP TABLE {_STAGING} (LIKE {rnr.name} INCLUDING DEFAULTS) ON COMMIT DROP"))
    upsert = text(f"INSERT INTO {rnr.name} ({cols}) SELECT {cols} FROM {_STAGING} "
                  f"ON CONFLICT (project_year, activity_id) DO UPDATE SET {sets}")
    cur, written = conn.connection.cursor(), 0
    try:
        for i in range(0, len(rows), batch):
            conn.execute(text(f"TRUNCATE {_STAGING}"))
            buf = io.StringIO()
            w = csv.writer(buf, quoting=csv.QUOTE_MINIMAL)
            for r in rows[i:i + batch]:
                w.writerow(["\\N" if r[c] is None else r[c] for c in COLUMNS])
            buf.seek(0)
            cur.copy_expert(f"COPY {_STAGING} ({cols}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)
            written += conn.execute(upsert).rowcount or 0
    finally:
        cur.close()
    return written


def check_write_allowed(engine: sa.Engine) -> None:
    if engine.dialect.name != "sqlite" and os.environ.get(WRITE_GATE_ENV) != "1":
        raise PermissionError(
            f"refusing to write to a {engine.dialect.name} database: set {WRITE_GATE_ENV}=1 to allow "
            "(this pipeline is in test phase; real writes are not enabled)")


# ---- common-db-service mode (db_access=service): the way flood (put_rnr) and drought write the common DB ----------
SERVICE_RESOURCE = "rice_insurance/rnr"          # verbs: get, search, put (no delete: we never delete rnr rows)
SERVICE_CHUNK = 50_000                           # flood's put_rnr uses the same chunk


def is_service(db) -> bool:
    """A common_db_client.CommonDbClient (or a test double with .put) instead of a SQLAlchemy engine."""
    return hasattr(db, "put") and not hasattr(db, "dialect")


def _jsonable(v):
    if v is None:
        return None
    if hasattr(v, "item"):                       # numpy scalar
        v = v.item()
    if isinstance(v, float):
        return None if math.isnan(v) else v
    return v


def _sync_service(client, sel, year: int, stats: dict) -> dict:
    if os.environ.get(WRITE_GATE_ENV) != "1":
        raise PermissionError(f"refusing to write through common-db-service: set {WRITE_GATE_ENV}=1 to allow "
                              "(this pipeline is in test phase; real writes are not enabled)")
    rows = [{k: _jsonable(v) for k, v in r.items()} for r in build_rows(sel, year, "postgresql")]   # geometry = hex EWKB
    t0, written = time.time(), 0
    for i in range(0, len(rows), SERVICE_CHUNK):
        written += client.put(SERVICE_RESOURCE, rows[i:i + SERVICE_CHUNK]).affected
    stats.update(applied=True, written=written, method="service", seconds=round(time.time() - t0, 1))
    return stats


def sync_file(engine: sa.Engine, parquet_path, year: int, *, apply: bool = False, batch: int = 5000,
              method: str = "auto", only_ids=None, delete_ids=None) -> dict:
    """method: auto (COPY on PostgreSQL, executemany on SQLite) | copy | executemany.
    only_ids: upsert just these plots of the file (delta run). delete_ids: rnr rows to remove (plots that left the
    registration, or that the engine dropped) — mirrors the registry; same transaction, same write gate."""
    gdf = read_output(parquet_path)
    stats = validate_frame(gdf, year)          # raises ValidationError -> nothing is written (the WHOLE file is checked)
    sel = gdf if only_ids is None else gdf[gdf["activity_id"].astype(str).isin({str(i) for i in only_ids})]
    delete_ids = sorted({str(i) for i in (delete_ids or [])})
    if delete_ids and is_service(engine):
        raise ValueError("common-db-service has no delete verb for rnr: rows are never deleted through it")
    stats.update(project_year=int(year), source_file=Path(parquet_path).name, applied=False,
                 rows_selected=int(len(sel)), rows_to_delete=len(delete_ids))
    if not apply:
        return stats
    if is_service(engine):
        return _sync_service(engine, sel, year, stats)
    check_write_allowed(engine)
    rows = build_rows(sel, year, engine.dialect.name)
    use_copy = method == "copy" or (method == "auto" and engine.dialect.name == "postgresql")
    if use_copy and engine.dialect.name != "postgresql":
        raise ValueError("method=copy needs PostgreSQL")
    if not use_copy and engine.dialect.name == "postgresql":
        raise ValueError("executemany is SQLite-only here (geometry columns are bound as binary); PostgreSQL uses COPY")
    t0 = time.time()
    with engine.begin() as conn:               # one transaction per file: all-or-nothing
        for i in range(0, len(delete_ids), 500):        # delete by the FULL key (project_year + activity_id list)
            conn.execute(sa.delete(rnr).where(rnr.c.project_year == int(year),
                                              rnr.c.activity_id.in_(delete_ids[i:i + 500])))
        if not rows:
            stats["written"] = 0
        elif use_copy:
            stats["written"] = _copy_upsert(conn, rows, max(batch, 50_000))
        else:
            stmt = _upsert_stmt(engine.dialect.name)
            for i in range(0, len(rows), batch):
                conn.execute(stmt, rows[i:i + batch])
            stats["written"] = len(rows)
    stats.update(applied=True, method="copy" if use_copy else "executemany", seconds=round(time.time() - t0, 1))
    return stats
