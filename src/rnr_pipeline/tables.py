"""Portable SQLAlchemy Core definition of the EXISTING table rice_insurance.rnr (SQLite for tests only).

The table is NOT ours: owner is flood-insurance-assessment (/fs2/thanakit/flood-insurance-assessment/
sql/003_create_rnr.sql), registered in common-db-service as resource `rnr`. This module mirrors its
columns so sync can be tested on SQLite; it must never be used to create the production table.

* key (project_year, activity_id) — no province_name; activity_id is TEXT; unique within a year
* geometry_* are LargeBinary (WKB) here, GEOMETRY(Geometry, 4326) in production; empty geometry -> NULL
* probability_* = area share of rice / non-rice in the parcel (4 decimals) — computed by sync
"""
from __future__ import annotations

import sqlalchemy as sa

metadata = sa.MetaData()

COLUMNS = ("activity_id", "project_year", "predicted_rice_area", "predicted_nonrice_area",
           "probability_rice", "probability_nonrice", "geometry_rice", "geometry_nonrice")

rnr = sa.Table(
    "rnr", metadata,
    sa.Column("activity_id", sa.Text, primary_key=True),
    sa.Column("project_year", sa.Integer, primary_key=True, autoincrement=False),
    sa.Column("predicted_rice_area", sa.Float),      # rai
    sa.Column("predicted_nonrice_area", sa.Float),   # rai
    sa.Column("probability_rice", sa.Float),
    sa.Column("probability_nonrice", sa.Float),
    sa.Column("geometry_rice", sa.LargeBinary),
    sa.Column("geometry_nonrice", sa.LargeBinary),
    sa.Index("idx_rnr_activity_id", "activity_id"),
)
