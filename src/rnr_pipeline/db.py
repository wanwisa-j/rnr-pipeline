from __future__ import annotations

import sqlalchemy as sa

from .tables import metadata


def make_engine(url: str) -> sa.Engine:
    return sa.create_engine(url)


def create_all(engine: sa.Engine) -> None:
    """Portable tables for SQLite/test DBs only. Production table already exists (owner: flood-insurance-assessment)."""
    if engine.dialect.name != "sqlite":
        raise RuntimeError("create_all is for SQLite/test databases; the production table rice_insurance.rnr already exists (flood-insurance-assessment sql/003) — never create it from here")
    metadata.create_all(engine)
