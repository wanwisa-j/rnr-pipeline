"""Stable programmatic entry point — what a Dagster asset/op (or the CLI) calls.

run_province_year(): engine -> validate -> (optional) DB sync, returns a plain dict (JSON-serialisable)
so it can be used as Dagster output metadata without importing Dagster here.
"""
from __future__ import annotations

from .config import Config
from .engine import run_province
from .sync import sync_file
from .validate import ValidationError


def run_province_year(cfg: Config, province: str, year: int, *, engine_url: str | None = None, apply_db: bool = False,
                      force: bool = False, limit_grids: int | None = None, allow_prod_output: bool = False) -> dict:
    res = run_province(cfg, province, year, force=force, limit_grids=limit_grids, allow_prod_output=allow_prod_output)
    out = {"province": province, "year": year, "status": res.status, "output": res.output, "log": res.log,
           "detail": res.detail, "db": None}
    db = None
    if engine_url:
        from .db import make_engine
        db = make_engine(engine_url)
    if res.status in ("success", "exists") and res.output:
        try:
            out["db"] = sync_file(db, res.output, year, apply=apply_db) if db is not None else None
            if out["db"] is None:   # no DB requested: still validate
                from .validate import read_output, validate_frame
                out["db"] = validate_frame(read_output(res.output), year)
        except ValidationError as exc:
            out["status"], out["detail"] = "failed", f"validation: {exc}"
        except PermissionError as exc:   # DB write gate closed
            out["status"], out["detail"] = "failed", str(exc)
    return out
