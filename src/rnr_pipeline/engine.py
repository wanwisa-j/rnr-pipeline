"""Runs the active engine (scripts/engines/<id>/, unmodified) as a subprocess for one province-year.

Neither engine exits non-zero when a province fails, so success is decided by the output file existing
(and validating), not by the return code.
"""
from __future__ import annotations

import datetime as dt
import importlib.util
import os
import re
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq

from .config import PROD_OUTPUT_ROOTS, Config
from . import estimate
from .engines import Engine, get_engine
from .lock import Locked, run_lock
from .naming import output_path, province_slug


@dataclass
class RunResult:
    province: str
    year: int
    status: str            # success | skipped | failed | exists | dry-run
    output: str | None
    log: str | None
    detail: str = ""


def guard_output_root(output_root: str, allow_prod: bool = False) -> None:
    """Structural guard: refuse to write into production / the owner's output by accident."""
    resolved = str(Path(output_root).resolve())
    if not allow_prod and any(resolved == p or resolved.startswith(p + "/") for p in PROD_OUTPUT_ROOTS):
        raise PermissionError(
            f"refusing to write to {resolved} (production / owner output); use a test root or pass --allow-prod-output"
        )


def engine_output_path(cfg: Config, engine: Engine, province: str, year: int) -> Path:
    return output_path(cfg.output_root, province, year, subdir=engine.version_tag)


def prepare_ndwi_root(cfg: Config) -> list[str]:
    """v2.0: our own writable NDWI root = per-year real dirs holding symlinks to every file of the owner's store.
    The engine writes VRTs into <ndwi_root>/_stack and builds a missing grid-year into <ndwi_root>/<year>/grids
    (needs network); with this overlay both land in OUR folder and the owner's read-only store is never touched.
    Returns the source year dirs that do not exist (nothing to link)."""
    root = Path(cfg.ndwi_root)
    (root / "_stack").mkdir(parents=True, exist_ok=True)
    missing = []
    for y in cfg.ndwi_years:
        src, ydir = Path(cfg.ndwi_source) / str(y) / "grids", root / str(y)
        if ydir.is_symlink():                       # older layout: whole-year symlink -> replace by an overlay
            ydir.unlink()
        dst = ydir / "grids"
        dst.mkdir(parents=True, exist_ok=True)
        if not src.is_dir():
            missing.append(str(src))
            continue
        have = {e.name for e in os.scandir(dst)}
        for e in os.scandir(src):
            if e.name.endswith(".tif") and e.name not in have:
                os.symlink(e.path, dst / e.name)
    return missing


def build_command(cfg: Config, engine: Engine, province: str, year: int, *, force: bool = False,
                  limit_grids: int | None = None, dry_run: bool = False, only_ids: str | Path | None = None) -> list[str]:
    if engine.kind == "single-province":      # v2.0
        if limit_grids:
            raise ValueError(f"--limit-grids is not supported by engine {engine.id}")
        cmd = [sys.executable, str(engine.script), "--province", province, "--year", str(year),
               "--out-root", cfg.output_root, "--ndwi-root", cfg.ndwi_root,
               "--ndwi-years", *map(str, cfg.ndwi_years), "--ndwi-workers", str(cfg.ndwi_workers),
               "--ndwi-threads", str(cfg.ndwi_threads), "--workers", str(max(cfg.workers, 1))]
        if only_ids:
            if not engine.supports_only_ids:
                raise ValueError(f"engine {engine.id} does not support --only-ids (use v2.3_local or later)")
            cmd += ["--only-ids", str(only_ids)]
        return cmd + list(cfg.extra_engine_args)
    cmd = [sys.executable, str(engine.script), "--provinces", province, "--years", str(year),
           "--output-root", cfg.output_root, "--workers", str(cfg.workers), "--max-ram-gb", str(cfg.max_ram_gb)]
    for flag, val in (("--grid-path", cfg.ease_grid), ("--building-grid-folder", cfg.building_grid_folder),
                      ("--water-grid-folder", cfg.water_grid_folder), ("--canopy-grid-folder", cfg.canopy_grid_folder)):
        if val:
            cmd += [flag, val]
    if force:
        cmd.append("--force")
    if limit_grids:
        cmd += ["--limit-grids", str(limit_grids)]
    if dry_run:
        cmd.append("--dry-run")
    return cmd + list(cfg.extra_engine_args)


def _failure_detail(text: str, rc: int) -> tuple[str, str]:
    m = re.search(r"^\[SKIP\].*reason=(.*)$", text, re.M)
    if m:
        return "skipped", m.group(1)
    m = re.search(r"^\[ERROR\].*error=(.*)$", text, re.M)
    if m:
        return "failed", m.group(1)
    tail = [ln for ln in text.splitlines() if ln.strip()][-3:]      # v2.0 reports via traceback / SystemExit
    return "failed", " | ".join(tail) if tail else f"engine exit={rc}, no output"


def _run_with_budget(cmd: list[str], log: Path, env: dict, budget_s: int) -> tuple[int | None, bool]:
    """Run `cmd` in its own process group; kill the whole group (pool workers, gdalbuildvrt) on timeout.
    Returns (returncode or None, timed_out)."""
    with open(log, "a", buffering=1) as fh:
        proc = subprocess.Popen(cmd, stdout=fh, stderr=subprocess.STDOUT, env=env, start_new_session=True)
        try:
            return proc.wait(timeout=budget_s), False
        except subprocess.TimeoutExpired:
            for sig in (signal.SIGTERM, signal.SIGKILL):
                try:
                    os.killpg(proc.pid, sig)
                except ProcessLookupError:
                    break
                try:
                    proc.wait(timeout=20)
                    break
                except subprocess.TimeoutExpired:
                    continue
            return None, True


def plan_budget(cfg: Config, engine: Engine, province: str, year: int, parallel_jobs: int = 1) -> tuple[int, int | None, float]:
    """(budget seconds, rows hint, speed scale vs the model)."""
    if cfg.timeout_override_s:
        return int(cfg.timeout_override_s), None, 1.0
    scale = estimate.speed_scale(estimate.load_stats(Path(cfg.logs_dir) / "runtime_stats.jsonl", engine.id))
    rows = estimate.rows_hint(province_slug(province), year, list(cfg.rows_hint_roots) + [cfg.output_root])
    return estimate.budget_seconds(rows, scale, parallel_jobs=parallel_jobs), rows, scale


def execute_engine(cfg: Config, engine: Engine, province: str, year: int, cmd: list[str], out: Path, budget: int,
                   rows: int | None, parallel_jobs: int = 1, *, kind: str = "full", tag: str = "") -> RunResult:
    """Run one engine command with the time budget (+ one retry at 2x), record the run, judge success by `out`.
    The caller holds the province lock. `kind` marks delta runs so they do not distort the speed model."""
    Path(cfg.logs_dir).mkdir(parents=True, exist_ok=True)
    stats_path = Path(cfg.logs_dir) / "runtime_stats.jsonl"
    slug = province_slug(province)
    if engine.kind == "single-province":
        prepare_ndwi_root(cfg)
    log = Path(cfg.logs_dir) / f"rnr_{slug}_{year}_{engine.id}{tag}_{dt.datetime.now():%Y%m%d_%H%M%S}.log"
    env = dict(os.environ, PYTHONUNBUFFERED="1")
    t0 = time.time()
    rc, timed_out = _run_with_budget(cmd, log, env, budget)
    attempts = [(budget, timed_out)]
    if timed_out and cfg.retry_on_timeout and not cfg.timeout_override_s:
        budget2 = min(budget * 2, estimate.MAX_BUDGET_S * max(1, parallel_jobs))
        if budget2 > budget:
            with open(log, "a") as fh:
                fh.write(f"\n[wrapper] timeout after {budget}s -> retry once with {budget2}s\n")
            rc, timed_out = _run_with_budget(cmd, log, env, budget2)
            attempts.append((budget2, timed_out))
    secs = round(time.time() - t0, 1)
    if out.exists():
        n = pq.ParquetFile(out).metadata.num_rows
        estimate.record(stats_path, engine=engine.id, province=province, year=year, rows=n, seconds=secs,
                        status="success", budget=attempts[-1][0], rows_hint=rows, kind=kind)
        return RunResult(province, year, "success", str(out), str(log), f"{n} rows in {secs}s (budget {attempts[0][0]}s)")
    if timed_out:
        estimate.record(stats_path, engine=engine.id, province=province, year=year, seconds=secs,
                        status="timeout", budget=attempts[-1][0], rows_hint=rows, kind=kind)
        return RunResult(province, year, "failed", None, str(log),
                         f"timeout: killed after {attempts[-1][0]}s (attempts {attempts})")
    status, detail = _failure_detail(log.read_text(errors="replace"), rc if rc is not None else -1)
    estimate.record(stats_path, engine=engine.id, province=province, year=year, seconds=secs, status=status, kind=kind)
    return RunResult(province, year, status, None, str(log), detail)


def purge_doae_cache(output_root: str | Path, province: str, year: int) -> int:
    """The engine reuses <out-root>/_cache_doae/<slug>_<year>_{parcel,buffer}_aid_geom.parquet when it exists, so a
    rerun silently kept OLD plots (new plots missing, outlines not updated). Every run starts from a fresh API read."""
    n = 0
    for gt in ("parcel", "buffer"):
        f = Path(output_root) / "_cache_doae" / f"{province_slug(province)}_{year}_{gt}_aid_geom.parquet"
        if f.exists():
            f.unlink()
            n += 1
    return n


def run_province(cfg: Config, province: str, year: int, *, force: bool = False, limit_grids: int | None = None,
                 dry_run: bool = False, allow_prod_output: bool = False, parallel_jobs: int = 1) -> RunResult:
    guard_output_root(cfg.output_root, allow_prod_output)
    engine = get_engine(cfg)
    out = engine_output_path(cfg, engine, province, year)
    if out.exists() and not force and not dry_run:
        return RunResult(province, year, "exists", str(out), None, "output exists; skipped (use force)")
    cmd = build_command(cfg, engine, province, year, force=force, limit_grids=limit_grids, dry_run=dry_run)
    budget, rows, spk = plan_budget(cfg, engine, province, year, parallel_jobs)
    if dry_run:
        return RunResult(province, year, "dry-run", str(out),  None,
                         f"[{engine.id}] budget={budget}s (rows_hint={rows}, scale={spk:.2f}) " + " ".join(cmd))
    try:
        with run_lock(Path(cfg.output_root) / "_locks", f"{engine.id}_{province_slug(province)}_{year}",
                      max_age_s=estimate.MAX_BUDGET_S * 2 + 600):
            purge_doae_cache(cfg.output_root, province, year)      # fresh API read every run (see purge_doae_cache)
            if force and out.exists():
                out.unlink()
            return execute_engine(cfg, engine, province, year, cmd, out, budget, rows, parallel_jobs)
    except Locked as exc:
        return RunResult(province, year, "locked", None, None, str(exc))


def discover_provinces(province_list_dir: str, year: int, cfg: Config | None = None) -> list[str]:
    """Reuse the engine's own discovery (single source of truth for name normalisation)."""
    script = get_engine(cfg).helper_script
    spec = importlib.util.spec_from_file_location("_rnr_engine", script)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.discover_provinces(province_list_dir, year)
