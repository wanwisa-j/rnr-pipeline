"""Config: configs/pipeline.yaml, overridable from the CLI. Paths are never hard-coded elsewhere."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENGINES_DIR = PROJECT_ROOT / "scripts" / "engines"
MANIFEST = ENGINES_DIR / "VERSIONS.yaml"
# Output roots that belong to someone else / production. Writing there from this project is refused
# unless --allow-prod-output is given: the engine's own default (v1.0) and the owner's default (v2.0).
PROD_OUTPUT_ROOTS = (
    "/fs2/geodata/rnr", "/workspaces/fs2/geodata/rnr",
    "/fs2/angkanap/22_RNR_Pipeline/01_output", "/workspaces/fs2/angkanap/22_RNR_Pipeline/01_output",
)


@dataclass
class Config:
    year: int = 2026
    engine: str | None = None              # None -> the manifest's `active`
    output_root: str = str(PROJECT_ROOT / "test-result")
    logs_dir: str = str(PROJECT_ROOT / "logs")
    # v1.0 engine inputs (v2.0 has these paths built in)
    ease_grid: str | None = None
    building_grid_folder: str | None = None
    water_grid_folder: str | None = None
    canopy_grid_folder: str | None = None
    province_list_dir: str | None = None
    # v2.0 NDWI store: `ndwi_source` is the owner's store (read-only); `ndwi_root` is ours, with symlinks to the
    # needed years and its own writable `_stack/` (the engine writes VRTs next to the store)
    ndwi_source: str = "/fs2/angkanap/22_RNR_Pipeline/02_NDWI_Feb_Median"
    ndwi_root: str = str(PROJECT_ROOT / "data" / "ndwi_root")
    ndwi_years: list[int] = field(default_factory=lambda: [2022, 2023, 2024])
    ndwi_workers: int = 4
    ndwi_threads: int = 6
    workers: int = 1                      # v1.0: per-grid workers; v2.0: building/canopy per-grid workers
    max_ram_gb: float = 100.0
    extra_engine_args: list[str] = field(default_factory=list)
    # run budget (see estimate.py): None = estimated per province; a number = fixed override in seconds
    timeout_override_s: int | None = None
    retry_on_timeout: bool = True
    rows_hint_roots: list[str] = field(default_factory=lambda: ["/fs2/geodata/rnr"])   # + output_root, added at use


def load_config(path: str | Path | None = None) -> Config:
    path = Path(path) if path else PROJECT_ROOT / "configs" / "pipeline.yaml"
    raw = (yaml.safe_load(path.read_text()) if path.exists() else None) or {}
    inp, out, run, ndwi = (raw.get(k) or {} for k in ("inputs", "outputs", "run", "ndwi"))   # a section holding only comments is None
    cfg = Config()
    cfg.year = int(raw.get("year", cfg.year))
    cfg.engine = raw.get("engine", cfg.engine)
    cfg.output_root = out.get("root", cfg.output_root)
    cfg.logs_dir = out.get("logs", cfg.logs_dir)
    cfg.ease_grid = inp.get("ease_grid")
    cfg.building_grid_folder = inp.get("building_grid_folder")
    cfg.water_grid_folder = inp.get("water_grid_folder")
    cfg.canopy_grid_folder = inp.get("canopy_grid_folder")
    cfg.province_list_dir = inp.get("province_list_dir")
    cfg.ndwi_source = ndwi.get("source", cfg.ndwi_source)
    cfg.ndwi_root = ndwi.get("root", cfg.ndwi_root)
    cfg.ndwi_years = [int(y) for y in ndwi.get("years", cfg.ndwi_years)]
    cfg.ndwi_workers = int(ndwi.get("workers", cfg.ndwi_workers))
    cfg.ndwi_threads = int(ndwi.get("threads", cfg.ndwi_threads))
    cfg.workers = int(run.get("workers", cfg.workers))
    cfg.max_ram_gb = float(run.get("max_ram_gb", cfg.max_ram_gb))
    cfg.timeout_override_s = run.get("timeout_s", cfg.timeout_override_s)
    cfg.retry_on_timeout = bool(run.get("retry_on_timeout", cfg.retry_on_timeout))
    cfg.rows_hint_roots = list(run.get("rows_hint_roots", cfg.rows_hint_roots))
    return cfg
