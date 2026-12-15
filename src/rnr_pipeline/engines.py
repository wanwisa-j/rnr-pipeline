"""Engine versions: scripts/engines/VERSIONS.yaml is the manifest (verbatim copies of the owner's scripts + sha256)."""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

import yaml

from .config import ENGINES_DIR, MANIFEST, PROJECT_ROOT, Config


@dataclass
class Engine:
    id: str
    dir: Path
    entry: str
    kind: str                 # "batch" (v1.0: many provinces per call) | "single-province" (v2.0)
    version_tag: str | None   # v2.0 writes under <out-root>/<version_tag>/<year>/
    files: list[dict]
    supports_only_ids: bool = False

    @property
    def script(self) -> Path:
        return self.dir / self.entry

    @property
    def helper_script(self) -> Path:
        """rnr_processing.py inside the engine dir (province discovery, shared helpers)."""
        return self.dir / "rnr_processing.py"


def load_manifest(path: Path = MANIFEST) -> dict:
    return yaml.safe_load(Path(path).read_text())


def get_engine(cfg: Config | None = None, engine_id: str | None = None, manifest: dict | None = None) -> Engine:
    m = manifest or load_manifest()
    eid = engine_id or (cfg.engine if cfg and cfg.engine else None) or m["active"]
    if eid not in m["engines"]:
        raise KeyError(f"unknown engine {eid!r}; known: {sorted(m['engines'])}")
    e = m["engines"][eid]
    return Engine(eid, PROJECT_ROOT / e["dir"], e["entry"], e["kind"], e.get("version_tag"), e["files"], bool(e.get("supports_only_ids", False)))


def verify(engine: Engine) -> list[dict]:
    """Compare each file's sha256 with the manifest (guards against an edited 'verbatim' copy)."""
    out = []
    for f in engine.files:
        p = engine.dir / f["file"]
        actual = hashlib.sha256(p.read_bytes()).hexdigest() if p.exists() else None
        out.append({"file": f["file"], "ok": actual == f["sha256"], "missing": actual is None})
    return out
