"""Run ledger: one JSON line per province per command, appended to <output_root>/_state/runs.jsonl.

Answers "which province was run when, with which engine version, what happened" without opening logs.
Append-only; a failure to write the ledger never fails the run.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

KEEP = ("province", "year", "status", "engine", "new", "changed", "removed", "unchanged", "to_process",
        "full_rebuild", "registry_mode", "plan_file", "output", "detail", "db", "synced")


def ledger_path(output_root: str | Path) -> Path:
    return Path(output_root) / "_state" / "runs.jsonl"


def append(output_root: str | Path, cmd: str, engine: str, results: list[dict], *, apply_db: bool = False) -> int:
    """Append one line per result; returns lines written (0 on any OS error)."""
    ts = datetime.now().astimezone().isoformat(timespec="seconds")
    lines = []
    for r in results:
        row = {"ts": ts, "cmd": cmd, "engine": engine, "apply_db": bool(apply_db)}
        row.update({k: r[k] for k in KEEP if k in r and r[k] is not None})
        if "detail" in row:
            row["detail"] = str(row["detail"])[:300]
        lines.append(json.dumps(row, ensure_ascii=False, default=str))
    try:
        p = ledger_path(output_root)
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "a", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n" if lines else "")
            fh.flush()
            os.fsync(fh.fileno())
        return len(lines)
    except OSError:
        return 0
