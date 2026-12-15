"""Run lock per engine/province/year — atomic O_CREAT|O_EXCL lock file (same idea as the drought extraction
scripts; flock is unreliable over NFS). The file lives next to the outputs so every machine sharing the output
root sees it. Stale = same host and the pid is dead, or older than `max_age_s`."""
from __future__ import annotations

import contextlib
import json
import os
import socket
import time
from pathlib import Path


class Locked(RuntimeError):
    pass


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


@contextlib.contextmanager
def run_lock(lock_dir: str | Path, name: str, max_age_s: int):
    d = Path(lock_dir); d.mkdir(parents=True, exist_ok=True)
    path = d / f"{name}.lock"
    info = {"host": socket.gethostname(), "pid": os.getpid(), "start": time.time()}
    for attempt in range(2):
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            with os.fdopen(fd, "w") as f:
                json.dump(info, f)
            break
        except FileExistsError:
            try:
                cur = json.loads(path.read_text())
            except Exception:
                cur = {}
            same_host_dead = cur.get("host") == info["host"] and not _alive(int(cur.get("pid", 0) or 0))
            too_old = time.time() - float(cur.get("start", 0) or 0) > max_age_s
            if attempt == 0 and (same_host_dead or too_old):
                path.unlink(missing_ok=True)       # stale: reclaim once
                continue
            raise Locked(f"{name} is locked by {cur.get('host')}:{cur.get('pid')} since "
                         f"{time.strftime('%F %T', time.localtime(cur.get('start', 0)))}")
    try:
        yield path
    finally:
        path.unlink(missing_ok=True)
