"""rnr-pipeline CLI.  Every subcommand is safe by default: `plan`/`validate` are read-only, `sync-db`
is a dry-run unless --apply, and writes into the engine's production output are refused."""
from __future__ import annotations

import argparse
import json
import os
import sys

from .config import load_config
from .engine import discover_provinces, engine_output_path, run_province
from .engines import get_engine, load_manifest, verify
from .pipeline import run_province_year
from .sync import sync_file
from .validate import ValidationError, read_output, validate_frame


def discover_provinces_with_fallback(province_list_dir, year: int, cfg, oldest: int = 2019) -> list[str]:
    """The province list comes from a static export folder that only holds past years (2019-2025 today). For a year
    without files (2026, 2027, ...) use the newest earlier year that has some: the 77 provinces do not change."""
    for y in range(int(year), oldest - 1, -1):
        provs = discover_provinces(province_list_dir, y, cfg)
        if provs:
            if y != int(year):
                print(f"province list: no export for {year}, using {y}", file=sys.stderr)
            return provs
    sys.exit(f"no provinces found in {province_list_dir} for any year {oldest}..{year}")


def _provinces(args, cfg) -> list[str]:
    if args.provinces:
        return args.provinces
    if not cfg.province_list_dir:
        sys.exit("give --provinces or set inputs.province_list_dir in the config")
    provs = discover_provinces_with_fallback(cfg.province_list_dir, args.discover_year or args.year, cfg)
    if getattr(args, "exclude", None):
        ex = {p.lower().replace(" ", "") for p in args.exclude}
        provs = [p for p in provs if p.lower().replace(" ", "") not in ex]
    return provs


def _db_url(args) -> str | None:
    return args.db_url or os.environ.get("RNR_DB_URL")


def _open_db(args):
    """None (no DB asked) | SQLAlchemy engine (--db-url, direct) | CommonDbClient (--db-access service).
    Service mode writes the common DB through common-db-service like flood (put_rnr) and drought do: COMMON_DB_API_BASE_URL
    (RNR_SERVICE_URL overrides it, e.g. a test service), optional COMMON_DB_API_TOKEN."""
    if (args.db_access or "direct") == "service":
        from common_db_client import CommonDbClient
        base = os.environ.get("RNR_SERVICE_URL") or os.environ.get("COMMON_DB_API_BASE_URL")
        if not base:
            sys.exit("--db-access service needs COMMON_DB_API_BASE_URL (or RNR_SERVICE_URL)")
        # batch_size 1000 and timeout 150 s: same as flood's build_service_access (geometry payloads are large; API limit 5,000)
        return CommonDbClient(base, os.environ.get("COMMON_DB_API_TOKEN") or None, batch_size=1000, timeout=150.0)
    url = _db_url(args)
    if not url:
        return None
    from .db import make_engine
    return make_engine(url)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="rnr-pipeline")
    ap.add_argument("--config", default=None)
    ap.add_argument("--output-root", default=None)
    ap.add_argument("--engine", default=None, help="engine id from scripts/engines/VERSIONS.yaml (default: active)")
    ap.add_argument("--allow-prod-output", action="store_true", help="allow writing to /fs2/geodata/rnr (off by default)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p, many=True):
        p.add_argument("--year", type=int, default=None)
        p.add_argument("--provinces", nargs="+" if many else 1, default=None)
        p.add_argument("--exclude", nargs="+", default=None)
        p.add_argument("--discover-year", type=int, default=None,
                       help="year of the DOAE export used to list provinces (default: --year; the export of the running year may not exist yet)")

    sub.add_parser("engines", help="list engine versions and verify their file hashes (read-only)")
    p = sub.add_parser("plan", help="show which province-years would run / skip (read-only)")
    common(p)
    p = sub.add_parser("init-db", help="create the tables in a SQLite TEST db (refused for Postgres)")
    p.add_argument("--db-url", default=None)
    p = sub.add_parser("run", help="run the engine (no DB)")
    common(p)
    p.add_argument("--force", action="store_true")
    p.add_argument("--limit-grids", type=int, default=None, help="engine v1.0 only")
    p.add_argument("--dry-run", action="store_true", help="print the engine command, write nothing")
    p.add_argument("--timeout-s", type=int, default=None, help="fixed per-province run limit in seconds (overrides the estimated budget; no retry)")
    p.add_argument("--jobs", type=int, default=1, help="provinces in parallel (each one is its own docker-side process tree); biggest first")
    p = sub.add_parser("validate", help="validate existing outputs (read-only)")
    common(p)
    p = sub.add_parser("sync-db", help="validate + sync existing outputs to DB (dry-run unless --apply)")
    common(p)
    p.add_argument("--db-url", default=None, help="SQLAlchemy URL (or env RNR_DB_URL)")
    p.add_argument("--db-access", choices=["direct", "service"], default=os.environ.get("RNR_DB_ACCESS", "direct"),
                   help="direct = --db-url / RNR_DB_URL; service = common-db-service (COMMON_DB_API_BASE_URL)")
    p.add_argument("--apply", action="store_true")
    p.add_argument("--write-method", choices=["auto", "copy", "executemany"], default="auto")
    p = sub.add_parser("delta", help="check which plots are NEW / CHANGED / REMOVED, then process only those (no DB unless --apply)")
    common(p)
    p.add_argument("--plan-only", action="store_true", help="only classify the plots (ids are written to _state/<year>/plans/); no engine run")
    p.add_argument("--jobs", type=int, default=1, help="provinces in parallel")
    p.add_argument("--db-url", default=None)
    p.add_argument("--db-access", choices=["direct", "service"], default=os.environ.get("RNR_DB_ACCESS", "direct"),
                   help="direct = --db-url / RNR_DB_URL; service = common-db-service (COMMON_DB_API_BASE_URL)")
    p.add_argument("--apply", action="store_true")
    p.add_argument("--keep-work", action="store_true", help="keep the temporary delta folder (_delta/)")
    p.add_argument("--registry", choices=["auto", "geometry"], default=os.environ.get("RNR_REGISTRY_MODE", "auto"),
                   help="auto = fingerprint read (area + centroid from the server, geometry only for new/changed plots) once the "
                        "state is seeded, else the full geometry read; geometry = always the full geometry read (full check)")
    p = sub.add_parser("all", help="run -> validate -> sync (dry-run DB unless --apply)")
    common(p)
    p.add_argument("--force", action="store_true")
    p.add_argument("--limit-grids", type=int, default=None)
    p.add_argument("--db-url", default=None)
    p.add_argument("--apply", action="store_true")

    args = ap.parse_args(argv)
    if args.cmd == "init-db":
        from .db import create_all, make_engine
        create_all(make_engine(_db_url(args) or sys.exit("init-db needs --db-url or RNR_DB_URL")))
        print("tables created")
        return 0
    cfg = load_config(args.config)
    if args.engine:
        cfg.engine = args.engine
    if getattr(args, "timeout_s", None):
        cfg.timeout_override_s = args.timeout_s
    if args.cmd == "engines":
        m = load_manifest()
        rows = []
        for eid in m["engines"]:
            e = get_engine(cfg, eid, m)
            rows.append({"id": eid, "active": eid == (cfg.engine or m["active"]), "kind": e.kind, "dir": str(e.dir),
                         "files": verify(e)})
        print(json.dumps(rows, indent=2))
        return int(any(not f["ok"] for r in rows for f in r["files"]))
    if args.output_root:
        cfg.output_root = args.output_root
    args.year = args.year or cfg.year
    provs = _provinces(args, cfg)
    results, rc = [], 0

    if args.cmd == "plan":
        for pr in provs:
            out = engine_output_path(cfg, get_engine(cfg), pr, args.year)
            from .engine import plan_budget
            b, rows, spk = plan_budget(cfg, get_engine(cfg), pr, args.year)
            results.append({"province": pr, "year": args.year, "action": "skip" if out.exists() else "run",
                            "budget_s": b, "rows_hint": rows, "output": str(out)})
    elif args.cmd == "run":
        from concurrent.futures import ThreadPoolExecutor, as_completed
        from .estimate import rows_hint
        from .naming import province_slug
        if args.jobs > 1:      # biggest first: the long jobs start early, small ones fill the gaps
            provs = sorted(provs, key=lambda p_: -(rows_hint(province_slug(p_), args.year,
                                                                list(cfg.rows_hint_roots) + [cfg.output_root]) or 0))

        def _one(pr_):
            return run_province(cfg, pr_, args.year, force=args.force, limit_grids=args.limit_grids,
                                dry_run=args.dry_run, allow_prod_output=args.allow_prod_output,
                                parallel_jobs=args.jobs)
        with ThreadPoolExecutor(max_workers=max(args.jobs, 1)) as ex:     # work is subprocess-bound; threads only wait
            futs = {ex.submit(_one, pr_): pr_ for pr_ in provs}
            for f in as_completed(futs):
                r = f.result()
                print(f"[{len(results) + 1}/{len(provs)}] {r.province}: {r.status} {r.detail[:120]}", file=sys.stderr, flush=True)
                results.append(r.__dict__)
                rc |= r.status in ("failed", "locked")
    elif args.cmd == "delta":
        import time as _time
        from concurrent.futures import ThreadPoolExecutor, as_completed
        from .delta import run_delta
        t_delta = _time.time()
        db = _open_db(args)

        def _d(pr_):
            try:
                return run_delta(cfg, pr_, args.year, plan_only=args.plan_only, db=db, apply_db=args.apply,
                                 allow_prod_output=args.allow_prod_output, parallel_jobs=args.jobs, keep_work=args.keep_work,
                                 registry_mode=args.registry)
            except Exception as exc:                          # one province must not stop the others
                return {"province": pr_, "year": args.year, "status": "failed", "detail": f"{type(exc).__name__}: {exc}"}
        with ThreadPoolExecutor(max_workers=max(args.jobs, 1)) as ex:
            futs = {ex.submit(_d, pr_): pr_ for pr_ in provs}
            for f in as_completed(futs):
                r = f.result()
                print(f"[{len(results) + 1}/{len(provs)}] {r['province']}: {r['status']} "
                      f"new={r.get('new')} changed={r.get('changed')} removed={r.get('removed')} unchanged={r.get('unchanged')} "
                      f"{str(r.get('detail', ''))[:100]}", file=sys.stderr, flush=True)
                results.append({k: v for k, v in r.items() if k not in ("new_ids", "changed_ids", "removed_ids")})
                rc |= r["status"] in ("failed", "locked")
    elif args.cmd == "validate":
        for pr in provs:
            out = engine_output_path(cfg, get_engine(cfg), pr, args.year)
            try:
                results.append({"province": pr, "status": "ok", **validate_frame(read_output(out), args.year)})
            except (ValidationError, FileNotFoundError, OSError) as exc:
                results.append({"province": pr, "status": "invalid", "detail": str(exc)})
                rc = 1
    elif args.cmd == "sync-db":
        eng = _open_db(args)
        if eng is None:
            sys.exit("sync-db needs --db-url / RNR_DB_URL, or --db-access service")
        for i, pr in enumerate(provs, 1):
            out = engine_output_path(cfg, get_engine(cfg), pr, args.year)
            try:
                r = {"province": pr, **sync_file(eng, out, args.year, apply=args.apply, method=args.write_method)}
            except (ValidationError, FileNotFoundError, OSError, PermissionError) as exc:
                r = {"province": pr, "status": "invalid", "detail": str(exc)}
                rc = 1
            except Exception as exc:                          # service / network error: report, go on (upserts are idempotent)
                r = {"province": pr, "status": "failed", "detail": f"{type(exc).__name__}: {exc}"[:500]}
                rc = 1
            print(f"[{i}/{len(provs)}] {pr}: {r.get('status', 'ok')} rows={r.get('rows')} written={r.get('written')} "
                  f"{r.get('seconds')}s {str(r.get('detail', ''))[:100]}", file=sys.stderr, flush=True)
            results.append(r)
    elif args.cmd == "all":
        url = _db_url(args)
        for pr in provs:
            r = run_province_year(cfg, pr, args.year, engine_url=url, apply_db=args.apply, force=args.force,
                                  limit_grids=args.limit_grids, allow_prod_output=args.allow_prod_output)
            results.append(r)
            rc |= r["status"] == "failed"

    if args.cmd in ("run", "delta", "sync-db", "all") and not getattr(args, "dry_run", False):
        from . import ledger
        ledger.append(cfg.output_root, args.cmd, get_engine(cfg).id, results, apply_db=getattr(args, "apply", False))
    if args.cmd == "delta":                                   # {"summary": what this run used and did, "provinces": [...]}
        import time as _time
        from . import summary as _summary
        summ = _summary.build_summary(cfg, get_engine(cfg), args.year, results, plan_only=args.plan_only, apply_requested=args.apply,
                                      db_access=args.db_access, jobs=args.jobs, started=t_delta, finished=_time.time())
        try:
            summ["manifest"] = str(_summary.write_manifest(cfg.output_root, args.year, summ, results))
        except OSError as exc:                                # the manifest is a record, never a reason to fail the run
            summ["manifest"] = None
            print(f"manifest not written: {exc}", file=sys.stderr)
        print(json.dumps({"summary": summ, "provinces": results}, indent=2, default=str))
        return int(rc)
    print(json.dumps(results, indent=2, default=str))
    return int(rc)


if __name__ == "__main__":
    raise SystemExit(main())
