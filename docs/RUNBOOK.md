# RNR pipeline run book

Engine versions: `scripts/engines/VERSIONS.yaml` (active = `configs/pipeline.yaml: engine`, see `docs/ENGINE_VERSIONS.md`).
Everything below writes under `outputs.root` (test phase: `test-result/`). The DB is never written unless `--apply` AND `RNR_ALLOW_DB_WRITE=1`.

## Daily rule (delta)
1. **Check ids first** (no engine, no DB):
   `python -m rnr_pipeline.cli delta --year 2026 --provinces "Ang Thong" --plan-only`
   -> counts new / changed / removed / unchanged; ids in `_state/<year>/plans/<slug>_<ts>.json`.
2. **Run only those**: same command without `--plan-only` (`--jobs N` for provinces in parallel).
3. Removed plots follow `agriculturist_registration` (dropped from our output; from `rnr` only with `--apply`).
4. New engine family or no state -> that province runs in full once.

| Plot status | Meaning | Action |
|---|---|---|
| new | id not seen before | process |
| changed | outline hash changed, or parcel<->buffer type changed (buffer resize counts: the output IS the buffer polygon) | process |
| removed | id left the registry | drop from output (and `rnr` with `--apply`) |
| unchanged | same id, outline, type | keep as is |

Buffer plots are not analysed: whole buffer = rice. Parcel plots get water / building / canopy cuts.

## Where the records are
| What | Where |
|---|---|
| Run ledger (date, engine, counts, status per province) | `<root>/_state/runs.jsonl` |
| Per-plot state (hash, type, `processed_at`, engine family, `in_output`) | `<root>/_state/<year>/<slug>.parquet` |
| Plan of each delta run | `<root>/_state/<year>/plans/` |
| DB hand-over still owed (gate closed, dry-run, DB error) | `<root>/_state/<year>/<slug>.dbpending.json`; the next `delta --apply` sends it even if nothing else changed |
| Run logs | `logs/` |
| Timing stats for budgets | `logs/runtime_stats.jsonl` (full runs only) |

## DB notes
- The state tracks what the OUTPUT file has processed; what the DB has received is tracked by `.dbpending.json`, so a blocked or failed sync is never forgotten.
- The table name is unqualified: the connection `search_path` must put `rice_insurance` first (test DB URL: `...?options=-csearch_path%3Drice_insurance,public`).
- A first load of a province into an empty table is `sync-db`, not `delta` (delta sends only ids it processed or removed).

## Full run / failures
- `python -m rnr_pipeline.cli run --year 2026 --jobs 4`; rerun the same command to continue (existing outputs are skipped, locks are per province).
- `status: failed` in the ledger -> read the log named in `detail`, fix, rerun that province. `locked` -> another run is active; do not start a second one.
- Stale DOAE cache is purged before every full run.

## Not allowed without explicit go-ahead
DB write (`--apply`), `/fs2/geodata/rnr`, server 71 / production Dagster, changing the active engine.
