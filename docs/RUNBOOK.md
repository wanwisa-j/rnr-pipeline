# RNR pipeline run book

Engine versions: `scripts/engines/VERSIONS.yaml` (active = `configs/pipeline.yaml: engine`, see `docs/ENGINE_VERSIONS.md`).
Everything below writes under `outputs.root` (test phase: `test-result/`). The DB is never written unless `--apply` AND `RNR_ALLOW_DB_WRITE=1`.

## Daily rule (delta)
How the registry is read (`delta --registry auto|geometry`, default `auto`; ledger field `registry_mode`):
- **fingerprint** (normal): one fields-only search per province through the generic registrations resource (geometry_type + `area` + centroid computed by the
  server, no geometry), compared with the fingerprint stored in the state; geometry is then fetched only for the new / changed plots and written as the
  engine's DOAE cache, so the engine does not read the API at all. Whole country, nothing changed: **2 min 37 s** (measured 2026-12-16, `--jobs 3`).
- **geometry** (first run after a state without fingerprints, or `--registry geometry` as a full check): parcel + buffer streams with every geometry, hashed
  here; the same run seeds the fingerprints in the state. Whole country: **24 min 34 s** (same day, same machine).
- Why not the date columns: `update_act_date`, `update_date` and `parcel_update_date` do not move when a buffer is resized (checked on Ranong: 0 of 11 resized buffers).
  Fingerprint check on the same province: 16/16 changed shapes detected, 0/47 false alarms; whole country: 0 changes reported on 8.89M unchanged plots.
- Verified end to end (Samut Songkhram): 5 plots re-run from the cache give rice / non-rice areas and geometries identical to the full run.
- Run `--registry geometry` now and then (e.g. weekly) as a full check; the province name used for the search is the THAI name (`src/rnr_pipeline/provinces.py`).

1. **Check ids first** (no engine, no DB):
   `python -m rnr_pipeline.cli delta --year 2026 --provinces "Ang Thong" --plan-only`
   -> counts new / changed / removed / unchanged; ids in `_state/<year>/plans/<slug>_<ts>.json`.
2. **Run only those**: same command without `--plan-only` (`--jobs N` for provinces in parallel).
3. Removed plots follow `agriculturist_registration` in our output file. Nothing is ever deleted from `rnr` (decision 2026-12-15: flood filters by the registry).
4. New engine family or no state -> that province runs in full once.

| Plot status | Meaning | Action |
|---|---|---|
| new | id not seen before | process |
| changed | outline hash changed, or parcel<->buffer type changed (buffer resize counts: the output IS the buffer polygon) | process |
| removed | id left the registry | drop from our output file; its row in `rnr` is NOT deleted (flood filters by the registry itself) |
| unchanged | same id, outline, type | keep as is |

Buffer plots are not analysed: whole buffer = rice. Parcel plots get water / building / canopy cuts.

## What a run reports (summary and manifest)
`delta` prints `{"summary": {...}, "provinces": [...]}` (an older pipeline printed just the list; the Dagster step reads both). The summary says what the run used and did,
like drought's `season_daily` summary / `manifest.json`: `version` (engine id) + `version_tag` + `engine_sha256`, `pipeline_commit`, `ran_on`, `as_of` (Asia/Bangkok date),
`started_at` / `finished_at` / `seconds`, `inputs` (NDWI years and the newest file time of the building / water / canopy layers: the masks are only as fresh as these),
`registry_mode`, `plan_only`, `apply_requested`, `db` (access, service host, table), counts (`provinces_total`, `processed`, `up_to_date`, `failed`, `plots_total`, `new`,
`changed`, `removed`, `to_process`, `dropped_by_engine`, `repaired_invalid_geometry`), `db_rows_written`, `db_pending`. The same summary plus the provinces worth a look is
written to `<root>/_state/<year>/manifests/<yyyymmdd_HHMMSS>.json`. `scripts/rnr_delta_host.sh` passes `RNR_GIT_SHA` and `RNR_HOST_NAME` (the image has no git).

## Where the records are
| What | Where |
|---|---|
| Run ledger (date, engine, counts, status per province) | `<root>/_state/runs.jsonl` |
| Per-plot state (hash, type, `processed_at`, engine family, `in_output`) | `<root>/_state/<year>/<slug>.parquet` |
| Plan of each delta run | `<root>/_state/<year>/plans/` |
| Summary of each delta run (version, inputs, counts) | `<root>/_state/<year>/manifests/` |
| DB hand-over still owed (gate closed, dry-run, DB error) | `<root>/_state/<year>/<slug>.dbpending.json`; the next `delta --apply` sends it even if nothing else changed |
| Run logs | `logs/` |
| Timing stats for budgets | `logs/runtime_stats.jsonl` (full runs only) |

## DB notes
- The state tracks what the OUTPUT file has processed; what the DB has received is tracked by `.dbpending.json`, so a blocked or failed sync is never forgotten.
- The table name is unqualified: the connection `search_path` must put `rice_insurance` first (test DB URL: `...?options=-csearch_path%3Drice_insurance,public`).
- A first load of a province into an empty table is `sync-db`, not `delta` (delta sends only the ids it processed).

## Writing the common DB (`--db-access`)
- `--db-access direct` (default): `--db-url` / `RNR_DB_URL`, COPY + `ON CONFLICT` (throwaway/test databases).
- `--db-access service` (or `RNR_DB_ACCESS=service`): through common-db-service like flood (`put_rnr`) and drought: `COMMON_DB_API_BASE_URL`
  (`RNR_SERVICE_URL` overrides it, e.g. a test service; optional `COMMON_DB_API_TOKEN`), `put("rice_insurance/rnr")` in chunks of 50,000.
  The client is vendored unmodified in `src/common_db_client/`. The `rnr` resource has no delete verb: rows are never deleted.
- Both need `--apply` and `RNR_ALLOW_DB_WRITE=1`; without them it is a dry-run.

## First load of a year into rnr (done for 2026 on 2026-12-15)
`sync-db --year <y> --db-access service --apply` (with `RNR_ALLOW_DB_WRITE=1`), one province after another; a failed province is reported and the run goes on
(upserts are idempotent: just run the failed province again). Before a real load: `count` the year through the service, run one province against the
service with `dry_run` first, then one small province for real and read it back. 2026: 8,891,538 rows in ~37 min (~3,500 rows/s at batch 1,000).
The service rejects an invalid geometry with HTTP 422 for the whole 1,000-row batch: since engine v2.4_local the engine repairs invalid output geometries
(`repaired_invalid_geometry` in its summary lists them).

## Dagster
`dagster/RNR` in gip-geospatial-orchestrator runs `scripts/rnr_delta_host.sh` over SSH (`docker run --network host`, CPU/RAM limits):
chain `doae → rnr → flood → flood assessment`. Settings and the dev test steps: `docs/pipelines/rnr.md` of that repo.

## Full run / failures
- `python -m rnr_pipeline.cli run --year 2026 --jobs 4`; rerun the same command to continue (existing outputs are skipped, locks are per province).
- `status: failed` in the ledger -> read the log named in `detail`, fix, rerun that province. `locked` -> another run is active; do not start a second one.
- Stale DOAE cache is purged before every full run.

## Not allowed without explicit go-ahead
DB write (`--apply`), `/fs2/geodata/rnr`, server 71 / production Dagster, changing the active engine.
