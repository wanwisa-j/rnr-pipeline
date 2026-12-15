# CLAUDE.md — rnr-pipeline

Rice/Non-rice (RNR) split of DOAE plots; structured like `/fs2/wanwisa/drought_inferencing`. **Test phase.**

- `scripts/engines/` = versioned verbatim copies of angkanap's scripts (`VERSIONS.yaml` has sha256; `make engines` verifies). **Active = v2.0** (latest, 2026-12-04, imports pw + rnr_processing + circle by file name, so keep each version's dir self-contained). Never edit a version's files — adopt a new version instead (see `docs/ENGINE_VERSIONS.md`); never touch the originals under `/fs2/angkanap`.
- `src/rnr_pipeline/`: `engines.py` (manifest + hash check), `engine.py` (subprocess wrapper per engine kind, prod/owner-output guard, own NDWI root, run budget + process-group kill), `estimate.py` (time model fitted on measured runs — NOT linear), `lock.py` (O_EXCL run lock), `validate.py`, `tables.py`/`sync.py`/`db.py`
  (mirror + upsert into the EXISTING `rice_insurance.rnr`; owner flood-insurance-assessment), `pipeline.py` (Dagster-pluggable entry), `cli.py`.
- Outputs go to `test-result/` only. `/fs2/geodata/rnr` and the owner's `22_RNR_Pipeline/01_output` are refused without `--allow-prod-output`. 2025 is NOT to be rerun (user, 2026-12-08); which method production 2026 uses is undecided.
- DB: table `rice_insurance.rnr` already exists (key project_year+activity_id, no province_name) — we never create it. Dry-run unless `--apply`; non-SQLite also needs `RNR_ALLOW_DB_WRITE=1`. `probability_*` is computed at sync (area share, like flood's rnr/generation.py). **No real DB write is enabled — do not enable without the user.**
- Real engine output: `activity_id` is a **string**; both geometry columns are geometry dtype; "no part" = empty `Polygon()`.
- Run: `make build && make test`, then `make run PROVINCE="Ang Thong" YEAR=2026` (v2.0 = one province per call, no skip/dry-run/limit of its own — the wrapper adds skip-existing and dry-run). Full all-province runs only when asked.
