# rnr-pipeline

Rice / non-rice (RNR) split of DOAE registered plots: DOAE API → engine → validated geoparquet → `rice_insurance.rnr`.
Structured like the drought and DOAE pipelines (engine → validate → DB sync → docker; Dagster-pluggable later).
**Status**: runs daily on Dagster prod as step 3 of `rice_insurance_job` (doae → rnr → flood …) since 2026-12-17; outputs and state live in `test-result/`; `rice_insurance.rnr` is written through common-db-service (needs `--apply` and `RNR_ALLOW_DB_WRITE=1`).

## Flow

Where RNR sits in the platform (registration → RNR → flood → drought):

```mermaid
flowchart LR

    subgraph R["Registration"]
        direction LR
        SRC1[["Rice plot registration data<br/>(received daily)"]]
        REG[("agriculturist_registration<br/>1 row = 1 plot")]
        FI[("farmer_info<br/>1 row = 1 plot")]
        PSH[("public_status_history<br/>first value and each change<br/>of public_status")]
        SRC1 --> REG
        REG -. "year_ad + activity_id" .- FI
        REG -. "year_ad + activity_id" .- PSH
    end

    subgraph RN["RNR"]
        direction LR
        P0["Phase 0: guard + plan<br/>not the production output,<br/>skip / lock / run budget"]
        IN[["Inputs read-only:<br/>water vector, NDWI Feb median 2022-24,<br/>building + canopy vectors (per EASE grid)"]]
        ENG["Phase 1: engine v2.4_local<br/>parcel: cut permanent water, building, canopy<br/>buffer: the whole parcel is rice"]
        OUT[("geoparquet per province-year<br/>test-result/VERSION/year/")]
        VAL["Phase 2: validate<br/>schema, unique id, areas, geometry"]
        RT[("rnr<br/>1 row = 1 plot-season<br/>existing table; filled daily through common-db-service")]
        P0 --> ENG --> OUT --> VAL
        IN --> ENG
        VAL -. "sync (common-db-service, daily delta)" .-> RT
    end

    subgraph F["Flood"]
        direction LR
        SRC2[["GISTDA<br/>satellite flood extents"]]
        FG[("flood_gistda")]
        FSYS["Flood assessment"]
        OBS[("flood_observations<br/>1 row = 1 plot x 1 flood date")]
        EVT[("flood_events<br/>1 row = 1 round that<br/>meets the criteria")]
        SUM[("flood_summary<br/>1 row = 1 plot<br/>damaged / flooded / no_observation")]
        SRC2 --> FG --> FSYS --> OBS --> EVT --> SUM
    end

    subgraph D["Drought"]
        direction LR
        S2[["Sentinel-2 imagery"]]
        SM[["Spire soil moisture"]]
        DP[("drought_plots<br/>1 row = 1 plot we analyse")]
        EXT["Extract satellite series<br/>vegetation index + soil moisture"]
        PRED["Predict drought probability<br/>at plant age 20, 30, 60 ... 180 days"]
        DF[("drought_feature<br/>probability at each plant age")]
        DEC["Decide status"]
        DS[("drought_summary<br/>1 row = 1 plot still assessed<br/>monitoring / drought /<br/>need_to_confirm / non_drought")]
        DP --> EXT --> PRED --> DF --> DEC --> DS
        S2 --> EXT
        SM --> EXT
    end

    REG -- "plots and dates" --> FSYS
    REG -- "plots (read via API)" --> P0
    RT -. "used in flood<br/>(legacy batch today)" .-> FSYS
    REG -- "plots and dates" --> DP
    SUM -- "damaged = leaves<br/>(unless already drought<br/>or non_drought)" --> DP

    classDef grey fill:#EEF3F8,stroke:#7B8CA3,color:#0B2540
    class SRC1,SRC2,REG,FI,PSH,FG,FSYS,OBS,EVT,SUM,P0,IN,ENG,OUT,VAL,RT,S2,SM,DP,EXT,PRED,DF,DEC,DS grey
    style R fill:#F7F9FB,stroke:#7B8CA3
    style F fill:#F7F9FB,stroke:#7B8CA3
    style RN fill:#F7F9FB,stroke:#7B8CA3
    style D fill:#F7F9FB,stroke:#7B8CA3
```

How a run works (delta rule: only new and changed plots are processed):

```mermaid
flowchart LR
    REG[("agriculturist_registration<br/>(via DOAE API: parcel + buffer)")]
    PLAN["delta --plan-only<br/>classify ids vs state:<br/>new / changed / removed / unchanged"]
    ENG["engine v2.4_local --only-ids<br/>parcel: cut water, building, canopy<br/>buffer: whole polygon = rice"]
    MERGE["merge into province output<br/>(drop changed + removed, add delta)<br/>validate, atomic replace"]
    ST[("_state/&lt;year&gt;/&lt;slug&gt;.parquet<br/>_state/runs.jsonl")]
    DB[("rice_insurance.rnr<br/>upsert delta ids only (no deletes)<br/>gated: --apply + RNR_ALLOW_DB_WRITE=1")]
    REG --> PLAN
    ST --> PLAN
    PLAN -- "new + changed" --> ENG --> MERGE --> ST
    PLAN -- "removed" --> MERGE
    MERGE -. "sync (dry-run by default)" .-> DB
```

Table written (the existing `rice_insurance.rnr`, no migration):

```mermaid
erDiagram
    agriculturist_registration ||--o| rnr : "join on activity_id (+ year)"
    rnr {
        text activity_id PK
        int project_year PK
        double predicted_rice_area "rai"
        double predicted_nonrice_area "rai"
        double probability_rice "area share, 4 dp"
        double probability_nonrice "area share, 4 dp"
        geometry geometry_rice "NULL = no rice part"
        geometry geometry_nonrice "NULL = no non-rice part"
    }
    agriculturist_registration {
        smallint year_ad PK
        varchar province_name PK
        bigint activity_id PK
    }
```

- **parcel** plots are cut by permanent water (ponds + NDWI February median 2022–24), buildings and canopy; slivers under 2 m are dropped.
- **buffer** plots (circle around a GPS point) are not analysed: the whole polygon is rice.
- A plot is **changed** when its outline hash or its parcel/buffer type changes (a buffer resize counts: the output is the buffer polygon). **Removed** plots leave our output file but are never deleted from `rnr` (flood filters by the registry).
- The rnr row count is close to, not guaranteed equal to, the registry: the engine can drop a plot that has no rice left.

| Path | Purpose |
|---|---|
| `scripts/engines/` | versioned engines + `VERSIONS.yaml` manifest with sha256: v1.0 baseline, v2.0 owner's latest (pristine copy), v2.1–v2.4 local patches (v2.3 adds `--only-ids`, v2.4 repairs invalid output geometry), **v2.4_local active** (what Dagster prod runs); v2.5_local (empty-rice fix) is ready on branch `fix/empty-rice-frame`, not deployed |
| `src/rnr_pipeline/` | wrapper: engine runner + prod guard, delta rule (`delta.py`), run ledger, validation, DB tables/sync, CLI, Dagster-pluggable `pipeline.py` |
| `docs/ENGINE_VERSIONS.md` | which engine version, what changed v1.0→v2.0, which data came from which, how to adopt a new version |
| `docs/db_schema.md`, `docs/db/rnr_table_reference.sql` | DB: uses the existing `rice_insurance.rnr` (reference copy, do not apply) |
| `docs/flowchart/rnr_pipeline.html` | overview page (flow, DB ER, ER all, data flow, run, versions, status) — same style as the drought page; `.mmd` sources alongside (ER All, Data Flow and Export are copied verbatim from the drought page — it already contains RNR) |
| `serve/` | nginx config + compose that publish the page at :8089 |
| `docs/RUNBOOK.md` | run book: daily delta rule, where records are, failures, what is not allowed |
| `scripts/rnr_delta_host.sh` | what Dagster starts on a shared host: `docker run --network host`, CPU/RAM limits, runs `delta` |
| `src/common_db_client/` | vendored common-db client (unmodified) for `--db-access service` |
| `docs/dagster_plug.md` | how to plug into Dagster later |
| `tests/` | unit tests, no data/DB/network needed |
| `Dockerfile`, `docker-compose.yaml`, `Makefile` | run everything via docker |

## Open the page
The page is served at port 8089 of the docs host (internal network) — nginx container `rnr-docs`, read-only, serves `docs/flowchart/` (only .html; Mermaid served locally). The page is generated: `python3 docs/tools/build_rnr_page.py` copies the drawing code of the drought page (so it keeps the same design) and fills in RNR content — re-run it when the drought page changes. Start/stop: `docker compose -f serve/docker-compose.yaml up -d` / `down`. Edits to the HTML show up on refresh.

## Use (docker)
```bash
make build
make test
make engines                                       # list engine versions, verify hashes
make plan    PROVINCE="Ang Thong" YEAR=2026        # read-only
make dry-run PROVINCE="Ang Thong" YEAR=2026        # prints engine command, writes nothing
make run     PROVINCE="Ang Thong" YEAR=2026        # one province -> test-result/ (Ang Thong ~1 min, Ubon ~34 min; needs network)
make run-all YEAR=2026 JOBS=3                      # all provinces, biggest first (hours; only on request)
RNR_DB_URL=<TEST db url> make sync-dry PROVINCE="Ang Thong"   # dry-run; --apply only on SQLite
```
CLI: `rnr-pipeline [--engine <id>] {engines,plan,run,delta,validate,sync-db,all,init-db} --provinces … --year …`

## Safety
- Never call an engine without an output root: v1.0 defaults to `/fs2/geodata/rnr` (production), v2.0 to the owner's `22_RNR_Pipeline/01_output`. The wrapper refuses both.
- `/fs2`, `/fs6` are mounted read-only in the container; originals are never modified.
- DB: dry-run by default; a real write needs `--apply` AND `RNR_ALLOW_DB_WRITE=1` (set in the repo `.env`, which prod and dev share through NFS). Real writes are enabled and in daily use since 2026-12-17; rows are never deleted.
- Upsert per file in one transaction (same as flood-insurance-assessment `rnr/store.py`; PostgreSQL = COPY into a temp table + `ON CONFLICT`, tested on a throwaway PostGIS); `probability_*` computed as area share.
- Per-province run budget is estimated (not fixed) and a lock prevents two runs of the same engine/province/year.

## Delta rule

`python -m rnr_pipeline.cli delta --year 2026 --provinces "Ang Thong" --plan-only` classifies plots against the registry (new / changed outline or type / removed) and, without `--plan-only`, runs the engine only on new + changed ids and merges. Removed plots follow `agriculturist_registration` in our output; their rows in `rnr` are never deleted (flood filters by the registry). Registry read: `--registry auto` = fingerprint (area + centroid from the server; whole country 2.6 min) once the state is seeded, `geometry` = full read (24.6 min). State: `<output_root>/_state/`; ledger: `_state/runs.jsonl`. DB writes need `--apply` and `RNR_ALLOW_DB_WRITE=1`, either `--db-url` (direct, test DBs) or `--db-access service` (common-db-service, like flood and drought). Full procedure: [docs/RUNBOOK.md](docs/RUNBOOK.md).
