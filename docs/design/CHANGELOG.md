# Design changelog (newest first)

## 2026-12-22 v10 — page brought up to date with what runs on Dagster prod
- FIXED the same day (v10b): the first v10 build had two extra `</div>` (one in the Run tab's Dagster block, one at the end of Status) that pushed the Engine versions and Status panels out of `<main>`, so they rendered shifted to the right. Found by the user in the browser; my own screenshots showed the same shift and I wrongly put it down to headless Chrome. The page is now checked with a div-nesting check (every `tab-*` panel must sit at the same depth inside `main`) before a snapshot is taken.
- Engine versions: badge and active engine = **v2.4_local** (what Dagster prod runs); v2.3 is now a LOCAL PATCH (history); new rows v2.4_local (ACTIVE, repair of invalid output geometry) and v2.5_local (READY, not deployed: fix for a delta whose parcels are all fully masked, found on prod 2026-12-18; branch `fix/empty-rice-frame`). Provenance table rows for rnr 2026 and test-result updated.
- Status: top block now shows prod numbers (rnr 2026 = 8.92M rows on 21 Dec, 3 prod runs 17/18/19 Dec, ~17 min with ~13k new/changed plots, ~3 min when nothing changed); "write to the real DB" is OK (via common-db-service, never deletes); Dagster `rnr_asset` row says prod; new rows: 18 Dec RNR failure (fix ready), delta exit 1 hides the Dagster summary (not done), `doae_fetch` failed 20-21 Dec on OpenVPN (upstream, RNR has not run since 19 Dec), flood/drought reading geometry from rnr (later), weekly full check + state backup (not set). Open questions rewritten. Unit test count corrected.
- Run & Docker: the Dagster section is now "in use on prod" (asset, host script, settings). Pipeline Flow: Trigger = Dagster `rnr_asset`; the fetch node describes the delta (fingerprint, geometry only for new/changed plots, cache for the engine); engine labels v2.4. Data Flow: RNR box says "filled daily through common-db-service", engine v2.4_local. Header chip "Dagster prod".
- Same date as the page footer. Not changed: the Pipeline Flow tab still draws one province run in the order of the engine steps (the delta pre-step is one node, not a separate branch). Snapshot: `2026-12-22_v10-rnr-pipeline.html` + `_flow/_dataflow/_versions/_status/_run.png`. Screenshots by headless Chrome through a temporary local server (Thai glyph shaping in the PNGs is the headless font fallback, not the page).

## 2026-12-15 v9 — engine v2.3_local, delta rule, Dagster step; build script repaired
- Engine versions: v2.3_local row (v2.2_local + `--only-ids`) and badge "active · v2.3_local"; v2.2_local is now a LOCAL PATCH row (history). Flow tab and the data flow label the active engine v2.3_local.
- Run tab: `delta` in the CLI table and examples (`--plan-only` first). Status tab: delta rule (all 77 provinces checked: 8.89M plots, 47,556 new, 5.40M changed, 20,789 left the registry), delta DB hand-over (never deletes rnr rows), service write mode (fake client only), Dagster `rnr_asset` tested on dev 95.
- Data Flow: RNR group sits before Flood (its link to flood no longer runs through it); "(ของเรา)" removed from the group names; sources are `docs/flowchart/rnr_platform_data_flow.mmd` / `rnr_vendor_data_flow.mmd`.
- `docs/tools/build_rnr_page.py` repaired: the drought page now embeds the data flow as mermaid consts (DATAFLOW_MMD / DFV_MMD); the block is copied and the two consts are replaced with our .mmd sources. The page it builds matches the hand-patched one of 2026-12-14 except the items above. Screenshots rendered with headless Chrome through a temporary local server (the page loads mermaid from `/_vendor/`). Snapshot: `2026-12-15_v9-rnr-pipeline.html` + `_flow/_dataflow/_versions/_status.png`.
- Not changed: the Pipeline Flow tab still draws one province run; the delta pre-step (registry check, state, merge) is described in the Run tab and docs/RUNBOOK.md only.

## 2026-12-09 v8 — copied from the drought page (it now contains RNR itself)
The drought page (updated 15:11) now draws RNR in its own ER All, Data Flow and Export. The RNR page stopped patching the older drought code and now copies these VERBATIM: ER All diagram + legend (drought tables coloured, `rnr` grey — as on the drought page), Data Flow and Export functions + panels, and the sub-menu names/order (ER: All, RNR · Data Flow: Pipeline, Export สำหรับ vendor; the ER parent opens All). The Flow, ER (RNR), Run, Engine versions and Status tabs stay ours. Screenshots `2026-12-09_v8-rnr-pipeline_*.png`.
Note: the `2026-12-09_v7-rnr-pipeline_*.png` screenshots were deleted by mistake when the v8 set was generated (v1-v6 are intact); the v7 states are described in the entries below.

## 2026-12-09 v7e — junction under farmer_info cleaned up
The T-junction of the plots line moved down (y=440 -> 462) so the dots no longer touch the `plots (read via API)` label; the "ใช้ต่อใน flood" label moved up so the two labels no longer abut; the Export page's plots line lost its double arrowhead at the junction.

## 2026-12-09 v7d — rnr -> flood link attaches to the centre of the box
The dashed link used to hit the right corner of the flood "Processing system" box (x=740 vs box 560-750). `rnr` is now centred under that box (x=655) and the line enters the middle of its bottom edge. The RNR plots input is a T-branch of the shared plots line, dropping into the centre of the Engine's top edge (no jog). Same in Export สำหรับ vendor.

## 2026-12-09 v7c — Data Flow links
RNR lane made compact and `rnr` placed directly under the flood "Processing system", so the link to flood is a short straight dashed line (no detour). flood_status -> drought now runs down the free right side and left UNDER the RNR lane (around it, not through it); plots for drought run down the left margin. Export สำหรับ vendor follows the same layout.

## 2026-12-09 v7b — Data Flow order fixed
RNR lane moved to sit directly under DOAE (it continues from agriculturist_registration and feeds the flood assessment; dashed link = planned for the daily flow, legacy batch today); the drought lane (copied unchanged) is moved below it with an SVG group transform and its bus runs down the left margin. Export สำหรับ vendor: same order (RNR row next to registration, drought row below). ER All: drought tables grey like DOAE, only rnr coloured.

## 2026-12-09 v7 — rnr_pipeline.html now built in the drought page's own design
User: "same format as drought — sub-tabs and the design inside". The page is now generated by `docs/tools/build_rnr_page.py`, which COPIES the drought page's drawing code (hand-placed SVG flow with orthogonal edges, horizontal lane Data Flow, vendor export, ER cards, zoom) and puts RNR content into it. Nav: Pipeline Flow · ER Diagram (RNR | All) · Data Flow (Data Flow | Export สำหรับ vendor) · Run & Docker · Engine versions · Status. Data Flow = drought's DOAE lane + drought lane copied + an added RNR lane (plots-only branch, no flood). Flow = Phase 0 guard/plan, Phase 1 engine, Phase 2 validate/sync. ER (RNR) drawn with drought's card helper. Replaces the mermaid versions (v6); the previous page is kept in `docs/tools/rnr_page_prev_mermaid_version.html`. Screenshots `2026-12-09_v7-rnr-pipeline_*.png`.

## 2026-12-09 v6 — rnr_pipeline.html (follows the drought page update of 2026-12-09)
New tabs "ER Diagram — All" (DOAE + drought tables copied from drought's `er_all.mmd`, plus `rnr` in green; legacy-flood relation dotted) and "Data Flow" (platform view: DOAE upstream copied from drought's `data_flow.mmd` -> API -> RNR pipeline -> `rice_insurance.rnr`; drought shown as one box; legacy flood batch noted). Flow tab phases renamed Phase 0 guard/plan, Phase 1 engine, Phase 2 validate/sync like drought's Phase 0/1. Served at http://172.23.68.95:8089/ (nginx container `rnr-docs`, same pattern as drought's :8088). Screenshots: `2026-12-09_v6-rnr-pipeline_*.png`.

## 2026-12-09 v5 — rnr_pipeline.html
Engine versions tab: v2.1_local / v2.2_local rows (our patches, with why), v2.0 marked owner-latest; status tab: full 77-province run (8.86M plots, validate OK, 1 invalid geometry), PostGIS throwaway test, lock/budget/jobs done. No new screenshots taken for this edit.

## 2026-12-08 v4 — rnr_pipeline.html
Versions renamed v1.0 (first) / v2.0 (latest, active). Engine versions tab: provenance table (which data came from which version, with evidence: v1.0 re-run matches the 2025 files on 3 small provinces; v2.0 re-run matches the owner's output) and the decisions (2026 on v2.0 first; our copy stays pristine, changes go to a new version dir). Screenshots: `2026-12-08_v4-rnr-pipeline_*.png`.

## 2026-12-08 v3 — rnr_pipeline.html
Engine switched to the owner's latest (v2.0, 2026-12-04). Flow tab: engine cluster now shows the v2.0 steps (API parcel/buffer, NDWI water cut, building+canopy, drop lines) and the wrapper's guard now also covers the owner's 01_output. New tab "Engine versions" (registry, v1.0→v2.0, which data came from which version, how to adopt a new version). Status tab: Ang Thong 2026 end-to-end run (51 s), 20 tests, production-method decision open. Screenshots: `2026-12-08_v3-rnr-pipeline_{flow,er,run,versions,status}.png`.

## 2026-12-04 v2 — rnr_pipeline.html
DB switched from our own draft tables (rnr_summary / rnr_run) to the EXISTING `rice_insurance.rnr` (owner flood-insurance-assessment). ER tab renamed "DB (rnr table)"; flow DB cluster = single `rnr` node with a dashed "gated: not enabled" edge; sync text (upsert, probability = area share, RNR_ALLOW_DB_WRITE gate); status tab updated (16 tests; real DB write NOT enabled; engine circle.py not read). Screenshots: `2026-12-04_v2-rnr-pipeline_*.png`.

## 2026-12-03 v1 — rnr_pipeline.html
First version, same look as drought_daily_pipeline.html (sidebar, GST header, light theme, mermaid 11.12 from cdnjs). Tabs: Pipeline Flow, ER Diagram, Run & Docker, Status & Open items. Screenshots: `2026-12-03_v1-rnr-pipeline_{flow,er,run,status}.png`. Source: `docs/flowchart/rnr_pipeline.html` (+ `rnr_data_flow.mmd`, `rnr_er.mmd`). Needs internet for fonts/mermaid (same as the drought page).

(Note: this file was accidentally emptied on 2026-12-09 and rewritten from the earlier entries.)
