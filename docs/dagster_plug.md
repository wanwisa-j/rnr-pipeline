# Plugging into Dagster (later)

Engine ที่ใช้ตอนนี้คือ v2.0 (จังหวัดเดียวต่อครั้ง, ~1 นาทีสำหรับ Ang Thong) — partition จังหวัด-ปี ตรงกับธรรมชาติของ engine อยู่แล้ว; ดู `ENGINE_VERSIONS.md`

ยังไม่ได้ผูก Dagster — โครงนี้เตรียมไว้ให้ plug ได้โดยไม่แก้ engine

## จุดเสียบ
`rnr_pipeline.pipeline.run_province_year(cfg, province, year, engine_url=None, apply_db=False, force=False, limit_grids=None)`
คืน `dict` ที่ serialise เป็น JSON ได้ (`status`, `output`, `log`, `detail`, `db` = สถิติ/ผล sync) → ใช้เป็น output metadata ของ asset ได้ตรง ๆ
โดยไม่ต้อง import Dagster ในแพ็กเกจนี้

## แนวทาง (เหมือน DOAE / drought ใน gip-geospatial-orchestrator)
Dagster (server 72) ไม่รันงานหนักเอง → SSH ไป server 71 → `docker compose run --rm rnr all --provinces … --year … [--apply]`
- 1 asset ต่อ stage หรือ 1 asset ต่อ `all` ก็ได้; partition ตามจังหวัด-ปี (1 partition = 1 `run_province_year`)
- exit code ของ CLI: 0 = ทุกจังหวัดผ่าน, 1 = มีจังหวัด failed/invalid
- skip-existing เป็น default (engine + wrapper) → rerun ปลอดภัย; `--force` เท่านั้นที่เขียนทับ
- `RNR_DB_URL` ส่งผ่าน env ของ compose; ไม่ใส่ = ไม่แตะ DB; ใส่แต่ไม่มี `--apply` = dry-run
- ต้องกำหนด `--output-root` ของ production ให้ชัด และต้อง `--allow-prod-output` (guard กันเขียนลง `/fs2/geodata/rnr` โดยพลาด)

## ก่อน plug ต้องตกลง
1. DB: ใช้ตารางเดิม `rice_insurance.rnr` — ต้องตกลงช่องทางเขียนจริง (COPY / API / `import_rnr.py` ของ flood) และเปิด `RNR_ALLOW_DB_WRITE=1` เฉพาะตอนพร้อม (ดู `db_schema.md`)
2. schedule / ลำดับต่อจาก DOAE daily fetch (RNR ดึง DOAE จาก API เอง ไม่ผ่าน PostGIS)
3. lock กันรันซ้อนข้ามเครื่อง (ต้นฉบับพังเพราะรันซ้อน — ดู `RUN_RNR_2026_original.md` ข้อ 5) — ยังไม่มีใน wrapper นี้
