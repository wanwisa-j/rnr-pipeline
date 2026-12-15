# RNR Pipeline — Database

**ไม่มีตารางใหม่** — เขียนลงตารางเดิม `rice_insurance.rnr` ที่ flood-insurance-assessment เป็นเจ้าของ
(`/fs2/thanakit/flood-insurance-assessment/sql/003_create_rnr.sql`; สำเนาอ้างอิง `docs/db/rnr_table_reference.sql` — ห้าม apply)
ลงทะเบียนใน common-db-service เป็น resource `rnr` (GET, search, PUT) · **สถานะ: ยังไม่ได้เขียนลง DB จริง**

## ตาราง `rice_insurance.rnr`
| คอลัมน์ | ชนิด | หมายเหตุ |
|---|---|---|
| `project_year` | integer PK | |
| `activity_id` | **text** PK | key = `(project_year, activity_id)` — **ไม่มี `province_name`** (ปี 2025 มี 9,647,123 แถว ไม่ซ้ำ) |
| `predicted_rice_area`, `predicted_nonrice_area` | double | ไร่ (m² / 1600, UTM) |
| `probability_rice`, `probability_nonrice` | double | **สัดส่วนพื้นที่** rice / (rice+nonrice) ปัด 4 ตำแหน่ง; ไม่มีพื้นที่ = 0 |
| `geometry_rice`, `geometry_nonrice` | geometry(Geometry,4326) | hex EWKB; geometry ว่าง → **NULL** |

## การแปลง engine output → `rnr`
- engine (v1.0 และ v2.0) เขียน `probability_*` เป็น NaN → **sync คำนวณใหม่จากพื้นที่** ตาม `rnr/generation.py` ของ flood pipeline (ไฟล์ output ไม่ถูกแก้)
- `activity_id` ใน output เป็น string อยู่แล้ว (ตรวจว่าเป็นตัวเลขก่อน sync เพื่อกันค่าเสีย)
- `province_name` ไม่ลง DB (ใช้แค่ชื่อไฟล์) — ถ้าต้อง join กับ drought ให้ผ่าน `agriculturist_registration`

## กติกาการเขียน (`rnr-pipeline sync-db`)
- **dry-run เป็น default** — ต้อง `--apply`
- **ชั้นที่สอง:** ฐานข้อมูลที่ไม่ใช่ SQLite ต้องตั้ง `RNR_ALLOW_DB_WRITE=1` ด้วย ไม่งั้นปฏิเสธ (docker-compose ไม่ส่งตัวแปรนี้เข้า container โดย default)
- upsert `ON CONFLICT (project_year, activity_id) DO UPDATE` 1 transaction ต่อไฟล์ (เหมือน `rnr/store.py`): **PostgreSQL = COPY เข้า TEMP table แล้ว upsert** (executemany ใช้ได้เฉพาะ SQLite; บน Postgres ถูกปฏิเสธ) — ไม่ลบแถวเก่า: แปลงที่หายจาก DOAE จะค้างอยู่ (พฤติกรรมเดียวกับของเขา)
- ไฟล์ที่ validate ไม่ผ่าน (id ซ้ำ/ไม่ใช่ตัวเลข, ปีไม่ตรง, พื้นที่ติดลบ, geometry ไม่ใช่ polygon) ไม่ถูกเขียน
- `create_all` ใช้ได้กับ SQLite (test) เท่านั้น

## ทดสอบบน PostGIS ทิ้งได้ (2026-12-08; container `postgis/postgis:16-3.4` ใน docker, ตารางสร้างจาก DDL อ้างอิงของ owner — **ไม่ใช่ DB จริง**)
| รายการ | ผล |
|---|---|
| COPY Ang Thong 2026 (40,104 แถว) | 2.0 วินาที (~20k แถว/วินาที) |
| COPY Ubon 2026 (565,318 แถว) | 62 วินาที (~9k แถว/วินาที ขณะรัน engine 3 จังหวัดพร้อมกัน) → ประมาณ 9.6M แถวต่อปี ≈ 18 นาที |
| ขนาดตาราง | 979 MB ต่อ 605k แถว (รวม index) → ~15 GB ต่อ 9.6M แถว |
| ความถูกต้อง | geometry ไม่ valid 0, SRID 4326 ทั้งหมด, ผลรวมพื้นที่ตรงไฟล์ (342,885.9 / 1,031.6 ไร่), พื้นที่เทียบ `ST_Area` (UTM) ต่างสูงสุด 0.000 ไร่, geometry ว่าง → NULL ตรง (rice 2, non-rice 37,036) |
| รันซ้ำ / แก้ค่า | upsert ซ้ำจำนวนแถวเท่าเดิม; แถวที่แก้ผิดถูกคืนค่าเมื่อ sync ซ้ำ |
| write gate | ไม่ตั้ง `RNR_ALLOW_DB_WRITE=1` → ปฏิเสธ (ทดสอบแล้ว) |
| **บั๊กที่เจอ** | เส้นทาง Postgres พังตั้งแต่แรก: `shapely.to_wkb(..., srid=…)` ไม่มีพารามิเตอร์นี้ (ต้อง `set_srid` + `include_srid=True`); SQLite ทดสอบไม่เจอ → แก้แล้วและมี unit test |

ข้อกำหนด: ต้องตั้ง `search_path` ของ connection ให้ `rice_insurance` มาก่อน (ชื่อตารางในโค้ดไม่มี schema prefix) เช่น `?options=-csearch_path%3Drice_insurance%2Cpublic`

## ยังไม่ได้ตัดสินใจ / ยังไม่ได้ทำ
1. **ใครรันนำเข้า production:** `scripts/import_rnr.py` ของ flood pipeline อ่านไฟล์จาก `/fs2/geodata/rnr/<year>/` ได้อยู่แล้ว (ใช้ COPY แบบเดียวกัน) — ต้องตกลงว่าเราจะเขียนเองหรือใช้ตัวนั้น (ยังไม่ได้ถามพี่ thanakit)
2. การเขียนจริงลง DB ยังปิดอยู่ตามที่ตกลง — ไม่เคยต่อกับ DB จริงเลย
3. ทดสอบกับ DB จริงของ production (permission, search_path, ขนาด statement_timeout/lock ตอนเขียน 9.6M แถว) ยังไม่ได้ทำ
