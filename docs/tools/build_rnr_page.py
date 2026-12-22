#!/usr/bin/env python3
"""Builds docs/flowchart/rnr_pipeline.html in the SAME design as the drought page.

The drawing code (flow primitives, orthogonal edges, data-flow lanes, vendor export, ER cards, zoom) is COPIED at build
time from /fs2/wanwisa/drought_inferencing/docs/flowchart/drought_daily_pipeline.html; only the content (nodes, edges,
tables, one extra RNR lane) is ours. Re-run after the drought page changes:  python3 docs/tools/build_rnr_page.py
Kept outside docs/flowchart/ on purpose: nginx serves that folder.
"""
import re, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs/flowchart/rnr_pipeline.html"
SRC = Path("/fs2/wanwisa/drought_inferencing/docs/flowchart/drought_daily_pipeline.html").read_text()
CUR = OUT.read_text()                       # previous build: CSS, logo and the Run / Versions / Status panels are reused
# ER All: copied VERBATIM from the drought page (the ERALL_MMD embedded in its html is what its tab renders). No colour changes,
# no extra tables: the drought page already contains rnr. Written to rnr_er_all.mmd so the source stays readable.
ER_ALL = re.search(r"const ERALL_MMD=`(.*?)`;", SRC, re.S).group(1)
(ROOT / "docs/flowchart/rnr_er_all.mmd").write_text(ER_ALL)


def between(text, start, end, incl_end=False):
    a = text.index(start); b = text.index(end, a + len(start))
    return text[a:b + (len(end) if incl_end else 0)]


# ---------------------------------------------------------------- pieces copied from the drought page
FLOW_A = between(SRC, "(function buildFlow(){", "const SP=560,RT=960,FR=1130;")
FLOW_A = FLOW_A.replace("const W=1850,H=3680,TX=70,R=6,CH=6.5;", "const W=1700,H=2960,TX=70,R=6,CH=6.5;")
FLOW_A = FLOW_A.replace("'Daily inference pipeline flowchart'", "'RNR pipeline flowchart'")
FLOW_A = re.sub(r"\n  cluster\(-20,90,1800,570,[^\n]*\n  cluster\(-30,705,1800,2790,[^\n]*\n",
                "\n  cluster(-20,90,1620,590,'Phase 0 — Guard และ plan');\n"
                "  cluster(-30,705,1630,1190,'Phase 1 — Engine v2.4_local (ต่อจังหวัด-ปี)');\n"
                "  cluster(-30,1930,1630,980,'Phase 2 — Validate และ sync');\n", FLOW_A)
assert "Phase 2 — Validate" in FLOW_A, "cluster lines not replaced"
FLOW_B1 = between(SRC, "  // edges: [from,to,label,waypoints]", "// straight down", True)
FLOW_B2 = between(SRC, "  E.forEach(([a,b,label,way])=>{", "})();", True)
ZOOM = between(SRC, "(function(){\n  let z=1;", "})();", True)
LOADM = between(SRC, "function loadMermaid(cb,fail){", "// ── DATA FLOW", False)
LOADM = re.sub(r"window\.mermaid\.render\('era-svg',ERALL_MMD\)", "window.mermaid.render('era-svg',ERALL_MMD)", LOADM)
DF = between(SRC, "let dfDone=false;", "let dfvDone=false;")
DFV = between(SRC, "let dfvDone=false;", "function showDF(sec){")
ER_HELP = between(SRC, "const NS='http://www.w3.org/2000/svg';\nconst e=", "(function drawER(){")

# ---- Data Flow + Export: the drought page now draws RNR itself, so both functions are copied VERBATIM (no patching).
#      (Earlier builds patched the older, RNR-free drought code; that approach was dropped on 2026-12-09.)
# Since 2026-12-14 the drought page draws the data flow from mermaid sources embedded as consts (DATAFLOW_MMD / DFV_MMD) next to
# addZoom/drawFlow. That block is copied verbatim; the two consts are replaced with OUR sources (docs/flowchart/rnr_*_data_flow.mmd),
# which start from the drought page's text and carry our changes (RNR box before Flood, no "(ของเรา)", engine version).
import json
DF_BLOCK = between(SRC, "// ── DATA FLOW: mermaid", "let dfDone=false;")
assert "const DATAFLOW_MMD=" in DF_BLOCK and "const DFV_MMD=" in DF_BLOCK, "the drought page no longer embeds DATAFLOW_MMD / DFV_MMD"
for _name, _file in (("DATAFLOW_MMD", "rnr_platform_data_flow.mmd"), ("DFV_MMD", "rnr_vendor_data_flow.mmd")):
    _src = (ROOT / "docs/flowchart" / _file).read_text()
    DF_BLOCK = re.sub(r"const %s=.*?;\n" % _name, lambda m, n=_name, t=_src: "const %s=%s;\n" % (n, json.dumps(t, ensure_ascii=False)), DF_BLOCK, count=1, flags=re.S)
assert "RNR" in DF_BLOCK

# ---------------------------------------------------------------- our flow content
NODES = r"""const SP=520,RT=1130,FR=1450;
  node('TRIGGER','pill',SP,40,'ok',['Trigger · Dagster rnr_asset (doae_preparation → rnr → flood) หรือรันมือ (make run / delta)']);
  // Phase 0
  node('GUARD','dia',SP,180,'dec',['output root เป็นของ production / ของพี่?','(/fs2/geodata/rnr · 22_RNR_Pipeline/01_output)']);
  node('REFUSE','pill',RT,180,'rred',['ปฏิเสธ — PermissionError (ต้องใส่ --allow-prod-output)']);
  node('EXISTS','dia',SP,320,'dec',['output ของจังหวัด-ปีนี้','มีอยู่แล้ว? (ไม่ใช่ --force)']);
  node('LOCK','dia',SP,460,'dec',['lock ของ engine / จังหวัด / ปี','ว่างอยู่?']);
  node('LOCKED','pill',RT,460,'skp',['ข้าม — มี process/เครื่องอื่นรันอยู่']);
  node('BUDGET','rect',SP,600,'dbs',['คำนวณงบเวลาต่อจังหวัด (ไม่ใช่ค่าคงที่)','โมเดลเวลา × จำนวนแถวรอบล่าสุด × safety × จำนวน jobs','เรียนรู้จาก logs/runtime_stats.jsonl · scale ไม่ต่ำกว่า 1']);
  // Phase 1
  node('RUN','rect',SP,790,'ml',['รัน engine v2.4_local (subprocess · process group ของตัวเอง)','--province · --year · --out-root · --ndwi-root']);
  node('WATCH','rect',RT,790,'amber',['ผู้เฝ้าเวลา: เกินงบ → ฆ่าทั้ง process group','retry 1 ครั้ง (งบ × 2) · ยังเกิน → failed (timeout)']);
  node('FETCH','rect',SP,930,'dbs',['1. delta: เช็คทั้งจังหวัดด้วย fingerprint (พื้นที่ + จุดศูนย์กลางจากเซิร์ฟเวอร์)','ดึง geometry เฉพาะแปลงใหม่/เปลี่ยน (parcel | buffer) → แคชให้เอนจิน','buffer → ข้าวทั้งแปลง ไม่ตัดอะไร']);
  node('REGDB','cyl',RT,930,'dbs',['agriculturist_registration · API','base · อ่านอย่างเดียว']);
  node('WATER','rect',SP,1070,'dbs',['2. น้ำในแปลง parcel (water vector ∩ แปลง)','แยกเป็นบ่อ · น้ำ ≥ 15% หรือบ่อ ≥ 1 ไร่ → ตรวจ NDWI','น้ำ < 15% และบ่อ < 1 ไร่ → ตัดเลย']);
  node('NDWICHK','dia',SP,1220,'dec',['NDWI Feb median ≥ 0.2','ใน ≥ 2 จาก 3 ปี (2022–24)?']);
  node('CUTW','pill',RT,1220,'rred',['ตัดน้ำ → non-rice']);
  node('BC','rect',SP,1370,'dbs',['3. อาคาร + canopy (≥ 0.25 ไร่) ต่อกริด EASE','feature ∩ แปลง → ลบออกจากแปลงที่ตัดน้ำแล้ว']);
  node('DIFF','rect',SP,1510,'ml',['4. rice difference (v2.2_local)','ลบ mask ทีละชิ้นส่วนที่ชนแปลง · ผลเท่า v2.0 แต่เร็วกว่า','geometry พัง → safe_difference (make_valid / buffer0 / precision)']);
  node('SLIV','rect',SP,1660,'ml',['4.5 ทิ้งส่วนข้าวที่แคบกว่า 2 ม. → non-rice','rice + non-rice = พื้นที่แปลง']);
  node('OUTF','cyl',SP,1810,'io',['geoparquet ต่อจังหวัด-ปี','test-result/VERSION/year/rnr_{prov}_{year}_filter0.25rai_grid_database.geoparquet']);
  // Phase 2
  node('VAL','rect',SP,2000,'dbs',['Validate','schema · activity_id ไม่ซ้ำ/เป็นตัวเลข · ปีตรง · พื้นที่ ≥ 0','geometry เป็น polygon · รายงานจำนวนที่ไม่ valid']);
  node('VALOK','dia',SP,2140,'dec',['validate ผ่าน?']);
  node('VFAIL','pill',RT,2140,'rred',['failed — ไม่เขียน']);
  node('APPLY','dia',SP,2280,'dec',['--apply ?']);
  node('DRY','pill',RT,2280,'skp',['dry-run — แสดงสถิติเท่านั้น (default)']);
  node('GATE','dia',SP,2420,'dec',['SQLite ทดสอบ หรือ','RNR_ALLOW_DB_WRITE=1 ?']);
  node('GATED','pill',RT,2420,'rred',['ปฏิเสธ — gate ปิด (ตอนนี้ปิดอยู่)']);
  node('SYNC','rect',SP,2570,'ml',['Sync: COPY เข้า temp table → INSERT … ON CONFLICT DO UPDATE','key (project_year, activity_id) · 1 transaction ต่อไฟล์','probability = สัดส่วนพื้นที่ · geometry ว่าง → NULL']);
  node('DBN','cyl',SP,2720,'io',['rice_insurance.rnr','ตารางเดิม (flood-insurance-assessment) · ไม่ต้อง migrate','ปี 2026 ยังว่าง · ยังไม่ได้เขียนจริง']);
  node('DONE','pill',SP,2850,'ok',['Run complete / จังหวัดถัดไป']);
  node('NEXT','pill',RT,2720,'amber',['ใช้ต่อที่ flood: geometry_nonrice ตัดพื้นที่ที่ไม่ใช่นา','(ตอนนี้ legacy batch · flow รายวันยังไม่ใช้ — รอยืนยันกับพี่ thanakit)']);

"""
EDGES = r"""
  S('TRIGGER','GUARD');
  e('GUARD','REFUSE','YES',[P('GUARD','r'),P('REFUSE','l')]);
  S('GUARD','EXISTS','NO');
  e('EXISTS','VAL','YES — ข้ามการรัน ไป validate',[P('EXISTS','l'),[140,320],[140,2000],P('VAL','l')]);
  S('EXISTS','LOCK','NO');
  e('LOCK','LOCKED','NO',[P('LOCK','r'),P('LOCKED','l')]);
  S('LOCK','BUDGET','YES');
  S('BUDGET','RUN');
  e('RUN','WATCH','ระหว่างรัน',[P('RUN','r'),P('WATCH','l')]);
  S('RUN','FETCH');
  e('REGDB','FETCH','',[P('REGDB','l'),P('FETCH','r')]);
  S('FETCH','WATER','parcel');
  S('WATER','NDWICHK','ต้องตรวจ NDWI');
  e('WATER','CUTW','น้ำน้อย + บ่อเล็ก → ตัดเลย',[P('WATER','r'),[RT,1070],P('CUTW','t')]);
  e('NDWICHK','CUTW','YES',[P('NDWICHK','r'),P('CUTW','l')]);
  S('NDWICHK','BC','NO — คืนเป็นข้าว');
  e('CUTW','BC','',[P('CUTW','b'),[RT,1370],P('BC','r')]);
  S('BC','DIFF');S('DIFF','SLIV');S('SLIV','OUTF');
  S('OUTF','VAL');S('VAL','VALOK');
  e('VALOK','VFAIL','NO',[P('VALOK','r'),P('VFAIL','l')]);
  S('VALOK','APPLY','YES');
  e('APPLY','DRY','NO',[P('APPLY','r'),P('DRY','l')]);
  S('APPLY','GATE','YES');
  e('GATE','GATED','NO',[P('GATE','r'),P('GATED','l')]);
  S('GATE','SYNC','YES');
  S('SYNC','DBN');S('DBN','DONE');
  e('DBN','NEXT','ใช้ต่อ',[P('DBN','r'),P('NEXT','l')]);

"""
FLOW_JS = FLOW_A + NODES + FLOW_B1 + EDGES + FLOW_B2

# ---------------------------------------------------------------- ER (RNR) drawn with the drought card helper
ER_JS = r"""(function drawER(){
  const svg=document.getElementById('svg-er');
  ap(svg,e('rect',{width:1500,height:720,fill:'#FFFFFF'}));
  for(let x=0;x<1500;x+=40)ap(svg,e('line',{x1:x,y1:0,x2:x,y2:720,stroke:'#EDF2F8','stroke-width':.35}));
  for(let y=0;y<720;y+=40)ap(svg,e('line',{x1:0,y1:y,x2:1500,y2:y,stroke:'#EDF2F8','stroke-width':.35}));
  txt(svg,750,28,'rice_insurance — RNR (rice / non-rice)',{sz:17,fill:'#0B2540',w:700});
  txt(svg,750,50,'ตารางเดิม rice_insurance.rnr (เจ้าของ flood-insurance-assessment) · key = (project_year, activity_id) — ไม่มี province · ไม่ต้อง migrate · ยังไม่ได้เขียนจริง',{sz:11,fill:'#007ABE'});
""" + between(SRC, "  function card(x,y,w,title,color,cols){", "\n  const P=card(28,74,470,") + r"""
  const R0=card(28,74,520,'agriculturist_registration  (base · DOAE · อ่านอย่างเดียว)','#7B8CA3',[
    ['year_ad','TEXT','PK'],['province_name','TEXT','PK'],['activity_id','TEXT','PK'],
    ['plantation_date','DATE',''],['produce_date','DATE',''],
    ['geometry_type','TEXT · parcel | buffer',''],['geom','GEOMETRY · MultiPolygon 4326','']]);
  const RN=card(780,74,700,'rice_insurance.rnr  (ตารางเดิม · ของเราเขียนลงตารางนี้)','#0E9468',[
    ['project_year','INTEGER · = year_ad','PK'],['activity_id','TEXT · ไม่ซ้ำภายในปี (2025: 9,647,123 แถว)','PK'],
    ['predicted_rice_area','DOUBLE · ไร่',''],['predicted_nonrice_area','DOUBLE · ไร่',''],
    ['probability_rice','DOUBLE · NULL ในปี 2025 (สัดส่วนพื้นที่ถ้าคำนวณ)',''],['probability_nonrice','DOUBLE · NULL ในปี 2025',''],
    ['geometry_rice','GEOMETRY(Geometry,4326) · NULL = ไม่มีส่วนข้าว',''],['geometry_nonrice','GEOMETRY(Geometry,4326) · NULL = ไม่มีส่วนที่ไม่ใช่ข้าว','']]);
""" + between(SRC, "  function fkLine(", "  fkLine(P.x+P.w") + r"""
  fkLine(R0.x+R0.w, R0.mid, RN.x, RN.mid+24, '#5E8F78', 'year_ad = project_year · activity_id');
  const ey=Math.max(R0.y+R0.h,RN.y+RN.h)+34;
  txt(svg,28,ey,'ข้อสังเกต:',{sz:10,fill:'#5F7389',anchor:'start'});
  let sx=110;
  [['key ไม่มี province_name','#B07D00'],['geometry ว่าง → NULL','#0E9468'],['probability_* ปี 2025 = NULL','#D8383E'],['index: idx_rnr_activity_id · GIST(geometry_rice)','#007ABE']].forEach(([s,c])=>{
    const sw=s.length*6.6+24;
    ap(svg,e('rect',{x:sx,y:ey-10,width:sw,height:20,rx:10,fill:c+'15',stroke:c,'stroke-width':1}));txt(svg,sx+sw/2,ey,s,{sz:9.5,fill:c});sx+=sw+10;});
  txt(svg,28,ey+34,'flood ออกแบบให้วัดน้ำท่วมบนพื้นที่ข้าว (rice-only: ตัด geometry_nonrice) แต่ตอนนี้ทำเฉพาะ legacy batch — flow รายวันยังไม่ทำเพราะทะเบียนไม่มีคอลัมน์ RNR · drought ไม่อ่าน rnr · join ด้วย (year_ad = project_year, activity_id)',{sz:10,fill:'#5F7389',anchor:'start'});
  txt(svg,28,ey+60,'ขนาดชนิดข้อมูล: DOUBLE = float64 · INTEGER = int32 · TEXT = ความยาวผันแปร · GEOMETRY = PostGIS (SRID 4326)',{sz:10,fill:'#5F7389',anchor:'start'});
  [['PK Primary Key','#B07D00'],['--- ความสัมพันธ์ 1 : 1 (join ที่ปี + activity_id; ไม่มี FK constraint)','#6C86A3']].forEach(([t,c],i)=>{
    txt(svg,28+i*220,ey+92,t,{sz:10,fill:c,anchor:'start'});});
})();
"""

# ---------------------------------------------------------------- panels reused from the current build (Run / Versions / Status)
REST = between(CUR, "  <!-- RUN -->", "</div>\n\n<script>")
HEAD = between(CUR, "<!DOCTYPE html>", "</head>", True)
ASIDE_TOP = between(CUR, "<body>", '<div class="nav-section">')
ASIDE_END = between(CUR, '  <div class="sidebar-footer">', "</aside>", True)
ic = lambda p: re.search(r'<svg.*?</svg>', between(CUR, p, "</button>"), re.S).group(0)
SVG_FLOW, SVG_ER, SVG_DF = ic("switchTab('flow',this)"), ic("btn-er"), ic("btn-dataflow")
SVG_RUN, SVG_VER, SVG_ST = ic("switchTab('run',this)"), ic("switchTab('versions',this)"), ic("switchTab('status',this)")

NAV = f'''<div class="nav-section">
    <span class="nav-label">Pipeline</span>
    <button type="button" class="nav-item active" id="btn-flow" onclick="switchTab('flow',this)">
      {SVG_FLOW}
      Pipeline Flow
    </button>
    <button type="button" class="nav-item" id="btn-er" onclick="switchTab('erall',this)">
      {SVG_ER}
      ER Diagram
    </button>
    <div class="nav-sub" id="nav-er-sub">
      <button type="button" class="nav-sub-item active" data-sec="erall" onclick="showSub('erall')">All</button>
      <button type="button" class="nav-sub-item" data-sec="er" onclick="showSub('er')">RNR</button>
    </div>
    <button type="button" class="nav-item" id="btn-dataflow" onclick="switchTab('dataflow',this)">
      {SVG_DF}
      Data Flow
    </button>
    <div class="nav-sub" id="nav-df-sub">
      <button type="button" class="nav-sub-item active" data-sec="dataflow" onclick="showSub('dataflow')">Pipeline</button>
      <button type="button" class="nav-sub-item" data-sec="dataflowv" onclick="showSub('dataflowv')">Export สำหรับ vendor</button>
    </div>
    <button type="button" class="nav-item" id="btn-run" onclick="switchTab('run',this)">
      {SVG_RUN}
      Run &amp; Docker
    </button>
    <button type="button" class="nav-item" id="btn-versions" onclick="switchTab('versions',this)">
      {SVG_VER}
      Engine versions
    </button>
    <button type="button" class="nav-item" id="btn-status" onclick="switchTab('status',this)">
      {SVG_ST}
      Status &amp; Open items
    </button>
  </div>
'''

PANELS = '''<div class="main">

  <!-- FLOW -->
  <div id="tab-flow" class="tab-panel active">
    <div class="top-bar">
      <span class="top-title">RNR Pipeline</span>
      <span class="top-sub">Phase 0: Guard + plan → Phase 1: Engine → Phase 2: Validate + sync</span>
      <span class="badge">docker · Dagster prod</span>
    </div>
    <div class="toolbar">
      <div class="legend" aria-label="Legend">
        <span class="lg" style="--c:#E0A200"><i></i>Decision</span>
        <span class="lg" style="--c:#007ABE"><i></i>Data / DB</span>
        <span class="lg" style="--c:#7C6CF0"><i></i>Engine / Write</span>
        <span class="lg" style="--c:#12A67A"><i></i>OK</span>
        <span class="lg" style="--c:#F08A24"><i></i>Time guard</span>
        <span class="lg" style="--c:#E5484D"><i></i>Refuse / cut</span>
        <span class="lg" style="--c:#7B8CA3"><i></i>Skip</span>
      </div>
      <div class="zoom" role="group" aria-label="Zoom">
        <button type="button" id="zo" aria-label="Zoom out">&minus;</button>
        <span id="zv" aria-live="polite">100%</span>
        <button type="button" id="zi" aria-label="Zoom in">+</button>
        <button type="button" id="zr">Reset</button>
      </div>
    </div>
    <div class="scroll">
      <div class="mer-wrap">
        <div class="mermaid" id="flow"></div>
      </div>
    </div>
  </div>

  <!-- ER -->
  <div id="tab-er" class="tab-panel">
    <div class="top-bar">
      <span class="top-title">ER Diagram — RNR</span>
      <span class="top-sub">ตารางเดิม rice_insurance.rnr · key (project_year, activity_id)</span>
      <span class="badge">existing table</span>
    </div>
    <div class="scroll" style="padding:28px 24px">
      <div class="er-card"><svg id="svg-er" xmlns="http://www.w3.org/2000/svg" width="1500" height="720"></svg></div>
    </div>
  </div>

  <!-- ER ALL: copied verbatim from the drought page at build time -->
  __ER_ALL_PANEL__

  __DF_PANELS__

'''

SWITCH = r"""
const PARENT={er:'er',erall:'er',dataflow:'dataflow',dataflowv:'dataflow'};
function switchTab(id,btn){
  const par=PARENT[id]||id;
  if(!btn||!btn.classList)btn=document.getElementById('btn-'+par);
  document.querySelectorAll('.tab-panel').forEach(p=>p.classList.remove('active'));
  document.querySelectorAll('.nav-item').forEach(b=>b.classList.remove('active'));
  document.getElementById('tab-'+id).classList.add('active'); if(btn)btn.classList.add('active');
  document.getElementById('nav-er-sub').classList.toggle('open',par==='er');
  document.getElementById('nav-df-sub').classList.toggle('open',par==='dataflow');
  document.querySelectorAll('.nav-sub-item').forEach(b=>b.classList.toggle('active',b.dataset.sec===id));
  if(id==='erall')renderErAll();
  if(id==='dataflow')renderDataFlow();
  if(id==='dataflowv')renderDataFlowVendor();
}
function showSub(sec){switchTab(sec,null);}
"""

ER_ALL_PANEL = between(SRC, '<div id="tab-erall" class="tab-panel">', '<!-- DATA FLOW -->').rstrip()
PANELS = PANELS.replace('__ER_ALL_PANEL__', ER_ALL_PANEL)
_df_start = SRC.index('<!-- DATA FLOW -->'); _df_end = SRC.index('<div id="tab-models"', _df_start)
DF_PANELS = SRC[_df_start:_df_end].rstrip()
DF_PANELS = DF_PANELS[:DF_PANELS.rfind('<!--')].rstrip() if DF_PANELS.rstrip().endswith('-->') else DF_PANELS
PANELS = PANELS.replace('__DF_PANELS__', DF_PANELS)

html = (HEAD + "\n<body>\n" + ASIDE_TOP.replace("<body>", "").lstrip("\n") + NAV + ASIDE_END + "\n\n" + PANELS + REST + "</div>\n\n<script>\n"
        + "const ERALL_MMD=" + repr(ER_ALL) + ";\n"
        + LOADM + "\n" + DF_BLOCK + DF + "\n" + DFV + "\n"
        + FLOW_JS + "\n" + ZOOM + "\n" + ER_HELP + ER_JS + SWITCH + "</script>\n</body>\n</html>\n")
html = html.replace("ข้อมูลจาก DOAE มาถึง drought pipeline และออกไปแพลตฟอร์มอย่างไร", "ข้อมูลจาก DOAE มาถึง RNR pipeline (และ drought) ผ่าน API อย่างไร")
html = re.sub(r"data flow ของข้อมูลที่ส่งออกให้ vendor \(แบบย่อ[^<]*", "data flow ของข้อมูลที่ส่งออกให้ vendor", html)
OUT.write_text(html)
print("written", OUT, len(html))
