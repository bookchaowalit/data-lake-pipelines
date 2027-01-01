# data-lake

Pipeline และ collector ของ lake-first data products ของ Solo Empire: landing → Bronze Parquet → Silver, scraping coverage/health, scheduled capture (news/market/SEO/jobs), discovery portfolio, Telegram/Brave collectors, diary intake, และ dbt projection

ที่มา: ย้ายจาก `solo-empire` เมื่อ 2026-10-11 พร้อมประวัติ git ของ `infra/scripts/data_lake`, `infra/scripts/discovery`, `infra/scripts/opportunities`, `infra/tests/data_lake`, `infra/dbt`.
repo นี้คงโครงสร้าง `infra/...` เดิมไว้ เพื่อให้ `ROOT = parents[3]` และ path ใน test ทำงานเหมือนเดิม.

- `infra/scripts/data_lake/` — 47 modules (ingest/storage/query/silver/product_adapter ฯลฯ + run_* capture + cron setup)
- `infra/scripts/{discovery,opportunities}/`, `infra/scripts/sync/{sync_brave_bookmarks,brave_bookmark_workflow,organize_brave_bookmarks,telegram_channels,telegram_personal}.py`, `infra/scripts/cli/diary-intake-cli.py`
- ตัวอ่าน Telegram ใช้เฉพาะ Bronze ที่มี final manifest คำสั่ง `python3 infra/scripts/data_lake/telegram_bronze.py --scope channels` หรือ `--scope personal` รายงานเวลาและจำนวนแถวของ batch ล่าสุดจาก manifest และขนาดไฟล์ โดยไม่เปิดเนื้อหาใน landing หรือ Parquet
- `infra/scripts/sync/sheet_summaries.py` — สรุปภาษาไทยรายวันของชีต "Chief Findings Warehouse" ผ่าน AI gateway (Railway cron `sheet-summaries`, 19:00 เวลาไทย) ดู [`docs/sheet-summaries.md`](docs/sheet-summaries.md)
- `infra/scripts/utils/` — สำเนา vendored ของ utils ที่โค้ดข้างบนต้องใช้ (`_env`, `cell_store`, `task_store`, `secret_resolver`, `job_client`, `data_product_contract_guard`, …)
- `infra/dbt/` — dbt projection (`dbt_lake_test.py`) รวม metadata models ใน `models/metadata/` (`meta_source_coverage`, `meta_source_lineage`, `meta_lake_datasets`)
- `repository-catalog/registries/source-coverage.yaml` — Source coverage registry: แต่ละ SaaS/แหล่งข้อมูลเข้า platform ได้ทางไหน (API → MCP → scraping), สถานะวันนี้, verdict และ owner action; รอบละ 20 แหล่ง รายงานใน `docs/source-coverage/`. ตรวจด้วย `python3 infra/scripts/utils/source_coverage_check.py --summary`
- `infra/scripts/data_lake/github_activity.py` — repo + event public ของ owner บน GitHub เข้า Bronze `domain=engineering` วันละครั้ง (workflow `github-activity`, spec `docs/specs/github-activity.md`)
- `infra/scripts/data_lake/gov_procurement.py` — สัญญาจัดซื้อจัดจ้างภาครัฐ (e-GP) จาก govspending API ตามคีย์เวิร์ดงาน IT เข้า Bronze `domain=gov-procurement` (systemd timer บน homelab `deploy/homelab/gov-procurement/` เพราะ API บล็อก IP ของ GitHub, spec `docs/specs/gov-procurement.md`); ตัดเลขบัตรและชื่อผู้ชนะที่เป็นบุคคลธรรมดาก่อนลง lake; `gov_procurement_marts.py` สร้าง Silver/Gold (`egp_contracts`, `egp_contract_winners`, `egp_awards_by_agency_month`, `egp_top_winners`) และ `gov_procurement_digest.py` ส่งสรุปรายสัปดาห์ภาษาไทยทาง Telegram ทุกวันจันทร์จาก Gold
- `infra/scripts/data_lake/content_channels.py` — สถิติช่อง YouTube ของเราและ LINE OA insights (นับรวมระดับบัญชี ไม่มีข้อมูลรายบุคคล) เข้า Bronze `domain=content` วันละครั้ง (workflow `content-channels`, spec `docs/specs/content-channels-line-oa.md`)
- `infra/scripts/data_lake/registry_lake_export.py` — ส่ง registry ของ bookchaowalit-empire (data-sources, online-systems) และ metadata catalog ของ architecture-docs (catalog, lineage) เข้า lake เป็น Bronze `domain=metadata` ดู [Metadata ใน lake](#metadata-ใน-lake)
- [`docs/studies/egp-bid-discount/`](docs/studies/egp-bid-discount/README.md) — งานศึกษา: งานไอทีภาครัฐ ราคาที่ตกลงต่ำกว่าราคากลางเท่าไร และเดาล่วงหน้าได้แค่ไหน (`egp_bid_study.py`, extra `analysis`)
- `infra/tests/` — test ทั้งหมดของโค้ดข้างต้น
- ผลิตภัณฑ์ข้อมูล `job.v1` (ผู้บริโภคคือ `book-job-data` และ `crm` job-radar) — `book-job-data` ยังเป็น repo ของตัวเอง; ที่นี่มีเฉพาะ adapter/readiness/e2e

## Jobs: Bronze → Silver → Gold → BI

domain แรกที่ครบทุกชั้น (แผน [`docs/plans/2026-11-02-jobs-silver-mart-bi.md`](docs/plans/2026-11-02-jobs-silver-mart-bi.md)) บน R2
`solo-empire-portfolio/portfolio-demo/book-job-data-001`:

```text
career-job-scraper (Track B, "17 */6")      → Bronze job_postings
.github/workflows/jobs-marts.yml ("47 */2") → build: dagster_jobs.py (Dagster assets + checks) → jobs_marts.py
    silver.py (job.silver.v2, quarantine ≤ 2 % → job_postings_rejects, ตัด offline_fixture)
    → dbt build +path:models/marts/jobs (Silver part เดียวผ่าน var jobs_silver_part)
    → Gold gold/domain=jobs/dataset=<mart>/schema_version=1 + manifest control/manifests/gold/source=book-job-data/domain=jobs/
  → warehouse: motherduck_load.py → MotherDuck empire_gold.jobs.<mart> (ADR-0016 P2; skipped_no_token จนกว่าจะมี secret MOTHERDUCK_TOKEN)
      → preset_parity.py: SQL ของ dataset Preset เทียบกับตัวเลข jobs-insights ของ Gold run เดียวกัน → jobs._preset_parity (ADR-0016 P3)
  → bi: jobs_bi_snapshot.py (ตรวจ sha256 ตาม manifest) → jobs_bi_site.py (static HTML, CSP เข้ม) → Cloudflare Pages
        jobs-insights.pages.dev หลัง Cloudflare Access (deploy เมื่อ <gold_run_id>@<commit> เปลี่ยน)
  → heartbeat jobs-marts (5 ชม.; failed = stale / jobs-marts / jobs-bi / jobs-warehouse)
```

- Silver ทุกรอบเป็น snapshot เต็ม: อย่า glob ทุก part ให้ใช้ part เดียวจาก manifest
- ผู้อ่าน Gold ใช้ Gold manifest ล่าสุดของ run ที่ต้องการ (BI ใช้ `manifest_key` จาก build job รอบเดียวกัน)
- run id อิงเนื้อหา (Bronze, model, เวอร์ชัน duckdb/pyarrow) รันซ้ำบนข้อมูลเดิมจึงไม่เขียนอะไรใหม่
- รันเองในเครื่อง: secret ใน Infisical `/job-data` (`JOB_DATA_*`) map เป็น `AWS_*` / `DATA_LAKE_S3_ENDPOINT` ภายใน `bash -c '…'` และต้องมี `aws` CLI
- Dagster (ADR-0016 P1, [`docs/specs/jobs-dagster-assets.md`](docs/specs/jobs-dagster-assets.md)): `dagster_jobs.py` ประกาศ asset `jobs/bronze|silver|gold/*` พร้อม asset check
  (quarantine, has_rows, dbt, fresh) รันใน process แบบ ephemeral (ไม่มี webserver) JSON และ exit code เหมือน `jobs_marts.py` เดิม
  แล้วเขียน lineage JSON ไป `control/lineage/dagster/domain=jobs/`; ดูกราฟในเครื่องด้วย `uv sync --extra orchestration` แล้ว
  `PYTHONPATH=infra/scripts uv run --extra orchestration --with dagster-webserver==1.13.28 dagster dev -m data_lake.dagster_jobs`
  (webserver ใช้ดูในเครื่องเท่านั้น ไม่อยู่ใน lock และ job ตามรอบไม่ติดตั้ง)
- MotherDuck (ADR-0016 P2, [`docs/specs/jobs-motherduck-load.md`](docs/specs/jobs-motherduck-load.md)): `motherduck_load.py` แทนที่ตาราง `jobs.<mart>`
  ทั้งหมดใน transaction เดียวจาก Gold manifest (ตรวจ sha256 และ allow-list เฉพาะ jobs marts) แล้วเทียบจำนวนแถวกับ manifest;
  รันซ้ำ Gold run เดิมได้ `unchanged`; ลองในเครื่องด้วย `--target /tmp/x.duckdb` แทน MotherDuck
- Preset (ADR-0016 P3, [`docs/specs/jobs-preset-dashboard.md`](docs/specs/jobs-preset-dashboard.md)): dashboard สร้างใน UI ของ Preset
  จาก SQL ใน `infra/bi/preset/jobs/datasets/` เท่านั้น; `preset_parity.py` นับวันที่ตัวเลขตรงกับ jobs-insights ต่อเนื่อง (ขาดตรวจตั้งแต่ 3 ชม. ขึ้นไป หรือไม่ตรง ให้นับใหม่; นับเฉพาะรอบที่ jobs-insights เผยแพร่จาก run เดียวกัน; ครบ 14 วันกับ export เดียวกัน = `p3_parity_met`);
  export ZIP เก็บที่ `infra/bi/preset/jobs/` และต้องผ่าน `preset_export_check.py` (ไม่มี token, เฉพาะ marts/คอลัมน์ที่อนุมัติ)
- Collate (ADR-0016 P4, [`docs/specs/jobs-collate-connector-test.md`](docs/specs/jobs-collate-connector-test.md)): ก่อนสมัคร Collate
  `collate_probe.py` รัน query ของ connector PostgreSQL (ดาวน์โหลด `queries.py` ของ OpenMetadata ตาม commit ที่ pin ไว้และตรวจ sha256 ตอนรัน; ไม่เก็บใน repo เพราะเป็น Collate Community License) กับ Postgres endpoint ของ MotherDuck ในฐานะ `reader`
  (workflow `collate-probe.yml` กดรันเอง); `viable: false` = ปิด P4 ใช้ YAML catalog ต่อ; dry run กับ DuckDB: query คอลัมน์ล้ม (`pg_get_serial_sequence`) และ query partition ล้ม (`pg_partitioned_table`) ซึ่ง connector จะทิ้งตารางนั้น
- lineage: `lake.silver-job-postings` → `lake.gold-jobs-marts` → `consumer.jobs-insights-site` ใน metadata catalog ของ architecture-docs

### นำเข้าประวัติการสมัครงานที่ยืนยันแล้ว

ใช้ export `confirmed-application.v1` และไฟล์ tracker ที่มีอยู่แล้วในพื้นที่ส่วนตัว คำสั่งคืนจำนวนรายการใหม่สำหรับตรวจทาน เติม `--apply` เมื่อพร้อมเขียนไฟล์เดิม

```bash
python3 infra/scripts/opportunities/import_job_applications.py \
  --input /path/to/confirmed_applications.json \
  --tracker /path/to/private/JOB-TRACKER.md
```

ถ้ากำหนด `SOLO_OPPORTUNITIES_ROOT` ไว้แล้ว คำสั่งยังอ่าน `docs/applications/JOB-TRACKER.md` จากตำแหน่งนั้นได้ เมื่อระบุ `--tracker` คำสั่งจะใช้ไฟล์นั้น การเขียนใช้ lock ข้างไฟล์และแทนที่ tracker หลังสร้างเนื้อหาเสร็จ

## Economy: เงินในโลกย้ายไปไหน

`infra/scripts/data_lake/economy/` อ่านสถิติทางการ งบบริษัท และดัชนีเปิด 22 แหล่ง (ฟรี ไม่ใช้กุญแจ ตรวจสิทธิ์แล้ว) ทุกวัน เก็บทุกจุดลง Bronze
แล้วสร้าง snapshot เดียวที่บอกว่าอะไรเปลี่ยน เงินสลับไปทางไหน และข้อมูลไปทางเดียวกับสาเหตุใด โดยแยกข้อเท็จจริง ค่าประมาณ สมมติฐาน
และส่วนที่บอกไม่ได้ออกจากกัน ห้ามสร้างเส้นเงินไหลที่ไม่มีแหล่งวัดจริง กติกาและสูตรอยู่ใน [`docs/specs/economy.md`](docs/specs/economy.md)

## Event plane: Kafka → Bronze (ADR-0008 M4)

```text
.github/workflows/event-sink.yml (jobs queue, "5 * * * *")
  → event_heartbeat.py: ops.heartbeat.emitted → ops.events.v1 (SASL user ops-heartbeat)
  → stream_sink.py sink --until-empty ต่อ topic (SASL user lake-sink, group lake-sink)
      commerce.events.v1 / platform.events.v1 / data.ingest.v1 / ops.events.v1 / finance.events.v1 (SPEC-005, the ten finance cells)
      → landing/stream/source=aiven-kafka/domain=<d>/dataset=<ds>/…/part-<batch>.avro
        + control/checkpoints/stream + control/manifests/stream (topic/partition/offset ต่อ batch)
      → commit offset หลังเขียน lake ครบเท่านั้น (at-least-once, batch id จาก offset จึงรันซ้ำได้)
  → stream_sink.py convert --watch --once → bronze/domain=<d>/dataset=<ds>/… + control/manifests/stream-parquet
  → heartbeat event-sink (3 ชม.; failed = heartbeat-event / sink:<topic> / event-plane-e2e / convert)
```

- client คือ confluent-kafka: kafka-python-ng ยืนยันตัวตนกับ Kafka 4.x ไม่ได้
- `event-plane-e2e` = heartbeat ที่ส่งในรอบเดียวกัน (เทียบด้วย envelope id ผ่าน `--expect-id`) ไม่กลับมาถึง lake
- group `lake-sink` เริ่มที่ปลาย topic ณ 2026-11-04 (ข้าม smoke data ของ M3)
- รันเองในเครื่อง: Infisical `/aiven` (`KAFKA_*`) map เป็น `STREAM_KAFKA_*`; ไม่ใส่ `STREAM_KAFKA_USERNAME` = PLAINTEXT สำหรับ Redpanda ในเครื่อง

## ความสัมพันธ์กับ repo อื่น

- `data-lake-core` (public) เป็น runtime แพ็กเกจพกพา; README ของมันระบุว่า "parent `infra/scripts/data_lake`" เป็น canonical สำหรับ 9 modules ที่ใช้ร่วม — canonical นั้นย้ายมาที่ `infra/scripts/data_lake/` ใน repo นี้แล้ว (ต้องแก้ `scripts/check_parity.py` ของ public repo ให้ชี้มาที่นี่ — ยังไม่ได้ทำ)
- `event-hub` มีสำเนา vendored ของ ingest/storage/parquet/iceberg

## Self-contained

repo นี้ไม่มี symlink ไปยัง solo-empire. สิ่งที่ต้องใช้จริงถูกคัดลอกมาไว้ใน repo:

- `systems/architecture/` และ `systems/ai-data/` — data-product / discovery / scraping contracts และ scraping coverage registry (สำเนา; ต้นฉบับอยู่ใน `architecture-docs` `systems/`)
- `templates/discovery-profile.example.json`, `repository-catalog/registries/projects.yaml`
- `infra/database/` — schema และ migrations (ใช้โดย SQLite cell doubles ใน test)
- `infra/scripts/cli/data-intake-cli.py` — สำเนาจาก `event-hub` (`diary-intake-cli.py` เรียกใช้)

**Product repositories** (`book-news-scraping`, `book-job-data`, `book-job-scraping`, `book-*-data`) เป็น repo แยก. runner/ingest อ่านจาก
`$SOLO_BOOK_DEV_ROOT` (โฟลเดอร์ Book Dev ที่มี `github/` อยู่ข้างใน; ไม่มีค่าเริ่มต้น, ดู `infra/scripts/data_lake/workspace.py`). ถ้าไม่พบ runner จะรายงานว่า source หายไป
และ test ที่ต้องใช้ product repo จะ **skip** พร้อมเหตุผล (ไม่ fail). `BOOK_JOB_DATA_ROOT` override path ของ book-job-data ได้.

Discovery portfolio ใช้ `SOLO_BOOK_DEV_ROOT` เพื่อหา opportunity repos ใน `github/bookchaowalit/public/book-apps/tools/`.
เมื่อเรียกผ่าน portfolio ตัว product CLI จะใช้ shared capture runtime จาก checkout นี้โดยปริยาย
ตั้ง `SOLO_DATA_LAKE_ROOT` เพื่อเลือก runtime อื่น หรือเมื่อต้องการเรียก product CLI โดยตรง
ถ้า workspace ไม่มีบาง repo ผลของ portfolio จะรายงาน source ของ repo นั้นเป็น `unavailable` และคืน exit code 1.

สำหรับงานตามตารางบน Windows ให้ติดตั้ง dependencies ของ repo ด้วย Python 3.12 ขึ้นไป
เช่น `uv sync --all-extras` แล้วตรวจ checkout ก่อนติดตั้ง

```powershell
.\infra\scripts\discovery\setup_windows_task.ps1 preflight -BookDevRoot 'C:\Book Dev'
.\infra\scripts\discovery\setup_windows_task.ps1 install -BookDevRoot 'C:\Book Dev'
```

`-BookDevRoot` ระบุโฟลเดอร์ที่มี `github\` หรือใช้ `SOLO_BOOK_DEV_ROOT` จาก environment
สคริปต์เลือก Python จาก `.venv\Scripts\python.exe` ก่อน แล้วจึงค้นหาใน `PATH`
ใช้ `-PythonPath` เมื่อต้องระบุ executable โดยตรง
`preflight` ตรวจไฟล์ runner และ config ของทุกแหล่งผ่าน `portfolio.py preflight` แบบออฟไลน์
`install` ตรวจซ้ำก่อนลงทะเบียนงาน และบันทึกพาธ Python กับ checkout ไว้ใน task
ดูผลรอบแรกจาก `data/control/discovery-portfolio-scheduled.json` หลังถึงเวลารันตามตาราง

`setup_market_cron.sh` และ `setup_seo_cron.sh` ต้องรับ `SOLO_BOOK_DEV_ROOT` และ `SOLO_EMPIRE_DATA_LAKE_URI` ตอน `install`.
ใช้ `plan` ดูคำสั่งที่จะติดตั้ง คำสั่ง cron ส่งตำแหน่ง Book Dev ให้ runner เองเมื่อเริ่มรอบใหม่.
SEO ใช้ checkout `github/bookchaowalit/public/book-products/marketing-seo-ranking-data` สำหรับ capture, API และ replay.

## ติดตั้งและทดสอบ

คำสั่งเดียวจาก clone ใหม่ ติดตั้งทุกอย่างจาก lock file แล้วรันเทสต์ทั้งหมด (Python และ `workers/meta-capture`):

```bash
bash infra/scripts/setup/setup-and-test.sh
```

ต้องมี uv, Node.js 24 พร้อม npm, jq และ Docker (เปิด Postgres ชั่วคราวให้เทสต์ x_lakehouse แล้วลบทิ้ง)
เทสต์ที่ไม่ผ่านจะแสดง log และคำสั่งจบด้วย exit code 1 ส่วนเทสต์ที่ถูกข้าม (เช่น ไม่มี product repo) จะแสดงเป็น `SKIP`
พร้อมเหตุผลและจำนวนรวมในบรรทัดสุดท้าย โดยไม่ทำให้คำสั่งล้มเหลว

ติดตั้งอย่างเดียว: `uv sync --all-extras` จาก `uv.lock` (`pyproject.toml` ตรงกับ `infra/requirements-data-lake.txt`) หรือ `uv venv && uv pip install -r requirements.txt`

ใช้ `.venv` ที่ root ของ repo เพราะ `setup_*_cron.sh` เลือก `.venv/bin/python` ก่อน. ไม่มีตัวแปร env ที่ต้องตั้งเพื่อรัน suite
(ถ้าต้องการ ทดสอบแบบไม่มี product repo: ไม่ตั้ง `SOLO_BOOK_DEV_ROOT`).

ข้อจำกัดที่ทราบ: `news_scheduler_contract_test` สอง test ที่รัน `book-news-scraping/setup_cron.sh` จะ skip เพราะสคริปต์นั้นหา
`run_news_capture.py` โดยไล่ขึ้นไปตาม ancestor ของตัวเอง (ตอนนี้ runner อยู่ใน repo นี้ ต้องแก้ฝั่ง book-news-scraping ให้รับ root จาก env).

## Metadata ใน lake

ต้นฉบับยังอยู่ใน Git: registry ใน `bookchaowalit-empire/repository-catalog/registries` และ catalog/lineage ใน
`architecture-docs/systems/ai-data/metadata-catalog`. Exporter อ่านสอง checkout นี้แล้วเขียน Bronze 8 dataset
(`data_sources`, `systems`, `catalog_assets`, `lineage_edges`, `capability_domains`, `system_capabilities`,
`value_streams`, `value_stream_stages`) ผ่าน ingest ปกติ. ส่งเฉพาะโครงสร้าง ไม่ส่ง `notes`.
batch อิงเนื้อหา รันซ้ำบน registry เดิมจะไม่เขียนอะไรใหม่.

```bash
.venv/bin/python infra/scripts/data_lake/registry_lake_export.py \
  --registries ~/bookchaowalit-empire/repository-catalog/registries \
  --catalog <architecture-docs>/systems/ai-data/metadata-catalog
cd infra/dbt && ../../.venv/bin/dbt build --profiles-dir . --select path:models/metadata
../../.venv/bin/dbt docs generate --profiles-dir .   # lineage ของทุก model ใน target/
```

- `meta_source_coverage` — หนึ่งแถวต่อ flow: automation, system และ host, จำนวน catalog asset และ consumer ที่ไปถึง
- `meta_source_lineage` — asset ทุกตัวที่ flow ไปถึง (จาก `catalog_assets` ของ flow แล้วตาม lineage edges)
- `meta_lake_datasets` — dataset ที่ lake มีจริงตาม manifest
- `meta_system_landscape` — หนึ่งแถวต่อ system: host, EOS capability domain (primary ก่อน), inbound flow, asset และ consumer ที่ไปถึง
- `meta_capability_coverage` — หนึ่งแถวต่อ EOS domain (15 ตัว จาก `business-capabilities.yaml`): จำนวน system, ที่รันอยู่,
  automated flow, consumer และ `platform_coverage` (missing = ไม่มี system รัน, partial = รันแต่ไม่มี automated flow, served = มีทั้งสอง)
- `meta_value_stream_coverage` — หนึ่งแถวต่อ value stream (8 ตัว): จำนวน stage, stage ที่มี system รันอยู่, broken step และ `flow_status`
  (flowing = ทุก stage มี system, partial, missing)

Catalog ของ platform-empire (SPEC-002 rollout step 5): cron `registry-export` รอบเดียวกันยังอ่าน `GET /v1/catalog/concepts`
และ `/v1/catalog/metrics` ของ tasks-api (`EMPIRE_TASKS_API`) ด้วย token ของ automation `catalog-export` (`CATALOG_EXPORT_TOKEN`,
token-rotate ต่ออายุให้; มีแค่ `catalog.concept:read` + `catalog.metric-definition:read`) แล้วเขียน Bronze 2 dataset
`catalog_concepts` และ `catalog_metric_definitions` (`infra/scripts/data_lake/catalog_lake_export.py`). Metric ส่งเฉพาะ
classification `public`/`internal` (D7b) และไม่ส่ง `read_permission`. ไม่ตั้งทั้งสองตัวแปร = `"catalog": "skipped"`,
ตั้งตัวเดียว = fail.

หน้า Markdown ของ landscape เดียวกันนี้ render จากไฟล์ต้นทางชุดเดียวกัน (ไม่ต้องมี lake) ไว้ที่
`operations/platform/SYSTEM-LANDSCAPE-GENERATED.md` ใน hosted knowledge store space `architecture-docs` (ต้นทางของเอกสาร
architecture ตั้งแต่ cutover ของ architecture-docs SPEC-001 phase 3; repository ถูก archive แล้ว). cron `registry-export` render หน้าใหม่ทุกรอบ
และเขียนเป็น version ใหม่ใน store เมื่อเนื้อหาเปลี่ยน (`if_version`: ถ้ามีคนแก้หน้านั้นหลังอ่าน จะถูกปฏิเสธและรอบนั้น fail ไม่เขียนทับ).
ผลลัพธ์ไม่มี timestamp จึง diff ได้ และ `--check` บอกว่าไฟล์เก่าหรือไม่ (`<architecture-docs>` = working copy จาก `task arch:pull` ของ platform-ops-cli หรือ snapshot `~/.cache/solo-empire/architecture-docs`):

```bash
.venv/bin/python infra/scripts/data_lake/system_landscape.py \
  --registries ~/bookchaowalit-empire/repository-catalog/registries \
  --catalog <architecture-docs>/systems/ai-data/metadata-catalog \
  --output <architecture-docs>/operations/platform/SYSTEM-LANDSCAPE-GENERATED.md   # เพิ่ม --check เพื่อตรวจอย่างเดียว
```

Gate: bookchaowalit-empire `infra/scripts/utils/registry_check.py` (guard `business-capabilities`) fail ถ้ามี system ใน online-systems.yaml ที่ไม่ได้ map domain,
และ dbt test `meta_system_landscape.capability_mapped` fail ถ้าข้อมูลใน lake มี system ที่ไม่มี domain.

metadata models อ่าน batch ล่าสุดเท่านั้น จึงต้อง export อย่างน้อยหนึ่งครั้งก่อน `dbt build`.

### Export อัตโนมัติ (Railway cron `registry-export`)

Railway project `data-schedules`, service `registry-export`, cron `40 23 * * *` UTC (06:40 เวลาไทย), restart NEVER.
แต่ละรอบรัน `infra/scripts/data_lake/scheduled_registry_export.py` โดย resolve `REGISTRY_REF` (ค่าเริ่มต้น
`main` ของ bookchaowalit-empire) เป็น commit เดียวก่อนอ่านทะเบียนสามไฟล์ผ่าน GitHub API
จากนั้นอ่าน `catalog.yaml` กับ `lineage.yaml` จาก hosted space `architecture-docs` ตรวจ checksum และอ่านทั้งคู่ซ้ำ
เพื่อยืนยันว่าเวอร์ชันที่ใช้มีอยู่พร้อมกัน หากเอกสารเปลี่ยนระหว่างอ่าน ให้รอบนั้นล้มเหลวก่อนเขียน Bronze หรือ landscape

แต่ละรอบเขียนเข้า R2 lake เดียวกับ news-capture ที่ `bronze/domain=metadata`,
`landing/source=solo-empire-registry` และ `control/*/source=solo-empire-registry` รายงาน JSON ระบุ
commit ต้นทาง เวอร์ชันและ checksum ของเอกสาร จำนวนแถวและ manifest key ของแต่ละชุด รวมถึง checksum ของ
landscape ที่ render เพื่อเทียบกับเอกสารที่อ่านกลับ ระบบส่ง heartbeat `registry-export` ไปที่ uptime Worker
ซึ่งแจ้งเตือนเมื่อ export ล้มเหลวหรือ heartbeat เก่ากว่า 26 ชั่วโมง

| Variable | Value |
|---|---|
| `GITHUB_APP_ID`, `GITHUB_APP_PRIVATE_KEY` | GitHub App ของ owner (PEM แบบ PKCS#1 หรือ PKCS#8, `\n` แบบตัวอักษรใช้ได้); ทุกรอบ mint installation token อายุ 1 ชม. ที่ down-scope เหลือ `contents: read` บน `bookchaowalit/bookchaowalit-empire` เท่านั้น (`infra/scripts/data_lake/github_app.py`). ตั้งครบสองตัวแล้วชนะ `GITHUB_TOKEN`; ตั้งตัวเดียว run fail |
| `GITHUB_TOKEN` | fallback ระหว่างที่ยังไม่ตั้ง App vars: fine-grained token, Contents: read บน bookchaowalit-empire (ลบได้หลังตั้ง App vars) |
| `SOLO_EMPIRE_DATA_LAKE_URI` | `s3://solo-empire-portfolio/portfolio-demo/free-cloud-e2e-001` |
| `DATA_LAKE_CLOUD_WRITE_ENABLED` | `true` |
| `DATA_LAKE_S3_ENDPOINT`, `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION=auto` | R2 key ของ bucket `solo-empire-portfolio` จาก Infisical `/job-data` |
| `HEARTBEAT_TOKEN` | Infisical `/monitoring` |
| `EMPIRE_KNOWLEDGE_API` | `https://gateway.bookchaowalit.com/v1/knowledge` (edge gateway) |
| `SOLO_WEB_PUBLIC_ORIGIN` | `https://solo-web-one.vercel.app` (issuer ของ JWT, ไม่ใช่ secret) |
| `KNOWLEDGE_STORE_KEY`, `KNOWLEDGE_STORE_SUBJECT` | store-sync key จาก Infisical `/knowledge-sync` (`KNOWLEDGE_SYNC_KEY`, `KNOWLEDGE_SYNC_SUBJECT`); token อายุ 60 วินาทีต่อ request (`infra/scripts/data_lake/knowledge_store.py`) |

ข้อควรรู้เรื่องสิทธิ์: การ down-scope จำกัดเฉพาะ token ที่ job นี้ขอ ส่วนคีย์ `GITHUB_APP_PRIVATE_KEY` เองออก token ได้ทุกสิทธิ์ที่ App มีบนทุก installation. ถ้าใช้ App ตัวเดียวกับงานที่ต้องเขียน (backlog-sync, dispatch, org-hub-sync) service นี้จะถือคีย์ที่กว้างกว่า PAT read-only เดิม; ถ้าต้องการให้แคบเท่าเดิม ให้ใช้ App แยกที่มีแค่ Contents: read และติดตั้งเฉพาะ `bookchaowalit-empire` (owner ตัดสิน).

Deploy: CLI upload (`railway up` ของ `git archive`, `RAILWAY_DOCKERFILE_PATH=deploy/registry-export/Dockerfile`) แบบเดียวกับ
sheet-summaries; push ขึ้น main ไม่ redeploy เอง. image build รัน dry run บน fixture ถ้าพังจะ build ไม่ผ่าน.
ปิด: ลบ cron ของ service ใน Railway. ล้างข้อมูล: ลบสาม prefix ข้างบนใน bucket (ไม่มี dataset อื่นใช้ร่วม).
