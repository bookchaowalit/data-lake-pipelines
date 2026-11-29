---
title: "SPEC — e-GP contracts (govspending API) into Bronze"
status: approved
created: 2026-11-29
owner: bookchaowalit
related: [../../repository-catalog/registries/source-coverage.yaml, github-activity.md, open-feeds.md]
---

# SPEC — e-GP contracts into Bronze

Phase 1 of the government tender tracker (product SPEC-001 in the knowledge store:
`plans/gov-tender-tracker/SPEC-001-gov-tender-tracker.md`). It covers the `egp-procurement` row of
the source coverage registry.

## Source and terms

- DGA govspending API, service `EGP-CONTRACT`:
  `https://opend.data.go.th/govspending/service/egp-contract` (REST/JSON GET). Docs:
  https://govspending.data.go.th/doc-api (rendered by JavaScript).
- Parameters: `api-key` (query), `year` (Buddhist-era fiscal year, required), `keyword`, `offset`,
  `limit` (max 1000), plus `dept_code`, `winner_tin`, `budget_start`, `budget_end` (unused here).
- Terms: data.go.th "Conditions for Use of Open Government Data Platform" (read 2026-11-29): API key
  per registered user, **at most 1,000 requests a day**, data under the DGA Open Government License.
  Commercial reuse terms of that licence must be read before any paid product (product SPEC D-3).
- e-GP web pages (gprocurement.go.th) are **never** crawled: its robots.txt disallows every agent.
- The API holds **signed contracts** (with winners), not open invitations; lag about one month.

## Scope

- One Bronze dataset under `domain=gov-procurement`, `source=govspending`: `egp_contracts`, one row
  per project (`source_record_id` = `project_id`, `event_time` = `transaction_date_iso`).
- Slices: current fiscal year (and the previous one during October and November) × the v0 lead
  keywords (`DEFAULT_KEYWORDS`: ระบบสารสนเทศ, เว็บไซต์, แอปพลิเคชัน, ซอฟต์แวร์, ฐานข้อมูล,
  ปัญญาประดิษฐ์, คลาวด์, พัฒนาระบบ). A project found by several keywords is one row with a sorted
  `keywords` list. Not a full-year copy (millions of rows).
- Daily from the homelab timer (see Runner).

## Contract

| Field | Notes |
|---|---|
| `id` | e-GP project id |
| `project_name`, `project_type_name`, `purchase_method_group_name`, `purchase_method_name` | as published |
| `dept_name`, `dept_sub_name`, `province`, `district`, `subdistrict`, `lat`, `lon` | `geom` dropped |
| `announce_date_iso`, `transaction_date_iso` | Thai short dates (`7 ก.พ. 68`) to ISO; `-` → null |
| `fiscal_year`, `project_money`, `price_build`, `sum_price_agree`, `project_status` | money in THB |
| `contracts[]` | `winner_tin`, `winner_name`, `winner_is_juristic`, `contract_no`, `contract_date_iso`, `contract_finish_date_iso`, `price_agree`, `status` |
| `keywords` | the slices that found the project |

## Privacy (PDPA)

- A winner is kept only when the id is a juristic id **and** the name has no personal title
  (นาย, นาง, น.ส., ด.ช., ด.ญ., Mr, Mrs, Ms, Miss). Juristic ids: `0` + 2-digit registrar office +
  type `3`/`5`/`7` (partnership, company, public company), or `099x` issued by the Revenue
  Department. Other ids starting with `0` can belong to people. Anything else is masked **before
  landing**: `winner_tin = null`, `winner_name = บุคคลธรรมดา`. Tested in `gov_procurement_test.py`.
- Live run (2026-11-29, local lake): 24,739 contracts, 9,346 winners masked, no kept name with a
  personal title (13-digit numbers that remain are purchase-order numbers in `contract_no` and one
  course code in a project name).

- Personal names inside `project_name` (for example "จ้างเหมาบริการนางสาว… ปฏิบัติงาน") are
  replaced by `<ชื่อบุคคล>` before landing: a personal, academic, military or police title (Thai, or
  Mr/Mrs/Miss/Dr/Prof in any case, `Ms` exactly, so `MS Office` stays) and the one or two words
  after it (`redact_person_names`). นาย/นาง only match after a word boundary or a hiring word
  (บริการ, จ้างเหมา, รับจ้าง, โดย, ราย), so words like พัฒนางาน and มิถุนายน stay. The only
  exceptions are whole role compounds no given name starts with (นายกเทศมนตรี, นายอำเภอ,
  นายทะเบียน, นายจ้าง, นางพยาบาล, …): anything else after a title is treated as a name (privacy
  over precision, so นายกิตติ and นางงามตา are redacted). Live data 2026-11-29: 99 of 24,510
  project names redacted, no นางสาว/น.ส. left.
- Known limit: a name written with no title cannot be detected. Silver must not join these rows
  with other personal data; report a missed name as a privacy defect.

## Completeness

- A run publishes only a complete answer. It writes nothing and exits 3 (heartbeat fails) when the
  request budget cut a slice, a page came back empty before the reported `total`, or any row had no
  `project_id` (counted as `rejected`). The manifest is the commit signal, so a partial batch never
  looks like a full one.
- Batch metadata is constant (`provider`, `service`); requested years and keywords are in the run
  report and in each row (`fiscal_year`, `keywords`), so a run that adds a keyword with no hits keeps
  the same batch id and writes nothing.

## Run

- `infra/scripts/data_lake/gov_procurement.py [--keywords a,b] [--years 2570,2569]
  [--max-requests 200] [--dry-run] [--require-cloud]`. Key from `DATA_GO_TH_API_KEY` (Infisical
  `/data-go-th`, written into the homelab env file).
- One request at a time, 1 s pause, 90 s timeout. Stops at `--max-requests` (default 200, capped at
  900 to stay under the daily limit); see Completeness.
- Output and errors print counts, manifest keys, an HTTP status or an exception type only: never
  the key, never a row (public log).
- Batches are content-addressed: an unchanged answer writes nothing.
- First live run: 37 requests, 24,510 projects, about 4.5 minutes (the API takes 2–8 s a page).

## Runner

- opend.data.go.th answers HTTP 403 to GitHub-hosted runners (2026-11-29) but works from a Thai IP.
  A public repository must not reach a self-hosted Actions runner (a fork PR job could run there and
  read other runners' registrations), so there is no Actions workflow for this lane.
- It runs as a systemd **user** timer on the Fedora homelab (owner decision 2026-11-29): daily 04:20
  Asia/Bangkok, latest `main` from a clean checkout, secrets from a mode-600 env file written from
  Infisical, heartbeat `gov-procurement` (26 h). Files and install steps:
  `deploy/homelab/gov-procurement/`.

## Digest (Phase 2, v0)

- `infra/scripts/data_lake/gov_procurement_digest.py` reads `egp_contracts` from the newest Gold
  pointer (since 2026-11-29; it read Bronze before the marts existed) and sends a Thai Telegram message (HTML, split under 4,096 chars):
  - **new this week**: projects first seen in the last 7 days, not counting the first batch (the
    baseline would make all 24,510 projects "new"); latest payload of each project;
  - **largest contracts** in the 30 days before the newest `transaction_date` in the data, because
    the API lags about a month. Every message shows "data as of".
  - Up to 15 items per section ("และอีก N รายการ" beyond), sorted by value; each item has value,
    agency, project name (redacted, cut at 110 chars), winner (company, or บุคคลธรรมดา), date and the
    project id to look the record up. Tax ids never reach the message.
- Mondays 08:30 Asia/Bangkok from the homelab timer `gov-procurement-digest`, heartbeat
  `gov-procurement-digest` (8 days). A state file holds the ISO week sent, so a re-run sends nothing
  unless `--force`; `--dry-run` prints the messages instead.
- Bot: `book_noti_bot` (Infisical `/telegram` `TELEGRAM_NOTI_*`), mapped to `TELEGRAM_BOT_TOKEN` /
  `TELEGRAM_CHAT_ID` in the homelab env file.

## Silver and Gold

Runner `infra/scripts/data_lake/gov_procurement_marts.py`, same shape as `news_marts.py`
(ADR-0013: one R2 lake, DuckDB + dbt). One bounded, replayable run: Bronze → Silver → dbt → Gold.

1. **Silver** `silver/domain=gov-procurement/dataset=egp_contracts`: `transform_bronze_to_silver`
   with normalizer `egp_contracts`, one row per project (latest Bronze version). Columns: the
   common Silver columns plus `project_name`, `project_type_name`, `dept_name`, `dept_sub_name`,
   `purchase_method_group_name`, `purchase_method_name`, `announce_date`, `transaction_date`,
   `fiscal_year`, `project_money`, `price_build`, `sum_price_agree`, `province`, `district`,
   `subdistrict`, `project_status`, `lat`, `lon`, `contracts_json`, `keywords_json`. A row is
   invalid (quarantined, `max_invalid_ratio` 0.02) without a project id or a transaction date, or
   when `project_money` is not a number. Bronze is already privacy-masked; Silver adds nothing.
2. **First seen**: the runner reads `(source_record_id, min(received_at))` over every committed
   Bronze part and hands it to dbt as one local Parquet file (`egp_first_seen_part`). The baseline
   is the earliest first-seen instant.
3. **dbt models** (`models/staging/stg_egp_contracts.sql`, `models/marts/gov_procurement/`):
   - `egp_contracts`: one row per project, typed money and dates, `savings_pct` = 1 − agreed /
     reference price (null when either is missing or the reference is 0), `keywords`,
     `winners` (names joined), `first_seen_at`, `is_baseline`.
   - `egp_contract_winners`: one row per (project, contract, winner); `winner_tin` only for
     juristic winners.
   - `egp_awards_by_agency_month`: (`month`, `dept_name`) → `contracts`, `total_project_money`,
     `total_agreed`.
   - `egp_top_winners`: (`fiscal_year`, `winner_name`), juristic winners only → `projects`,
     `agencies`, `total_agreed`.
   - Quality test `tests/egp_marts_quality.sql`: unique project id, no tax id on a non-juristic
     winner, no negative money (also per contract line, before the winners mart sums lines).
4. **Gold**: each mart is an immutable Parquet part under
   `gold/domain=gov-procurement/dataset=<mart>/schema_version=1/part-<gold_run_id>.parquet`, one
   Gold manifest and one publish pointer (`control/pointers/gold/source=govspending/...`). The run
   id hashes the Silver run, the first-seen set, the models and the writer versions, so a replay of
   unchanged inputs writes nothing new.
5. **Digest** reads `egp_contracts` from the newest Gold pointer instead of Bronze. With no Gold
   run yet it fails (`NoGoldYet`) and does not mark the week as sent.
7. **Latest version** is chosen by arrival (`latest_by_received_at`), not `event_time`: the
   transaction date is a business date a correction can move back. A fiscal year sent as digit text
   (`"2570"`) is kept.
8. **Known gap (Codex review 2026-11-29)**: Silver and first-seen read every committed Bronze
   batch, and a capture that changes one project writes a full snapshot (about 24,500 rows), so the
   daily run's memory grows with the number of changed batches. Fine for months at one batch a day;
   revisit (incremental first-seen state, or compacting Bronze to one row per project version)
   before about 200 batches or when the homelab run passes 2 GB.
6. **Schedule**: the daily homelab run builds the marts right after a successful capture; a marts
   failure fails the run and the heartbeat.

## Not in this phase

- Paid alerts and a read API (product SPEC Phase 3).
