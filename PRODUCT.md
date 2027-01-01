# data-lake-pipelines

Status as of 2027-01-01. Describes only what is in this repository today.

## Purpose

Lake-first pipelines for Solo Empire data products: landing → Bronze Parquet → Silver,
scheduled captures (news, market, SEO, jobs), scraping coverage/health audit, discovery
portfolio, Telegram/Brave collectors, diary intake and a dbt projection (`job.v1` adapter for
`book-job-data` / job-radar).

## Users

The owner and the owner's own data products (`book-*-data`, job-radar). No external users.

## What works

- `infra/scripts/data_lake/`: ingest (JSON/CSV → Bronze Parquet + manifests), object store
  (local `file://` or S3-compatible), DuckDB query, Silver transform, Iceberg catalog helpers,
  maintenance/restore drill, capture runners `run_{jobs,market,seo,news}_capture.py`,
  `run_collection_monitor.py`, and `setup_*_cron.sh` to install them in the owner's crontab.
- `infra/dbt/`: dbt-duckdb projection, built in CI against a synthetic Bronze fixture.
- Tests: every `infra/tests/*/*_test.py` and the `workers/meta-capture` tests run in CI
  (`SOLO_EMPIRE_CI=1` turns runtime-dependent skips into failures). Tests that need a product
  repo skip when `SOLO_BOOK_DEV_ROOT` is unset.
- GitHub workflows: CI (Ruff, mypy, tests, design floor, security), the production workflows
  below, and offline contract workflows (`data-lake-cloud-contract`, `free-cloud-e2e`) that never
  write to the cloud; `hosted-integrations-preflight`, `silver-parity`.

## What runs in production

Scheduled batch jobs on the owner's R2 lake; no long-running server.

- GitHub Actions, checked in the run history on 2027-01-01: `jobs-marts`, `news-marts`,
  `sales-marts`, `event-sink`, `open-feeds`, `github-activity`, `hf-trending`, `wiki-pageviews`
  (started by the platform jobs queue), `economy` and `property-bi` (GitHub `schedule:`).
  `content-channels` is written but had no run by that date.
- The four marts/BI workflows publish static sites to Cloudflare Pages behind Cloudflare Access:
  `jobs-insights`, `news-insights`, `revenue-insights`, `property-insights` (`.pages.dev`).
- Deploy files for jobs that run elsewhere (their live state is not checked here): Railway crons
  `registry-export`, `sheet-summaries`, `x-lakehouse` (`deploy/*/Dockerfile`); systemd timers on
  the homelab and workstation (`deploy/homelab/`, `deploy/workstation/`); the Cloudflare Worker
  `meta-capture` (`workers/meta-capture/`).

## How to run

One command from a fresh clone installs the locked runtimes and runs every test. It needs uv,
Node.js 24 with npm, jq, and Docker (throwaway Postgres; or set `X_LAKE_TEST_DB_URL`):

```bash
bash infra/scripts/setup/setup-and-test.sh
```

Type check: `uv run mypy` (scope in `[tool.mypy] files=`).

Capture runners can also be installed in the owner's crontab (`setup_*_cron.sh plan|install|status|remove`);
lanes still marked `bounded` need the explicit approval env var the script names.

## Observability

The production workflows post a heartbeat to the uptime Worker, except `economy`: it uploads a
snapshot artifact, and the private reader of that artifact alerts when the newest is older than
three days.

Opt-in Sentry for the cron runners (`infra/scripts/data_lake/observability.py`): install the
`sentry` extra and set `SENTRY_DSN`. A run that exits 1 sends one static "capture run failed"
message tagged with the runner and exit code; exit 2 (lock held / lane blocked) is not reported;
an uncaught exception is captured with its type and frame locations only. The allowlist
scrubber drops messages, values, request, user, breadcrumbs and extras. Off without a DSN.

## AI

`sheet_summaries.py` and the `x_lakehouse` digest, weekly and Meta steps call the owner's AI
gateway (`AI_GATEWAY_TOKEN`). `run_jobs_capture.py` clears `OPENROUTER_API_KEY` (and other paid
provider keys) in the child environment so the jobs scraper stays on free paths.

## Limits

- No public URL: the BI sites are for the owner. Data lives outside the repo (local lake or
  owner's bucket).
- mypy covers `data_lake`, `crawl_gateway`, `discovery`, `opportunities`, `sheet_summaries.py`; gap: `infra/scripts/utils` (vendored,
  15 errors), `infra/scripts/sync` (2 errors), `infra/scripts/cli` and test scripts are not
  type-checked yet.
- Ruff runs pyflakes + syntax rules only (`ruff.toml`); wider rules are a recorded follow-up.
- `news_scheduler_contract_test`: two tests skip until `book-news-scraping/setup_cron.sh`
  accepts the runner root from the environment.

## Disposition

Keep: active internal data platform for the owner's data products.
