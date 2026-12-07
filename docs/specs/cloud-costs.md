---
title: "SPEC — Cloud costs into Bronze"
status: approved
created: 2026-12-08
owner: bookchaowalit
related: [../../repository-catalog/registries/source-coverage.yaml, github-activity.md]
---

# SPEC — Cloud costs into Bronze

The daily cloud cost check (platform-cloud-api `adapters/cloud_cost_check.py`, WSL timer 08:30) alerts
when a budget is at risk but kept its history only as one JSON file per day on the workstation. This lands
that history in Bronze so cost trends, per provider and per Railway project, can be queried. It covers the
`railway` row of the source coverage registry (usage), and the plan and charge checks of `cloudflare`,
`vercel` and `neon`.

## Scope

- Input: `~/.local/state/cloud-cost-check/<date>.json` (schema `solo-empire.cloud-cost-check.v1`), the last
  3 days by default (`--days N` for a backfill). No provider API is called here; the check already did.
- Two Bronze datasets under `domain=finops`, `source=cloud-cost-check`:
  - `cloud_cost_daily`: one row per day and provider.
  - `railway_project_cost_daily`: one row per day and Railway project costing $0.01 or more.
- Daily at 08:45 Asia/Bangkok on the WSL workstation (`deploy/workstation/cloud-costs/`), after the check.

## Contract

| Dataset | `source_record_id` | `event_time` | Fields |
|---|---|---|---|
| `cloud_cost_daily` | `<date>:<provider>` | `checked_at` | `id, date, checked_at, provider, problems, lookup_failed, plan, spent_usd, projected_usd, budget_usd, usage_limit_usd, computed_usd, other_projects_usd, r2_estimate_usd, charged` |
| `railway_project_cost_daily` | `<date>:<project>` | `checked_at` | `id, date, checked_at, project, spent_usd, projected_usd, period_end` |

- `date` is the UTC day of the check (the result file name). Amounts are USD for the billing period so
  far (`spent_usd`) and projected to its end (`projected_usd`); Railway per-project amounts are usage times
  Railway's published prices (99.8% of the workspace total when checked).
- A provider whose lookup failed still lands a row, with `lookup_failed=true` and null amounts.
- **Privacy**: amounts, plans and project names only; no secret, account id or person.
  `privacy_class=private`, `retention_class=operational`.
- **Idempotence**: batches are content-addressed, so re-running over the same days writes nothing. The
  3-day window overlaps; Silver keeps the latest row per `source_record_id`.
- **Bounds**: at most `--days` small files; two batches a day, a few R2 Class A writes.

## Failure

- Exit `0` means ok. Exit `2` means no result file in the window (`NoResults`: the check did not run), an
  unreadable or foreign result file (`StateError`), or a storage error; only the error class is printed.
- The runner exits non-zero on any failure, leaving `cloud-costs-capture.service` failed; the hourly
  `workstation-cron` heartbeat reports failed user units, so the uptime Worker alerts within 3 h.

## Tests

`infra/tests/data_lake/cloud_costs_test.py` runs offline against a local lake: row shapes, a failed
lookup, the day window, a re-run writing nothing, unreadable files and CLI errors.
