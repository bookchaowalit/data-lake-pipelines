---
title: "SPEC — Thai pay × growth (NSO Labour Force Survey) on the jobs BI site"
status: approved
created: 2026-11-30
owner: bookchaowalit
related: [jobs-pay-growth.md, jobs-gold-pointer.md]
---

# SPEC — Thai pay × growth from the NSO Labour Force Survey

Owner request 2026-11-30: a Thai version of the `/pay-growth/` quadrant. The jobs lake has no Thai pay (every
board is a remote board with USD salaries; 36 postings name Thailand and none has a salary), so the owner chose
the open data of the National Statistical Office (สำนักงานสถิติแห่งชาติ, สสช.) over a Thai job board.

## Source

Two tables of the Labour Force Survey (สำรวจภาวะการทำงานของประชากร) from the NSO catalog API, licence
Creative Commons Attribution, no credential, one request each:

| Table | Content | Unit |
|---|---|---|
| `OS_02_0002_05` (dataset `0706_02_0002`) | employed persons by region and industry, per quarter | thousand persons |
| `LFS_02_20545_18` (dataset `0706_02_0019`) | average monthly wage of employees by region and industry, per quarter | baht |

`https://catalogapi.nso.go.th/api/index?table=<table>&format=csv`. The NSO publishes no wage table by
occupation, so the unit is the industry (21 ISIC sections), not the job.

## Capture

The NSO answers GitHub-hosted runners with errors (first deploy run 46346278522, 2026-11-30), so the
homelab refreshes Bronze: its own systemd user timer `nso-lfs.timer` (05:10 Asia/Bangkok, 10-minute timeout) runs
`infra/scripts/data_lake/nso_labour.py` (`deploy/homelab/gov-procurement`). Each new file gets a Bronze manifest
(`control/manifests/bronze/source=nso-lfs/...`, field `key`) before a check points at it. The run posts heartbeat `nso-lfs` to the
uptime Worker (26 h; ok:false when a table fell back to its old copy or has none), so a stuck refresh reaches
Telegram. The jobs marts workflow sets `SOLO_EMPIRE_NSO_FETCH=0` and only
reads the Bronze copies; `jobs_marts.py` calls the same code (`nso_labour.resolve`) before dbt:

- At most one request per table per 24 h, failed ones included: a good file writes
  `control/state/source=nso-lfs/dataset=<table>/checked_at=<UTC>.json` (it names the Bronze copy), a failed request
  `.../attempted_at=<UTC>.json`, and the newest of both decides when the next request is due.
- A fetched file must be UTF-8 CSV with the expected columns, at least 100 rows, a Buddhist-era year, a quarter cell
  that is exactly `ไตรมาส N` or `ไตรมาสที่ N` (N 1-4), a region and an industry on every row, and every value blank or a finite
  number of at least 0 (a bad file would fail the marts' quality test and stop all of jobs Gold). Its bytes land unchanged in
  Bronze at `bronze/source=nso-lfs/dataset=<table>/sha256=<hex>.csv` (content-addressed, write-once), then a new
  check object names it.
- When the fetch or the check fails, the newest Bronze copy is used. With no copy at all the run goes on with
  empty tables and the mart has no rows; jobs Gold never fails because the NSO is down.
- dbt reads a normalised local copy (byte-order marks stripped, header in lower case). The Gold run id hashes both
  Bronze sha256 values and the normaliser version, and the Gold manifest lists the Bronze keys under
  `input.nso_lfs`.

## Lineage

The Dagster graph has the two tables as external Bronze assets `jobs/bronze/nso_employment` and
`jobs/bronze/nso_wages`, the only upstream of `jobs/gold/jobs_thai_pay_growth`.

## Mart `jobs_thai_pay_growth`

One row per industry (`ไม่ทราบ` dropped). Quarters are Buddhist-era year and quarter as the NSO publishes them.
The window ends on the newest quarter of the employment table:

- `employed_k_4q`: employed persons (thousand), mean of the last 4 quarters, summed over every region (the
  regional rows add up to the NSO national total; the 2025 split of the Central and Southern regions keeps that);
- `employed_k_prev_4q`: the same for the 4 quarters before;
- `quarters_4q`, `quarters_prev_4q`: how many quarters each mean is built from (4 when complete); a quarter counts
  only when every region the survey reports that quarter has a figure for the industry;
- `wage_baht`, `wage_year`, `wage_quarter`: the national average monthly wage of employees (`ทั่วประเทศ`, renamed
  `ทั่วราชอาณาจักร` from 2026 Q2) of the newest quarter that has national rows for at least 5 industries. From
  2025 Q1 to 2026 Q2 the NSO published national rows only for the total; the regional rows do not add up to the
  national ones (an employment-weighted mean of them missed the official national wage by 7-14% on average in
  2024 and 2026 Q3), so no estimate is made from them. On 2026-11-30 the wage quarter is 2026 Q3 (2569 Q3), the
  same as the employment window's last quarter;
- `as_of_year`, `as_of_quarter`.

Each (table, quarter, region, industry) is one row: repeats are averaged, not added. A wage of 0 is read as
missing. Industry names are trimmed, `อื่น ๆ` is written `อื่นๆ`, and wage rows whose name the NSO cut short are matched to
the full name that starts with it.

## Page `/thai-pay-growth/`

Same chart as `/pay-growth/`: y = average monthly wage (baht) in the wage quarter, x = growth in employment **against all industries together**
(every industry with four complete quarters in both windows),
`(1 + industry growth) / (1 + all growth) - 1`, last 4 quarters against the 4 before. Comparing with all industries
cancels survey-wide shifts: from 2026 Q1 (2569) every region's count rose 2–6% at once (about 4% in all; likely a new population base),
which would otherwise read as growth everywhere. Industries with at least 50 thousand employed in the earlier
window and complete quarters are plotted; dashed lines at 0% and at the median of the plotted industries' wages.
Short Thai labels on the chart; a table lists every industry with full name, wage, both growths and both means
("—" for a window the survey has no figure for).
A Gold from before the mart existed still builds; the page then says the mart is missing.

## Limits

- An industry is not a job: "information and communication" mixes engineers and call-centre staff.
- The wage is the survey's mean for employees (not the self-employed, not a median), in nominal baht, of one
  quarter (seasonal: a quarter with bonuses reads higher).
- Growth is one year of employment against the year before, not a projection; the survey is a sample and small
  industries move by sampling noise.
