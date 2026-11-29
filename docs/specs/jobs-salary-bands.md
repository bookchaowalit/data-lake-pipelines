# Jobs salary bands — monthly US-reference block in the weekly Thai report

Use-case list item 3 (owner choice 2026-11-29: "US reference bands"). The remote boards carry an annual USD
salary on about 30% of postings, but almost all of those are limited to another country, mostly the US: on
2026-11-29 only 12 of 4,064 salaried postings since 2026-10-19 were open to someone in Thailand. Bands for jobs the
owner can take cannot be computed from this data. The owner chose a clearly labelled US-market reference instead,
used to set USD contract rates, never presented as the Thai market.

## What it does

- **Mart `jobs_salary_bands`** (Gold, jobs marts): over the 56 dates ending on the newest capture date (as
  `jobs_company_hiring`), advertised annual USD salary quartiles per role family (from the title: ai/ml, data
  engineer, data science, devops/platform, security, frontend, backend, full stack, software engineer, other)
  and level (senior+, mid, junior); a named role (full stack, backend, frontend) wins over a technology such as
  React or LLM, and engineer titles of another field (mechanical, real estate, ...) stay in "other". Salary rules are `stg_job_postings_access`. Every group is kept; `open_to_thailand` counts how many were
  open to Thailand and `us_based` how many name the United States as a place in their location (an exclusion
  such as "Worldwide (excluding US)" or a time-zone note such as "US Eastern Time hours" does not count).
- **Monthly message**: the first weekly report of each month (week starting day 1–7) sends, after the skill-gap
  block, the bands of the named families (not "other") with 10+ salaries: p25–p75, median and count. Totals
  (salaried postings, open to Thailand, share naming the US) count every group. The title says "US market" only
  when at least half of the salaried postings name the US, otherwise "remote jobs advertised in USD"; the label
  always says it is a reference for USD contract rates, not Thai pay.
  Saved in `report.json` (`salary_bands`, market data only).
- A Gold from before the mart existed still makes the weekly report, without this message. The mart is not on the
  MotherDuck export list.

## Limits

- Titles are a rough role signal; the keyword-driven boards are a sample. Bands move with whatever the boards
  posted in the window.
- A Thai salary source (JobsDB, JobThai) would need an owner decision on sources and terms first.
