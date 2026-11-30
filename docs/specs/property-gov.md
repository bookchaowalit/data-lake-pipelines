---
title: "SPEC — Official Thai property datasets into Bronze (property agency)"
status: approved
created: 2026-11-30
owner: bookchaowalit
related: [crawl-gateway.md, jobs-thai-pay-growth.md, ../../deploy/homelab/gov-procurement/README.md]
---

# SPEC — Official Thai property datasets into Bronze

On 2026-11-30 the owner chose official government data as the first data for the condo and house agency,
ahead of NPA and listing sites. Listing sites still wait for their legal packets (`crawl-gateway.md`).
Government open data needs no packet. Its licence allows reuse with attribution, it holds no personal
data, and it gives the agency reference prices for pricing a listing.

## Scope (v1)

| Dataset (`dataset=`) | Publisher | Where | Rows on 2026-11-30 |
|---|---|---|---|
| `treasury-condo-valuation` | กรมธนารักษ์ | data.go.th package `condominium-valuation`, CSV on catalog.treasury.go.th (TIS-620) | 122,112 rows, 7,906 condo projects |
| `treasury-building-valuation` | กรมธนารักษ์ | data.go.th package `building-valuation`, CSV on catalog.treasury.go.th (UTF-8) | 5,313 |
| `nhic-house-transfer` | ศูนย์ข้อมูลที่อยู่อาศัยแห่งชาติ (การเคหะแห่งชาติ) | `nhicservices.nha.co.th/common/services/house_transfer/mid` (JSON) | 1,617 |

The condo file has one row per project, building, floor and use. It carries the Treasury appraisal in
baht per square metre (`VAL_AMT_P_MET`) for the 2566–2569 round. The building file has the construction
cost per square metre by building type and province. The NHIC table has ownership transfers and newly
registered completed homes, by year, province and housing type (detached house, semi-detached house,
townhouse, condo, shophouse, apartment). Every row is about a property, never about a person.

Licence: "Open Data Common", the Thai Open Government Data licence as each package states it. Reuse
needs attribution to the publisher, and the manifest records it. Every refresh reads the package's
`license_id` on data.go.th first, including `house-transfer` for the NHIC API. If the licence is no
longer in `ALLOWED_LICENCES`, nothing is downloaded or marked `unchanged`, and the dataset reports
`fallback` with `licence not allowed`. LED data on data.go.th is CC BY-NC
and is not used here.

### Not in v1

- **Land appraisal per parcel** (`land-valuation`): 77 provincial CSVs, 92 MB for Bangkok alone. It
  would be added province by province once a mart needs it.
- **DOL condo registrations** (`condo_data.xlsx` on gdc.dol.go.th): the host did not answer from the
  workstation on 2026-11-30. Retry it from the homelab before adding.
- **NHA condo registration CSV** (gdcatalog.nha.co.th): answered 403 to the honest User-Agent, so it is
  not retried.
- **Bank of Thailand housing price index**: the BOT API needs a key from portal.api.bot.or.th (owner
  action). data.go.th only links the BOT web page.

## Capture

`infra/scripts/data_lake/property_gov.py`, run by the homelab user timer `property-gov.timer`
(daily 05:40 Asia/Bangkok, `deploy/homelab/gov-procurement`). The timer is daily so that its random
delay can never push a refresh a whole week late; the script decides whether a source is due. It runs on the homelab because Thai
government hosts refuse GitHub-hosted runners: opend.data.go.th and the NSO already do.

- **Politeness**: https only, and only to `data.go.th`, `catalog.treasury.go.th` and
  `nhicservices.nha.co.th`. Port 443 only, so the robots.txt read for a host covers
  the service actually called. Redirects are never followed by the HTTP client. Each hop is a new
  request with the same allowlist, robots and delay checks, at most 3 hops. A redirect of robots.txt
  itself is followed the same way, to https:443 on an allowed host, up to 3 hops. User-Agent
  `data-lake-pipelines-property-gov/1.0 (+https://bookchaowalit.com/crawler)`. robots.txt is read
  first with the gateway's RFC 9309 matcher (`crawl_gateway.robots`: the longest rule wins, decimal
  Crawl-delay). A disallow, an unreadable file or an oversized file stops that host, and a 404 means
  everything is allowed. The
  file's Crawl-Delay is kept between requests to one host, with a 10 s floor. Timeout 120 s, body cap
  64 MB. Only a 200 answer is read: a 206 Partial Content, a body shorter than its
  `Content-Length` or a cut connection is refused, so a truncated file never lands. robots.txt and
  its redirect hops are paced like every other request.
- **Cadence**: after a good check, a dataset is asked again after 7 days. After a failed or killed
  attempt it is asked again after 1 day, because the hosts answer HTTP 500 now and then. An
  `attempted_at` marker is written before the first request, so a killed run counts as an attempt.
  Until the retry, the dataset reports `fallback` (with the error, or `interrupted`), never `cached`. The marker is a write-once object with a random token. If another process already
  wrote the marker for that second, this run stands down (`busy`). On the homelab the wrapper also
  takes a `flock` on `~/.cache/property-gov.lock`, the same file for an SSH shell and for systemd (a manual `--force` goes through the wrapper too), so runs in different seconds
  never overlap either. The wrapper uses its own checkout and venv, `~/jobs/data-lake-pipelines-property`,
  so it never changes the revision under the e-GP and NSO jobs. Each dataset's 7 days are counted from
  the time that dataset itself was reached in the run, not from when the process started. If the state
  of one dataset cannot be read or reserved, that dataset reports `missing` with a `state:` error and
  is not asked; the others still run. The Treasury CSVs are found through data.go.th `package_show`, which
  picks the newest CSV resource served from catalog.treasury.go.th (catalog.treasury.go.th disallows
  its own `/api/`, so its CKAN API is never used). When the URL and a real `last_modified` match the last good
  copy, the file is not downloaded again (status `unchanged`). Without `last_modified` the file is
  always downloaded; `created` is only used to pick the newest resource.
- **Checks before landing**: the file decodes in its encoding and has the required columns. The CSV is parsed
  strictly: an unclosed quote, or a row with more or fewer fields than the header (an unquoted
  `12,500`, say), fails the file. The NHIC answer must be UTF-8 JSON. The
  price column holds a finite number in at least 99 % of rows; blank, missing, NaN and infinite values
  count as bad (the 2026-11-30 files have none). Minimum rows: condo 10,000, building 500, NHIC 500
  non-blank items, because the API pads its list with blank rows. A file that fails is not landed, and
  the previous copy stays current (status `fallback`).
- **Layout**: raw bytes at `bronze/source=property-gov/dataset=<name>/sha256=<hex>.{csv,json}`,
  content-addressed and write-once. A manifest at
  `control/manifests/bronze/source=property-gov/dataset=<name>/sha256=<hex>.json` holds the key, rows,
  licence, publisher, encoding and `privacy_class: public`. It is written before the check
  `control/state/source=property-gov/dataset=<name>/checked_at=<UTC>.json` that names the current copy.
- **Report**: one JSON line with the status, key and row count per dataset. Exit 0 when every dataset
  is `fresh`, `cached`, `unchanged` or `busy`, 1 when degraded, 2 when no lake URI is set.

## Next

1. Done: the Gold marts in `property-marts.md` (appraisal per sqm by project and district, building
   cost, transfers), built right after each capture.
2. Add the BOT housing price index once the owner has a BOT API key (Infisical `/bot-api`).
3. Add DOL condo registrations from the homelab, and land appraisal for the provinces the agency
   serves.

## Monitoring

- **Heartbeat**: `property-gov` in the uptime Worker (26 h). It is posted by `property-gov-run.sh` only when the
  systemd unit sets `PROPERTY_GOV_HEARTBEAT=1`, and only against the default lake (never by hand, and not with
  `--data-lake-uri` or `--help`). It is ok unless a dataset has no copy
  at all, the marts fail, or setup fails. A fallback copy after a source error is retried the next day and
  does not alert.

## Tests

`infra/tests/data_lake/property_gov_test.py` makes no network calls. It covers the first landing with
manifests, the choice of the newest CSV on the file host, the crawl delay, the weekly cadence, skipping
an unchanged file, a new round, a robots disallow, unreadable and missing robots files, bad files
falling back to the previous copy, no retry after a failure, a JSON shape change, and the host and
https allowlist.
