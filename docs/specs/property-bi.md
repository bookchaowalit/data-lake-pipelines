---
title: "SPEC — Property appraisal site (property-insights.pages.dev)"
status: approved
created: 2026-11-30
owner: bookchaowalit
related: [property-marts.md, property-gov.md, sales-marts.md]
---

# SPEC — Property appraisal site

The owner asked on 2026-11-30 for a page the condo and house agency can check appraisal prices on.
It is a static Thai site built from the newest property Gold run (`property-marts.md`). It sits on
Cloudflare Pages behind Cloudflare Access, which lets in only the owner's email, the same as the
jobs, news, revenue and X sites.

## Pages

| Path | Content |
|---|---|
| `/` | KPIs (projects, projects with a residential price, provinces, districts) and every province with its project count, district count and the median of its project medians |
| `/p/<province>/` | The districts of a province: projects, p25, median, p75 and max. Districts with commercial units only are listed under a note |
| `/p/<province>/d/<district>/` | The district's spread, then every project: subdistrict, buildings, residential min, median and max, the commercial median, and a resort mark |
| `/building-cost/`, `/building-cost/<code>/` | Treasury construction appraisal per building type, one page per province |
| `/transfers/` | NHIC ownership transfers for the newest year that has transfer figures, by province and housing type, condos first |

- Path segments for Thai names are the first 10 hex characters of the name's SHA-256, so they are
  stable and ASCII. Building pages use the Treasury province code, which must be digits only.
- Prices are baht per sqm. Min and max keep their decimals, medians are whole baht, and `–` means no
  figure. A blank name in the source shows as "ไม่ระบุ".
- Every condo and building-cost page says that these are Treasury appraisal prices for fees and tax,
  not market prices. The condo note gives the Treasury file's date from the catalog
  (`resource_modified` in the Gold manifest), not a fixed appraisal round, because the file does not
  name its round. Project counts include every project; "มีราคาพักอาศัย" counts the ones with a
  residential price, which the district spread uses. The district KPI counts every district, priced or not. An unknown building count
  (no row names a building) shows `–`, not 0. The
  footer credits the sources (Treasury Department and NHIC via data.go.th, Open Data Common) and names
  the Gold run.
- No JavaScript. The pages use the jobs site's CSS and design-floor tokens plus
  `infra/bi/property/assets/property.css` (Thai line height 1.7 and 1.35 for headings). `_headers`
  sets a strict CSP with `script-src 'none'`, `X-Robots-Tag: noindex` and no referrer. Tables scroll
  inside their own frame on a phone. To find a project, search in the page.
- On 2026-11-30 the site has 307 pages and 3.9 MB. The largest district page is 124 KB.

## Build and deploy

`infra/scripts/data_lake/property_bi_site.py` reads the newest Gold pointer
(`control/pointers/gold/source=property-gov/domain=property/`) once, then reads all four mart parts
from that pointer's manifest, so one build never mixes two Gold runs. The manifest's `marts_version`
must equal `property_marts.MARTS_VERSION`: an older Gold has other column meanings, so the build fails
until the homelab has built a current one, and nothing is deployed. It writes `infra/bi/property/build/`.
It replaces the output folder only when the folder is empty or holds the `.property-bi-site` marker
of an earlier build, so `--out .` is refused. It prints the status, the Gold run id and the page count, and exits 1 on
any failure with the error class only.

Workflow `.github/workflows/property-bi.yml` runs daily at 01:00 UTC (08:00 Bangkok), after the
homelab run, plus `workflow_dispatch` with `force`. It builds with the jobs lake secrets, since the
property Gold sits in the same R2 lake. It deploys with wrangler (pinned in
`infra/bi/property/deploy`) only from `refs/heads/main` at the current head of main, so a run from
another branch or a rerun of an older commit fails before deploy, and `force` does not skip this check. The head is checked again right before wrangler runs.
It also deploys only when the live deployment's commit message is not `<gold_run_id>@<commit>`.

One-time setup, done 2026-11-30: the Pages project `property-insights` (production branch `main`), and
the Access app "Property insights" for `property-insights.pages.dev` and
`*.property-insights.pages.dev`, with the reusable owner-email policy. The Access app was created
before the first deploy.

## Not done

- Price per listing (appraisal × size), and a search box, which would need JavaScript and a CSP change.

## Monitoring

- Heartbeat `property-bi` in the uptime Worker (26 h), from the workflow's `heartbeat` job on main: ok when the
  site job succeeded.

## Tests

`infra/tests/data_lake/property_bi_site_test.py` covers the page count and assets, the CSP, the links
from province to district to projects, the sort, decimals, escaping, blank names, missing values,
condos first in transfers, building cost, same input giving the same bytes, and stable ASCII slugs.
