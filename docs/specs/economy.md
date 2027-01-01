---
title: "SPEC — Economy warehouse: where money moves"
status: approved
created: 2026-12-31
owner: bookchaowalit
related: [../../repository-catalog/registries/economy-sources.yaml, ../../repository-catalog/registries/economy-cases.yaml]
---

# SPEC — Economy warehouse

One daily run reads free, licensed publishers, keeps every point and its revisions in Bronze, and writes one
snapshot that answers: what changed, where money rotates, and which cause the data supports. It extends this lake;
it is not a second warehouse.

## Rules that may not be broken

1. **No invented flow.** A link of a flow diagram is a figure that one publisher measured in one period
   (`flows[].source`, `.period`). We never join two publishers into one link.
2. **Four kinds of statement, never mixed.** *Observed*: a published figure or arithmetic on it. *Estimated*: a
   figure with a stated assumption (for example the ceiling of a hypothesis). *Hypothesis*: a cause that was tested
   by direction only. *Unidentified*: what no source can show; every case carries it.
3. **Every figure has a source, a period and a confidence.** Without a licence row in `economy-sources.yaml` a
   reader does not run. Refused sources and their reasons are listed there too.
4. **Free sources only.** A paid source needs the owner's yes.
5. Money that disappears from one place need not arrive in another: budgets are cut, debts repaid, prices change.

## Files

| Part | Where |
|---|---|
| Sources, rights, refused sources, known gaps | `repository-catalog/registries/economy-sources.yaml` |
| Questions and hypotheses | `repository-catalog/registries/economy-cases.yaml` |
| Readers (one function for each source) | `infra/scripts/data_lake/economy/sources.py` |
| Change, rotation, attribution, coverage | `infra/scripts/data_lake/economy/analysis.py` |
| Run, Bronze, snapshot and its checks | `infra/scripts/data_lake/economy/build.py` |
| Schedule | `.github/workflows/economy.yml`, 01:20 UTC daily |

## Data

- Bronze `domain=market-intelligence`, dataset `economy_observations`, one record for a series each time its points
  change (`id = <series>@<hash>`), so earlier versions of a revised figure stay readable.
- `control/state/source=economy/dataset=snapshot/run=<time>.json`: the snapshot of each run. The newest one is the
  fallback: when a source is down, its last good series stay, marked `stale` with the time they were read.
  One series that does not answer inside a good source keeps its last points too. Its source stays `ok`, so only the
  report names it, with the reason (`series_unread`); its own last period shows its age.
- Snapshot schema `solo-empire.economy.v1`: `sources`, `refused`, `series`, `flows`, `assets`, `industries`, `cases`,
  `changes`, `coverage`. It is also the contract of a later public API: rows with `resale: false` stay out of it.

## How the figures are worked out

- **One diagram, one period**: a holder without a figure for the newest period is left out and named in the note; a
  running month is not averaged.
- **Change**: the latest value against the same period a year before; per cent for amounts, points for shares and
  indexes, the unit itself for net flows that can be negative.
- **Unusual**: that change against the last eight years of the same change, in standard deviations. From 2 it is
  reported. A quarter in which a company's revenue jumped far beyond its habit (`break`: a merger, a restated
  account) is shown but is no evidence.
- **Confidence of a series**: publisher (0.6-0.95) × age (1, 0.8 or 0.5) × 0.8 when estimated.
- **Asset rotation**: what each measured buyer bought net. No publisher counts every buyer, so each direction names its
  buyer; when buyers disagree the asset is `mixed`. Building homes is not counted as money into property;
  loans secured by homes are shown as home debt, not as
  money that bought homes. Thai figures are consumer prices (TPSO): they say what things cost, not how
  much people bought.
- **Industry momentum**: the mean of `unusual` (cut at ±3) over jobs, job adverts, new businesses, demand and spending.
- **Hypothesis**: each signal supports, contradicts, is flat, too old (ended more than 150 days before the change) or
  missing. A subject that changed less than 1.5 % has nothing to explain and gets no verdict. Score = weighted support minus contradiction; from ±0.4 there is a verdict, and at least half of the
  weight must have data. Confidence never passes 0.6: things that move together are not yet a cause.
- **Ceiling**: what the possible receivers gained, against what the subject lost. It is a most, not a share.

## Failure

The run is `degraded` when a source fails and `failed` when more than 40 % do. Only counts, source ids and error types
are printed. The reader of the artifact alerts when the newest snapshot is older than three days.

## Adding a source or a question

Add the licence row and a function in `COLLECTORS` with the same id, or a case in `economy-cases.yaml`, then:

```bash
python infra/scripts/data_lake/economy/build.py --check
python infra/scripts/data_lake/economy/build.py --only <source> --dry-run --cache /tmp/economy
python infra/tests/data_lake/economy_test.py
```
