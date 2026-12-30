# SPEC: X intake sanity checks

Status: implemented 2026-11-26 (`infra/scripts/x_lakehouse/intake_checks.py`, cron hook `scheduled._intake_checks`).

## Problem

The inbox accepts any row with the right columns and a new key. Two bot-side faults passed that for days:

1. From the 2026-11-17 evening run the Chief Data bot stamped non-news `x_feed` rows with a UTC+9 clock and no
   zone, 2 h late in ICT (found 2026-11-25, nine days later, through a midday digest with 0 posts).
2. On 2026-11-24 the morning run's second send reused its batch folder and overwrote its own queue: 84 of
   464 `x_feed` rows arrived (the rest came as `run1124m_reland` on 2026-11-25).

## Behaviour

After each drain the cron reads the inbox rows received in the last day and logs one `intake_checks` event.
Its `issues` go to the existing ops alert (Telegram, `X_LAKE_OPS_ALERT`). Rows are never refused or changed,
and a check failure is one `intake_checks: error <type>` line; the run's result stands.

| Check | Rule | Alert |
|---|---|---|
| Sender clock | a row of `x_feed`, `x_news`, `x_post_engagers` or `x_spaces` received in the look-back whose `collected_at` (zone-less read as ICT) is later than its inbox `received_at` + 5 min | one line per (run_id, dataset): rows and the largest lead |
| Missing or thin run | an expected-run window (ICT inbox arrival, default `06:00-08:15` and `18:00-20:30`) that closed in the look-back (6 h) brought fewer than 100 `x_feed` rows | one line per window: `no x_feed run` or the count |
| Missing kind of search | in a window that did bring a run, `x_feed` rows per first letter of `query_id` fall below a floor: morning K 800, A 100, X 40, T 15; evening K 120, A 60, T 10 | one line per window naming each thin kind and its count |
| Stopped dataset | the newest raw partition of a scheduled dataset is older than its limit (2 to 5 days, `STALE_DAYS`); looked at once a day after the morning window | one line when the limit passes, then weekly, each on two mornings in a row so one missed cron run does not hide it |
| Zone-less stamps | `collected_at` without `Z`/`±hh:mm` | none; counts per dataset in the log (`naive`) |

The look-back matches the gap between cron runs (08:2x, 16:2x, 22:2x ICT), so each window and each run is
reported once. Settings: `X_LAKE_INTAKE_CHECKS=off`, `X_LAKE_INTAKE_WINDOWS`, `X_LAKE_INTAKE_MIN_ROWS`,
`X_LAKE_INTAKE_LOOKBACK_HOURS`, `X_LAKE_INTAKE_FUTURE_MINUTES`, `X_LAKE_INTAKE_FAMILIES` (`06:00=K:800,A:100;18:00=K:120`
or `off`), `X_LAKE_INTAKE_STALE_DAYS` (`x_bookmarks:3,x_news:2` or `off`). Change the windows when the bot schedule changes
(the midday run is paused since 2026-11-17).

## Evidence (replayed on the real inbox, 2026-11-26)

- 11-24 08:24: `intake 2026-11-24 06:00-08:15: x_feed 84 rows (< 100)`
- 11-24 22:23, 11-25 08:23, 11-25 22:22: `intake run11xx x_feed: N rows stamped up to 118 min after arrival`
- 16:2x runs: no lines (no window closed, no new rows).

## Why the last two checks (2026-12-30)

The raw lake for 2026-12-03 to 12-30 shows mornings with no keyword (K) row at all on 12-03, 04, 06, 07, 08, 09, 17
and 30, and cut-short sets on 12-14 (394) and 12-16 (212); healthy mornings bring 1,125 to 1,868. None raised an
alert, since the other searches kept each run above 100 rows. Bookmarks last landed on 2026-12-17.

## Tests

`infra/tests/x_lakehouse/x_lakehouse_intake_checks_test.py` (offline).
