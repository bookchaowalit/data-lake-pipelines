# Weekly Thai remote-jobs report (jobs Gold → Telegram, post draft, saved report)

Owner go-ahead 2026-11-29 (use-case list items 19 + 20: "weekly tech job-market report for newsletter /
LinkedIn / X, plus pSEO pages from the same data"). This spec covers item 19 and the data item 20 needs;
the public page itself is Phase 2 below and waits for owner decisions.

## Problem and intent

- **Problem:** the jobs lake has ~2,500–2,700 new remote postings a week (11 boards, since 2026-10-19), and
  nothing turns them into content. Thai developers mostly cannot apply to them: on 2026-11-29, 92% of a week
  named a country or region outside Asia.
- **Outcome:** every Monday the owner gets a Thai summary of last week (volume and change, how many postings
  a person in Thailand may apply to, advertised salary, top and rising skills, top hiring companies) and a
  ready-to-copy post draft. The same report is kept in the lake for a public page later.
- **Boundary:** nothing is posted anywhere; the owner copies the draft by hand. Postings are public facts
  and aggregates (company names, counts, tags); no person data. The data is a keyword-driven sample of remote
  boards, and every message says so.

## Design

| Piece | Where | What |
|---|---|---|
| Gold mart | `infra/dbt/models/marts/jobs/jobs_remote_access_weekly.sql` (in `JOBS_MARTS`) | per ISO week × access: postings, postings with an annual USD salary, salary p25/p50/p75 |
| Report | `infra/scripts/data_lake/jobs_weekly_report.py` | newest Gold pointer → marts (sha256 checked) → report of the last complete week |
| Send | `book_noti_bot` (`TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID`) | message 1: HTML summary; message 2: plain-text post draft |
| Save | lake `reports/jobs-weekly/week=<YYYY-Www>/report.json` + `post.txt` + `post.md` | write-once; a forced re-send after Gold moved keeps the first save |
| Schedule | homelab `jobs-weekly-report.timer`, Mondays 08:45 Asia/Bangkok (`deploy/homelab/jobs-weekly-report/`) | heartbeat `jobs-weekly-report` (192 h, platform-uptime-worker) |

Access classes from the free-text location, split into items at commas, semicolons, slashes and "|"
(case-insensitive, first match wins): `restricted` when an item excludes (excluding, except, outside,
not, no, without: "APAC (no Thailand)") or limits to a place other than Thailand or the whole Asian region
("US residents only", "EU citizens", "based in Canada"; naming Bangkok does not lift it: "Bangkok time zone
(US residents only)" is restricted), `thailand` (an item names Thailand or Bangkok), `apac` (an item is
the whole region: APAC, Asia, Asia-Pacific, ASEAN, Southeast Asia, optionally "only"; "East Asia" or a note in
brackets such as "Asia (Japan)" is not), `worldwide` (an item is anywhere / worldwide / global as a whole;
"Anywhere in the US" or "Worldwide (US only)" is not), `unknown`
(empty or only a bare "Remote", which boards also use for US-only roles), `restricted` (anything else).
"May apply from Thailand" = thailand + apac + worldwide. Salary: only `$` text read as an annual amount
between 20,000 and 600,000 USD (a range like `$92k - $113k` or `$90,000 - $110,000` → midpoint; `$175,000.0`;
an optional "/yr", "per year", "a year" or "annually"; "K" and "k", and "-", "–" or "—" between the two
amounts, are read the same);
monthly and hourly figures and other currencies are ignored. Quartiles are shown only for a class with at
least 10 salaries. Skills drop job-family words (engineer, developer, remote, …) and non-tech roles (sales,
marketing, business, account, customer, recruiter, hr, finance, legal, …); "rising" needs at least 10
postings and growth over a count known from the week before (the mart keeps the top 50 tags a week, so a tag
absent last week is never called rising).

## Acceptance criteria

1. The mart classifies the fixture locations and salaries as in §Design (`jobs_marts_test.py`).
2. The report covers the Monday-to-Sunday week before the current Bangkok week; Sunday night still reports
   the week before it. Postings fall into weeks by `posted_date`, the posting date as the board gives it
   (mostly a date without a time, so there is no time to move to Bangkok), the same key every jobs mart and
   the BI site use; the timer runs Monday 08:45 Bangkok (01:45 UTC), after that week is over in UTC too.
3. Gold without the access mart, a part whose sha256 differs from the manifest, or no Gold → error, nothing
   sent, the week not marked.
4. A week with no postings → `NoPostingsInWeek`; a Gold whose newest capture (`jobs_board_health.as_of_date`)
   is before the week's Sunday → `GoldNotCoveringWeek` (an outage never sends a short or empty week). Only a
   `.json` pointer with `pointer_version` "1" and `layer` gold is read. "Covering" means a capture ran after the
   week closed: the newest `jobs_board_health.last_seen_at` is at or after Monday 00:00 Asia/Bangkok. A board
   that had postings in the week or the week before but was not read after that moment is named in the summary
   and the post as possibly incomplete (`lagging_boards`); some boards (PeoplePerHour) lag often, so this does not stop the
   report.
5. The summary escapes HTML, every part stays under 3,900 characters, and both messages state that the data
   is a sample and that nothing is posted; the post has no gendered first-person pronoun and makes no claim
   about where restricted postings are (the mart has no per-country split).
6. A sent week is not sent again unless `--force`; `--dry-run` prints only (no send, no save, no state).
7. `report.json` (without `generated_at`, with the draft as `post`, so the first object written already holds
   it), `post.txt` (the draft exactly as sent) and `post.md` are saved once per week before sending; once a week's report is saved, every later run of that week (a forced re-send, or a
   retry after a failed send) sends and completes that same report and that same draft, never a newer Gold or
   a newer template, and a file already saved is never written again. Runs are serialized by a lock beside the state file,
   and the post draft is split under the Telegram limit like the summary: a line longer than a message is cut
   at a space (never inside an HTML entity) and no text is dropped. `--dry-run` previews the saved report and
   draft when the week already has one.
8. Errors print the exception type and a safe detail only; the bot token never reaches the output.

## Phase 2: public page (item 20), owner decisions first

- **D-1 where:** a page on `agency.bookchaowalit.com` (pSEO hub; indexable only after it joins
  `approvedPseoPaths`) or a new small site.
- **D-2 how the page gets the data:** the agency site is Git-linked on Vercel and this lake is private R2;
  options are a weekly commit of `report.json` into the site repository (needs a write token for that
  repository) or a public read-only copy of `reports/jobs-weekly/` (a new public bucket or path).
- **D-3 cadence and voice:** one page per week (archive) or one page that always shows the latest week.

## Other readers of jobs Gold

Adding `jobs_remote_access_weekly` changes no other reader: the BI snapshot (`jobs_bi_snapshot.py`, also used by
`preset_parity.py`) needs only its four marts and accepts a Gold from before or after this mart; the MotherDuck
load exports only `EXPORT_APPROVED` marts (this one is reported as not exported) and also accepts an older Gold
for recovery. Both still refuse a mart they do not know.
