# Jobs skill gap — monthly block in the weekly Thai report

Use-case list items 4 + 43 (owner go-ahead 2026-11-29, "ทำ use case ถัดไปจาก list เลย"): find the skills the
remote job market asks for that the owner does not have yet, and feed that into the 90-day learning plan.
Builds on [jobs-weekly-report](jobs-weekly-report.md).

## What it does

- **Mart `jobs_skills_by_access`** (Gold, jobs marts): per ISO week, board tags split into `open` (posting open
  to someone in Thailand: access `thailand`, `apac`, `worldwide`) and `closed` (`restricted`, `unknown`), with
  postings, postings with an annual USD salary and the median salary when 5+ salaries. Every `open` tag is
  kept (so the 4-week ranking is exact); `closed` keeps its top 100 per week. Access and salary rules now live in one staging view, `stg_job_postings_access`, which
  `jobs_remote_access_weekly` also reads (its output is unchanged).
- **Monthly block**: the first weekly report of each month (report week starting on day 1–7) gets one more
  Telegram message: the 15 tags most asked for in `open` postings over the last 4 weeks, each with its share
  of open postings and a mark against the owner's skills profile (✅ have, 🟡 some, ❌ not in the profile),
  then up to 8 missing tags. Generic tags and non-tech roles are dropped (same `is_skill` as the weekly list).
  Only the market side is saved in `report.json` (`skill_gap`: tags and counts); the ✅/🟡/❌ marks are made
  from the profile each time the message is sent (a resend too) and are never saved anywhere. The block is sent
  after the post draft and is not in the draft or `post.md`.
- **Skills profile**: a private JSON file named by `--skills-profile` or `JOBS_SKILLS_PROFILE`, else
  `~/.config/jobs-weekly-report/skills.json` when it exists; never in this public repository: `{"have": ["python", "node.js|nodejs"], "some": ["aws"]}` (one skill per entry, `|`
  between spellings; matching ignores case and drops spaces, dots, dashes and underscores, so "Dev-Ops" =
  "devops"). The file must be a JSON object whose `have` / `some`, when present, are arrays of strings. No file → the block lists
  demand unmarked and says so. An unreadable or empty file fails the run (`BadSkillsProfile`) before anything
  is sent or saved.
- A Gold from before the mart existed still makes the weekly report, without the block.

## Limits

- Board tags are coarse ("cloud", "devops") and the boards are the keyword-driven sample of the weekly
  report; the block shows direction, not market size.
- Weeks follow the boards' `posted_date`, as every jobs mart.

## Rollout

1. Merge; the next jobs-marts run publishes the new mart.
2. Homelab: upload the profile to `~/.config/jobs-weekly-report/skills.json` (mode 600) as the deploy README
   says; the report script uses it whenever it exists, so nothing goes into the env file rebuilt from Infisical.
3. First block: Monday 2026-12-14 (report week 2026-12-07).
