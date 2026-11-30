---
title: "SPEC — Content channel stats and LINE OA into Bronze"
status: proposed
created: 2026-11-28
owner: bookchaowalit
related: [meta-intake.md, email-intake.md, github-activity.md, open-feeds.md]
---

# SPEC — Content channel stats and LINE OA into Bronze

Status: PROPOSED 2026-11-28. The owner asked to start capture ("เริ่มเก็บ content-channels กับ LINE OA เลย").
Owner answer 2026-11-29 ("มีทั้งหมดแหละ"): all five accounts exist (Q1, handles not needed: each OAuth
token names its own account); Q2 is checked by the API on first call; Q3: v1 is insights only, so customer use
does not change v1; Q4 assumed personal identity until the owner says otherwise.
Built 2026-11-29 (first slice): `infra/scripts/data_lake/content_channels.py` (YouTube + LINE OA insights),
tests `infra/tests/data_lake/content_channels_test.py`, workflow `.github/workflows/content-channels.yml`
(GitHub-hosted, like `github-activity`, instead of the Railway cron named in Flow). Not yet built: TikTok,
Instagram, Threads, the dbt models and the YouTube 30-day re-check of older videos (due within 30 days of
the first YouTube run, or YouTube is taken out of `CONTENT_CHANNELS`). The registry rows (`content-channels` and `line-messages` in bookchaowalit-empire
`repository-catalog/registries/data-sources.yaml`) stay `not-captured` until a phase is live.
Standard: ADR-0004 (spec, then failing test, then code). Platform rules: ADR-0013 (one R2 lake, Parquet +
DuckDB + dbt, no warehouse, no always-on server).

## Why

Views, followers and comments on our own content channels, and LINE Official Account numbers, are read
by hand in each app today. Nothing keeps a history, so growth per channel and per post cannot be compared.

## Owner inputs needed before any build (blocking)

| # | question | why it blocks |
|---|---|---|
| Q1 | Which of these accounts exist and are ours: YouTube channel, TikTok, Instagram, Threads? Give the handle of each. | No handle known to be ours is in any repo; each platform needs its own app and token. |
| Q2 | Is Instagram a Professional (Creator or Business) account? | The Instagram API gives insights only for Professional accounts. |
| Q3 | Does a LINE Official Account exist? Its basic ID (`@xxxx`), and is it used for customers, or personal only? | v1 needs only an OA with Messaging API on; a later message spec depends on whether it talks to customers (PDPA). |
| Q4 | Which identity owns these (personal or the work identity `bookchaowalitwork`)? | Work-out-of-personal goal: tokens and apps go under the identity that owns the account. |

Channels the owner does not name are dropped from v1, not built "just in case".

## Scope

| phase | what |
|---|---|
| v1 stats | Daily snapshot of channel totals and per-post counters for the last 90 days of posts, per named channel, only the metrics each API really returns (table "Metrics per API"). No comment text. |
| v1 LINE OA | Daily account-level insights only (followers, targeted reaches, blocks, delivery counts). No webhook, no message events, no user ids, no text: nothing about any individual is stored. |
| v2 | Comment text for our own posts (for content ideas), after 14 days of v1, owner switch per channel. |
| later, own spec | LINE OA messages (webhook, CRM leads). Needs Q3 answered and its own privacy design (consent, deletion, binding, replay, gateway rules) reviewed before any build; out of this spec. |
| out of scope | Posting, replying, deleting or moderating on any platform; other people's channels (that is open-feeds / X intel); logged-in scraping (ToS + PDPA); LINE personal chats (no API exists; stays the manual `telegram-channels`-style export if ever wanted). |

## Sources (official APIs only)

| channel | API | scopes / permissions | owner action (URL) | secret (Infisical dev) |
|---|---|---|---|---|
| YouTube | YouTube Data API v3 `channels.list` (statistics; `contentDetails.relatedPlaylists.uploads` gives the uploads playlist), `playlistItems.list` on that playlist (finds every video id, newest first), `videos.list` (statistics), YouTube Analytics API `reports.query` | `youtube.readonly`, `yt-analytics.readonly` on the existing Google OAuth client | enable both APIs at https://console.cloud.google.com/apis/library ; consent once for the new scopes | `/youtube` `YOUTUBE_REFRESH_TOKEN` (client id/secret reused from `/google`) |
| TikTok | TikTok Display API `user/info` (follower_count, likes_count, video_count), `video/list` (view, like, comment, share counts) | `user.info.basic`, `user.info.stats`, `video.list` | create an app at https://developers.tiktok.com/apps and pass app review | `/tiktok` `TIKTOK_CLIENT_KEY`, `TIKTOK_CLIENT_SECRET`, `TIKTOK_REFRESH_TOKEN` |
| Instagram | Instagram API with Instagram Login: `/{ig-user-id}` (followers_count, media_count), `/{media-id}/insights` | `instagram_business_basic`, `instagram_business_manage_insights` | app at https://developers.facebook.com/apps , add the Instagram product | `/instagram` `INSTAGRAM_ACCESS_TOKEN` (60-day long-lived, refreshed by the job) |
| Threads | Threads API `/me/threads_insights`, `/{media-id}/insights` (views, likes, replies, reposts, quotes, followers_count) | `threads_basic`, `threads_manage_insights` | same Meta app at https://developers.facebook.com/apps , add the Threads use case | `/threads` `THREADS_ACCESS_TOKEN` (60-day, refreshed by the job) |
| LINE OA | Messaging API insight endpoints `GET /v2/bot/insight/followers`, `GET /v2/bot/insight/message/delivery` | channel access token (long-lived) | turn on Messaging API for the OA in LINE Official Account Manager (https://manager.line.biz → Settings → Messaging API; a Messaging API channel can no longer be created directly in the Developers Console), then issue the token at https://developers.line.biz/console/ ; no webhook URL is set | `/line-oa` `LINE_CHANNEL_ACCESS_TOKEN` |

Rotating tokens (Instagram, Threads, TikTok) are refreshed by the collector and written back to Infisical;
a refresh failure alerts on Telegram and never deletes the old token.

## Metrics per API

A metric an API does not return is stored as `null`, never `0` and never a partial sum.

| channel | channel_daily | post_daily (posts of the last 90 days) |
|---|---|---|
| YouTube | subscriberCount, viewCount (lifetime, channel), videoCount | viewCount, likeCount, commentCount (lifetime per video); Analytics adds daily views per video |
| TikTok | follower_count, likes_count, video_count; channel views `null` (not in `user/info`) | view_count, like_count, comment_count, share_count of public videos returned by `video/list` |
| Instagram | followers_count, media_count; channel views `null` | insights per media (views, likes, comments, shares, saved) as the API returns them for that media type |
| Threads | followers_count; views from `threads_insights` for the day | views, likes, replies, reposts, quotes |
| LINE OA | followers, targetedReaches, blocks per report date | delivery counts per report date (not per post) |

Keys: `channel_daily` is unique on `(channel, snapshot_date)`; `post_daily` on `(channel, post_id, snapshot_date)`;
`line_oa_daily` on `report_date`. A rerun on the same day writes a new part; dbt keeps one row per key, the
one with the newest `fetched_at` from a committed manifest.

LINE insights are keyed by the report date asked for, not the run date. The API answers `status: unready` for
recent dates (1-3 days), so each run asks for every report date of the last 7 days that has no `ready` row
yet and stores a row only when the status is `ready`; a date still unready after 7 days is alerted once.

YouTube video ids come from the uploads playlist: each run walks it from the newest item until the videos are
older than 90 days (posts for `post_daily`), and every stored video id is re-read in batches of 50 at least
every 30 days for the retention rule below.

## Flow

```
stats:  Railway cron content-channels (data-schedules, daily 06:20 Bangkok)
          -> one fetcher per named channel -> Bronze domain=content/dataset=channel_daily, post_daily
          -> dbt content_channel_growth, content_post_performance -> heartbeat content-channels (26 h)
LINE:   the same cron calls the two insight endpoints -> Bronze domain=content/dataset=line_oa_daily
```

Every Bronze write ends with the run manifest (the generic envelope and manifests, ADR-0001); dbt models read only parts listed in a committed manifest, so a run that stops halfway is
never read and is redone by the next run.

## Data and privacy

- Stats datasets hold counts and our own post ids, titles and URLs only. Retention: kept, except YouTube:
  YouTube API Services policy allows keeping authorized statistics beyond 30 days only if the collector
  re-checks authorization and that each stored video still exists at least every 30 days, so the run re-reads
  every stored YouTube video id (not just the last 90 days) at least every 30 days and deletes the history of
  videos that are gone or no longer authorized; if the token is revoked for more than 30 days all YouTube
  history is deleted. The rule covers per-video rows (`post_daily` for YouTube) and channel rows alike:
  a deleted video loses its own rows; a revoked or lost token for more than 30 days deletes every YouTube row
  (channel and video); a video only turned private or unlisted is treated as no longer authorized.
- YouTube retention mechanism (built 2026-11-29). Lake objects are immutable, so a video's history is made
  deletable by layout, not by an index file:
  - each YouTube `post_daily` row is its own batch under source `youtube-v-<hex of the video id>` (hex keeps
    case-sensitive ids apart); channel rows stay under source `youtube`;
  - every run, after a successful token refresh, asks `videos.list part=status` for every video id that has
    any object in the lake (landing, Bronze, manifest or checkpoint), not only the last 90 days;
  - a stored id that is missing from the answer, or not `public`, has every object of its source deleted
    (manifest first, then Bronze, landing, checkpoint, so a crash mid-way is finished by the next run);
  - the last successful authorization check is the newest `ingest_date` of a YouTube `channel_daily` part,
    which is written last in a run; when the token refresh or the re-check fails and that date is 30 or more
    days old (or no part exists), every YouTube object (channel and videos) is deleted;
  - deletion needs the same `DATA_LAKE_CLOUD_WRITE_ENABLED` switch as writes, and a dry run deletes nothing;
  - there are no dbt models or exports yet: when they come they must be views over Bronze, or rebuilt after a
    run that deleted anything (the report carries `deleted_videos` / `purged` counts, never ids);
  - known gap: if the scheduled job itself stops for more than 30 days nothing deletes; the 26 h heartbeat
    alerts on the first missed run.
- LINE OA: account-level counts only, nothing about any individual; kept.
- No text from any platform reaches the AI gateway in v1.

## Acceptance (tests first)

- C1 each fetcher, given a recorded API response, writes one `channel_daily` row and N `post_daily` rows with the documented columns; a channel not in the config is never called.
- C2 a 401 or expired token alerts once and leaves the previous day's data untouched.
- C3 token refresh writes the new token to Infisical before the old one expires (clock-injected test).
- C4 two runs on the same day with two posts keep both posts once each, the newest fetched_at winning (keys as in "Metrics per API").
- C5 a metric the API does not return is `null`; dbt reads only manifest-listed parts.
- C6 a YouTube video id deleted or no longer authorized loses its stored history within 30 days.
- C6a a stored video id older than 90 days is still re-checked every run; one missing from `videos.list` or not public loses every object of its source; the other videos and the channel rows stay.
- C6b a failed token refresh with the last successful check under 30 days ago deletes nothing; at 30 days or more it deletes every YouTube object and nothing of LINE.
- C6c a dry run, and a lake without the cloud write switch, delete nothing.
- L1 a report date answered `unready` stores nothing and is asked again next run; `ready` stores one row per date.
- L2 the collector never calls a LINE endpoint other than the two insight endpoints (no webhook route exists).
- Y1 the uploads playlist walk stops at the first video older than 90 days; all stored ids are re-read within 30 days.
- H1 heartbeat `content-channels` is written only when every named channel succeeded or was reported.

## Decisions proposed (owner approves or changes)

1. Daily cadence for stats (platform quotas are generous at one call set per day).
2. Comment text waits for v2.
3. LINE OA in v1 is insights only; messages wait for their own spec.
4. One Meta app for Instagram and Threads (same one as no other use; meta-capture is a Telegram bot, not a Meta app).
5. Build order after approval: YouTube first (existing Google client, no app review), then LINE OA insights, then Threads / Instagram, TikTok last (app review can take days).

## Open review items (settle before the build of that channel)

Codex review round 3 (2026-11-28), not blocking for a proposed spec; each is resolved in this spec before the
code for that channel starts:

- YouTube retention: delete every layer (Bronze parts, dbt models, any export), count the 30 days from the last
  successful authorization check, and read `status.privacyStatus` / `uploadStatus` in the re-check.
- YouTube Analytics daily views are keyed by the report date, separate from the snapshot date.
- Instagram and Threads post discovery: which list endpoint (`/{ig-user-id}/media`, `/me/threads`) and paging.
- LINE: close a report date only when both insight endpoints answer `ready`.

Collector review (Codex, 2026-11-29), decided:

- Fixed: YouTube refused in code until the re-check + deletion step existed (built 2026-11-29, flag removed);
  non-public videos never stored; uploads page cap before the cutoff fails the run; LINE window in UTC+9,
  one batch per report date (a closed date is never rewritten), `apiBroadcast` / `apiMulticast` /
  `apiNarrowcast` kept, a date still unready on its last day fails the run once (heartbeat alert); the
  workflow writes to its own private bucket (`CONTENT_LAKE_URI`, `CONTENT_R2_*`), not the job-data lake.
- Not changed: landing keeps the trimmed rows, not the raw API body (same as `github-activity`; YouTube policy
  limits what may be stored, and OAuth answers must never land). Same-day A→B→A is not modelled: the run is
  daily and a same-day rerun is a retry. YouTube Analytics daily views wait for the YouTube retention step.

Go-live checklist (all before `CONTENT_CHANNELS` is set; until then the workflow is a no-op):

1. heartbeat `content-channels` registered in platform-uptime-worker (26 h);
2. job `content-channels` added to the platform-jobs-worker queue (cron `20 23 * * *` UTC);
3. repository secrets `CONTENT_LAKE_URI`, `CONTENT_R2_*`, `CONTENT_S3_ENDPOINT` and the channel tokens set; the R2 token
   needs Object Read & Write (the YouTube retention step deletes objects).

Codex round 2 (2026-11-29), not changed: the API is still asked for closed LINE dates, but their batch bytes are
the same so nothing is written (a date LINE revises later lands as a new batch; dbt keeps the newest); a date
that leaves the window while runs are missed is covered by the 26 h heartbeat on the missed runs themselves.
