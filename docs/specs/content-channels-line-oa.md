---
title: "SPEC — Content channel stats and LINE OA into Bronze"
status: proposed
created: 2026-11-28
owner: bookchaowalit
related: [meta-intake.md, email-intake.md, github-activity.md, open-feeds.md]
---

# SPEC — Content channel stats and LINE OA into Bronze

Status: PROPOSED 2026-11-28. The owner asked to start capture ("เริ่มเก็บ content-channels กับ LINE OA เลย").
Nothing is built. The registry rows (`content-channels` and `line-messages` in bookchaowalit-empire
`repository-catalog/registries/data-sources.yaml`) stay `not-captured` until a phase is live.
Standard: ADR-0004 (spec, then failing test, then code). Platform rules: ADR-0013 (one R2 lake, Parquet +
DuckDB + dbt, no warehouse, no always-on server).

## Why

Views, followers and comments on our own content channels, and messages on a LINE Official Account, are read
by hand in each app today. Nothing keeps a history, so growth per channel and per post cannot be compared, and
LINE OA leads never reach the CRM.

## Owner inputs needed before any build (blocking)

| # | question | why it blocks |
|---|---|---|
| Q1 | Which of these accounts exist and are ours: YouTube channel, TikTok, Instagram, Threads? Give the handle of each. | No handle known to be ours is in any repo; each platform needs its own app and token. |
| Q2 | Is Instagram a Professional (Creator or Business) account? | The Instagram API gives insights only for Professional accounts. |
| Q3 | Does a LINE Official Account exist? Its basic ID (`@xxxx`), and is it used for customers, or personal only? | LINE OA messages are about third parties (PDPA); the scope and retention below differ. |
| Q4 | Which identity owns these (personal or the work identity `bookchaowalitwork`)? | Work-out-of-personal goal: tokens and apps go under the identity that owns the account. |

Channels the owner does not name are dropped from v1, not built "just in case".

## Scope

| phase | what |
|---|---|
| v1 stats | Daily snapshot of channel totals and per-post counters for the last 90 days of posts, per named channel, only the metrics each API really returns (table "Metrics per API"). No comment text. |
| v1 LINE OA | Daily follower and delivery insights. Incoming message webhook → Bronze metadata (time, type, hashed user id) and text only for senders on the allowlist (see "LINE text rule"); suggestions to the CRM lead queue (no auto-write). Text capture switches on only after the notice below is live. |
| v2 | Comment text for our own posts (for content ideas), after 14 days of v1, owner switch per channel. |
| out of scope | Posting, replying, deleting or moderating on any platform; other people's channels (that is open-feeds / X intel); logged-in scraping (ToS + PDPA); LINE personal chats (no API exists; stays the manual `telegram-channels`-style export if ever wanted). |

## Sources (official APIs only)

| channel | API | scopes / permissions | owner action (URL) | secret (Infisical dev) |
|---|---|---|---|---|
| YouTube | YouTube Data API v3 `channels.list` / `videos.list` (statistics), YouTube Analytics API `reports.query` | `youtube.readonly`, `yt-analytics.readonly` on the existing Google OAuth client | enable both APIs at https://console.cloud.google.com/apis/library ; consent once for the new scopes | `/youtube` `YOUTUBE_REFRESH_TOKEN` (client id/secret reused from `/google`) |
| TikTok | TikTok Display API `user/info` (follower_count, likes_count, video_count), `video/list` (view, like, comment, share counts) | `user.info.basic`, `user.info.stats`, `video.list` | create an app at https://developers.tiktok.com/apps and pass app review | `/tiktok` `TIKTOK_CLIENT_KEY`, `TIKTOK_CLIENT_SECRET`, `TIKTOK_REFRESH_TOKEN` |
| Instagram | Instagram API with Instagram Login: `/{ig-user-id}` (followers_count, media_count), `/{media-id}/insights` | `instagram_business_basic`, `instagram_business_manage_insights` | app at https://developers.facebook.com/apps , add the Instagram product | `/instagram` `INSTAGRAM_ACCESS_TOKEN` (60-day long-lived, refreshed by the job) |
| Threads | Threads API `/me/threads_insights`, `/{media-id}/insights` (views, likes, replies, reposts, quotes, followers_count) | `threads_basic`, `threads_manage_insights` | same Meta app at https://developers.facebook.com/apps , add the Threads use case | `/threads` `THREADS_ACCESS_TOKEN` (60-day, refreshed by the job) |
| LINE OA | Messaging API: webhook (message events), `GET /v2/bot/insight/followers`, `GET /v2/bot/insight/message/delivery` | channel access token (long-lived or v2.1) + channel secret for webhook signatures | turn on Messaging API for the OA in LINE Official Account Manager (https://manager.line.biz → Settings → Messaging API; a Messaging API channel can no longer be created directly in the Developers Console), then set the webhook URL and issue the token at https://developers.line.biz/console/ | `/line-oa` `LINE_CHANNEL_SECRET`, `LINE_CHANNEL_ACCESS_TOKEN` |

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
| LINE OA | followers, targetedReaches, blocks (`insight/followers`, reported with a 1-3 day delay) | delivery counts per day (`insight/message/delivery`) |

Keys: `channel_daily` is unique on `(channel, snapshot_date)`; `post_daily` on `(channel, post_id, snapshot_date)`.

## Flow

```
stats:  Railway cron content-channels (data-schedules, daily 06:20 Bangkok)
          -> one fetcher per named channel -> Bronze domain=content/dataset=channel_daily, post_daily
          -> dbt content_channel_growth, content_post_performance -> heartbeat content-channels (26 h)
LINE:   Cloudflare Worker line-oa-webhook (signature check, x-line-signature HMAC-SHA256)
          -> applies the LINE text rule itself: text kept only for allowlisted senders, otherwise dropped
             before the write (metadata only)
          -> R2 landing line/landing/date=D/<event_id>.json, deleted by the drain right after commit
             (7-day lifecycle rule as the backstop)
          -> same cron drains landing -> Bronze domain=communications/dataset=line_oa_events
          -> CRM lead suggestions (review queue); insights pulled by the cron -> dataset=line_oa_daily
```

Every Bronze write ends with the run manifest (the generic envelope and manifests, ADR-0001); dbt models and
the CRM suggestion step read only parts listed in a committed manifest, so a run that stops halfway is
never read and is redone by the next run.

## LINE text rule

- Allowlist = LINE user ids (HMAC) bound to a CRM contact. Binding is explicit: the owner links a chat to a
  contact in the CRM review queue (one click on a metadata-only suggestion), stored in the CRM as
  `line_user_hmac` on the contact. Chat tags in LINE OA Manager are not available through the API and are
  not used.
- The Worker reads the allowlist from a KV copy the cron refreshes each run; a sender not on it is
  metadata only, even for later messages until the binding exists (no backfill of earlier text).
- Notice before text capture: the OA greeting message and the OA profile state that messages may be kept
  up to 90 days to answer and follow up, and how to ask for deletion (reply `ลบข้อมูล`). Text capture stays off
  until the owner confirms the notice is live.
- Deletion: an `unsend` event deletes that `messageId` everywhere (landing, Bronze part rewritten, CRM
  suggestion); `ลบข้อมูล`, unfollow or block removes all text of that user and the binding. Deleted ids go to
  a tombstone list (id and time only) so a replay of an old landing file is refused.


## Data and privacy

- Stats datasets hold counts and our own post ids, titles and URLs only. Retention: kept, except YouTube:
  YouTube API Services policy allows keeping authorized statistics beyond 30 days only if the collector
  re-checks authorization and that each stored video still exists at least every 30 days, so the run re-reads
  every stored YouTube video id (not just the last 90 days) at least every 30 days and deletes the history of
  videos that are gone or no longer authorized; if the token is revoked for more than 30 days all YouTube
  history is deleted.
- `line_oa_events`: `user_id` stored as HMAC-SHA256 with a lake key, never raw; display names are not fetched.
  Text is kept only under the text rule (sender is a CRM contact, or the owner tags the chat) and only 90 days;
  metadata 365 days. Images, stickers, audio and files are never downloaded in v1.
- Denylist screen (`CLIENT_DENYLIST`) before any text reaches the AI gateway, same as meta-intake; images never go.
- Block and unfollow events delete that user's stored text at the next run.

## Acceptance (tests first)

- C1 each fetcher, given a recorded API response, writes one `channel_daily` row and N `post_daily` rows with the documented columns; a channel not in the config is never called.
- C2 a 401 or expired token alerts once and leaves the previous day's data untouched.
- C3 token refresh writes the new token to Infisical before the old one expires (clock-injected test).
- C4 two runs on the same day with two posts keep both posts once each (keys as in "Metrics per API").
- C5 a metric the API does not return is `null`; dbt and the CRM step read only manifest-listed parts.
- C6 a YouTube video id deleted or no longer authorized loses its stored history within 30 days.
- L1 the webhook refuses a request whose `x-line-signature` does not match (401) and stores nothing.
- L2 a valid message event lands as JSON with a hashed user id and no display name.
- L3 the Worker drops text before the R2 write unless the sender is allowlisted; after a run no R2 object or
  Bronze part holds text of a non-allowlisted sender; landing files are gone after the drain commits.
- L4 `unsend` removes that message everywhere; `ลบข้อมูล`, unfollow or block removes all text of that user and
  the binding; replaying a deleted landing file is refused.
- L6 text capture is off until the notice flag is set by the owner.
- L5 a message suggestion appears in the CRM review queue, never as a written lead.
- H1 heartbeat `content-channels` is written only when every named channel succeeded or was reported.

## Decisions proposed (owner approves or changes)

1. Daily cadence for stats (platform quotas are generous at one call set per day).
2. Comment text waits for v2.
3. LINE OA text only for CRM-bound senders, after the notice is live, 90 days; user ids hashed.
4. One Meta app for Instagram and Threads (same one as no other use; meta-capture is a Telegram bot, not a Meta app).
5. Build order after approval: YouTube first (existing Google client, no app review), then LINE OA, then Threads / Instagram, TikTok last (app review can take days).
