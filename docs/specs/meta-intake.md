# SPEC: Meta intake (Facebook feed and groups, Instagram, Threads)

Status: APPROVED by the owner 2026-11-11 ("อนุมัติ + merge"); open questions decided the same day (see Decisions). v1 built 2026-11-12, off until deployed (`X_LAKE_META`).
Code: `infra/scripts/x_lakehouse/meta.py` (cron step `X_LAKE_META=off|dry|write`), Worker `workers/meta-capture/`.
Tests: `infra/tests/x_lakehouse/x_lakehouse_meta_test.py`, `workers/meta-capture/test/`.

## Why

X arrives through the Chief Data bot (Grok), which can read X itself. Meta has nothing like that:

| surface | official API (as of mid-2026, recheck before build) |
|---|---|
| Facebook News Feed | none. `user_posts` returns only the user's own posts |
| Facebook Groups | none. The Groups API was removed in Graph API v19 (April 2024), admins included |
| CrowdTangle | shut down August 2024 |
| Meta Content Library | approved researchers and non-profits only |
| Pages / Instagram Business the owner runs | yes, own content only (IG hashtag search: 30 tags per 7 days) |
| Threads | yes, keyword search on public posts (Threads API) |

So feed and group content can only enter the lake when the owner hands it in. Logged-in scraping of
the owner's account (Playwright, browser extension) is **out**: it breaks Meta's terms, risks the
owner's main account, and copies private-group members' data without a basis (PDPA).

## Scope

| phase | what | automatic |
|---|---|---|
| v1 | **share-to-inbox**: the owner sends Facebook / Instagram / Threads posts (link, pasted text, screenshots) to a private Telegram bot; they land in the lake and the X digest | no, owner-curated |
| v2 | **Threads collector**: keyword and account watchlist via the Threads API, same lake path | yes |
| v3 (decision only) | public Pages / public groups through a paid data vendor (Bright Data, Apify) | yes, costs money |

v3 is not built until the owner asks; it needs a cost cap and a PDPA note first.

## v1: share-to-inbox

### Flow

```
owner (phone) --share/forward--> Telegram bot @<meta-capture>
   -> Cloudflare Worker meta-capture (webhook)
        checks secret header + owner chat id, normalises, writes JSON + images
   -> R2 x-intel-lake  <prefix>/meta/landing/meta_capture/date=YYYY-MM-DD/<capture_id>/<message_id>.json
                       <prefix>/meta/landing/meta_capture_media/date=YYYY-MM-DD/<capture_id>/<message_id>-0.jpg
                       <prefix>/meta/landing/meta_capture_del/date=YYYY-MM-DD/<capture_id>/<message_id>.json
   -> x-lakehouse cron (existing, 3x/day)
        landing -> raw parquet meta/raw/meta_capture/date=D/<capture_id>--<message_id>.parquet
                   (one small file per message, so deletes remove files and never rewrite)
                -> curated x_intel.meta_posts
        local OCR (Tesseract tha+eng, in the cron container) for captures without text
        denylist screen on pasted + OCR text
        label + route (gateway, text only, same LABELS / ROUTES as weekly.py)
        retention step meta_retention (see Guards)
   -> digest: section "จาก Meta" in the next morning/midday/daily send
```

No new database role, no new always-on server: the Worker only writes to R2 (bucket binding),
and the cron that already runs does the rest (ADR-0013: one lake).

The scheduled write step includes a `solo-empire.meta-intake.v1` observation in the
`x-lakehouse` heartbeat. It reports the observation time, number of parts committed
to curated storage, and number of malformed landing parts. A successful scan
with no pending captures is idle. A failed commit fails the cron and skips the
digest. A malformed part triggers an intake finding, and valid parts can still
commit and reach the digest. Dry runs provide no ingestion evidence.

### What the owner sends

One Telegram message, or one album of photos, is one capture. Everything Meta lives under its own `meta/`
root on the lake, so the X raw globs (`raw/*/date=*`) and the X BI never read it.

| in the message | becomes |
|---|---|
| a link on `facebook.com` (incl. `m.`, `web.`, `www.`), `fb.com`, `fb.watch`, `instagram.com`, `instagr.am`, `threads.com` or `threads.net` (the old Threads domain, still shared) | `post_url` (tracking params such as `mibextid`, `rdid`, `__cft__`, `fbclid`, `igsh`, `xmt` stripped; `l.facebook.com/l.php?u=` redirects unwrapped; `threads.net` rewritten to `threads.com` so both forms dedupe), `platform` |
| text other than the link and tags | `text`, `text_source = pasted` |
| photos (screenshots) | `image_keys`; OCR later if `text` is empty, `text_source = ocr` |
| `#g <ชื่อกลุ่ม>` | `surface = group`, `group_label` = the name the owner typed |
| `#feed`, `#page`, `#profile` | `surface` (default: `group` for a `/groups/` link, else `unknown`) |
| `#ig`, `#threads` | `platform` when there is no link |
| other `#tags` | `tags` |
| `#note <ข้อความ>` | `owner_note` |

The bot replies with one line: `เก็บแล้ว · <platform>/<surface> · <capture_id>` or the reason it refused.
A message with no link, no text and no photo is refused.

Forwarding a whole post from the Facebook app usually gives only a link. A link to a closed group opens only
for members, so for groups the owner should send the screenshot (or paste the text) as well.

### Dataset `meta_capture` (raw) and `x_intel.meta_posts` (curated)

| column | type | rule |
|---|---|---|
| `capture_id` | text, key | `tg-<chat_hash8>-<message_id>`; album: `tg-<chat_hash8>-g<media_group_id>` (each photo is its own landing part) |
| `captured_at` | timestamptz | Telegram message date, stored ICT like the X data |
| `platform` | text | `facebook` / `instagram` / `threads` / `unknown` |
| `surface` | text | `feed` / `group` / `page` / `profile` / `unknown` |
| `group_label` | text | owner-typed; never looked up |
| `post_url` | text | normalised; null when none |
| `url_key` | text | sha256 of `post_url`, for duplicates |
| `author_name` | text | only from `#author <name>` in the message, and always null for `surface = group` (`#author` ignored there); never parsed from text or OCR |
| `text` | text | pasted or OCR, max 8,000 chars |
| `text_source` | text | `pasted` / `ocr` / `none` |
| `image_keys` | text[] | R2 keys |
| `tags`, `owner_note` | text | as sent |
| `content_label`, `route` | text | from the gateway (`fact_report` … / `alert_digest` …), `lh-v1` definitions |
| `domain`, `topic` | text | from the gateway, same domain list as `x_signals` |
| `triage_version` | text | `meta-v1` |

Duplicates: a second capture with the same `url_key` is kept in raw but merged in curated (newest text wins,
tags and notes are joined). Re-running the cron on the same landing files writes nothing (idempotent, like
`ingest()`).

### Guards

- The Worker accepts only requests with Telegram's `X-Telegram-Bot-Api-Secret-Token` and messages from the
  allowlisted owner chat id (`META_CAPTURE_CHAT_IDS`). Anything else gets `200` with no reply and no write.
- Worker and cron logs carry counts, ids and exception types only, never text, URLs or images.
- Error reporting (optional, 2026-12-18): with the `SENTRY_DSN` Worker secret (Sentry project `meta-capture`, org
  `personal-yu0`), the error the Worker catches is also sent to Sentry by `src/sentry.ts` (`@sentry/cloudflare`).
  Unset, the SDK is never set up and the Worker runs as before. Errors only: no tracing, trace headers or
  breadcrumbs, `dataCollection` all off, and a `beforeSend` scrub that keeps only the exception type, stack frames
  (no variables or source lines) and platform contexts, so no header, body, post text, link, chat id or bot token
  reaches Sentry (test `workers/meta-capture/test/sentry.test.ts`). The SDK needs `compatibility_flags = ["nodejs_als"]`.
  A `SENTRY_DSN` that is not a well-formed DSN string means off (never a crash), and incoming `sentry-trace`,
  `baggage`, `traceparent` and `tracestate` headers are removed first, so the Worker never continues a caller's trace.
- The Worker refuses every update while `META_CAPTURE_WEBHOOK_SECRET` is unset or shorter than 24 characters,
  and every request without the header (never fails open).
- A raw file alone does not count as done: `x_intel.meta_parts` records each part in the same transaction as
  its post, so a crash between the raw write and the curated commit is picked up from the landing part again.
- A change to any screened field (`#author`, `#note`, tags, group, link) or a new album photo on OCR text
  clears the label, so the post is screened and labelled again; the digest also screens the full
  `meta_posts` row, not only the columns it shows.
- OCR or labelling failures never stop `#del` or retention; they show in the cron's hook alert.
- **Images never leave R2 and the cron container.** OCR runs locally (Tesseract with `tha+eng` in the
  x-lakehouse image), so the denylist can be checked before anything is sent out. The gateway only ever gets
  text, and only after the screen. Checked 2026-11-12 on a rendered Thai sample: Thai and English words come
  through, some upper vowels drop (standard `tha` data); good enough for labels, the owner's pasted text wins.
- Pasted text and local OCR text are screened with `CLIENT_DENYLIST` before any gateway call; a matching capture
  is stored but marked `route = store` and never sent to the gateway or the digest. Without the denylist,
  labelling is skipped (fails closed), the capture is still stored. Local OCR itself runs without the denylist,
  since nothing leaves the container.
- Retention is its own cron step, `meta_retention`, after the curated upsert (the existing `inbox.prune()` only
  clears the drained inbox and `ingest_deliveries`, so it does not cover Meta data):
  - everything under `meta/landing/` (captures, images, delete requests): deleted when its `date=` is more than
    30 days old (R2 lifecycle rule on the `meta/landing/` prefix, plus the step deletes any it finds older, in case the rule is missing);
  - `x_intel.meta_posts`: rows whose `last_captured_at` is older than 365 days deleted;
  - raw `meta/raw/meta_capture/` files whose `date=` is more than 365 days old deleted.
  It logs counts only and never fails the lake run.
- `#del` (a reply to the bot's confirmation) removes the exact capture and its landing JSON, images and
  raw files at the next cron run. When the capture identifies a canonical Meta post, the drain also removes
  copies of that post sent through the request's Telegram timestamp, including curated copies whose landing
  files have expired, queued copies and older messages delivered later. Distinct captures sent after that
  timestamp can enter the lake. When a row contains captures that should survive, the drain rebuilds it
  in the same database transaction using only parts recorded in `meta_parts`. A matching landing manifest
  can recover a checkpointed part whose raw object is unavailable. New parts go through the normal raw
  write and checkpoint steps on a successful drain or retry.
- The drain commits affected capture IDs to `x_intel.meta_deleted` and the canonical URL hash and cutoff
  time to `x_intel.meta_deleted_posts` before removing storage objects. Retries finish object cleanup and
  refuse the same capture IDs. If the exact target has not arrived, its tombstone retains the original
  request timestamp so a late target can establish the post guard. A transient failure reading either
  landing snapshot stops the drain before cleanup or curation.
- The first actual Meta post link supplies the canonical URL when a profile link is also present. A legacy
  row can mix unrelated posts and acquire a canonical URL when a later album part arrives. The drain uses
  each capture's own retained parts as post evidence. A newly recorded cutoff also checks older merged and
  profile-keyed rows for aliases whose landing has expired. A row URL can supply missing evidence for a row that
  contains just one capture. When surviving checkpointed parts cannot be recovered, the mixed row is removed
  from silver and surviving capture IDs and any remaining objects are kept for recovery. An old exact
  tombstone whose target and delete request have both expired still blocks that capture ID. Its original URL
  cutoff cannot be recovered from the ID alone.

### Digest

`mart_meta_priority` (view): curated captures of the window with `route = alert_digest` or `verify`, newest
first. The digest adds a section `จาก Meta` (max 5 items) under the X sections. Group items show
`group_label`, not the author. The section is omitted when empty. The existing digest checks (denylist,
host check, byte budget) apply unchanged.

## v2: Threads collector (outline, own spec before build)

- Owner creates a Meta developer app with the Threads use case and a long-lived Threads user token
  (60 days, refreshable). Keyword search reads public posts only.
- A cron step `threads_pull` reads the `x_query_plan` rows tagged `platform=threads` (new column, default `x`),
  calls keyword search, and writes `threads_feed` rows with the same columns as `x_feed` (`post_id`, `post_url`,
  `author_handle`, `posted_at`, `text`, `likes`, `reposts`, `replies`, `views`, `query_id`).
- Token refresh joins the token-rotate job; heartbeat `threads-pull`.
- Rate limits and the exact endpoints are checked against the Threads API docs when that spec is written.

## Owner actions (v1)

1. Create the bot: https://t.me/BotFather → `/newbot` → store the token in Infisical
   (https://app.infisical.com), path `/meta-capture`, name `META_CAPTURE_BOT_TOKEN`.
2. Send `/start` to the bot once so the Worker can learn the chat id; Claude stores it as `META_CAPTURE_CHAT_IDS`.
3. Approve the Cloudflare Worker deploy (`meta-capture.bookchaowalit.com` or the workers.dev URL) and the R2
   lifecycle rule on `x-intel-lake`.

Claude does the rest: webhook secret (`META_CAPTURE_WEBHOOK_SECRET`, generated, in Infisical), `setWebhook`,
Worker code, cron step, migration, digest section.

## Acceptance

- M1 a message with a Facebook group link, a screenshot and `#g ชื่อกลุ่ม` lands as one capture with
  `surface = group`, `author_name` null, the image in R2, and the bot replies `เก็บแล้ว`.
- M2 a message from a chat id not on the allowlist, or without the secret header, writes nothing and gets no reply.
- M3 tracking params are stripped; two captures of the same post merge into one curated row, including the
  same Threads post sent once as `threads.net` and once as `threads.com`.
- M4 a capture without text gets local OCR text at the next cron run (no network call for OCR); an OCR error
  leaves `text_source = none` and the next run retries it.
- M5 a capture whose pasted or OCR text matches the client denylist never reaches the gateway or the digest;
  no image is ever sent to the gateway (test: the gateway client receives no image payload).
- M6 the cron is idempotent: a second run over the same landing files writes nothing.
- M7 the digest shows `จาก Meta` only when there are items, max 5, with `group_label` not the author.
- M8 logs contain no post text, URL or image data (test greps the captured log output).
- M9 landing JSON and screenshots older than 30 days are gone (lifecycle rule; the step reports `stale_landing`, expected 0;
  the step deletes older ones it finds).
- M10 with a clock 366 days after `captured_at`, `meta_retention` removes the curated row and its raw files;
  a 364-day-old capture is kept.
- M11 `#del` removes the curated row, landing files and raw rows. Replaying the same capture or delivering
  an older share of the same canonical post is refused, a later share can land, and an object-store retry
  finishes cleanup after the deletion has been committed.

## Decisions (2026-11-11, owner delegated: "คุณคิดเลย")

1. **Bot: a new bot just for capture.** The digest bot stays outbound-only, the capture token can be revoked
   alone, and a wrong reply never lands in the digest chat.
2. **Author names: never for `surface = group`.** `#author` is ignored on group captures (the bot says so in
   its reply). On feed, page and profile captures `#author` is kept. Group members never agreed to be in the
   lake, and the post text is what matters for intel.
   For a group part, the Worker discards the tag and its text before writing landing JSON. The drain applies
   the same rule when it reads an older landing part, and to every part of an album whose group tag or group
   link is on another photo, before the raw Parquet write. URLs from the line are retained as capture inputs.
   Existing raw objects follow the retention policy above.
3. **Digest: a section inside the X digest.** No extra messages, and the existing screens (denylist, host
   check, byte budget) apply unchanged. Revisit if Meta items pass 5 a day for a week.
4. **v2 (Threads) waits for two weeks of v1 use.** Review on or after the 14th day from the first capture: if
   the owner sends fewer than 3 captures a week, the effort goes to Threads automation; otherwise v2 still
   follows but v1 stays the main Meta path.
