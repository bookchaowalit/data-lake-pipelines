#!/usr/bin/env python3
"""Capture our own content-channel stats and LINE OA insights into Bronze.

Spec: docs/specs/content-channels-line-oa.md. First slice: YouTube and LINE OA insights.
TikTok, Instagram and Threads follow once their apps pass review.

YouTube retention (YouTube API Services policy, spec "Data and privacy"): every run re-checks every stored
video id and deletes the history of videos that are gone or no longer public; a failed authorization with
the last successful check 30 or more days old deletes all YouTube history. Each YouTube video's rows are
their own source (``youtube-v-<hex id>``) so its objects can be found and deleted without an index.

Datasets under ``domain=content``:

* ``channel_daily`` — one row per channel per snapshot date (``source=<channel>``);
* ``post_daily``    — one row per post of the last 90 days per snapshot date;
* ``line_oa_daily`` — one row per LINE report date, only when both insight endpoints are ``ready``.

A metric the API does not return is ``None``, never ``0``. Nothing about any individual is
fetched: LINE is account-level counts only (no webhook). Only counts and object keys are
printed, because scheduled-run logs may be read by others.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any
from collections.abc import Callable

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "infra" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake.ingest import ingest_records  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

DOMAIN = "content"
DEFAULT_LAKE_URI = str(ROOT / "data" / "lake")
TIMEOUT_SECONDS = 30
POST_WINDOW_DAYS = 90
LINE_LOOKBACK_DAYS = 7
YOUTUBE_RECHECK_DAYS = 30  # policy: re-check at least every 30 days, else delete
MAX_PLAYLIST_PAGES = 20  # 50 items a page: at most 1,000 recent uploads walked per run

YOUTUBE_API = "https://www.googleapis.com/youtube/v3"
GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
LINE_API = "https://api.line.me/v2/bot/insight"
ALLOWED_PREFIXES = (YOUTUBE_API + "/", GOOGLE_TOKEN_URL, LINE_API + "/")

# http(url, headers, form) -> decoded JSON; form given means POST application/x-www-form-urlencoded.
Http = Callable[[str, dict[str, str], dict[str, str] | None], Any]


class ChannelError(RuntimeError):
    """A platform API answered with an error or an unexpected shape."""


class Incomplete(RuntimeError):
    """The run stopped before the window the spec promises (page cap, or a report date never ready)."""


JST = dt.timezone(dt.timedelta(hours=9))  # LINE insight dates are UTC+9


def http_client() -> Http:
    def call(url: str, headers: dict[str, str], form: dict[str, str] | None = None) -> Any:
        # Fixed https API hosts only: no other scheme or host can reach urlopen.
        if not url.startswith(ALLOWED_PREFIXES):
            raise ChannelError("URL outside the allowed API hosts")
        data = urllib.parse.urlencode(form).encode("ascii") if form is not None else None
        request = urllib.request.Request(url, data=data, headers={"User-Agent": "data-lake-pipelines-content-channels", **headers})  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise ChannelError(f"HTTP {exc.code}") from None
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            raise ChannelError(type(exc).__name__) from None

    return call


def _int_or_none(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _iso_date(day: dt.date) -> str:
    return day.isoformat()


# --- YouTube ---------------------------------------------------------------------------------------

def youtube_access_token(http: Http, client_id: str, client_secret: str, refresh_token: str) -> str:
    body = http(GOOGLE_TOKEN_URL, {}, {
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
        "grant_type": "refresh_token",
    })
    token = body.get("access_token") if isinstance(body, dict) else None
    if not isinstance(token, str) or not token:
        raise ChannelError("no access_token in the token answer")
    return token


def collect_youtube(http: Http, access_token: str, today: dt.date,
                    stored_ids: list[str] | tuple[str, ...] = ()) -> dict[str, list[dict[str, Any]]]:
    """Channel row, rows for public videos of the last 90 days, and ``_gone``: stored ids to delete.

    ``stored_ids`` are the video ids that have any object in the lake; each is asked again every run.
    """
    auth = {"Authorization": f"Bearer {access_token}"}
    body = http(f"{YOUTUBE_API}/channels?part=statistics,contentDetails&mine=true", auth, None)
    items = body.get("items") if isinstance(body, dict) else None
    if not isinstance(items, list) or len(items) != 1:
        raise ChannelError("expected exactly one channel for mine=true")
    channel = items[0]
    channel_id = str(channel.get("id") or "")
    if not channel_id:
        raise ChannelError("channel without id")
    stats = channel.get("statistics") or {}
    uploads = ((channel.get("contentDetails") or {}).get("relatedPlaylists") or {}).get("uploads")
    snapshot = _iso_date(today)
    channel_row = {
        "id": f"youtube:{channel_id}:{snapshot}",
        "channel": "youtube",
        "account_id": channel_id,
        "snapshot_date": snapshot,
        # hiddenSubscriberCount: the API returns no usable count, so it stays None.
        "followers": None if stats.get("hiddenSubscriberCount") else _int_or_none(stats.get("subscriberCount")),
        "views": _int_or_none(stats.get("viewCount")),
        "posts": _int_or_none(stats.get("videoCount")),
    }

    cutoff = today - dt.timedelta(days=POST_WINDOW_DAYS)
    video_ids: list[str] = []
    published: dict[str, str] = {}
    page_token = ""
    pages = 0
    while uploads and pages < MAX_PLAYLIST_PAGES:
        url = f"{YOUTUBE_API}/playlistItems?part=contentDetails&maxResults=50&playlistId={urllib.parse.quote(str(uploads))}"
        if page_token:
            url += f"&pageToken={urllib.parse.quote(page_token)}"
        page = http(url, auth, None)
        pages += 1
        stop = False
        for item in (page.get("items") or []) if isinstance(page, dict) else []:
            details = item.get("contentDetails") or {}
            vid, when = details.get("videoId"), details.get("videoPublishedAt")
            if not vid or not when:
                continue
            if dt.date.fromisoformat(str(when)[:10]) < cutoff:
                stop = True  # the uploads playlist is newest first
                break
            video_ids.append(str(vid))
            published[str(vid)] = str(when)
        page_token = (page.get("nextPageToken") or "") if isinstance(page, dict) else ""
        if stop or not page_token:
            break
    else:
        if uploads and page_token:
            raise Incomplete("uploads playlist page cap reached before the 90-day cutoff")

    recent = set(video_ids)
    ask = sorted(recent | set(stored_ids))
    public: set[str] = set()
    post_rows: list[dict[str, Any]] = []
    for start in range(0, len(ask), 50):
        batch = ask[start:start + 50]
        answer = http(f"{YOUTUBE_API}/videos?part=statistics,status&id={','.join(batch)}", auth, None)
        items = answer.get("items") if isinstance(answer, dict) else None
        if not isinstance(items, list):
            # never read a malformed answer as "every video is gone"
            raise ChannelError("videos answer without an items list")
        for video in items:
            vid = str(video.get("id") or "")
            if not vid:
                continue
            vstats = video.get("statistics") or {}
            status = video.get("status") or {}
            if status.get("privacyStatus") != "public":
                continue  # private or unlisted: no longer authorized to keep (spec retention rule)
            public.add(vid)
            if vid not in recent:
                continue  # older than the window: re-checked only, no new row
            post_rows.append({
                "id": f"youtube:{vid}:{snapshot}",
                "channel": "youtube",
                "post_id": vid,
                "snapshot_date": snapshot,
                "published_at": published.get(vid),
                "privacy_status": status.get("privacyStatus"),
                "views": _int_or_none(vstats.get("viewCount")),
                "likes": _int_or_none(vstats.get("likeCount")),
                "comments": _int_or_none(vstats.get("commentCount")),
                "shares": None,  # not in the Data API statistics
            })
    post_rows.sort(key=lambda r: r["post_id"])
    gone = [{"post_id": vid} for vid in sorted(set(stored_ids) - public)]
    return {"channel_daily": [channel_row], "post_daily": post_rows, "_gone": gone}


# --- YouTube retention -----------------------------------------------------------------------------

VIDEO_SOURCE_PREFIX = "youtube-v-"
# Every place ingest_records writes; Bronze is narrowed to our domain.
LAKE_PREFIXES = ("control/manifests", "bronze/domain=content", "landing", "control/checkpoints")


def video_source(video_id: str) -> str:
    # Hex keeps case-sensitive YouTube ids apart in lower-cased object keys.
    return VIDEO_SOURCE_PREFIX + video_id.encode("utf-8").hex()


def _video_id(source: str) -> str | None:
    try:
        return bytes.fromhex(source[len(VIDEO_SOURCE_PREFIX):]).decode("utf-8")
    except ValueError:
        return None


def _source_of(key: str) -> str | None:
    for part in key.split("/"):
        if part.startswith("source=") and part.endswith(".json"):
            part = part[: -len(".json")]
        if part.startswith("source="):
            return part[len("source="):]
    return None


def youtube_keys(store: ObjectStore) -> dict[str, list[str]]:
    """Every lake object of a YouTube source, by source (``youtube`` or ``youtube-v-<hex>``).

    Listed in deletion order: manifests first so readers drop the batch, then Bronze, landing, checkpoints.
    """
    found: dict[str, list[str]] = {}
    for prefix in LAKE_PREFIXES:
        for key in store.list_keys(prefix):
            source = _source_of(key)
            if source == "youtube" or (source or "").startswith(VIDEO_SOURCE_PREFIX):
                found.setdefault(str(source), []).append(key)
    return found


def stored_video_ids(keys: dict[str, list[str]]) -> list[str]:
    ids = (_video_id(source) for source in keys if source.startswith(VIDEO_SOURCE_PREFIX))
    return sorted(vid for vid in ids if vid)


def last_successful_check(keys: dict[str, list[str]]) -> dt.date | None:
    """Newest ingest_date of a YouTube channel_daily part (written last in a successful run)."""
    dates = []
    for key in keys.get("youtube", []):
        if key.startswith("bronze/") and "/dataset=channel_daily/" in key:
            for part in key.split("/"):
                if part.startswith("ingest_date="):
                    try:
                        dates.append(dt.date.fromisoformat(part[len("ingest_date="):]))
                    except ValueError:
                        pass
    return max(dates) if dates else None


def delete_sources(store: ObjectStore, keys: dict[str, list[str]], sources: list[str]) -> int:
    deleted = 0
    for source in sources:
        for key in keys.get(source, []):
            store.delete_key(key)
            deleted += 1
    return deleted


# --- LINE OA insights ------------------------------------------------------------------------------

def collect_line(http: Http, access_token: str, today: dt.date) -> dict[str, list[dict[str, Any]]]:
    """Ask every report date of the last week; keep a date only when both endpoints are ready.

    ``today`` is the date in UTC+9, the zone LINE uses for report dates.
    """
    auth = {"Authorization": f"Bearer {access_token}"}
    rows: list[dict[str, Any]] = []
    unready: list[str] = []
    for back in range(1, LINE_LOOKBACK_DAYS + 1):
        day = today - dt.timedelta(days=back)
        stamp = day.strftime("%Y%m%d")
        followers = http(f"{LINE_API}/followers?date={stamp}", auth, None)
        delivery = http(f"{LINE_API}/message/delivery?date={stamp}", auth, None)
        if not isinstance(followers, dict) or not isinstance(delivery, dict):
            raise ChannelError("expected JSON objects from LINE insights")
        if followers.get("status") != "ready" or delivery.get("status") != "ready":
            unready.append(_iso_date(day))
            continue
        rows.append({
            "id": f"line_oa:{_iso_date(day)}",
            "channel": "line_oa",
            "report_date": _iso_date(day),
            "followers": _int_or_none(followers.get("followers")),
            "targeted_reaches": _int_or_none(followers.get("targetedReaches")),
            "blocks": _int_or_none(followers.get("blocks")),
            "delivered_broadcast": _int_or_none(delivery.get("broadcast")),
            "delivered_api_broadcast": _int_or_none(delivery.get("apiBroadcast")),
            "delivered_api_multicast": _int_or_none(delivery.get("apiMulticast")),
            "delivered_api_narrowcast": _int_or_none(delivery.get("apiNarrowcast")),
            "delivered_targeting": _int_or_none(delivery.get("targeting")),
            "delivered_auto_response": _int_or_none(delivery.get("autoResponse")),
            "delivered_welcome": _int_or_none(delivery.get("welcomeResponse")),
            "delivered_chat": _int_or_none(delivery.get("chat")),
            "delivered_api_push": _int_or_none(delivery.get("apiPush")),
            "delivered_api_reply": _int_or_none(delivery.get("apiReply")),
        })
    rows.sort(key=lambda r: r["report_date"])
    return {"line_oa_daily": rows, "_unready": [{"report_date": d} for d in sorted(unready)]}


# --- Bronze -----------------------------------------------------------------------------------------

EVENT_TIME = {"channel_daily": "snapshot_date", "post_daily": "snapshot_date", "line_oa_daily": "report_date"}


def write(records: dict[str, list[dict[str, Any]]], source: str, data_lake_uri: str) -> dict[str, Any]:
    results: dict[str, Any] = {}
    # channel_daily last: for YouTube it marks the run's successful authorization check.
    for dataset, rows in sorted(records.items(), key=lambda item: item[0] == "channel_daily"):
        if dataset.startswith("_"):
            continue
        if not rows:
            results[dataset] = {"records": 0, "new": False, "manifest_key": None}
            continue
        # One batch per report date for LINE: a date already committed is the same bytes next run, so the
        # overlapping 7-day window never writes a closed date twice.
        # YouTube videos: one source per video, so a gone video's objects can be deleted (retention).
        per_row = dataset == "line_oa_daily" or (source == "youtube" and dataset == "post_daily")
        batches = [[row] for row in rows] if per_row else [rows]
        keys, new = [], False
        for batch in batches:
            batch_source = video_source(batch[0]["post_id"]) if dataset == "post_daily" and source == "youtube" else source
            result = _ingest(batch, dataset, batch_source, data_lake_uri)
            keys.append(result["manifest_key"])
            new = new or not result["manifest_existed"]
        results[dataset] = {"records": len(rows), "new": new, "manifest_keys": keys}
    return results


def _ingest(rows: list[dict[str, Any]], dataset: str, source: str, data_lake_uri: str) -> dict[str, Any]:
    return ingest_records(
            rows,
            source=source,
            domain=DOMAIN,
            dataset=dataset,
            data_lake_uri=data_lake_uri,
            source_record_id_field="id",
            event_time_field=EVENT_TIME[dataset],
            # Constant metadata keeps the batch id a content hash: an unchanged re-run writes nothing.
            metadata={"provider": source},
            privacy_class="internal",
            retention_class="operational",
        )


def capture(http: Http, channels: list[str], env: dict[str, str], data_lake_uri: str, today: dt.date,
            *, dry_run: bool = False, line_today: dt.date | None = None) -> dict[str, Any]:
    report: dict[str, Any] = {"status": "captured", "channels": {}}
    failed = False
    for channel in channels:
        try:
            if channel == "youtube":
                store = ObjectStore(data_lake_uri)
                stored = youtube_keys(store)
                try:
                    token = youtube_access_token(http, env["YOUTUBE_CLIENT_ID"], env["YOUTUBE_CLIENT_SECRET"], env["YOUTUBE_REFRESH_TOKEN"])
                    records = collect_youtube(http, token, today, stored_video_ids(stored))
                except Exception as exc:  # noqa: BLE001 — the check failed: apply the 30-day rule, then report
                    last = last_successful_check(stored)
                    failure: dict[str, Any] = {"error": type(exc).__name__}
                    if stored and (last is None or (today - last).days >= YOUTUBE_RECHECK_DAYS):
                        objects = sum(len(v) for v in stored.values())
                        if not dry_run:
                            delete_sources(store, stored, sorted(stored))
                        failure["retention"] = {"purged": not dry_run, "objects": objects}
                    report["channels"][channel] = failure
                    failed = True
                    continue
                gone = [video_source(r["post_id"]) for r in records.pop("_gone", [])]
                retention = {"deleted_videos": len(gone) if not dry_run else 0,
                             "would_delete_videos": len(gone) if dry_run else 0}
                if gone and not dry_run:
                    delete_sources(store, stored, gone)
            elif channel == "line_oa":
                records = collect_line(http, env["LINE_CHANNEL_ACCESS_TOKEN"], line_today or today)
            else:
                raise ValueError("unknown channel")
            if dry_run:
                report["channels"][channel] = {k: {"records": len(v)} for k, v in records.items() if not k.startswith("_")}
            else:
                report["channels"][channel] = write(records, channel, data_lake_uri)
                if records.get("_unready"):
                    unready = [r["report_date"] for r in records["_unready"]]
                    report["channels"][channel]["unready_dates"] = unready
                    oldest = ((line_today or today) - dt.timedelta(days=LINE_LOOKBACK_DAYS)).isoformat()
                    if oldest in unready:
                        # last chance for this date: fail the run once so the heartbeat alerts
                        report["channels"][channel]["error"] = "ReportDateNeverReady"
                        failed = True
            if channel == "youtube":
                report["channels"][channel]["retention"] = retention
        except Exception as exc:  # noqa: BLE001 — one channel failing never hides the others
            failed = True
            # KeyError carries the missing env name, which is a name, not a value.
            report["channels"][channel] = {"error": type(exc).__name__}
    if dry_run:
        report["status"] = "dry-run"
    if failed:
        report["status"] = "partial"
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--channels", default=os.environ.get("CONTENT_CHANNELS", "youtube,line_oa"),
                        help="comma-separated: youtube, line_oa")
    parser.add_argument("--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", DEFAULT_LAKE_URI))
    parser.add_argument("--require-cloud", action="store_true",
                        help="fail unless the lake URI is s3:// (scheduled runs must never fall back to a local path)")
    parser.add_argument("--dry-run", action="store_true")
    return parser


def main(argv: list[str] | None = None, http: Http | None = None, today: dt.date | None = None) -> int:
    args = build_parser().parse_args(argv)
    channels = [c.strip() for c in args.channels.split(",") if c.strip()]
    uri = (args.data_lake_uri or "").strip()
    if not uri or (args.require_cloud and not uri.startswith("s3://")):
        print(json.dumps({"status": "error", "error": "LakeUriNotConfigured"}))
        return 2
    if not channels:
        print(json.dumps({"status": "error", "error": "NoChannels"}))
        return 2
    now = dt.datetime.now(dt.timezone.utc)
    report = capture(http or http_client(), channels, dict(os.environ), uri,
                     today or now.date(), dry_run=args.dry_run,
                     line_today=today or now.astimezone(JST).date())
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["status"] in ("captured", "dry-run") else 2


if __name__ == "__main__":
    sys.exit(main())
