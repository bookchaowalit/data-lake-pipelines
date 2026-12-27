"""The owner's own X accounts, for the x-insights /account/ page (spec: docs/specs/x-insights.md, B9).

Two private raw datasets, read from ``<prefix>/private/raw/`` (no curated table, no AI call):

* ``x_own_account_daily``: one row per account per day (followers, posts, and the last 24 hours' views,
  likes, replies, reposts and mentions, as the writer sent them);
* ``x_own_mentions``: posts by others that mention or reply to one of the accounts.

Owner decision 2026-12-15 ("ทำหน้าบัญชีตัวเองต่อเลย"): these two are shown on the site, which only the owner can
open (Cloudflare Access). Bookmarks, likes and the home timeline stay off the site.

Rows naming a client term are dropped before anything is counted. Mentions the writer flagged (adult, spam, ...)
are left out and counted. Only rows dated before ``end`` (the build hour) are used, so the same rows and the same
``end`` give the same view.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any
from collections.abc import Callable

from .coerce import TZ
from .lake import read_dataset
from .schemas import X_OWN_ACCOUNT_DAILY, X_OWN_MENTIONS

DAYS = 30  # daily table and mentions look back this far
WEEK = 7  # the "last 7 days" totals
TOP_MENTIONS = 30
SUMS = ("views_24h", "likes_24h", "replies_24h", "reposts_24h", "mentions_24h")


@dataclass
class AccountView:
    end: datetime
    accounts: list[dict[str, Any]] = field(default_factory=list)  # one per handle, most followers first
    mentions: list[dict[str, Any]] = field(default_factory=list)  # newest first, at most TOP_MENTIONS
    mention_total: int = 0  # mentions in the window (before the cap)
    flagged: int = 0  # mentions the writer flagged, left out
    withheld: int = 0  # rows left out for naming a client


def _day(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.astimezone(TZ).date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _int(value: Any) -> int | None:
    try:
        return None if value is None or value == "" else int(value)
    except (TypeError, ValueError):
        return None


def _handle(value: Any) -> str:
    return str(value or "").strip().lstrip("@")


def _daily(rows: list[dict[str, Any]], today: date) -> dict[str, list[dict[str, Any]]]:
    """One row per (handle, day), oldest first; a run row wins over a CSV backfill row, then the newest."""
    best: dict[tuple[str, date], dict[str, Any]] = {}
    for r in rows:
        h, d = _handle(r.get("handle")), _day(r.get("snapshot_date"))
        if not h or d is None or d > today:
            continue
        rank = (r.get("source") != "backfill_csv", r.get("snapshot_at") or datetime.min.replace(tzinfo=TZ))
        old = best.get((h, d))
        if old is None or rank > old["_rank"]:
            best[(h, d)] = {**r, "_rank": rank, "_day": d}
    out: dict[str, list[dict[str, Any]]] = {}
    for (h, _d), r in sorted(best.items(), key=lambda kv: kv[0]):
        out.setdefault(h, []).append(r)
    return out


def _account(handle: str, days: list[dict[str, Any]], today: date) -> dict[str, Any]:
    prev: int | None = None
    table = []
    for r in days:
        f = _int(r.get("followers"))
        change = f - prev if f is not None and prev is not None else _int(r.get("followers_delta"))
        prev = f if f is not None else prev
        table.append({"day": r["_day"], "followers": f, "change": change, "following": _int(r.get("following")),
                      "posts": _int(r.get("posts")), "posts_24h": _int(r.get("posts_24h")),
                      **{k: _int(r.get(k)) for k in SUMS}})
    last = table[-1]

    def followers_on_or_before(day: date) -> int | None:
        for t in reversed(table):
            if t["day"] <= day and t["followers"] is not None:
                return t["followers"]
        return None

    def gain(n: int) -> int | None:
        then = followers_on_or_before(last["day"] - timedelta(days=n))
        return None if then is None or last["followers"] is None else last["followers"] - then

    week = [t for t in table if t["day"] > last["day"] - timedelta(days=WEEK)]
    totals = {k: (sum(t[k] for t in week if t[k] is not None) if any(t[k] is not None for t in week) else None)
              for k in SUMS}
    return {"handle": handle, "day": last["day"], "followers": last["followers"], "following": last["following"],
            "posts": last["posts"], "gain_7d": gain(WEEK), "gain_30d": gain(DAYS), "week": totals,
            "stale": (today - last["day"]).days,
            "days": [t for t in reversed(table) if t["day"] > today - timedelta(days=DAYS)]}


def build(daily: list[dict[str, Any]], mentions: list[dict[str, Any]], end: datetime,
          blocked: Callable[[dict[str, Any]], bool]) -> AccountView:
    view = AccountView(end=end)
    today = end.astimezone(TZ).date()
    clean = []
    for r in daily:
        if blocked(r):
            view.withheld += 1
        else:
            clean.append(r)
    by_handle = _daily(clean, today)
    view.accounts = sorted((_account(h, d, today) for h, d in by_handle.items()),
                           key=lambda a: (-(a["followers"] or 0), a["handle"]))

    start = end - timedelta(days=DAYS)
    seen: dict[tuple[str, str], dict[str, Any]] = {}
    for r in mentions:
        at = r.get("collected_at")
        if not isinstance(at, datetime) or at >= end:
            continue
        key = (str(r.get("post_id") or ""), _handle(r.get("own_handle")))
        if key not in seen or at > seen[key]["collected_at"]:
            seen[key] = r
    kept = []
    for r in seen.values():
        when = r.get("posted_at") if isinstance(r.get("posted_at"), datetime) else r["collected_at"]
        if when < start:
            continue
        if blocked(r):
            view.withheld += 1
            continue
        if str(r.get("filter_flags") or "").strip():
            view.flagged += 1
            continue
        kept.append({"at": when, "own_handle": _handle(r.get("own_handle")), "kind": r.get("kind") or "mention",
                     "author": _handle(r.get("author_handle")), "text": r.get("text") or "", "url": r.get("url"),
                     "likes": _int(r.get("likes")), "replies": _int(r.get("replies")), "views": _int(r.get("views"))})
    kept.sort(key=lambda m: (m["at"], m["author"]), reverse=True)
    view.mention_total = len(kept)
    view.mentions = kept[:TOP_MENTIONS]
    return view


def load(store: Any, prefix: str, end: datetime, blocked: Callable[[dict[str, Any]], bool]) -> AccountView:
    """Read both private datasets from a little before the 30-day window (partitions are dated by the ingest
    time in ICT; the day before the window gives the first day's follower change)."""
    since = (end.astimezone(TZ) - timedelta(days=DAYS + 10)).date()

    def rows(ds: Any) -> list[dict[str, Any]]:
        t = read_dataset(store, prefix, ds, since)
        return [] if t is None else t.to_pylist()

    return build(rows(X_OWN_ACCOUNT_DAILY), rows(X_OWN_MENTIONS), end, blocked)
