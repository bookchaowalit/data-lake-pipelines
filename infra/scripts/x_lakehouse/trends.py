"""Trends and topic spikes from the raw lake, for the x-insights /trends/ page (spec: docs/specs/x-insights.md, B8).

Three raw datasets, no curated table and no AI call (RAW-ONLY rule, 2026-11-12):

* ``x_trends_th``: Thailand's trend list, about twice a day (top 20, with post counts);
* ``x_trends_intl``: the same for Worldwide, Japan, South Korea and the United States (top 10 each, daily);
* ``x_topic_counts``: posts per hour for each watched topic; ``spike`` marks a busiest hour well above the
  topic's usual hour (``ratio`` = busiest hour / median hour of the 6 days before).

Every raw row naming a client term (any field, ``_extra`` included) is dropped before anything is counted, so a
withheld trend or topic leaves no trace beyond the count in ``withheld``. Windows end on ``end`` (the build hour)
and only rows stamped before it are used, so the same rows and the same ``end`` give the same view.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from collections.abc import Callable, Sequence

from .coerce import TZ
from .lake import read_dataset
from .schemas import X_TOPIC_COUNTS, X_TRENDS_INTL, X_TRENDS_TH

TREND_DAYS = 7  # lasting and shared trends look back this far
SPIKE_DAYS = 14  # spike events listed this far back
TOP_LASTING = 15
TOP_SHARED = 15
THAILAND = "Thailand"


def norm(name: Any) -> str:
    """One key per trend however it is written: case, a leading #, spaces and the Thai/Latin mix kept apart."""
    s = " ".join(str(name or "").split()).casefold().lstrip("#")
    return re.sub(r"\s+", " ", s).strip()


@dataclass
class TrendView:
    end: datetime
    th_at: datetime | None = None  # newest Thailand snapshot
    th_now: list[dict[str, Any]] = field(default_factory=list)  # rank, name, post_count, search_url, days, new
    lasting: list[dict[str, Any]] = field(default_factory=list)  # name, snapshots, days, best_rank
    intl_at: datetime | None = None
    intl_now: dict[str, list[str]] = field(default_factory=dict)  # country -> names by rank
    shared: list[dict[str, Any]] = field(default_factory=list)  # name, places
    topics: list[dict[str, Any]] = field(default_factory=list)  # newest reading per topic
    spikes: list[dict[str, Any]] = field(default_factory=list)  # spike readings, newest first
    withheld: int = 0  # distinct trends or topics left out for naming a client


def _at(row: dict[str, Any]) -> datetime | None:
    at = row.get("snapshot_at")
    return at if isinstance(at, datetime) else None


def _ict_day(at: datetime) -> Any:
    return at.astimezone(TZ).date()


def build(th: Sequence[dict[str, Any]], intl: Sequence[dict[str, Any]], topics: Sequence[dict[str, Any]],
          end: datetime, blocked: Callable[[dict[str, Any]], bool]) -> TrendView:
    """``blocked(row)`` is True for a row naming a client (the site passes the digest's any_term)."""
    view = TrendView(end)
    held: set[tuple[str, str]] = set()

    def keep(rows: Sequence[dict[str, Any]], since: datetime, label: str) -> list[dict[str, Any]]:
        out = []
        for r in rows:
            at = _at(r)
            if at is None or not (since <= at < end):
                continue
            if blocked(r):
                held.add((label, norm(r.get("trend_name") or r.get("topic") or r.get("query_id"))))
                continue
            out.append(r)
        return out

    week = end - timedelta(days=TREND_DAYS)
    th_rows = keep(th, week, "th")
    intl_rows = keep(intl, week, "intl")
    topic_rows = keep(topics, end - timedelta(days=SPIKE_DAYS), "topic")

    # Thailand now: the newest snapshot, each trend with how many days of the week it was listed and whether
    # it is new (in no earlier snapshot of the week).
    seen_days: dict[str, set[Any]] = defaultdict(set)
    seen_snaps: dict[str, set[datetime]] = defaultdict(set)
    best: dict[str, int] = {}
    shown: dict[str, str] = {}
    for r in th_rows:
        k = norm(r.get("trend_name"))
        if not k:
            continue
        at = _at(r)
        seen_days[k].add(_ict_day(at))
        seen_snaps[k].add(at)
        shown.setdefault(k, str(r["trend_name"]).strip())
        if r.get("rank") is not None:
            best[k] = min(best.get(k, 10**6), int(r["rank"]))
    if th_rows:
        view.th_at = max(_at(r) for r in th_rows)
        latest = sorted((r for r in th_rows if _at(r) == view.th_at), key=lambda r: (int(r.get("rank") or 10**6),
                                                                                       norm(r.get("trend_name"))))
        for r in latest:
            k = norm(r.get("trend_name"))
            if not k:
                continue
            view.th_now.append({"rank": r.get("rank"), "name": str(r["trend_name"]).strip(),
                                "post_count": r.get("post_count"), "search_url": r.get("search_url"),
                                "days": len(seen_days[k]), "new": seen_snaps[k] == {view.th_at}})
    view.lasting = sorted(
        ({"name": shown[k], "snapshots": len(seen_snaps[k]), "days": len(seen_days[k]), "best_rank": best.get(k)}
         for k in seen_snaps if len(seen_snaps[k]) > 1),
        key=lambda r: (-r["snapshots"], r["best_rank"] or 10**6, norm(r["name"])))[:TOP_LASTING]

    # Around the world now: newest snapshot per country (the job pulls all countries in one go).
    per_country: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in intl_rows:
        if r.get("country") and norm(r.get("trend_name")):
            per_country[str(r["country"]).strip()].append(r)
    for country in sorted(per_country):
        rows = per_country[country]
        newest = max(_at(r) for r in rows)
        view.intl_at = newest if view.intl_at is None else max(view.intl_at, newest)
        ranked = sorted((r for r in rows if _at(r) == newest), key=lambda r: (int(r.get("rank") or 10**6),
                                                                               norm(r.get("trend_name"))))
        view.intl_now[country] = [str(r["trend_name"]).strip() for r in ranked]

    # Trending in more than one place this week (Thailand counts as a place).
    places: dict[str, set[str]] = defaultdict(set)
    for r in th_rows:
        if norm(r.get("trend_name")):
            places[norm(r["trend_name"])].add(THAILAND)
    for country, rows in per_country.items():
        for r in rows:
            k = norm(r["trend_name"])
            places[k].add(country)
            shown.setdefault(k, str(r["trend_name"]).strip())
    view.shared = sorted(
        ({"name": shown[k], "places": sorted(p)} for k, p in places.items() if len(p) > 1),
        key=lambda r: (-len(r["places"]), norm(r["name"])))[:TOP_SHARED]

    # Topics: the newest reading of each, and every spike reading of the last SPIKE_DAYS.
    newest_topic: dict[str, dict[str, Any]] = {}
    for r in topic_rows:
        k = str(r.get("query_id") or r.get("topic") or "")
        if k and (k not in newest_topic or _at(r) > _at(newest_topic[k])):
            newest_topic[k] = r
    view.topics = sorted((_topic(r) for r in newest_topic.values()),
                         key=lambda r: (not r["spike"], -(r["ratio"] or 0), r["topic"]))
    view.spikes = sorted((_topic(r) for r in topic_rows if r.get("spike")),
                         key=lambda r: (-r["at"].timestamp(), r["topic"]))
    view.withheld = len(held)
    return view


def _topic(r: dict[str, Any]) -> dict[str, Any]:
    return {"topic": str(r.get("topic") or r.get("query_id") or "").strip(), "at": _at(r),
            "total_24h": r.get("total_24h"), "max_hour": r.get("max_hour_24h"),
            "max_hour_start": r.get("max_hour_start_ict"), "median": r.get("median_hour_prior6d"),
            "ratio": r.get("ratio"), "spike": bool(r.get("spike"))}


def load(store: Any, prefix: str, end: datetime, blocked: Callable[[dict[str, Any]], bool]) -> TrendView:
    """Read the three raw datasets from the day before the oldest window on (partitions are dated by
    snapshot_at in ICT) and build the view."""
    since = (end.astimezone(TZ) - timedelta(days=max(TREND_DAYS, SPIKE_DAYS) + 1)).date()

    def rows(ds: Any) -> list[dict[str, Any]]:
        t = read_dataset(store, prefix, ds, since)
        return [] if t is None else t.to_pylist()

    return build(rows(X_TRENDS_TH), rows(X_TRENDS_INTL), rows(X_TOPIC_COUNTS), end, blocked)
