"""Sanity checks on what the bots sent, run by the cron after each drain (warn only: rows are kept).

The inbox accepts any row with the right columns. Two bot faults went unseen for days that way (spec
docs/specs/x-intake-checks.md): a UTC+9 machine clock that stamped x_feed rows 2 h late (from 2026-11-17),
and a re-send that overwrote its own queue so a morning run delivered 84 rows instead of 464 (2026-11-24).
These checks read the inbox rows received recently and report, as fixed-vocabulary lines for the cron's
Telegram ops alert:

* future   - a row whose ``collected_at`` is later than the moment the inbox received it (plus a tolerance):
             the sender's clock is wrong. One line per (run_id, dataset).
* missing  - an expected bot run (a daily ICT window of inbox arrival) brought fewer x_feed rows than the
             floor, or none. Checked only for windows that closed since the previous cron run (lookback), so
             each window is reported once.
* family   - a run came, but one kind of search (first letter of ``query_id``: K keywords, A accounts, X, T)
             brought fewer rows than its floor. In December 2026 the whole K set was absent on 8 mornings and
             no check saw it, because the other searches kept the run above the row floor.
* stale    - a raw dataset has had no new day in the lake for longer than its limit (bookmarks stopped on
             2026-12-17 unseen). Looked at once a day, after the morning window; two mornings, then weekly.
* naive    - ``collected_at`` written without a zone, read as ICT. Logged as counts only (every x_feed row
             is naive today; an alert each run would be noise), so a change shows in the log.

Settings (all optional): X_LAKE_INTAKE_CHECKS=off, X_LAKE_INTAKE_WINDOWS ("06:00-08:15,18:00-20:30", ICT),
X_LAKE_INTAKE_MIN_ROWS (100), X_LAKE_INTAKE_LOOKBACK_HOURS (6), X_LAKE_INTAKE_FUTURE_MINUTES (5),
X_LAKE_INTAKE_FAMILIES ("06:00=K:800,A:100;18:00=K:120", keyed by window start; "off" for none),
X_LAKE_INTAKE_STALE_DAYS ("x_bookmarks:3,x_news:2"; "off" for none).
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Any
from collections.abc import Iterable

from .coerce import TZ, coerce

STAMPED = ("x_feed", "x_news", "x_post_engagers", "x_spaces")  # raw datasets whose rows carry collected_at
VOLUME_DATASET = "x_feed"
# Rows each kind of search must bring, per window start. Set below the thinnest healthy run of 2026-12-03..30.
FAMILIES: dict[time, dict[str, int]] = {
    time(6, 0): {"K": 800, "A": 100, "X": 40, "T": 15},
    time(18, 0): {"K": 120, "A": 60, "T": 10},
}
FAMILY_NAMES = {"K": "keyword", "A": "account", "X": "hashtag/keyword", "T": "trend"}
# Days without a new raw partition before a dataset counts as stopped. Only datasets a bot routine pulls on a
# schedule: mentions and likes arrive when they happen, and signals/claims ended on 2026-11-13 by decision.
STALE_DAYS = {"x_bookmarks": 3, "x_home_timeline": 2, "x_own_account_daily": 2, "x_news": 3, "x_spaces": 3,
              "x_post_engagers": 3, "x_list_sources": 3, "x_trends_th": 2, "x_trends_intl": 3, "alpha_feed": 2,
              "x_account_snapshots": 5, "x_topic_counts": 5}
STALE_REPEAT = 7
_PART_DATE = re.compile(r"/date=(\d{4}-\d{2}-\d{2})/part-\d{4,}\.parquet$")  # published parts only
_ZONE = re.compile(r"(Z|[+-]\d{2}:?\d{2})$", re.IGNORECASE)


@dataclass(frozen=True)
class Settings:
    windows: tuple[tuple[time, time], ...] = ((time(6, 0), time(8, 15)), (time(18, 0), time(20, 30)))
    min_rows: int = 100
    lookback: timedelta = timedelta(hours=6)
    future: timedelta = timedelta(minutes=5)
    families: dict[time, dict[str, int]] = field(default_factory=lambda: dict(FAMILIES))
    stale_days: dict[str, int] = field(default_factory=lambda: dict(STALE_DAYS))

    @classmethod
    def from_cfg(cls, cfg: Any) -> "Settings":
        d = cls()
        raw = cfg.get("X_LAKE_INTAKE_WINDOWS", "").strip()
        windows = d.windows
        if raw:
            windows = tuple(
                (time.fromisoformat(a.strip()), time.fromisoformat(b.strip()))
                for a, b in (part.split("-", 1) for part in raw.split(",") if part.strip())
            )
        return cls(
            windows=windows,
            min_rows=int(cfg.get("X_LAKE_INTAKE_MIN_ROWS", "") or d.min_rows),
            lookback=timedelta(hours=float(cfg.get("X_LAKE_INTAKE_LOOKBACK_HOURS", "") or 6)),
            future=timedelta(minutes=float(cfg.get("X_LAKE_INTAKE_FUTURE_MINUTES", "") or 5)),
            families=_families(cfg.get("X_LAKE_INTAKE_FAMILIES", ""), d.families),
            stale_days=_floors(cfg.get("X_LAKE_INTAKE_STALE_DAYS", ""), d.stale_days),
        )


def _floors(raw: str, default: dict[str, int]) -> dict[str, int]:
    raw = raw.strip()
    if not raw:
        return default
    if raw.lower() == "off":
        return {}
    pairs = (part.split(":", 1) for part in raw.split(",") if part.strip())
    return {name.strip(): int(n) for name, n in pairs}


def _families(raw: str, default: dict[time, dict[str, int]]) -> dict[time, dict[str, int]]:
    raw = raw.strip()
    if not raw:
        return default
    if raw.lower() == "off":
        return {}
    pairs = (part.split("=", 1) for part in raw.split(";") if part.strip())
    return {time.fromisoformat(start.strip()): _floors(floors, {}) for start, floors in pairs}


def naive(stamp: Any) -> bool:
    return isinstance(stamp, str) and bool(stamp.strip()) and not _ZONE.search(stamp.strip())


def closed_windows(now: datetime, s: Settings) -> list[tuple[datetime, datetime]]:
    """Expected-run windows (ICT) that closed in (now - lookback, now]."""
    local = now.astimezone(TZ)
    out = []
    for day in (local.date() - timedelta(days=1), local.date()):
        for a, b in s.windows:
            start, end = datetime.combine(day, a, TZ), datetime.combine(day, b, TZ)
            if now - s.lookback < end <= now:
                out.append((start, end))
    return sorted(out)


def evaluate(rows: Iterable[tuple[Any, ...]], now: datetime, s: Settings = Settings()) -> dict[str, Any]:
    """``rows``: (run_id, dataset, collected_at as sent, received_at[, query_id]) for recent inbox rows. Stamps are
    checked only for rows received in the look-back (so one bad run is reported once); arrivals count for
    every closed window. Returns issues (alert lines) and counts (log only)."""
    future: dict[tuple[str, str], list[float]] = defaultdict(list)
    naive_n: dict[str, int] = defaultdict(int)
    arrivals: list[tuple[datetime, str]] = []
    for run_id, dataset, sent, received, *rest in rows:
        if dataset == VOLUME_DATASET:
            arrivals.append((received, str(rest[0] or "").strip()[:1].upper() if rest else ""))
        if dataset not in STAMPED or sent in (None, "") or received <= now - s.lookback:
            continue
        if naive(sent):
            naive_n[dataset] += 1
        at = coerce(sent, "ts")
        if isinstance(at, datetime) and at > received + s.future:
            future[(run_id, dataset)].append((at - received).total_seconds() / 60)
    issues = [
        f"intake {run} {ds}: {len(leads)} rows stamped up to {round(max(leads))} min after arrival (sender clock?)"
        for (run, ds), leads in sorted(future.items())
    ]
    windows = []
    for start, end in closed_windows(now, s):
        got = Counter(family for at, family in arrivals if start <= at < end)
        n = sum(got.values())
        floors = s.families.get(start.timetz().replace(tzinfo=None), {})
        windows.append({"window": f"{start:%Y-%m-%d %H:%M}-{end:%H:%M}", "x_feed_rows": n,
                        "families": {f: got[f] for f in floors}})
        if n < s.min_rows:
            what = "no x_feed run" if n == 0 else f"x_feed {n} rows (< {s.min_rows})"
            issues.append(f"intake {start:%Y-%m-%d %H:%M}-{end:%H:%M}: {what}")
        if n:  # no run at all is one line above, not one more per family
            thin = [f"{FAMILY_NAMES.get(f, f)} searches {got[f]} rows (< {low})" for f, low in floors.items()
                    if got[f] < low]
            if thin:
                issues.append(f"intake {start:%Y-%m-%d %H:%M}-{end:%H:%M}: {', '.join(thin)}")
    return {"issues": issues, "future_rows": sum(len(v) for v in future.values()), "naive": dict(naive_n),
            "windows": windows}


def check(conn: Any, now: datetime, s: Settings = Settings(), inbox: str | None = None) -> dict[str, Any]:
    """Evaluates the inbox rows received in the last day (covers every window that can be closed now)."""
    from .inbox import INBOX

    with conn.cursor() as c:
        c.execute(f"select run_id, dataset, row->>'collected_at', received_at, row->>'query_id' "
                  f"from {inbox or INBOX} "
                  "where received_at >= %s and received_at <= %s", (now - timedelta(days=1), now))
        return evaluate(c.fetchall(), now, s)


def stale_issues(newest: dict[str, date | None], today: date, limits: dict[str, int]) -> list[str]:
    """One line per dataset when it passes its limit, then every STALE_REPEAT days while it stays stopped. Each
    time on two mornings: there is no memory between runs, so one missed cron run must not hide it for a week."""
    out = []
    for name, last in sorted(newest.items()):
        if last is None or name not in limits:  # never landed: not a dataset that stopped
            continue
        late = (today - last).days - limits[name]
        if late >= 0 and late % STALE_REPEAT in (0, 1):
            out.append(f"intake {name}: no new data since {last:%Y-%m-%d}")
    return out


def check_stale(store: Any, prefix: str, now: datetime, s: Settings = Settings()) -> list[str]:
    """Stale-dataset lines from the lake's partition names; [] unless the day's first window just closed."""
    first = min((a for a, _ in s.windows), default=None)
    if not any(start.timetz().replace(tzinfo=None) == first for start, _ in closed_windows(now, s)):
        return []
    from .lake import raw_dir
    from .schemas import DATASETS

    today = now.astimezone(TZ).date()
    newest: dict[str, date | None] = {}
    for name in s.stale_days:
        if name in DATASETS:
            days = [date.fromisoformat(m.group(1)) for k in store.list(raw_dir(prefix, DATASETS[name]))
                    if (m := _PART_DATE.search(k))]
            # a sender's fast clock can date a part after today; that is no sign of fresh data
            newest[name] = max((d for d in days if d <= today), default=None)
    return stale_issues(newest, today, s.stale_days)
