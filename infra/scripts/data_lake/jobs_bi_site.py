#!/usr/bin/env python3
"""Jobs BI static site: one Gold snapshot (DuckDB) → plain HTML pages.

Reads the file jobs_bi_snapshot.py builds and writes a static site with no
third-party code: HTML rendered here, charts as server-side SVG, one small
first-party script (the companies filter), and a strict CSP in ``_headers``
(Cloudflare Pages). Every value from the marts is scraped text, so all of it
goes through ``html.escape``. The same snapshot always gives the same bytes.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from html import escape
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
SITE_DIR = ROOT / "infra" / "bi" / "jobs"
ASSETS = SITE_DIR / "assets"
DEFAULT_DATABASE = SITE_DIR / "jobs.duckdb"
DEFAULT_OUT = SITE_DIR / "build"

SITE_NAME = "Jobs insights"
NAV = [
    ("/", "Overview"), ("/boards/", "Boards"), ("/skills/", "Skills"), ("/companies/", "Companies"),
    ("/pay-growth/", "Pay × growth"),
]
STYLESHEETS = ["/assets/design-floor/tokens.css", "/assets/app-theme.css", "/assets/site.css"]
DAILY_WINDOW_DAYS = 90
QUIET_DAYS = 14
GROWTH_MIN_PREV = 20  # a family needs this many postings in the earlier 28 days to get a growth figure
SALARY_MIN = 10  # and this many salaries to get a median on the pay × growth chart
OPEN_SHARE = 0.10  # dots of families with at least this share of recent postings open to Thailand are green
SERIES_COLORS = 6  # boards beyond the top 6 in the window share "Other" (.s6)
HEADERS = """/*
  Content-Security-Policy: default-src 'none'; style-src 'self'; script-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'
  X-Content-Type-Options: nosniff
  Referrer-Policy: no-referrer
  X-Robots-Tag: noindex, nofollow
"""


@dataclass(frozen=True)
class Snapshot:
    meta: dict[str, Any]
    daily: list[dict[str, Any]]
    boards: list[dict[str, Any]]
    skills: list[dict[str, Any]]
    companies: list[dict[str, Any]]
    pay_growth: list[dict[str, Any]] | None = None  # None: a Gold from before jobs_pay_growth existed


def _rows(con: Any, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    cursor = con.execute(sql, params or [])
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def load_snapshot(database: Path) -> Snapshot:
    import duckdb  # type: ignore

    con = duckdb.connect(str(database), read_only=True)
    try:
        meta = _rows(con, "select gold_run_id, silver_run_id, as_of_date, max_seen_at from gold_meta")[0]
        as_of = meta["as_of_date"]
        daily = (
            _rows(
                con,
                "select posted_date, board, postings from jobs_postings_daily "
                "where posted_date > ? and posted_date <= ? order by posted_date, board",
                [as_of - timedelta(days=DAILY_WINDOW_DAYS), as_of],
            )
            if as_of
            else []
        )
        boards = _rows(
            con,
            "select board, postings_total, postings_7d, companies, last_posted_date, last_seen_at "
            "from jobs_board_health order by postings_total desc, board",
        )
        skills = _rows(
            con, "select posted_week, tag, postings, demand_rank from jobs_skills_demand order by posted_week, demand_rank, tag"
        )
        companies = _rows(
            con,
            "select company, postings_30d, postings_total, boards, last_posted_date "
            "from jobs_company_hiring order by postings_30d desc, postings_total desc, company_key",
        )
        has_pay_growth = (con.execute(
            "select count(*) from information_schema.tables where table_name = 'jobs_pay_growth'"
        ).fetchone() or (0,))[0]
        pay_growth = (
            _rows(
                con,
                "select role_family, postings_28d, postings_prev_28d, open_to_thailand_28d, with_salary, salary_p50 "
                "from jobs_pay_growth order by role_family",
            )
            if has_pay_growth
            else None
        )
    finally:
        con.close()
    return Snapshot(meta, daily, boards, skills, companies, pay_growth)


# ---------------------------------------------------------------- rendering


def _fmt_int(value: Any) -> str:
    return f"{int(value or 0):,}"


def _fmt_date(value: Any) -> str:
    return value.isoformat() if isinstance(value, date) else "—"


def _fmt_time(value: Any) -> str:
    return value.strftime("%Y-%m-%d %H:%M") if value is not None else "—"


def _nice_step(raw: float) -> int:
    """Smallest whole 1, 2, 2.5 or 5 × 10^n step that is at least ``raw`` (minimum 1)."""
    magnitude = 1
    while True:
        for factor in (1, 2, 2.5, 5):
            step = factor * magnitude
            if step == int(step) and step >= raw:
                return int(step)
        magnitude *= 10


def _bar_cell(value: float, maximum: float) -> str:
    width = 0.0 if maximum <= 0 else round(100.0 * value / maximum, 2)
    return (
        '<td class="barcell" aria-hidden="true"><svg viewBox="0 0 100 10" preserveAspectRatio="none" '
        f'focusable="false"><rect x="0" y="0" width="{width}" height="10"/></svg></td>'
    )


def _table(
    table_id: str, caption: str, head: list[tuple[str, bool]], rows: list[str], label: str, *, tall: bool = False
) -> str:
    cols = "".join(
        f'<th scope="col"{" class=\"num\"" if numeric else ""}>{escape(name)}</th>' for name, numeric in head
    )
    return (
        f'<div class="table-wrap{" tall" if tall else ""}" tabindex="0" role="region" aria-label="{escape(label)}">'
        f'<table id="{table_id}"><caption>{escape(caption)}</caption>'
        f"<thead><tr>{cols}</tr></thead><tbody>{''.join(rows)}</tbody></table></div>"
    )


def _page(title: str, path: str, body: str, meta: dict[str, Any]) -> str:
    links = "".join(
        f'<li><a href="{href}"{" aria-current=\"page\"" if href == path else ""}>{escape(name)}</a></li>'
        for href, name in NAV
    )
    styles = "".join(f'<link rel="stylesheet" href="{href}">' for href in STYLESHEETS)
    return (
        '<!doctype html>\n<html lang="en">\n<head>\n<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        '<meta name="robots" content="noindex, nofollow">\n'
        f"<title>{escape(title)} · {SITE_NAME}</title>\n{styles}\n</head>\n<body>\n"
        '<a class="skip-link" href="#main">Skip to content</a>\n'
        f'<header><div class="bar"><a class="brand" href="/">{SITE_NAME}</a>'
        f'<nav aria-label="Main"><ul>{links}</ul></nav></div></header>\n'
        f'<main id="main" tabindex="-1">\n{body}\n</main>\n'
        f"<footer>Gold run {escape(str(meta['gold_run_id']))} (Silver {escape(str(meta['silver_run_id']))}). "
        "Built only from the jobs Gold marts on the R2 lake.</footer>\n"
        "</body>\n</html>\n"
    )


def _daily_chart(snapshot: Snapshot) -> tuple[str, int]:
    as_of = snapshot.meta["as_of_date"]
    if not snapshot.daily or as_of is None:
        return "<p>No postings in the last 90 days.</p>", 0
    totals: dict[str, int] = {}
    for row in snapshot.daily:
        totals[row["board"]] = totals.get(row["board"], 0) + int(row["postings"])
    ranked = sorted(totals, key=lambda board: (-totals[board], board))
    series = {board: f"s{i}" for i, board in enumerate(ranked[:SERIES_COLORS])}
    days = [as_of - timedelta(days=offset) for offset in range(DAILY_WINDOW_DAYS - 1, -1, -1)]
    stacks: dict[date, list[tuple[str, int]]] = {day: [] for day in days}
    for row in snapshot.daily:
        stacks[row["posted_date"]].append((series.get(row["board"], "s6"), int(row["postings"])))
    highest = max(sum(value for _, value in stack) for stack in stacks.values())
    tick_step = _nice_step(highest / 5)
    ticks = max(1, -(-highest // tick_step))  # the axis ends on the first tick at or above the data
    peak = tick_step * ticks

    width, height, left, bottom, top = 900, 260, 40, 24, 8
    plot_h = height - bottom - top
    step = (width - left) / len(days)
    parts = []
    for tick in range(ticks + 1):
        value = tick_step * tick
        y = top + plot_h - plot_h * value / peak
        parts.append(f'<line class="grid" x1="{left}" x2="{width}" y1="{y:.1f}" y2="{y:.1f}"/>')
        parts.append(f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end">{value}</text>')
    for i, day in enumerate(days):
        x = left + i * step
        y = top + plot_h
        order = {f"s{k}": k for k in range(SERIES_COLORS + 1)}
        for css, value in sorted(stacks[day], key=lambda item: order[item[0]]):
            h = plot_h * value / peak
            y -= h
            parts.append(
                f'<rect class="{css}" x="{x + 0.5:.1f}" y="{y:.1f}" width="{max(step - 1, 0.5):.1f}" height="{h:.1f}"/>'
            )
        # Month starts, plus the first day; none so close to the right edge it would clip.
        if (day.day == 1 or i == 0) and x < width - 60:
            parts.append(f'<text x="{x:.1f}" y="{height - 6}">{day.strftime("%b %d")}</text>')
    legend = "".join(
        f'<li><svg viewBox="0 0 10 10" aria-hidden="true" focusable="false"><rect class="{css}" width="10" height="10"/></svg>'
        f"{escape(str(board))}</li>"
        for board, css in series.items()
    )
    if len(ranked) > SERIES_COLORS:
        legend += (
            '<li><svg viewBox="0 0 10 10" aria-hidden="true" focusable="false"><rect class="s6" width="10" height="10"/></svg>'
            "Other boards</li>"
        )
    total = sum(totals.values())
    svg = (
        '<div class="chart-wrap" tabindex="0" role="region" aria-label="Postings per day chart, scrolls sideways">'
        f'<svg class="chart" viewBox="0 0 {width} {height}" role="img" aria-labelledby="daily-title daily-desc">'
        f'<title id="daily-title">Postings per day by board, {_fmt_date(days[0])} to {_fmt_date(as_of)}</title>'
        f'<desc id="daily-desc">{total} postings over {DAILY_WINDOW_DAYS} days; the table below lists each board.</desc>'
        f"{''.join(parts)}</svg></div>"
    )
    rows = [
        f"<tr><th scope=\"row\">{escape(str(board))}</th><td class=\"num\">{_fmt_int(totals[board])}</td></tr>"
        for board in ranked
    ]
    table = _table(
        "daily-boards",
        f"Postings per board, last {DAILY_WINDOW_DAYS} days",
        [("Board", False), ("Postings", True)],
        rows,
        "Postings per board, last 90 days",
    )
    return f'<ul class="legend">{legend}</ul>{svg}{table}', total


KPI_LABELS = {
    "postings": "Postings",
    "postings_90d": f"Posted in the last {DAILY_WINDOW_DAYS} days",
    "postings_7d": "Posted in the last 7 days",
    "boards": "Boards",
    "companies": "Companies",
}


def overview_kpis(snapshot: Snapshot) -> dict[str, int]:
    """The overview tiles. The Preset parity check (preset_parity.py) compares these too."""
    return {
        "postings": sum(int(row["postings_total"]) for row in snapshot.boards),
        "postings_90d": sum(int(row["postings"]) for row in snapshot.daily),
        "postings_7d": sum(int(row["postings_7d"]) for row in snapshot.boards),
        "boards": len(snapshot.boards),
        "companies": len(snapshot.companies),
    }


def skills_last_week(snapshot: Snapshot) -> tuple[date | None, list[dict[str, Any]]]:
    """The last complete week (Monday start) and its top 20 tags, as the skills page shows them."""
    as_of = snapshot.meta["as_of_date"]
    if as_of is None:
        return None, []
    last_week = as_of - timedelta(days=as_of.weekday() + 7)
    return last_week, [row for row in snapshot.skills if row["posted_week"] == last_week][:20]


def render_overview(snapshot: Snapshot) -> str:
    meta = snapshot.meta
    chart, _ = _daily_chart(snapshot)
    tiles = "".join(
        f'<div class="kpi"><dt>{escape(label)}</dt><dd data-kpi="{key}">{_fmt_int(value)}</dd></div>'
        for key, label, value in ((key, KPI_LABELS[key], value) for key, value in overview_kpis(snapshot).items())
    )
    body = (
        "<h1>Jobs overview</h1>"
        f'<p class="lede">Data as of {_fmt_date(meta["as_of_date"])} (newest capture '
        f"{_fmt_time(meta['max_seen_at'])} UTC). Windows end on that date, not today.</p>"
        f'<dl class="kpis">{tiles}</dl>'
        f"<h2>Postings per day, last {DAILY_WINDOW_DAYS} days</h2>{chart}"
    )
    return _page("Overview", "/", body, meta)


def _board_status(row: dict[str, Any], as_of: date | None) -> tuple[str, str]:
    last = row["last_posted_date"]
    if last is None:
        return "No posted date", "status-none"
    if as_of is not None and last < as_of - timedelta(days=QUIET_DAYS):
        return f"Quiet {QUIET_DAYS}+ days", "status-quiet"
    return "Active", ""


def render_boards(snapshot: Snapshot) -> str:
    as_of = snapshot.meta["as_of_date"]
    peak = max((int(row["postings_total"]) for row in snapshot.boards), default=0)
    rows = []
    for row in snapshot.boards:
        status, css = _board_status(row, as_of)
        rows.append(
            f"<tr><th scope=\"row\">{escape(str(row['board']))}</th>"
            f'<td{f" class={chr(34)}{css}{chr(34)}" if css else ""}>{escape(status)}</td>'
            f"<td class=\"num\">{_fmt_int(row['postings_total'])}</td>{_bar_cell(int(row['postings_total']), peak)}"
            f"<td class=\"num\">{_fmt_int(row['postings_7d'])}</td>"
            f"<td class=\"num\">{_fmt_int(row['companies'])}</td>"
            f"<td>{_fmt_date(row['last_posted_date'])}</td><td>{_fmt_time(row['last_seen_at'])}</td></tr>"
        )
    table = _table(
        "boards",
        "Job boards by postings",
        [("Board", False), ("Status", False), ("Postings", True), ("Share", False), ("Last 7 days", True),
         ("Companies", True), ("Last posted", False), ("Last seen (UTC)", False)],
        rows,
        "Job boards table",
    )
    body = (
        "<h1>Boards</h1>"
        f'<p class="lede">A board is <strong>quiet</strong> when its newest posting is more than {QUIET_DAYS} days '
        "older than the newest capture. “Last seen” is when the scraper last captured a posting from it.</p>"
        f"{table if rows else '<p>No boards in this snapshot.</p>'}"
    )
    return _page("Boards", "/boards/", body, snapshot.meta)


def render_skills(snapshot: Snapshot) -> str:
    as_of = snapshot.meta["as_of_date"]
    body = ["<h1>Skills demand</h1>",
            '<p class="lede">Tags as the job boards list them, each counted once per posting. '
            "Weeks start on Monday; the week in progress is left out.</p>"]
    if as_of is None or not snapshot.skills:
        body.append("<p>No tags in this snapshot.</p>")
        return _page("Skills", "/skills/", "".join(body), snapshot.meta)
    last_week, top = skills_last_week(snapshot)
    assert last_week is not None
    first_of_4 = last_week - timedelta(days=21)

    peak = max((int(row["postings"]) for row in top), default=0)
    rows = [
        f"<tr><td class=\"num\">{int(row['demand_rank'])}</td><th scope=\"row\">{escape(str(row['tag']))}</th>"
        f"<td class=\"num\">{_fmt_int(row['postings'])}</td>{_bar_cell(int(row['postings']), peak)}</tr>"
        for row in top
    ]
    body.append(f"<h2>Week of {last_week.isoformat()}: top 20 tags</h2>")
    body.append(
        _table("skills-week", f"Top tags, week of {last_week.isoformat()}",
               [("Rank", True), ("Tag", False), ("Postings", True), ("Share", False)], rows, "Top tags this week")
        if rows else "<p>No tags in that week.</p>"
    )

    # Gold keeps each week's top 50 tags only, so weeks are never summed: a
    # missing week means "not in that week's top 50", not zero postings.
    weeks = [first_of_4 + timedelta(days=7 * i) for i in range(4)]
    counts = {
        (row["posted_week"], row["tag"]): int(row["postings"])
        for row in snapshot.skills
        if first_of_4 <= row["posted_week"] <= last_week
    }
    rows4 = []
    for row in top:
        cells = "".join(
            f'<td class="num">{_fmt_int(counts[(week, row["tag"])]) if (week, row["tag"]) in counts else "—"}</td>'
            for week in weeks
        )
        rows4.append(f"<tr><th scope=\"row\">{escape(str(row['tag']))}</th>{cells}</tr>")
    body.append("<h2>The same tags over the last 4 complete weeks</h2>")
    body.append(
        '<p class="muted">Postings per week starting on the date shown. “—” means the tag was not in '
        "that week’s top 50, so its count is not in the Gold mart.</p>"
    )
    body.append(
        _table("skills-4w", "This week's top 20 tags, postings per week",
               [("Tag", False), *((week.isoformat(), True) for week in weeks)],
               rows4, "Top tags per week")
        if rows4 else "<p>No tags in those weeks.</p>"
    )
    return _page("Skills", "/skills/", "".join(body), snapshot.meta)


def render_companies(snapshot: Snapshot) -> str:
    rows = [
        f"<tr><th scope=\"row\">{escape(str(row['company']))}</th>"
        f"<td class=\"num\">{_fmt_int(row['postings_30d'])}</td><td class=\"num\">{_fmt_int(row['postings_total'])}</td>"
        f"<td>{escape(', '.join(str(board) for board in (row['boards'] or [])))}</td>"
        f"<td>{_fmt_date(row['last_posted_date'])}</td></tr>"
        for row in snapshot.companies
    ]
    count = len(rows)
    body = (
        "<h1>Companies hiring</h1>"
        '<p class="lede">Companies by postings in the 30 days ending on the newest capture date.</p>'
        '<form class="filter" data-filter hidden role="search">'
        '<label for="company-filter">Filter companies</label>'
        '<input id="company-filter" type="search" autocomplete="off" aria-describedby="filter-status">'
        f'<p id="filter-status" class="muted" aria-live="polite">{count} of {count} companies</p></form>'
        + (
            _table("companies", f"{count} companies",
                   [("Company", False), ("Last 30 days", True), ("All postings", True), ("Boards", False),
                    ("Last posted", False)], rows, "Companies table", tall=True)
            if rows else "<p>No companies in this snapshot.</p>"
        )
        + '<script src="/assets/filter.js" defer></script>'
    )
    return _page("Companies", "/companies/", body, snapshot.meta)


def _growth(now: int, before: int) -> float | None:
    return None if before < GROWTH_MIN_PREV else 100.0 * (now - before) / before


def _relative(growth: float | None, overall: float | None) -> float | None:
    """Growth against all postings: 0 grows as fast as the boards as a whole (the family keeps its share)."""
    if growth is None or overall is None or overall <= -100:
        return None
    return 100.0 * ((100 + growth) / (100 + overall) - 1)


def pay_growth_points(snapshot: Snapshot) -> tuple[float | None, list[dict[str, Any]]]:
    """Growth of all postings, and the families the chart plots (named, past both floors), by family name.

    A point's ``growth`` is relative to all postings: board volume swings (a scraper fix, a board going quiet,
    older postings dropping off the boards) move every family alike and cancel out.
    """
    rows = snapshot.pay_growth or []
    overall = _growth(sum(int(r["postings_28d"]) for r in rows), sum(int(r["postings_prev_28d"]) for r in rows))
    points = []
    for row in rows:
        growth = _relative(_growth(int(row["postings_28d"]), int(row["postings_prev_28d"])), overall)
        if row["role_family"] == "other" or growth is None or int(row["with_salary"]) < SALARY_MIN:
            continue
        recent = int(row["postings_28d"])
        points.append({
            "family": str(row["role_family"]),
            "growth": growth,
            "salary": float(row["salary_p50"]),
            "open": recent > 0 and int(row["open_to_thailand_28d"]) / recent >= OPEN_SHARE,
        })
    return overall, points


def _fmt_pct(value: float | None) -> str:
    return "—" if value is None else f"{value:+.0f}%"


def _fmt_usd(value: Any) -> str:
    return "—" if value is None else f"${float(value) / 1000:,.0f}K"


def _pay_growth_chart(overall: float | None, points: list[dict[str, Any]]) -> str:
    width, height, left, right, top, bottom = 900, 520, 64, 24, 28, 44
    plot_w, plot_h = width - left - right, height - top - bottom
    xs = [p["growth"] for p in points] + [0.0]
    x_step = _nice_step((max(xs) - min(xs)) / 6 or 1)
    x_lo = x_step * ((min(xs) // x_step) - (1 if min(xs) % x_step == 0 else 0))
    x_hi = x_step * (-(-max(xs) // x_step) + (1 if max(xs) % x_step == 0 else 0))
    ys = [p["salary"] for p in points]
    y_step = max(_nice_step((max(ys) - min(ys)) / 5 or 10000), 5000)  # labels are whole $K
    y_lo = y_step * (min(ys) // y_step - 1)
    y_hi = y_step * (-(-max(ys) // y_step) + 1)

    def x_of(value: float) -> float:
        return left + plot_w * (value - x_lo) / (x_hi - x_lo)

    def y_of(value: float) -> float:
        return top + plot_h - plot_h * (value - y_lo) / (y_hi - y_lo)

    parts = []
    value = x_lo
    while value <= x_hi:
        x = x_of(value)
        parts.append(f'<line class="grid" x1="{x:.1f}" x2="{x:.1f}" y1="{top}" y2="{top + plot_h}"/>')
        parts.append(f'<text x="{x:.1f}" y="{height - 22}" text-anchor="middle">{value:+.0f}%</text>')
        value += x_step
    value = y_lo
    while value <= y_hi:
        y = y_of(value)
        parts.append(f'<line class="grid" x1="{left}" x2="{width - right}" y1="{y:.1f}" y2="{y:.1f}"/>')
        parts.append(f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end">{_fmt_usd(value)}</text>')
        value += y_step
    mid_pay = sorted(ys)[len(ys) // 2] if len(ys) % 2 else sum(sorted(ys)[len(ys) // 2 - 1:len(ys) // 2 + 1]) / 2
    parts.append(f'<line class="ref" x1="{x_of(0):.1f}" x2="{x_of(0):.1f}" y1="{top}" y2="{top + plot_h}"/>')
    parts.append(
        f'<text class="ref-label" x="{x_of(0) + 4:.1f}" y="{top + plot_h - 6}">All postings ({_fmt_pct(overall)})</text>'
    )
    parts.append(
        f'<line class="ref" x1="{left}" x2="{width - right}" y1="{y_of(mid_pay):.1f}" y2="{y_of(mid_pay):.1f}"/>'
    )
    parts.append(
        f'<text class="ref-label" x="{left + 4}" y="{y_of(mid_pay) + 16:.1f}">Median of families {_fmt_usd(mid_pay)}</text>'
    )
    corners = (
        (left + 6, top + 14, "start", "High pay · losing share"),
        (width - right - 6, top + 14, "end", "High pay · gaining share"),
        (left + 6, top + plot_h - 22, "start", "Lower pay · losing share"),
        (width - right - 6, top + plot_h - 22, "end", "Lower pay · gaining share"),
    )
    parts += [f'<text class="corner" x="{x}" y="{y}" text-anchor="{anchor}">{label}</text>' for x, y, anchor, label in corners]
    # Labels: right of the dot (left near the right edge); a label that would overlap one already placed tries
    # the other side, then moves down until it is clear. Widths are estimated (no font metrics server side).
    # Dots that would sit on top of each other (within 12px) are nudged right in turn, so every family shows.
    spots: dict[str, tuple[float, float]] = {}
    for point in sorted(points, key=lambda p: (p["growth"], -p["salary"], p["family"])):
        x, y = x_of(point["growth"]), y_of(point["salary"])
        while any(abs(x - sx) < 12 and abs(y - sy) < 12 for sx, sy in spots.values()):
            x += 14
        spots[point["family"]] = (x, y)
    # Every dot is an obstacle from the start, so no label is drawn over another family's dot.
    placed: list[tuple[float, float, float, float]] = [(x - 9, y - 9, x + 9, y + 9) for x, y in spots.values()]
    # So are the reference and corner labels drawn above (text bottom-left at x, y; estimated widths).
    for x0, y0, text, size in (
        (left + 4, y_of(mid_pay) + 16, f"Median of families {_fmt_usd(mid_pay)}", 7.0),
        (x_of(0) + 4, top + plot_h - 6, f"All postings ({_fmt_pct(overall)})", 7.0),
        *((cx if anchor == "start" else cx - 8.5 * len(label), cy, label, 8.5) for cx, cy, anchor, label in corners),
    ):
        placed.append((x0, y0 - 13, x0 + size * len(text), y0 + 3))

    def clear(box: tuple[float, float, float, float]) -> bool:
        if box[0] < left or box[2] > width - right or box[1] < top or box[3] > top + plot_h:
            return False
        return all(box[2] <= b[0] or box[0] >= b[2] or box[3] <= b[1] or box[1] >= b[3] for b in placed)

    unlabelled: list[str] = []
    for point in sorted(points, key=lambda p: (-p["salary"], p["growth"], p["family"])):
        x, y = spots[point["family"]]
        detail = f'{_fmt_usd(point["salary"])} · {_fmt_pct(point["growth"])}'
        label_w = max(8.5 * len(point["family"]), 7.0 * len(detail))
        first = "end" if x > width - right - 160 else "start"
        sides = [first, "start" if first == "end" else "end"]

        def box(side: str, dy: float) -> tuple[float, float, float, float]:
            x0 = x + 11 if side == "start" else x - 11 - label_w
            return (x0, y - 14 + dy, x0 + label_w, y + 16 + dy)

        found = None
        for shift in range(12):
            candidates = [(s, 30.0 * shift) for s in sides] + ([(s, -30.0 * shift) for s in sides] if shift else [])
            found = next((c for c in candidates if clear(box(*c))), None)
            if found:
                break
        tip = f"<title>{escape(point['family'])}: {detail}</title>"
        # Open to Thailand: a diamond as well as green, so the state does not rest on colour alone.
        if point["open"]:
            parts.append(
                f'<path class="dot open" d="M{x:.1f} {y - 9:.1f}L{x + 9:.1f} {y:.1f}L{x:.1f} {y + 9:.1f}'
                f'L{x - 9:.1f} {y:.1f}Z">{tip}</path>'
            )
        else:
            parts.append(f'<circle class="dot" cx="{x:.1f}" cy="{y:.1f}" r="7">{tip}</circle>')
        if found is None:
            unlabelled.append(point["family"])
            continue
        side, dy = found
        placed.append(box(side, dy))
        tx = x + (11 if side == "start" else -11)
        if dy:
            parts.append(f'<line class="leader" x1="{x:.1f}" y1="{y:.1f}" x2="{tx:.1f}" y2="{y + dy:.1f}"/>')
        parts.append(
            f'<text class="dot-label" x="{tx:.1f}" y="{y - 2 + dy:.1f}" text-anchor="{side}">'
            f'{escape(point["family"])}</text>'
            f'<text x="{tx:.1f}" y="{y + 12 + dy:.1f}" text-anchor="{side}">{detail}</text>'
        )
    parts.append(f'<text x="{left + plot_w / 2:.1f}" y="{height - 4}" text-anchor="middle">'
                 "Growth against all postings: last 28 days vs the 28 before</text>")
    return (
        '<div class="chart-wrap" tabindex="0" role="region" aria-label="Pay and growth chart, scrolls sideways">'
        f'<svg class="chart scatter" viewBox="0 0 {width} {height}" role="img" aria-labelledby="pg-title pg-desc">'
        '<title id="pg-title">Median advertised salary against growth in postings, per role family</title>'
        f'<desc id="pg-desc">{len(points)} role families; the table below lists every family and its numbers.</desc>'
        f"{''.join(parts)}</svg></div>"
        + (
            f'<p class="muted">No room for the label of {escape(", ".join(sorted(unlabelled)))} on the chart; '
            "the table lists every family.</p>"
            if unlabelled else ""
        )
    )


def render_pay_growth(snapshot: Snapshot) -> str:
    as_of = snapshot.meta["as_of_date"]
    body = [
        "<h1>Pay × growth</h1>",
        f'<p class="lede">Role families, read from job titles, in postings up to {_fmt_date(as_of)}.</p>'
        '<ul class="notes">'
        "<li><strong>Up</strong>: higher median advertised salary, over the last 56 days.</li>"
        "<li><strong>Right</strong>: postings growing faster than all postings, last 28 days against the 28 "
        "before. 0% keeps its share.</li>"
        "<li><strong>Green diamond</strong>: 10% or more of recent postings are open to someone in Thailand.</li>"
        "</ul>",
    ]
    if snapshot.pay_growth is None:
        body.append("<p>This Gold run has no pay × growth mart yet; the next run adds it.</p>")
        return _page("Pay × growth", "/pay-growth/", "".join(body), snapshot.meta)
    overall, points = pay_growth_points(snapshot)
    if len(points) >= 2:
        body.append('<p class="muted chart-hint">Swipe the chart sideways to see all of it.</p>')
        body.append(_pay_growth_chart(overall, points))
        body.append(
            '<ul class="legend"><li><svg viewBox="0 0 10 10" aria-hidden="true" focusable="false">'
            '<path class="dot open" d="M5 0L10 5L5 10L0 5Z"/></svg>Diamond: 10%+ open to Thailand</li>'
            '<li><svg viewBox="0 0 10 10" aria-hidden="true" focusable="false"><circle class="dot" cx="5" cy="5" r="5"/>'
            "</svg>Circle: under 10% confirmed open to Thailand</li></ul>"
        )
    else:
        body.append("<p>Too few role families pass the floors to draw the chart; the table lists them all.</p>")
    rows = []
    for row in snapshot.pay_growth:
        recent = int(row["postings_28d"])
        growth = _growth(recent, int(row["postings_prev_28d"]))
        relative = _relative(growth, overall)
        salary = row["salary_p50"] if int(row["with_salary"]) >= SALARY_MIN else None
        share = f"{100 * int(row['open_to_thailand_28d']) / recent:.0f}%" if recent else "—"
        rows.append(
            f"<tr><th scope=\"row\">{escape(str(row['role_family']))}</th>"
            f"<td class=\"num\">{_fmt_usd(salary)}</td><td class=\"num\">{_fmt_int(row['with_salary'])}</td>"
            f"<td class=\"num\">{_fmt_pct(relative)}</td><td class=\"num\">{_fmt_pct(growth)}</td>"
            f"<td class=\"num\">{_fmt_int(recent)}</td>"
            f"<td class=\"num\">{_fmt_int(row['postings_prev_28d'])}</td><td class=\"num\">{share}</td></tr>"
        )
    body.append(
        _table(
            "pay-growth", "Role families: median salary and growth in postings",
            [("Role family", False), ("Median salary", True), ("Salaries", True), ("Vs all postings", True),
             ("Growth", True),
             ("Last 28 days", True), ("28 days before", True), ("Open to Thailand", True)],
            rows, "Pay and growth table",
        )
        if rows else "<p>No postings in the last 56 days.</p>"
    )
    body.append(
        '<ul class="notes muted">'
        f"<li>“—”: growth needs {GROWTH_MIN_PREV}+ postings in the earlier 28 days; a median needs "
        f"{SALARY_MIN}+ salaries.</li>"
        "<li>Salaries are annual USD on mostly US-restricted postings: a USD market reference, not Thai pay.</li>"
        f"<li>Raw growth mostly follows how many postings the boards carry, all postings {_fmt_pct(overall)}, "
        "so the chart compares each family with all postings. It is 4 weeks of board postings, "
        "not a long-term projection.</li></ul>"
    )
    return _page("Pay × growth", "/pay-growth/", "".join(body), snapshot.meta)


def render_not_found(snapshot: Snapshot) -> str:
    body = '<h1>Page not found</h1><p>That page does not exist. <a href="/">Back to the overview</a>.</p>'
    return _page("Page not found", "", body, snapshot.meta)


def build_site(database: Path, out_dir: Path) -> dict[str, Any]:
    snapshot = load_snapshot(database)
    pages = {
        "index.html": render_overview(snapshot),
        "boards/index.html": render_boards(snapshot),
        "skills/index.html": render_skills(snapshot),
        "companies/index.html": render_companies(snapshot),
        "pay-growth/index.html": render_pay_growth(snapshot),
        "404.html": render_not_found(snapshot),
    }
    if out_dir.exists():
        shutil.rmtree(out_dir)
    for relative, html in pages.items():
        target = out_dir / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(html, encoding="utf-8")
    shutil.copytree(ASSETS, out_dir / "assets")
    (out_dir / "_headers").write_text(HEADERS, encoding="utf-8")
    return {
        "gold_run_id": snapshot.meta["gold_run_id"],
        "pages": len(pages),
        "out_dir": str(out_dir),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()
    try:
        result = build_site(args.database, args.out)
    except Exception as exc:  # noqa: BLE001 - concise fail-closed CLI boundary
        print(json.dumps({"status": "failed", "error": type(exc).__name__}))
        return 2
    print(json.dumps({"status": "success", **result}, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
