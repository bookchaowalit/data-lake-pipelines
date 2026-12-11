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
import re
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
    ("/pay-growth/", "Pay × growth"), ("/thai-pay-growth/", "Thai pay × growth"),
]
STYLESHEETS = ["/assets/design-floor/tokens.css", "/assets/app-theme.css", "/assets/site.css"]
DAILY_WINDOW_DAYS = 90
QUIET_DAYS = 14
GROWTH_MIN_PREV = 20  # a family needs this many postings in the earlier 28 days to get a growth figure
SALARY_MIN = 10  # and this many salaries to get a median on the pay × growth chart
OPEN_SHARE = 0.10  # dots of families with at least this share of recent postings open to Thailand are green
THAI_MIN_PREV_K = 50  # an industry needs this many thousand employed in the earlier 4 quarters to be plotted
# Short chart labels for the NSO industry names (the table shows the full name); others keep the full name.
THAI_SHORT = {
    "การก่อสร้าง": "ก่อสร้าง",
    "การขนส่ง และสถานที่เก็บสินค้า": "ขนส่ง/คลังสินค้า",
    "การขายส่ง และการขายปลีก การซ่อมยานยนต์": "ค้าส่ง/ค้าปลีก",
    "การจัดหาน้ำ การจัดการและการบำบัดน้ำเสียของเสีย และสิ่งปฏิกูล": "น้ำ/ของเสีย",
    "การทำเหมืองแร่ และเหมืองหิน": "เหมืองแร่",
    "การบริหารราชการ การป้องกันประเทศ การประกันสังคม": "ราชการ/กลาโหม",
    "การผลิต": "การผลิต",
    "การศึกษา": "การศึกษา",
    "กิจกรรมการจ้างงานในครัวเรือนส่วนบุคคล การผลิตสินค้าและบริการที่ทำขึ้นเองเพื่อใช้ในครัวเรือน": "งานในครัวเรือน",
    "กิจกรรมการบริหารและการบริการสนับสนุน": "บริการสนับสนุน",
    "กิจกรรมขององค์การระหว่างประเทศ": "องค์การระหว่างประเทศ",
    "กิจกรรมด้านสุขภาพและงานสังคมสงเคราะห์": "สุขภาพ/สังคมสงเคราะห์",
    "กิจกรรมทางการเงินและการประกันภัย": "การเงิน/ประกันภัย",
    "กิจกรรมทางวิชาชีพ วิทยาศาสตร์ และเทคนิค": "วิชาชีพ/วิทยาศาสตร์",
    "กิจกรรมบริการด้านอื่นๆ": "บริการอื่นๆ",
    "กิจกรรมอสังหาริมทรัพย์": "อสังหาริมทรัพย์",
    "ข้อมูลข่าวสารและการสื่อสาร": "ไอที/สื่อสาร",
    "ที่พักแรมและบริการด้านอาหาร": "โรงแรม/อาหาร",
    "ศิลปะ ความบันเทิง และนันทนาการ": "บันเทิง/นันทนาการ",
    "เกษตรกรรม การป่าไม้ และการประมง": "เกษตร/ประมง",
    "ไฟฟ้า ก๊าซ ไอน้ำและระบบปรับอากาศ": "ไฟฟ้า/ก๊าซ",
}
SERIES_COLORS = 6  # boards beyond the top 6 in the window share "Other" (.s6)
HEADERS = """/*
  Content-Security-Policy: default-src 'none'; style-src 'self'; font-src 'self'; script-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'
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
    thai_pay_growth: list[dict[str, Any]] | None = None  # None: a Gold from before jobs_thai_pay_growth existed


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
        def has(table: str) -> bool:
            return bool((con.execute(
                "select count(*) from information_schema.tables where table_name = ?", [table]
            ).fetchone() or (0,))[0])

        has_pay_growth = has("jobs_pay_growth")
        pay_growth = (
            _rows(
                con,
                "select role_family, postings_28d, postings_prev_28d, open_to_thailand_28d, with_salary, salary_p50 "
                "from jobs_pay_growth order by role_family",
            )
            if has_pay_growth
            else None
        )
        thai_pay_growth = (
            _rows(
                con,
                "select as_of_year, as_of_quarter, industry, employed_k_4q, employed_k_prev_4q, quarters_4q, "
                "quarters_prev_4q, wage_baht, wage_year, wage_quarter from jobs_thai_pay_growth order by industry",
            )
            if has("jobs_thai_pay_growth")
            else None
        )
    finally:
        con.close()
    return Snapshot(meta, daily, boards, skills, companies, pay_growth, thai_pay_growth)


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


THAI_RUN = re.compile(r"[\u0e00-\u0e7f]+(?: [\u0e00-\u0e7f]+)*")


def _mark_thai(fragment: str) -> str:
    """Give Thai text its own language (WCAG 3.1.2): a span in HTML text, lang on an SVG <text>; SVG <title>/<desc> are plain text and stay as they are.

    The pages are English with Thai data (industry names, the baht sign, survey periods), so html stays lang="en".
    """
    parts = re.split(r"(<[^>]*>)", fragment)
    for i, part in enumerate(parts):
        if part.startswith("<"):
            if re.match(r"<text[\s>]", part) and i + 1 < len(parts) and THAI_RUN.search(parts[i + 1]):
                parts[i] = part[:-1] + ' lang="th">'
        elif part.strip() and not parts[i - 1].startswith(("<text", "<title", "<desc")):
            parts[i] = THAI_RUN.sub(lambda m: f'<span lang="th">{m.group(0)}</span>', part)
    return "".join(parts)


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
        f'<main id="main" tabindex="-1">\n{_mark_thai(body)}\n</main>\n'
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


def _glyphs(text: str) -> int:
    """Characters that take width: Thai vowel and tone marks above or below a letter take none."""
    return sum(1 for ch in text if not ("\u0e31" == ch or "\u0e34" <= ch <= "\u0e3a" or "\u0e47" <= ch <= "\u0e4e"))


def _fmt_usd(value: Any) -> str:
    return "—" if value is None else f"${float(value) / 1000:,.0f}K"


@dataclass(frozen=True)
class QuadrantText:
    """What a pay × growth chart says: money format, axis step floor and every label."""

    money: Any  # value -> label text
    min_step: int
    whole: str  # the reference group, as in "All postings (+5%)"
    mid: str  # as in "Median of families $120K"
    share: str  # corner wording: "gaining share" / "losing share" (of this)
    x_caption: str
    title: str
    unit: str  # plural noun for the description, "role families"
    noun: str  # what the table lists, "family"
    pct: Any = None  # growth label format; None: whole percent
    height: int = 520
    max_shift: int = 12  # how many 30px steps a label may move from its dot before it is left off the chart


US_TEXT = QuadrantText(
    money=lambda v: _fmt_usd(v), min_step=5000, whole="All postings", mid="Median of families", share="share",
    x_caption="Growth against all postings: last 28 days vs the 28 before",
    title="Median advertised salary against growth in postings, per role family",
    unit="role families", noun="family",
)


def _pay_growth_chart(overall: float | None, points: list[dict[str, Any]], words: QuadrantText = US_TEXT) -> str:
    pct = words.pct or _fmt_pct
    width, height, left, right, top, bottom = 900, words.height, 64, 24, 28, 44
    plot_w, plot_h = width - left - right, height - top - bottom
    xs = [p["growth"] for p in points] + [0.0]
    x_step = _nice_step((max(xs) - min(xs)) / 6 or 1)
    x_lo = x_step * ((min(xs) // x_step) - (1 if min(xs) % x_step == 0 else 0))
    x_hi = x_step * (-(-max(xs) // x_step) + (1 if max(xs) % x_step == 0 else 0))
    ys = [p["salary"] for p in points]
    y_step = max(_nice_step((max(ys) - min(ys)) / 5 or 10000), words.min_step)  # labels are whole thousands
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
        parts.append(f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end">{words.money(value)}</text>')
        value += y_step
    mid_pay = sorted(ys)[len(ys) // 2] if len(ys) % 2 else sum(sorted(ys)[len(ys) // 2 - 1:len(ys) // 2 + 1]) / 2
    parts.append(f'<line class="ref" x1="{x_of(0):.1f}" x2="{x_of(0):.1f}" y1="{top}" y2="{top + plot_h}"/>')
    parts.append(
        f'<text class="ref-label" x="{x_of(0) + 4:.1f}" y="{top + plot_h - 6}">{words.whole} ({pct(overall)})</text>'
    )
    parts.append(
        f'<line class="ref" x1="{left}" x2="{width - right}" y1="{y_of(mid_pay):.1f}" y2="{y_of(mid_pay):.1f}"/>'
    )
    parts.append(
        f'<text class="ref-label" x="{left + 4}" y="{y_of(mid_pay) + 16:.1f}">{words.mid} {words.money(mid_pay)}</text>'
    )
    corners = (
        (left + 6, top + 14, "start", f"High pay · losing {words.share}"),
        (width - right - 6, top + 14, "end", f"High pay · gaining {words.share}"),
        (left + 6, top + plot_h - 22, "start", f"Lower pay · losing {words.share}"),
        (width - right - 6, top + plot_h - 22, "end", f"Lower pay · gaining {words.share}"),
    )
    parts += [f'<text class="corner" x="{x}" y="{y}" text-anchor="{anchor}">{label}</text>' for x, y, anchor, label in corners]
    # Labels: right of the dot (left near the right edge); a label that would overlap one already placed tries
    # the other side, then moves down until it is clear. Widths are estimated (no font metrics server side).
    # Every dot stays at its true value. Families at the same spot each keep their own label, and diamonds (open
    # to Thailand, larger) are drawn before circles so a circle on top of one never hides it.
    spots = {p["family"]: (x_of(p["growth"]), y_of(p["salary"])) for p in points}
    # Every dot is an obstacle from the start, so no label is drawn over another family's dot.
    placed: list[tuple[float, float, float, float]] = [(x - 9, y - 9, x + 9, y + 9) for x, y in spots.values()]
    # The reference and corner labels drawn above are fixed obstacles too (text bottom-left at x, y; estimated
    # widths).
    fixed: list[tuple[float, float, float, float]] = []
    for x0, y0, text, size in (
        (left + 4, y_of(mid_pay) + 16, f"{words.mid} {words.money(mid_pay)}", 7.0),
        (x_of(0) + 4, top + plot_h - 6, f"{words.whole} ({pct(overall)})", 7.0),
        *((cx if anchor == "start" else cx - 8.5 * len(label), cy, label, 8.5) for cx, cy, anchor, label in corners),
    ):
        fixed.append((x0, y0 - 13, x0 + size * len(text), y0 + 3))
    # And the two dashed reference lines, so no label sits on one. A leader may cross these fixed texts and lines,
    # never a dot or another dot's label.
    fixed += [
        (x_of(0) - 1, top, x_of(0) + 1, top + plot_h),
        (left, y_of(mid_pay) - 1, width - right, y_of(mid_pay) + 1),
    ]

    # Points along every leader line drawn so far: a later label must not cover one. Leaders never cross each other.
    leader_points: list[tuple[float, float]] = []
    leader_lines: list[tuple[float, float, float, float]] = []

    def crosses_leader(x1: float, y1: float, x2: float, y2: float) -> bool:
        def turn(ax: float, ay: float, bx: float, by: float, cx: float, cy: float) -> float:
            return (bx - ax) * (cy - ay) - (by - ay) * (cx - ax)

        for x3, y3, x4, y4 in leader_lines:
            d1, d2 = turn(x3, y3, x4, y4, x1, y1), turn(x3, y3, x4, y4, x2, y2)
            d3, d4 = turn(x1, y1, x2, y2, x3, y3), turn(x1, y1, x2, y2, x4, y4)
            if d1 * d2 < 0 and d3 * d4 < 0:
                return True
        return False

    def inside(px: float, py: float, b: tuple[float, float, float, float]) -> bool:
        return b[0] < px < b[2] and b[1] < py < b[3]

    def leader(x: float, y: float, tx: float, ty: float) -> list[tuple[float, float]]:
        """Points every 2px along the whole leader, from its dot to its label."""
        length = ((tx - x) ** 2 + (ty - y) ** 2) ** 0.5
        return [(x + (tx - x) * i * 2 / length, y + (ty - y) * i * 2 / length) for i in range(int(length // 2) + 1)]

    def clear(
        box: tuple[float, float, float, float],
        line: list[tuple[float, float]],
        own: tuple[float, float, float, float] | None = None,
    ) -> bool:
        if box[0] < left or box[2] > width - right or box[1] < top or box[3] > top + plot_h:
            return False
        if any(inside(px, py, box) for px, py in leader_points):
            return False
        # Its leader crosses no label and no dot but its own, along its whole length.
        if any(inside(px, py, b) for px, py in line for b in placed if b != own):
            return False
        return all(box[2] <= b[0] or box[0] >= b[2] or box[3] <= b[1] or box[1] >= b[3] for b in placed + fixed)

    unlabelled: list[str] = []
    diamonds: list[str] = []
    circles: list[str] = []
    labels: list[str] = []
    def neighbours(point: dict[str, Any]) -> int:
        px, py = spots[point["family"]]
        return sum(1 for qx, qy in spots.values() if abs(qx - px) < 120 and abs(qy - py) < 60)

    # Dots in a crowd pick their spot first, while there is still room near them; then by salary.
    for point in sorted(points, key=lambda p: (-neighbours(p), -p["salary"], p["growth"], p["family"])):
        x, y = spots[point["family"]]
        detail = f'{words.money(point["salary"])} · {pct(point["growth"])}'
        label_w = max(8.5 * _glyphs(point["family"]), 7.0 * len(detail))
        first = "end" if x > width - right - 160 else "start"
        sides = [first, "start" if first == "end" else "end"]

        def anchor_x(side: str, dx: float) -> float:
            return x + 11 + dx if side == "start" else x - 11 - dx

        def box(side: str, dy: float, dx: float = 0.0) -> tuple[float, float, float, float]:
            x0 = anchor_x(side, dx) if side == "start" else anchor_x(side, dx) - label_w
            return (x0, y - 14 + dy, x0 + label_w, y + 16 + dy)

        # The nearest free spot wins: beside the dot, else the shortest leader up, down or further out sideways.
        candidates = sorted(
            (
                (s, 15.0 * shift * sign, dx)  # 15px steps, so a gap between two steps of 30 is found too
                for shift in range(2 * words.max_shift)
                for sign in ((1, -1) if shift else (1,))
                for dx in (0.0, 40.0, 80.0, 120.0, 160.0)
                for s in sides
            ),
            key=lambda c: (c[1] ** 2 + c[2] ** 2, sides.index(c[0]), -c[1]),
        )
        found = next(
            (c for c in candidates
             if not (c[1] or c[2])
             and clear(box(*c), [])
             or (c[1] or c[2])
             and not crosses_leader(x, y, anchor_x(c[0], c[2]), y + c[1])
             and clear(box(*c), leader(x, y, anchor_x(c[0], c[2]), y + c[1]), (x - 9, y - 9, x + 9, y + 9))),
            None,
        )
        tip = f"<title>{escape(point['family'])}: {detail}</title>"
        # Open to Thailand: a diamond as well as green, so the state does not rest on colour alone.
        if point["open"]:
            diamonds.append(
                f'<path class="dot open" d="M{x:.1f} {y - 9:.1f}L{x + 9:.1f} {y:.1f}L{x:.1f} {y + 9:.1f}'
                f'L{x - 9:.1f} {y:.1f}Z">{tip}</path>'
            )
        else:
            circles.append(f'<circle class="dot" cx="{x:.1f}" cy="{y:.1f}" r="7">{tip}</circle>')
        if found is None:
            unlabelled.append(point["family"])
            continue
        side, dy, dx = found
        placed.append(box(side, dy, dx))
        tx = anchor_x(side, dx)
        if dy or dx:
            leader_points.extend(leader(x, y, tx, y + dy))
            leader_lines.append((x, y, tx, y + dy))
            labels.append(f'<line class="leader" x1="{x:.1f}" y1="{y:.1f}" x2="{tx:.1f}" y2="{y + dy:.1f}"/>')
        labels.append(
            f'<text class="dot-label" x="{tx:.1f}" y="{y - 2 + dy:.1f}" text-anchor="{side}">'
            f'{escape(point["family"])}</text>'
            f'<text x="{tx:.1f}" y="{y + 12 + dy:.1f}" text-anchor="{side}">{detail}</text>'
        )
    parts += diamonds + circles + labels
    parts.append(f'<text x="{left + plot_w / 2:.1f}" y="{height - 4}" text-anchor="middle">{words.x_caption}</text>')
    return (
        '<div class="chart-wrap" tabindex="0" role="region" aria-label="Pay and growth chart, scrolls sideways">'
        f'<svg class="chart scatter" viewBox="0 0 {width} {height}" role="img" aria-labelledby="pg-title pg-desc">'
        f'<title id="pg-title">{words.title}</title>'
        f'<desc id="pg-desc">{len(points)} {words.unit}; the table below lists every {words.noun} and its numbers.</desc>'
        f"{''.join(parts)}</svg></div>"
        + (
            f'<p class="muted">No room for the label of {escape(", ".join(sorted(unlabelled)))} on the chart; '
            f"the table lists every {words.noun}.</p>"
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


def _fmt_baht(value: Any) -> str:
    return "—" if value is None else f"฿{float(value):,.0f}"


def _fmt_thousand(value: Any) -> str:
    """Employed persons in thousands; "—" when the survey has no figure for the window (0 is a real zero)."""
    return "—" if value is None else f"{float(value):,.0f}"


def _fmt_quarter(year_be: Any, quarter: Any) -> str:
    """Quarter as the NSO writes it (Buddhist era) and in the common era: "Q3 2026 (ไตรมาส 3/2569)"."""
    if year_be is None or quarter is None:
        return "—"
    return f"Q{int(quarter)} {int(year_be) - 543} (ไตรมาส {int(quarter)}/{int(year_be)})"


def _fmt_baht_k(value: Any) -> str:
    """Chart form: thousands with one decimal (฿28.1K); the table shows whole baht."""
    return "—" if value is None else f"฿{float(value) / 1000:,.1f}K".replace(".0K", "K")


def _fmt_pct1(value: float | None) -> str:
    """Growth with one decimal; a figure that rounds to zero reads 0.0%, never -0.0%."""
    if value is None:
        return "—"
    return "0.0%" if round(value, 1) == 0 else f"{value:+.1f}%"


THAI_TEXT = QuadrantText(
    money=_fmt_baht_k, min_step=2000, pct=_fmt_pct1, height=680, max_shift=6, whole="All industries",
    mid="Median of industries", share="share",
    x_caption="Growth in employment against all industries: last 4 quarters vs the 4 before",
    title="Average monthly wage against growth in employment, per industry in Thailand",
    unit="industries", noun="industry",
)


def _thai_complete(row: dict[str, Any]) -> bool:
    return int(row["quarters_4q"]) == 4 and int(row["quarters_prev_4q"]) == 4


def thai_pay_growth_points(snapshot: Snapshot) -> tuple[float | None, list[dict[str, Any]]]:
    """Growth of all industries together, and the industries the chart plots, labelled with their short names.

    A point's ``growth`` is relative to all industries together, so a survey-wide shift (a new population base lifts every
    industry at once) cancels out. Only industries with four quarters in both windows count, in the total too.
    """
    rows = [r for r in (snapshot.thai_pay_growth or []) if _thai_complete(r)]
    before = sum(float(r["employed_k_prev_4q"]) for r in rows)
    overall = 100.0 * (sum(float(r["employed_k_4q"]) for r in rows) - before) / before if before > 0 else None
    points = []
    for row in rows:
        prev = float(row["employed_k_prev_4q"])
        if prev < THAI_MIN_PREV_K or row["wage_baht"] is None:
            continue
        growth = _relative(100.0 * (float(row["employed_k_4q"]) - prev) / prev, overall)
        if growth is None:
            continue
        name = str(row["industry"])
        points.append({"family": THAI_SHORT.get(name, name), "growth": growth, "salary": float(row["wage_baht"]),
                       "open": False})
    return overall, points


def render_thai_pay_growth(snapshot: Snapshot) -> str:
    rows = snapshot.thai_pay_growth
    first = (rows or [{}])[0]
    as_of = _fmt_quarter(first.get("as_of_year"), first.get("as_of_quarter"))
    wage_at = _fmt_quarter(first.get("wage_year"), first.get("wage_quarter"))
    body = [
        "<h1>Thai pay × growth</h1>",
        '<p class="lede">Industries in Thailand from the Labour Force Survey of the National Statistical Office, '
        f"up to {escape(as_of)}.</p>"
        '<ul class="notes">'
        f"<li><strong>Up</strong>: higher average monthly wage of employees, in baht, {escape(wage_at)}.</li>"
        "<li><strong>Right</strong>: employment growing faster than in all industries together, last 4 quarters against the 4 "
        "before. 0% keeps its share.</li>"
        "</ul>",
    ]
    if rows is None:
        body.append("<p>This Gold run has no Thai pay × growth mart yet; the next run adds it.</p>")
        return _page("Thai pay × growth", "/thai-pay-growth/", "".join(body), snapshot.meta)
    if not rows:
        body.append("<p>The NSO tables have not been read yet; the next run that reaches the NSO fills this page.</p>")
        return _page("Thai pay × growth", "/thai-pay-growth/", "".join(body), snapshot.meta)
    overall, points = thai_pay_growth_points(snapshot)
    if len(points) >= 2:
        body.append('<p class="muted chart-hint">Swipe the chart sideways to see all of it.</p>')
        body.append(_pay_growth_chart(overall, points, THAI_TEXT))
    else:
        body.append("<p>Too few industries pass the floors to draw the chart; the table lists them all.</p>")
    table_rows = []
    for row in sorted(rows, key=lambda r: (-(r["wage_baht"] or 0), str(r["industry"]))):
        complete = _thai_complete(row)
        prev, now = row["employed_k_prev_4q"], row["employed_k_4q"]
        growth = 100.0 * (float(now) - float(prev)) / float(prev) if complete and prev and now is not None else None
        name = str(row["industry"])
        table_rows.append(
            f"<tr><th scope=\"row\">{escape(name)}</th>"
            f"<td class=\"num\">{_fmt_baht(row['wage_baht'])}</td>"
            f"<td class=\"num\">{_fmt_pct1(_relative(growth, overall))}</td><td class=\"num\">{_fmt_pct1(growth)}</td>"
            f"<td class=\"num\">{_fmt_thousand(now if int(row['quarters_4q']) == 4 else None)}</td>"
            f"<td class=\"num\">{_fmt_thousand(prev if int(row['quarters_prev_4q']) == 4 else None)}</td></tr>"
        )
    body.append(
        _table(
            "thai-pay-growth", "Industries: average monthly wage and growth in employment",
            [("Industry", False), ("Wage / month", True), ("Vs all industries", True), ("Growth", True),
             ("Employed, last 4 quarters (thousand)", True), ("4 quarters before", True)],
            table_rows, "Thai pay and growth table",
        )
    )
    body.append(
        '<ul class="notes muted">'
        f"<li>Plotted: industries with {THAI_MIN_PREV_K} thousand or more employed in the earlier 4 quarters and "
        "four quarters in both windows; “—” when a window is not complete.</li>"
        "<li>Employed is the mean of four quarters, summed over every region. The wage is the survey's average "
        "for employees in one quarter, not a median, and an industry mixes many jobs.</li>"
        f"<li>All industries: every industry with four quarters in both windows; together they grew "
        f"{_fmt_pct1(overall)}. From 2026 Q1 the survey's counts rose in every region at once, so each industry is "
        "compared with all industries together. One year against the year before, not a projection."
        "</li>"
        '<li>Source: สำนักงานสถิติแห่งชาติ, NSO catalog tables OS_02_0002_05 and LFS_02_20545_18, CC BY.</li></ul>'
    )
    return _page("Thai pay × growth", "/thai-pay-growth/", "".join(body), snapshot.meta)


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
        "thai-pay-growth/index.html": render_thai_pay_growth(snapshot),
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
