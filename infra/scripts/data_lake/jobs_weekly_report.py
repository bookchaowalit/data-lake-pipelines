#!/usr/bin/env python3
"""Weekly Thai report on remote tech jobs, from jobs Gold (spec: docs/specs/jobs-weekly-report.md).

Reads the marts of the newest jobs Gold pointer (sha256 checked against the manifest) and builds the report
for the last complete ISO week (Monday to Sunday, by posting date):

* new postings and the change from the week before, and how many boards they came from;
* who may apply from Thailand: postings whose location names Thailand, Asia/APAC, or anywhere;
* advertised annual USD salary quartiles per access class, shown only with enough postings;
* the ten most-tagged skills, and the skills that grew most from the week before;
* the companies with the most postings in the last 30 days.

It sends two Telegram messages to the owner (the summary, then a post draft to copy into LinkedIn, X or a
newsletter by hand; nothing is posted anywhere) and keeps ``report.json`` and ``post.md`` write-once in the
lake under ``reports/jobs-weekly/week=<ISO week>/`` for the public page that may come later. A state file
holds the ISO week sent, so a re-run in the same week sends nothing unless ``--force``. The bot token never
reaches the output: errors print an exception type and our own safe detail only.
"""

from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import hashlib
import html
import json
import os
import re
import sys
import tempfile
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from collections.abc import Callable

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "infra" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake.jobs_marts import GOLD_POINTER_PREFIX, JOBS_MARTS  # noqa: E402
from data_lake.product_adapter import default_data_lake_uri  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

BANGKOK = dt.timezone(dt.timedelta(hours=7))
REPORT_PREFIX = "reports/jobs-weekly/"
REPORT_SCHEMA = "solo-empire.jobs-weekly-report.v1"
MAX_MESSAGE = 3900  # Telegram allows 4096; leave room for HTML entities
TOP_SKILLS = 10
TOP_MOVERS = 3
MOVER_MIN = 10  # a skill needs this many postings in the week to count as rising
TOP_COMPANIES = 5
SALARY_MIN = 10  # salary quartiles are shown only with this many advertised salaries
OPEN_TO_THAILAND = ("thailand", "apac", "worldwide")
ACCESS_LABELS = {
    "thailand": "ระบุไทย",
    "apac": "เอเชีย/APAC",
    "worldwide": "ทั่วโลก",
    "restricted": "จำกัดประเทศ/ภูมิภาคอื่น",
    "unknown": "ไม่ระบุ",
}
# Board tags that are not a skill: job-family words, and non-tech roles some boards list under the same keyword.
GENERIC_TAGS = frozenset({
    "engineer", "engineering", "software engineering", "software-engineering", "software engineer",
    "software-engineer", "developer", "development", "software development", "software-development", "remote",
    "full-time", "full time", "part-time", "contract", "senior", "junior", "tech", "technology", "it", "other",
})
NON_TECH_WORDS = ("sales", "marketing", "business", "account", "customer", "recruiter", "recruiting", "talent",
                  "hr", "finance", "accounting", "legal", "copywriting", "copywriter")
POST_SALARY_GROUP = {
    "worldwide": "งานที่เปิดรับทั่วโลก", "apac": "งานที่เปิดรับในเอเชีย", "thailand": "งานที่ระบุไทย",
    "restricted": "งานที่จำกัดประเทศหรือภูมิภาคอื่น", "unknown": "งานที่ไม่ระบุที่ตั้ง",
}
DEFAULT_STATE = Path.home() / ".local" / "state" / "jobs-weekly-report" / "week-sent"
THAI_MONTHS = (
    "ม.ค.",
    "ก.พ.",
    "มี.ค.",
    "เม.ย.",
    "พ.ค.",
    "มิ.ย.",
    "ก.ค.",
    "ส.ค.",
    "ก.ย.",
    "ต.ค.",
    "พ.ย.",
    "ธ.ค.",
)
# Monthly skill-gap block (docs/specs/jobs-skill-gap.md): in the first report of each month (week starting on day
# 1-7), the tags most asked for in postings open to Thailand over the last GAP_WEEKS weeks, each marked against the
# owner's skills profile (a private JSON file named by --skills-profile / JOBS_SKILLS_PROFILE, never in the repo).
GAP_MART = "jobs_skills_by_access"
# Monthly US-reference salary bands (docs/specs/jobs-salary-bands.md), sent with the skill-gap block.
SALARY_MART = "jobs_salary_bands"
BAND_FAMILIES = ("ai/ml", "devops/platform", "backend", "full stack", "frontend", "data engineer", "data science",
                 "security", "software engineer")
BAND_LEVELS = ("senior+", "mid", "junior")
BAND_MIN = 10  # a band is shown only from this many salaries; totals count every salaried posting
US_LABEL_SHARE = 0.5  # the bands are called "US" only when at least this share of salaried postings name the US
OPTIONAL_MARTS = (GAP_MART, SALARY_MART)
# Marts for other readers (the BI site's pay × growth pages): never required, never downloaded.
NOT_READ_MARTS = ("jobs_pay_growth", "jobs_thai_pay_growth")
GAP_WEEKS = 4
GAP_TOP = 15
GAP_LISTED = 8
GAP_STATUS = ("have", "some", "gap")
# The profile file the timer and a manual preview both use when no path is given (spec: jobs-skill-gap.md).
DEFAULT_PROFILE = Path.home() / ".config" / "jobs-weekly-report" / "skills.json"
SAFE_DETAIL_RE = re.compile(r"^[A-Za-z0-9 _:./=-]{1,80}$")

# send(token, chat_id, text, html) -> None
Send = Callable[[str, str, str, bool], None]


class ReportError(RuntimeError):
    """Reading the lake, building or sending the report failed (never carries the token)."""


# ------------------------------------------------------------------------------------------ lake


def load_gold(
    store: ObjectStore,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    """Rows of every jobs mart from the newest Gold pointer, each part checked against its manifest sha256."""
    from data_lake.query import query_parquet

    pointers = [key for key in store.list_keys(GOLD_POINTER_PREFIX) if key.endswith(".json")]
    if not pointers:
        raise ReportError("NoGoldYet")
    pointer = json.loads(store.get_bytes(max(pointers)))
    # Reader contract (docs/specs/jobs-gold-pointer.md): version "1", layer gold.
    if pointer.get("pointer_version") != "1" or pointer.get("layer") != "gold":
        raise ReportError("UnknownGoldPointer")
    manifest = json.loads(store.get_bytes(pointer["manifest_key"]))
    marts = {mart["dataset"]: mart for mart in manifest.get("marts", [])}
    # The skill-gap mart is optional: a Gold from before it existed still makes the weekly report.
    if manifest.get("layer") != "gold" or not set(JOBS_MARTS) - set(OPTIONAL_MARTS) - set(NOT_READ_MARTS) <= set(marts):
        raise ReportError("GoldLacksMarts")
    rows: dict[str, list[dict[str, Any]]] = {}
    with tempfile.TemporaryDirectory(prefix="jobs-weekly-report-") as temp:
        for name in [m for m in JOBS_MARTS if m in marts and m not in NOT_READ_MARTS]:
            data = store.get_bytes(marts[name]["key"])
            if hashlib.sha256(data).hexdigest() != marts[name]["sha256"]:
                raise ReportError(f"Sha256Mismatch {name}")
            path = Path(temp) / f"{name}.parquet"
            path.write_bytes(data)
            rows[name] = query_parquet(str(path), "SELECT * FROM lake_table")
    return rows, {
        "gold_run_id": manifest.get("gold_run_id"),
        "silver_run_id": (manifest.get("input") or {}).get("silver_run_id"),
    }


# ---------------------------------------------------------------------------------------- build


def _day(value: Any) -> dt.date | None:
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if isinstance(value, str) and len(value) >= 10:
        try:
            return dt.date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None


def _instant(value: Any) -> dt.datetime | None:
    """A Gold timestamp (naive values are UTC, as the marts store them) as an aware datetime."""
    if isinstance(value, str) and value.strip():
        try:
            value = dt.datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    if isinstance(value, dt.datetime):
        return value if value.tzinfo else value.replace(tzinfo=dt.timezone.utc)
    return None


def _int(value: Any) -> int:
    return (
        int(value)
        if isinstance(value, (int, float)) and not isinstance(value, bool)
        else 0
    )


def is_skill(tag: str) -> bool:
    """A board tag worth reporting as a skill: not a job-family word, and no word of it a non-tech role."""
    folded = tag.casefold().strip()
    words = set(re.split(r"[\s/_-]+", folded))
    return folded not in GENERIC_TAGS and not words & set(NON_TECH_WORDS)


def _norm(text: str) -> str:
    """Case, spaces, dots, dashes and underscores never decide a match: "Dev-Ops" = "devops", "Node.js" = "nodejs"."""
    return re.sub(r"[\s_.-]+", "", text.casefold())


def load_profile(path: str) -> dict[str, set[str]] | None:
    """The owner's skills profile: {"have": [...], "some": [...]}, each entry one skill with "|" between
    spellings ("node.js|nodejs|node"). Without a path, DEFAULT_PROFILE when it exists, else None."""
    if not path:
        if not DEFAULT_PROFILE.is_file():
            return None
        path = str(DEFAULT_PROFILE)
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ReportError("BadSkillsProfile") from exc
    # An object whose levels, when given, are arrays of strings; anything else is refused, never guessed
    # ({"have": "python"} would otherwise be read letter by letter).
    if not isinstance(raw, dict):
        raise ReportError("BadSkillsProfile")
    profile: dict[str, set[str]] = {}
    for level in ("have", "some"):
        entries = raw.get(level, [])
        if not isinstance(entries, list) or not all(isinstance(entry, str) for entry in entries):
            raise ReportError("BadSkillsProfile")
        profile[level] = {name for entry in entries for part in entry.split("|") if (name := _norm(part))}
    if not profile["have"] and not profile["some"]:
        raise ReportError("BadSkillsProfile")
    return profile


def skill_gap(marts: dict[str, list[dict[str, Any]]], week: dt.date) -> dict[str, Any] | None:
    """Tags asked for in postings open to Thailand over the GAP_WEEKS weeks ending with `week`: market data only.
    The marks against the owner's profile are made when the message is rendered and never saved."""
    if GAP_MART not in marts:
        return None
    weeks = {week - dt.timedelta(days=7 * i) for i in range(GAP_WEEKS)}
    counts: dict[str, int] = {}
    for r in marts[GAP_MART]:
        tag = str(r.get("tag"))
        if r.get("access_group") == "open" and _day(r.get("posted_week")) in weeks and is_skill(tag):
            counts[tag] = counts.get(tag, 0) + _int(r.get("postings"))
    open_postings = sum(
        _int(r.get("postings"))
        for r in marts["jobs_remote_access_weekly"]
        if _day(r.get("posted_week")) in weeks and r.get("access") in OPEN_TO_THAILAND
    )
    top = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:GAP_TOP]
    return {
        "weeks": GAP_WEEKS,
        "from": min(weeks).isoformat(),
        "open_postings": open_postings,
        "skills": [{"tag": tag, "postings": n} for tag, n in top],
    }


def salary_bands(marts: dict[str, list[dict[str, Any]]]) -> dict[str, Any] | None:
    """The bands of the named role families, in BAND_FAMILIES then BAND_LEVELS order ("other" is left out)."""
    if SALARY_MART not in marts or not marts[SALARY_MART]:
        return None
    rows = [r for r in marts[SALARY_MART] if r.get("role_family") in BAND_FAMILIES and r.get("level") in BAND_LEVELS
            and _int(r.get("with_salary")) >= BAND_MIN]
    rows.sort(key=lambda r: (BAND_FAMILIES.index(r["role_family"]), BAND_LEVELS.index(r["level"])))
    every = marts[SALARY_MART]
    as_of = _day(every[0].get("as_of_date"))
    return {
        "as_of": as_of.isoformat() if as_of else None,
        "with_salary": sum(_int(r.get("with_salary")) for r in every),
        "open_to_thailand": sum(_int(r.get("open_to_thailand")) for r in every),
        "us_based": sum(_int(r.get("us_based")) for r in every),
        "bands": [
            {
                "role_family": r["role_family"], "level": r["level"], "with_salary": _int(r.get("with_salary")),
                "p25": float(r["salary_p25"]), "p50": float(r["salary_p50"]), "p75": float(r["salary_p75"]),
            }
            for r in rows
        ],
    }


def skill_status(tag: str, profile: dict[str, set[str]] | None) -> str | None:
    if profile is None:
        return None
    name = _norm(tag)
    return "have" if name in profile["have"] else "some" if name in profile["some"] else "gap"


def report_week(now: dt.datetime) -> dt.date:
    """Monday of the last complete ISO week, by the Bangkok calendar."""
    today = now.astimezone(BANGKOK).date()
    return today - dt.timedelta(days=today.weekday() + 7)


def iso_week(monday: dt.date) -> str:
    year, week, _ = monday.isocalendar()
    return f"{year}-W{week:02d}"


def build(
    marts: dict[str, list[dict[str, Any]]],
    meta: dict[str, Any],
    *,
    now: dt.datetime,
) -> dict[str, Any]:
    week = report_week(now)
    prev = week - dt.timedelta(days=7)
    end = week + dt.timedelta(days=7)

    daily = marts["jobs_postings_daily"]

    def window(start: dt.date, stop: dt.date) -> list[dict[str, Any]]:
        return [
            r for r in daily if (d := _day(r.get("posted_date"))) and start <= d < stop
        ]

    this_rows, prev_rows = window(week, end), window(prev, week)
    total = sum(_int(r.get("postings")) for r in this_rows)
    if total == 0:
        raise ReportError(
            "NoPostingsInWeek"
        )  # capture down: fail, so the week is not marked sent
    previous = sum(_int(r.get("postings")) for r in prev_rows)
    # A capture must have run after the week closed (Monday 00:00 Bangkok): one that stopped during the week
    # would publish a short week as complete, and the saved report is never replaced.
    closed = dt.datetime.combine(end, dt.time(0, 0), tzinfo=BANGKOK)
    seen = {str(r.get("board")): t for r in marts["jobs_board_health"] if (t := _instant(r.get("last_seen_at")))}
    # A board that had postings this week or last week but has not been read since the week closed may be
    # missing postings: the report names it (summary and post) instead of presenting its count as complete.
    lagging = sorted(
        # boards with postings this week or last week: one that went silent all week is named too
        board for board in {str(r.get("board")) for r in [*this_rows, *prev_rows] if _int(r.get("postings"))}
        if board not in seen or seen[board] < closed
    )
    if not seen or max(seen.values()) < closed:
        raise ReportError("GoldNotCoveringWeek")

    access_rows = {
        r["access"]: r
        for r in marts["jobs_remote_access_weekly"]
        if _day(r.get("posted_week")) == week
    }
    access = {
        name: _int((access_rows.get(name) or {}).get("postings"))
        for name in ACCESS_LABELS
    }
    open_count = sum(access[name] for name in OPEN_TO_THAILAND)
    salary = []
    for name in ACCESS_LABELS:
        row = access_rows.get(name) or {}
        if (
            _int(row.get("with_salary")) >= SALARY_MIN
            and row.get("salary_p50") is not None
        ):
            salary.append(
                {
                    "access": name,
                    "with_salary": _int(row["with_salary"]),
                    "p25": float(row["salary_p25"]),
                    "p50": float(row["salary_p50"]),
                    "p75": float(row["salary_p75"]),
                }
            )

    def tags(monday: dt.date) -> dict[str, int]:
        return {
            str(r["tag"]): _int(r.get("postings"))
            for r in marts["jobs_skills_demand"]
            if _day(r.get("posted_week")) == monday and is_skill(str(r["tag"]))
        }

    now_tags, prev_tags = tags(week), tags(prev)
    top = sorted(now_tags.items(), key=lambda item: (-item[1], item[0]))[:TOP_SKILLS]
    # Rising needs last week's count: the mart keeps only the top 50 tags a week, so a tag missing from last
    # week may have had more postings then; it is not called rising.
    movers = sorted(
        (
            (tag, count, count - prev_tags[tag])
            for tag, count in now_tags.items()
            if tag in prev_tags and count >= MOVER_MIN and count > prev_tags[tag]
        ),
        key=lambda item: (-item[2], item[0]),
    )[:TOP_MOVERS]

    companies = sorted(
        (r for r in marts["jobs_company_hiring"] if _int(r.get("postings_30d")) > 0),
        key=lambda r: (-_int(r.get("postings_30d")), str(r.get("company_key"))),
    )[:TOP_COMPANIES]

    return {
        "schema": REPORT_SCHEMA,
        "week": iso_week(week),
        "week_start": week.isoformat(),
        "week_end": (end - dt.timedelta(days=1)).isoformat(),
        "generated_at": now.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "gold_run_id": meta.get("gold_run_id"),
        "postings": total,
        "postings_prev": previous,
        "boards": len({r.get("board") for r in this_rows if _int(r.get("postings"))}),
        "lagging_boards": lagging,
        "access": access,
        "open_to_thailand": open_count,
        "salary": salary,
        "skills": [{"tag": tag, "postings": count} for tag, count in top],
        "rising": [
            {"tag": tag, "postings": count, "change": change}
            for tag, count, change in movers
        ],
        "companies": [
            {
                "company": str(r.get("company") or r.get("company_key")),
                "postings_30d": _int(r.get("postings_30d")),
            }
            for r in companies
        ],
        # Once a month: the first report whose week starts on day 1-7.
        "skill_gap": skill_gap(marts, week) if week.day <= 7 else None,
        "salary_bands": salary_bands(marts) if week.day <= 7 else None,
    }


# ---------------------------------------------------------------------------------------- render


def thai_date(day: str) -> str:
    d = dt.date.fromisoformat(day)
    return f"{d.day} {THAI_MONTHS[d.month - 1]} {d.year + 543}"


def thai_range(report: dict[str, Any]) -> str:
    start, end = (
        dt.date.fromisoformat(report["week_start"]),
        dt.date.fromisoformat(report["week_end"]),
    )
    if start.month == end.month:
        return f"{start.day}–{end.day} {THAI_MONTHS[end.month - 1]} {end.year + 543}"
    return (
        f"{start.day} {THAI_MONTHS[start.month - 1]} – {thai_date(report['week_end'])}"
    )


def pct(part: int, whole: int) -> str:
    return f"{part / whole * 100:.0f}%" if whole else "-"


def change(now: int, before: int) -> str:
    if not before:
        return "สัปดาห์ก่อนไม่มีข้อมูลให้เทียบ"
    diff = (now - before) / before * 100
    return f"{'+' if diff >= 0 else ''}{diff:.0f}% จากสัปดาห์ก่อนที่ {before:,}"


def usd_k(value: float) -> str:
    return f"${value / 1000:,.0f}k"


def _e(value: Any) -> str:
    return html.escape(str(value), quote=False)


def render_summary(report: dict[str, Any]) -> list[str]:
    a, total = report["access"], report["postings"]
    lines = [
        "💼 <b>รายงานงาน remote สายเทคประจำสัปดาห์</b>",
        f"สัปดาห์ {_e(thai_range(report))} ({_e(report['week'])}) · Gold {_e(report.get('gold_run_id') or '-')}",
        "",
        f"<b>งานใหม่</b> {total:,} ตำแหน่ง จาก {report['boards']} บอร์ดที่มีงานสัปดาห์นี้ · {_e(change(total, report['postings_prev']))}",
        f"<b>สมัครจากไทยได้</b> {report['open_to_thailand']:,} ({pct(report['open_to_thailand'], total)}): "
        + " · ".join(f"{_e(ACCESS_LABELS[n])} {a[n]:,}" for n in OPEN_TO_THAILAND),
        f"จำกัดประเทศอื่น {a['restricted']:,} ({pct(a['restricted'], total)}) · ไม่ระบุ {a['unknown']:,}",
    ]
    if report.get("lagging_boards"):
        lines.append(
            "⚠️ ยอดอาจยังไม่ครบ: ยังไม่ได้อ่าน "
            + ", ".join(_e(b) for b in report["lagging_boards"])
            + " หลังสัปดาห์ปิด"
        )
    if report["salary"]:
        lines.append("\n<b>เงินเดือนที่ประกาศ (USD ต่อปี, กลาง 50%)</b>")
        lines += [
            f"• {_e(ACCESS_LABELS[s['access']])}: {usd_k(s['p25'])}–{usd_k(s['p75'])} มัธยฐาน {usd_k(s['p50'])}"
            f" ({s['with_salary']:,} ตำแหน่ง)"
            for s in report["salary"]
        ]
    else:
        lines.append(f"\nเงินเดือน: ยังมีตำแหน่งที่ประกาศเงินเดือนไม่ถึง {SALARY_MIN} ในกลุ่มใด")
    lines.append("\n<b>ทักษะที่ต้องการมากสุด</b>")
    lines.append(
        ", ".join(f"{_e(s['tag'])} {s['postings']:,}" for s in report["skills"]) or "-"
    )
    if report["rising"]:
        lines.append(
            "<b>มาแรง</b> "
            + ", ".join(f"{_e(r['tag'])} +{r['change']:,}" for r in report["rising"])
        )
    if report["companies"]:
        lines.append("\n<b>บริษัทที่เปิดรับมากสุด 30 วัน</b>")
        lines.append(
            ", ".join(
                f"{_e(c['company'])} {c['postings_30d']:,}" for c in report["companies"]
            )
        )
    lines.append(
        "\nที่มา: บอร์ดงาน remote ที่ระบบดึงตามคำค้นที่ติดตาม (Python, AI, Next.js, React ฯลฯ) "
        "จึงเป็นตัวอย่าง ไม่ใช่ทั้งตลาด · ข้อความถัดไปเป็นร่างโพสต์ ระบบไม่โพสต์ให้"
    )
    return split("\n".join(lines))


def render_skill_gap(report: dict[str, Any], profile: dict[str, set[str]] | None = None) -> list[str]:
    """The monthly block as its own message, marked against `profile`; empty when this report has none."""
    gap = report.get("skill_gap")
    if not gap:
        return []
    skills = [{**s, "status": skill_status(s["tag"], profile)} for s in gap["skills"]]
    mark = {"have": "✅", "some": "🟡", "gap": "❌", None: "•"}
    lines = [
        "🧭 <b>ทักษะที่ตลาดต้องการ เทียบกับโปรไฟล์ (ประจำเดือน)</b>",
        f"งานที่สมัครจากไทยได้ {gap['weeks']} สัปดาห์ตั้งแต่ {_e(thai_date(gap['from']))}: {gap['open_postings']:,} ตำแหน่ง",
        "",
    ]
    if not skills:
        lines.append("ไม่พบ tag ทักษะที่เข้าเกณฑ์ในงานที่สมัครจากไทยได้ช่วงนี้")
    lines += [
        f"{mark[s['status']]} {_e(s['tag'])} {s['postings']:,} ({pct(s['postings'], gap['open_postings'])})"
        for s in skills
    ]
    if profile is not None:
        missing = [s["tag"] for s in skills if s["status"] == "gap"][:GAP_LISTED]
        lines.append("")
        lines.append("<b>ยังขาด</b> " + (", ".join(_e(t) for t in missing) if missing else "ไม่มีในอันดับต้น ๆ"))
        partial = [s["tag"] for s in skills if s["status"] == "some"][:GAP_LISTED]
        if partial:
            lines.append("<b>มีบ้าง ควรเติมหลักฐาน</b> " + ", ".join(_e(t) for t in partial))
        lines.append("✅ มีหลักฐานแล้ว · 🟡 มีบ้าง · ❌ ยังไม่มีในโปรไฟล์")
        lines.append("ใช้ปรับแผนเรียน 90 วัน: เพิ่มเฉพาะข้อที่ช่วยขายงานหรือ offer ที่ทำอยู่")
    else:
        lines.append("\nยังไม่ได้ตั้งไฟล์โปรไฟล์ทักษะ (JOBS_SKILLS_PROFILE) จึงยังเทียบไม่ได้")
    lines.append("นับจาก tag ของบอร์ดงานที่ระบบดึง จึงเป็นตัวชี้ทิศ ไม่ใช่ตัวเลขทั้งตลาด")
    return split("\n".join(lines))


def render_salary_bands(report: dict[str, Any]) -> list[str]:
    """The monthly US-reference salary message; empty when this report has none."""
    bands = report.get("salary_bands")
    if not bands:
        return []
    us = bands.get("us_based", 0) >= US_LABEL_SHARE * bands["with_salary"] > 0
    title = "เงินเดือนอ้างอิงตลาดสหรัฐฯ" if us else "เงินเดือนอ้างอิงงาน remote ที่ประกาศเป็น USD"
    lines = [
        f"💵 <b>{title} (USD ต่อปี, กลาง 50%)</b>",
        f"ประกาศที่ระบุเงินเดือน 8 สัปดาห์ถึง {_e(thai_date(bands['as_of']))}: {bands['with_salary']:,} ตำแหน่ง "
        f"สมัครจากไทยได้แค่ {bands['open_to_thailand']:,}" if bands.get("as_of") else
        f"ประกาศที่ระบุเงินเดือน 8 สัปดาห์: {bands['with_salary']:,} ตำแหน่ง",
        "",
    ]
    lines += [
        f"• {_e(b['role_family'])} {_e(b['level'])}: {usd_k(b['p25'])}–{usd_k(b['p75'])} มัธยฐาน {usd_k(b['p50'])}"
        f" ({b['with_salary']:,})"
        for b in bands["bands"]
    ] or [f"ยังไม่มีกลุ่มที่มีเงินเดือนครบ {BAND_MIN} ตำแหน่ง"]
    where = (f"ระบุที่ตั้งในสหรัฐฯ {pct(bands.get('us_based', 0), bands['with_salary'])}"
             if bands["with_salary"] else "ไม่มีประกาศที่ระบุเงินเดือน")
    lines.append(
        f"\n{where} · ใช้เป็นจุดอ้างอิงตั้งเรต contract ที่จ่ายเป็น USD ไม่ใช่ราคางานในไทย · "
        "ตำแหน่งจัดกลุ่มจากชื่อตำแหน่ง"
    )
    return split("\n".join(lines))


def render_post(report: dict[str, Any]) -> str:
    """Plain-text Thai post draft for LinkedIn, X or a newsletter (the owner posts it by hand)."""
    total, a = report["postings"], report["access"]
    lines = [
        f"งาน remote สายเทคสัปดาห์ {thai_range(report)} 📊",
        "",
        f"• งานใหม่ {total:,} ตำแหน่ง ({change(total, report['postings_prev'])})",
        f"• สมัครจากไทยได้จริง {report['open_to_thailand']:,} ตำแหน่ง ({pct(report['open_to_thailand'], total)}) "
        f"แบ่งเป็นเปิดทั่วโลก {a['worldwide']:,}, เอเชีย/APAC {a['apac']:,}, ระบุไทย {a['thailand']:,}",
        f"• อีก {pct(a['restricted'], total)} จำกัดประเทศหรือภูมิภาคอื่น อ่านช่อง location ก่อนสมัครทุกครั้ง",
    ]
    salary = {s["access"]: s for s in report["salary"]}
    pick = next(
        (
            salary[n]
            for n in ("worldwide", "apac", "thailand", "restricted")
            if n in salary
        ),
        None,
    )
    if pick:
        lines.append(
            f"• เงินเดือนที่ประกาศของ{POST_SALARY_GROUP[pick['access']]} กลาง 50% อยู่ที่ {usd_k(pick['p25'])}–{usd_k(pick['p75'])}"
            f" ต่อปี (มัธยฐาน {usd_k(pick['p50'])}, จาก {pick['with_salary']:,} ตำแหน่ง)"
        )
    if report["skills"]:
        lines.append(
            "• ทักษะที่ถูกขอมากสุด: " + ", ".join(s["tag"] for s in report["skills"][:5])
        )
    if report["rising"]:
        lines.append(
            "• มาแรงจากสัปดาห์ก่อน: "
            + ", ".join(f"{r['tag']} (+{r['change']:,})" for r in report["rising"])
        )
    lines += [
        "",
        "ข้อมูลจากบอร์ดงาน remote ที่ติดตามตามคำค้นสาย Python/AI/เว็บ เป็นตัวอย่าง ไม่ใช่ทั้งตลาด"
        + (f" (ยอดของ {', '.join(report['lagging_boards'])} อาจยังไม่ครบ)" if report.get("lagging_boards") else ""),
        "",
        "#remotework #งานremote #developer #ตลาดงานไอที",
    ]
    return "\n".join(lines)


def render_markdown(report: dict[str, Any], post: str) -> str:
    a, total = report["access"], report["postings"]
    rows = "\n".join(
        f"| {ACCESS_LABELS[n]} | {a[n]:,} | {pct(a[n], total)} |" for n in ACCESS_LABELS
    )
    return (
        f"# งาน remote สายเทค สัปดาห์ {thai_range(report)} ({report['week']})\n\n"
        f"งานใหม่ {total:,} ตำแหน่ง จาก {report['boards']} บอร์ด ({change(total, report['postings_prev'])})\n\n"
        f"| ใครสมัครได้ | ตำแหน่ง | สัดส่วน |\n|---|---:|---:|\n{rows}\n\n"
        f"## ร่างโพสต์\n\n{post}\n"
    )


def _chunks(line: str) -> list[str]:
    """A line longer than a message, in pieces that keep every character: cut at the last space before the limit,
    and never inside an HTML entity (``&amp;``) of the summary."""
    pieces = []
    while len(line) > MAX_MESSAGE:
        cut = line.rfind(" ", 0, MAX_MESSAGE)
        if cut <= 0:
            cut = MAX_MESSAGE
            entity = line.rfind("&", 0, cut)
            if entity > line.rfind(";", 0, cut):
                cut = entity or cut
        pieces.append(line[:cut])
        line = line[cut:].lstrip(" ")
    return [*pieces, line]


def split(text: str) -> list[str]:
    parts: list[str] = []
    current = ""
    for piece in (chunk for line in text.split("\n") for chunk in _chunks(line)):
        if current and len(current) + 1 + len(piece) > MAX_MESSAGE:
            parts.append(current)
            current = piece
        else:
            current = f"{current}\n{piece}" if current else piece
    if current:
        parts.append(current)
    return parts


# ------------------------------------------------------------------------------------------ save


def saved_files(store: ObjectStore, week: str) -> dict[str, bytes]:
    """The files already saved for ``week`` (report.json, post.txt, post.md), by name."""
    base = f"{REPORT_PREFIX}week={week}/"
    return {key[len(base):]: store.get_bytes(key) for key in store.list_keys(base)}


def saved_report(files: dict[str, bytes]) -> dict[str, Any] | None:
    """The week's saved report, if any: a re-run sends and completes that one, not a newer Gold."""
    if "report.json" not in files:
        return None
    report = json.loads(files["report.json"])
    if not isinstance(report, dict) or report.get("schema") != REPORT_SCHEMA:
        raise ReportError("SavedReportUnreadable")
    return report


def save(
    store: ObjectStore, report: dict[str, Any], post: str, markdown: str, existing: dict[str, bytes]
) -> dict[str, Any]:
    """Write-once report.json, post.txt (the draft as sent) and post.md for the week; a file already saved is
    kept as it is (a re-send after a code change never conflicts with it)."""
    base = f"{REPORT_PREFIX}week={report['week']}/"
    # The draft goes inside report.json, the first object written: a retry always has the original text.
    stable = {**{key: value for key, value in report.items() if key != "generated_at"}, "post": post}
    keys: dict[str, dict[str, Any]] = {}
    for name, data, kind in (
        (
            "report.json",
            json.dumps(stable, ensure_ascii=False, sort_keys=True, indent=1).encode(
                "utf-8"
            ),
            "application/json",
        ),
        ("post.txt", post.encode("utf-8"), "text/plain; charset=utf-8"),
        ("post.md", markdown.encode("utf-8"), "text/markdown; charset=utf-8"),
    ):
        if name in existing:
            keys[name] = {"key": base + name, "existed": True}
            continue
        result = store.put_bytes(base + name, data, content_type=kind)
        keys[name] = {"key": result.key, "existed": result.existed}
    return keys


# ------------------------------------------------------------------------------------------ send


def telegram_send(token: str, chat_id: str, text: str, as_html: bool) -> None:
    payload: dict[str, Any] = {
        "chat_id": chat_id,
        "text": text,
        "disable_web_page_preview": True,
    }
    if as_html:
        payload["parse_mode"] = "HTML"
    request = urllib.request.Request(  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
            answer = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise ReportError(f"HTTP {exc.code}") from None
    except (urllib.error.URLError, TimeoutError, ValueError) as exc:
        raise ReportError(type(exc).__name__) from None
    if not isinstance(answer, dict) or answer.get("ok") is not True:
        raise ReportError("API error unknown")


# ------------------------------------------------------------------------------------------- cli


def run(
    args: argparse.Namespace,
    *,
    now: dt.datetime,
    send: Send = telegram_send,
    store: ObjectStore | None = None,
) -> dict[str, Any]:
    store = store or ObjectStore(
        default_data_lake_uri(data_lake_uri=args.data_lake_uri)
    )
    week = iso_week(report_week(now))
    state = Path(args.state)
    if args.dry_run:
        return _run_locked(args, now=now, send=send, store=store, week=week, state=state)
    state.parent.mkdir(parents=True, exist_ok=True)
    # One run at a time (timer and a manual run): the check of the state file and its update are one step.
    with open(state.with_name(state.name + ".lock"), "w", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _run_locked(args, now=now, send=send, store=store, week=week, state=state)


def _run_locked(
    args: argparse.Namespace,
    *,
    now: dt.datetime,
    send: Send,
    store: ObjectStore,
    week: str,
    state: Path,
) -> dict[str, Any]:
    if (
        not args.force
        and not args.dry_run
        and state.is_file()
        and state.read_text(encoding="utf-8").strip() == week
    ):
        return {"status": "skipped", "week": week, "reason": "already_sent"}
    existing = saved_files(store, week)  # read-only; a dry run previews exactly what would be sent
    stored = saved_report(existing)
    if stored is not None:
        report = stored
    else:
        marts, meta = load_gold(store)
        report = build(marts, meta, now=now)
    # A draft already saved (inside report.json) is the one sent again, word for word.
    post = str(stored["post"]) if stored is not None and stored.get("post") else render_post(report)
    # The profile is read at every send (a resend of a saved report too); its marks are never saved.
    gap = render_skill_gap(report, load_profile(args.skills_profile)) + render_salary_bands(report)
    summary = render_summary(report)
    if args.dry_run:
        print("\n\n---\n\n".join([*summary, post, *gap]))
        return {
            "status": "dry_run",
            "week": report["week"],
            "postings": report["postings"],
            "from_saved_report": stored is not None,
        }
    saved = save(store, report, post, render_markdown(report, post), existing)
    token, chat = (
        os.environ.get("TELEGRAM_BOT_TOKEN", "").strip(),
        os.environ.get("TELEGRAM_CHAT_ID", "").strip(),
    )
    if not token or not chat:
        raise ReportError("TelegramNotConfigured")
    posts = split(post)
    for part in summary:
        send(token, chat, part, True)
    for part in posts:
        send(token, chat, part, False)
    for part in gap:  # the monthly skill-gap block comes after the post draft
        send(token, chat, part, True)
    state.parent.mkdir(parents=True, exist_ok=True)
    state.write_text(week + "\n", encoding="utf-8")
    return {
        "status": "sent",
        "week": report["week"],
        "postings": report["postings"],
        "open_to_thailand": report["open_to_thailand"],
        "messages": len(summary) + len(posts) + len(gap),
        "from_saved_report": stored is not None,
        "saved": {name: item["existed"] for name, item in saved.items()},
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", "")
    )
    parser.add_argument("--state", default=str(DEFAULT_STATE))
    parser.add_argument(
        "--skills-profile",
        default=os.environ.get("JOBS_SKILLS_PROFILE", ""),
        help="private JSON {have: [...], some: [...]} for the monthly skill-gap block "
        f"(default {DEFAULT_PROFILE} when it exists)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the messages; send and save nothing",
    )
    parser.add_argument(
        "--force", action="store_true", help="send again in a week already sent"
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = run(args, now=dt.datetime.now(dt.timezone.utc))
    except Exception as exc:  # noqa: BLE001 - concise fail-closed CLI boundary; never echo the token
        body: dict[str, Any] = {"status": "error", "error": type(exc).__name__}
        detail = str(exc) if isinstance(exc, ReportError) else ""
        if detail and SAFE_DETAIL_RE.match(detail):
            body["detail"] = detail
        print(json.dumps(body))
        return 2
    if result["status"] != "dry_run":
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
