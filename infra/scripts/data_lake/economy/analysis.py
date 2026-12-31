"""What changed, where money rotates and which cause the data supports (docs/specs/economy.md).

Nothing here makes a number up. A change is worked out from published points; a hypothesis is only ever
"supported", "contradicted" or "undecided", and every case keeps a part that nobody can identify.
"""

from __future__ import annotations

import statistics
from bisect import bisect_right
from datetime import date
from typing import Any

from .model import FRESH_DAYS, MODULES, PER_YEAR, Series, period_end, year_before

# A year-on-year change is unusual from two standard deviations of its own history.
UNUSUAL = 2.0
# A hypothesis rests on things that moved together, so its confidence can never pass this.
HYPOTHESIS_CAP = 0.6
DECIDED = 0.4
MAX_CHANGES = 40
# Evidence that ended this many days before the change it should explain says nothing about it.
MAX_GAP_DAYS = 150
# A change below this (per cent) is too small to look for a cause.
SMALL_CHANGE = 1.5


def is_ratio(series: Series) -> bool:
    """Whether a change can be told in per cent (a positive amount), or only in points."""
    return (
        not series.unit.startswith("%")
        and not series.unit.startswith("ดัชนี (50")
        and all(v > 0 for _, v in series.points)
    )


def _ago(series: Series, index: int) -> float | None:
    """The value one year before the point at ``index``."""
    period = series.points[index][0]
    if series.freq in ("D", "W"):
        target = year_before(period)
        periods = [p for p, _ in series.points]
        at = bisect_right(periods, target) - 1
        near = [i for i in (at, at + 1) if 0 <= i < index]
        if not near:
            return None
        goal = date.fromisoformat(target)
        best = min(
            near, key=lambda i: abs((date.fromisoformat(periods[i]) - goal).days)
        )
        return (
            series.points[best][1]
            if abs((date.fromisoformat(periods[best]) - goal).days) <= 21
            else None
        )
    wanted = year_before(period)
    for i in range(index - 1, -1, -1):
        if series.points[i][0] == wanted:
            return series.points[i][1]
        if series.points[i][0] < wanted:
            break
    return None


def _yearly(series: Series, index: int, ratio: bool) -> float | None:
    before = _ago(series, index)
    if before is None:
        return None
    now = series.points[index][1]
    return (now / before - 1) * 100 if ratio else now - before


def confidence(series: Series, source_confidence: float, today: date) -> float:
    """Quality of the publisher x how fresh x whether it was measured or estimated."""
    age = (today - period_end(series.points[-1][0])).days
    limit = FRESH_DAYS[series.freq]
    fresh = 1.0 if age <= limit else 0.8 if age <= 2 * limit else 0.5
    return round(
        source_confidence * fresh * (0.8 if series.status == "estimated" else 1.0), 2
    )


def is_fresh(series: Series, today: date) -> bool:
    return (today - period_end(series.points[-1][0])).days <= FRESH_DAYS[series.freq]


def has_break(series: Series) -> bool:
    """A company whose quarter jumped far beyond its habit: a merger, a sale or a restated account.

    Such a year-on-year change is not growth, so it may not support or contradict anything.
    """
    if "revenue" not in series.tags or series.freq != "Q" or len(series.points) < 12:
        return False
    steps = [
        abs(b / a - 1)
        for (_, a), (_, b) in zip(series.points, series.points[1:], strict=False)
        if a > 0
    ]
    return max(steps[-4:]) > max(0.35, 3 * statistics.median(steps))


def measure(series: Series) -> dict[str, Any]:
    """Latest value and its change on a year ago, against the history of that same change."""
    ratio = is_ratio(series)
    last = len(series.points) - 1
    period, value = series.points[last]
    change = _yearly(series, last, ratio)
    span = (
        PER_YEAR[series.freq] * 8
    )  # eight years: older changes belong to another economy
    history = [
        y
        for i in range(max(0, last - span), last)
        if (y := _yearly(series, i, ratio)) is not None
    ]
    z = None
    if change is not None and len(history) >= max(
        8, round(PER_YEAR[series.freq] * 1.5)
    ):
        spread = statistics.pstdev(history)
        if spread > 0:
            z = round((change - statistics.fmean(history)) / spread, 2)
    year_ago = _ago(series, last)
    return {
        "period": period,
        "value": value,
        "previous": series.points[last - 1][1] if last else None,
        "year_ago": year_ago,
        "change": None if change is None else round(change, 2),
        "change_unit": "%"
        if ratio
        else "จุด"
        if series.unit.startswith(("%", "ดัชนี"))
        else series.unit,
        "unusual": z,
        "break": has_break(series),
    }


def significant(
    measures: dict[str, dict[str, Any]],
    series: dict[str, Series],
    sure: dict[str, float],
    today: date,
) -> list[dict[str, Any]]:
    """The changes that stand out from their own history, the clearest first."""
    rows = []
    for sid, m in measures.items():
        s, z = series[sid], m["unusual"]
        if z is None or abs(z) < UNUSUAL or m["break"] or not is_fresh(s, today):
            continue
        rows.append(
            {
                "series": sid,
                "period": m["period"],
                "direction": "up" if m["change"] > 0 else "down",
                "pace": "above" if z > 0 else "below",
                "unusual": z,
                "confidence": sure[sid],
            }
        )
    rows.sort(key=lambda r: (-abs(r["unusual"]) * r["confidence"], r["series"]))
    return rows[:MAX_CHANGES]


# asset: (name, who buys and the series of what they bought net, how funds are positioned, price or yield).
# No publisher counts all buyers of an asset, so every direction names its buyer. What US holders buy (Fed Z.1)
# includes foreign shares and bonds; what foreigners buy (TIC) is US paper only.
ASSETS: dict[str, tuple[str, dict[str, str], str, str]] = {
    "cash": (
        "เงินสดและกองทุนตลาดเงิน",
        {
            "ครัวเรือนสหรัฐ (เงินฝาก)": "us-buy-households-cash",
            "ครัวเรือนสหรัฐ (กองทุนตลาดเงิน)": "us-buy-households-mmf",
            "บริษัทสหรัฐ (เงินฝาก)": "us-buy-companies-cash",
            "บริษัทสหรัฐ (กองทุนตลาดเงิน)": "us-buy-companies-mmf",
            "ต่างชาติ (เงินฝาก)": "us-buy-foreigners-cash",
            "ต่างชาติ (กองทุนตลาดเงิน)": "us-buy-foreigners-mmf",
        },
        "",
        "us-rate-3m",
    ),
    "treasuries": (
        "พันธบัตรรัฐบาลสหรัฐ",
        {
            "ต่างชาติ": "tic-net-wld-treas",
            "ครัวเรือนสหรัฐ": "us-buy-households-treasuries",
            "ธนาคารสหรัฐ": "us-buy-banks-treasuries",
            "ธนาคารกลางสหรัฐ": "us-buy-central-bank-treasuries",
        },
        "cftc-treasuries",
        "us-rate-10y",
    ),
    "bonds": (
        "หุ้นกู้เอกชน",
        {
            "ต่างชาติ": "tic-net-wld-corp",
            "ครัวเรือนสหรัฐ": "us-buy-households-bonds",
            "กองทุนรวมสหรัฐ": "us-buy-mutual-funds-bonds",
        },
        "",
        "",
    ),
    "stocks": (
        "หุ้น",
        {
            "ต่างชาติ": "tic-net-wld-eqty",
            "ครัวเรือนสหรัฐ": "us-buy-households-stocks",
            "กองทุนรวมสหรัฐ": "us-buy-mutual-funds-stocks",
            "กองทุน ETF สหรัฐ": "us-buy-etfs-stocks",
        },
        "cftc-stocks",
        "",
    ),
    "gold": ("ทองคำ", {"กองทุนทองคำสหรัฐ": "fund-flow-gold"}, "cftc-gold", "price-gold"),
    "silver": (
        "เงิน (โลหะ)",
        {"กองทุนเงินสหรัฐ": "fund-flow-silver"},
        "cftc-silver",
        "price-silver",
    ),
    "bitcoin": (
        "บิตคอยน์",
        {"กองทุนบิตคอยน์สหรัฐ": "fund-flow-bitcoin"},
        "cftc-bitcoin",
        "",
    ),
    "ether": ("อีเธอร์", {"กองทุนอีเธอร์สหรัฐ": "fund-flow-ether"}, "cftc-ether", ""),
    "usd": (
        "ดอลลาร์สหรัฐ",
        {"กองทุนดอลลาร์สหรัฐ": "fund-flow-usd"},
        "cftc-usd",
        "fx-usd-eur",
    ),
    "oil": ("น้ำมัน", {"กองทุนน้ำมันสหรัฐ": "fund-flow-oil"}, "cftc-oil", "price-oil"),
    "copper": ("ทองแดง", {}, "cftc-copper", "price-copper"),
    "property": (
        "หนี้บ้านในสหรัฐ",
        {"ผู้ให้กู้ (หนี้ที่มีบ้านค้ำ ไม่ใช่เงินซื้อบ้านทั้งหมด)": "us-borrow-homes"},
        "",
        "home-price-usa",
    ),
    "credit": (
        "เงินกู้ของธุรกิจสหรัฐ",
        {"ผู้ให้กู้ทั้งหมด": "us-borrow-business"},
        "",
        "",
    ),
}


def _direction(m: dict[str, Any]) -> str:
    if m["value"] == 0:
        return "flat"
    way = "in" if m["value"] > 0 else "out"
    ago = m["year_ago"]
    if ago is None:
        return way
    if m["value"] * ago < 0:
        return "turned-" + way
    return way + ("-more" if abs(m["value"]) > abs(ago) else "-less")


def asset_rotation(
    measures: dict[str, dict[str, Any]], series: dict[str, Series], today: date
) -> list[dict[str, Any]]:
    """One row for each kind of asset: what each measured buyer did, positioning and price. Old figures are left out."""

    def usable(sid: str) -> bool:
        return sid in measures and is_fresh(series[sid], today)

    rows = []
    for asset, (name, buyers, position, price) in ASSETS.items():
        flows = [
            {"who": who, "series": sid, "direction": _direction(measures[sid])}
            for who, sid in buyers.items()
            if usable(sid)
        ]
        found = {
            k: sid
            for k, sid in (("position", position), ("price", price))
            if usable(sid)
        }
        if not flows and not found:
            continue
        ways = {f["direction"].removeprefix("turned-").split("-")[0] for f in flows}
        rows.append(
            {
                "asset": asset,
                "name": name,
                "direction": "unknown"
                if not ways
                else ways.pop()
                if len(ways) == 1
                else "mixed",
                "flows": flows,
                **found,
            }
        )
    return rows


# Measures of one industry. The first four show demand and make the momentum score; AI use is shown only.
INDUSTRY_MEASURES = {
    "jobs": ("us-jobs-", "จำนวนงาน"),
    "job-ads": ("job-ads-us-", "ประกาศรับคน"),
    "new-business": ("us-new-business-", "กิจการเปิดใหม่"),
    "demand": ("us-demand-", "ความต้องการซื้อ"),
    "consumer": ("us-consumer-", "ผู้บริโภคจ่าย"),
    "business": ("us-business-", "ธุรกิจจ่าย"),
    "positioning": ("cftc-sector-", "กองทุนถือสุทธิ"),
    "ai": ("us-ai-use-", "ใช้ AI"),
}
MOMENTUM = ("jobs", "job-ads", "new-business", "demand", "consumer", "business")
INDUSTRY_NAMES = {
    "accounting": "บัญชี", "admin": "ธุรการ", "admin-support": "บริการสนับสนุนธุรกิจ", "advertising": "โฆษณา", "arts": "ศิลปะและบันเทิง",
    "construction": "ก่อสร้าง", "consulting": "ที่ปรึกษา", "customer-service": "บริการลูกค้า", "data": "ข้อมูลและวิเคราะห์",
    "education": "การศึกษา", "energy": "พลังงาน", "farming": "เกษตร", "finance": "การเงิน", "food": "ร้านอาหาร (จ้างงาน)",
    "food-lodging": "ร้านอาหารและที่พัก", "health": "สุขภาพ", "information": "สื่อและซอฟต์แวร์", "it-services": "รับทำระบบคอมพิวเตอร์",
    "leisure": "ท่องเที่ยวและร้านอาหาร", "manufacturing": "โรงงาน", "marketing": "การตลาด", "media": "สื่อและเขียนงาน",
    "mining": "เหมืองและพลังงาน", "other-services": "บริการอื่น", "professional": "บริการวิชาชีพ", "real-estate": "อสังหาริมทรัพย์",
    "retail": "ค้าปลีก", "software": "ซอฟต์แวร์", "transport": "ขนส่ง", "utilities": "สาธารณูปโภค", "wholesale": "ค้าส่ง",
}  # fmt: skip


def industries(
    measures: dict[str, dict[str, Any]], series: dict[str, Series], today: date
) -> list[dict[str, Any]]:
    """Industry by measure, with a momentum score: the average of how unusual each change is."""
    table: dict[str, dict[str, str]] = {}
    for sid, s in series.items():
        if (
            s.level != "industry"
            or s.entity not in INDUSTRY_NAMES
            or not is_fresh(s, today)
        ):
            continue
        kind = next(
            (
                k
                for k, (prefix, _) in INDUSTRY_MEASURES.items()
                if sid == prefix + s.entity
            ),
            None,
        )
        if kind:
            table.setdefault(s.entity, {})[kind] = sid
    rows: list[dict[str, Any]] = []
    for key, cells in table.items():
        scores: list[float] = [
            max(-3.0, min(3.0, measures[sid]["unusual"]))
            for k, sid in cells.items()
            if k in MOMENTUM and measures[sid]["unusual"] is not None
        ]
        if len(cells) < 2:
            continue
        rows.append(
            {
                "industry": key,
                "name": INDUSTRY_NAMES[key],
                "momentum": round(statistics.fmean(scores), 2) if scores else None,
                "measures": len(scores),
                "cells": cells,
            }
        )
    rows.sort(
        key=lambda r: (
            r["momentum"] is None,
            -float(r["momentum"] or 0),
            str(r["industry"]),
        )
    )
    return rows


def _signal(
    rule: dict[str, Any],
    up: bool,
    ends: date,
    measures: dict[str, dict[str, Any]],
    sure: dict[str, float],
) -> dict[str, Any]:
    sid = rule["series"]
    m = measures.get(sid)
    expect = rule["expect"]
    if expect in ("same", "opposite"):
        expect = "up" if up == (expect == "same") else "down"
    row = {
        "series": sid,
        "expect": expect,
        "weight": float(rule.get("weight", 1)),
        "result": "no-data",
        "confidence": sure.get(sid),
    }
    if m is None or m["change"] is None:
        return row
    if m["break"]:
        row["result"] = "broken"
        return row
    if (ends - period_end(m["period"])).days > MAX_GAP_DAYS:
        row["result"] = "too-old"
        return row
    smallest = float(rule.get("min", 3 if m["change_unit"] == "%" else 1))
    if abs(m["change"]) < smallest:
        row["result"] = "flat"
    else:
        row["result"] = (
            "supports" if (m["change"] > 0) == (expect == "up") else "contradicts"
        )
    return row


def _ceiling(
    receivers: list[str],
    subject: str,
    measures: dict[str, dict[str, Any]],
    series: dict[str, Series],
) -> dict[str, Any] | None:
    """The most a hypothesis could explain: what the receivers gained, against what the subject lost."""
    if (
        not receivers
        or subject not in measures
        or measures[subject]["year_ago"] is None
    ):
        return None
    yearly = {"Q": 4, "M": 12, "A": 1}

    def per_year(sid: str) -> float | None:
        m, s = measures.get(sid), series.get(sid)
        if (
            m is None
            or s is None
            or m["year_ago"] is None
            or m["break"]
            or s.freq not in yearly
        ):
            return None
        if (
            period_end(measures[subject]["period"]) - period_end(m["period"])
        ).days > MAX_GAP_DAYS:
            return None
        return float(
            (m["value"] - m["year_ago"]) * (1 if "ต่อปี" in s.unit else yearly[s.freq])
        )

    moved = per_year(subject)
    gained = {r: g for r in receivers if (g := per_year(r)) is not None}
    if moved is None or moved >= 0 or not gained:
        return None  # only money that left can have gone to a receiver
    share = sum(max(0.0, g) for g in gained.values()) / -moved
    if share <= 0:
        return None
    return {
        "receivers": sorted(r for r, g in gained.items() if g > 0),
        "share": round(min(1.0, share) * 100, 1),
        "status": "estimated",
    }


def _parts(
    parts: list[str], subject: str, measures: dict[str, dict[str, Any]]
) -> dict[str, Any] | None:
    """How much of the change each published part of the subject carries. This is arithmetic, not a guess."""
    whole = measures[subject]
    rows = [
        {"series": sid, "change": round(m["value"] - m["year_ago"], 3)}
        for sid in parts
        if (m := measures.get(sid)) is not None
        and m["year_ago"] is not None
        and m["period"] == whole["period"]
    ]
    if not rows or len(rows) != len(parts) or whole["year_ago"] is None:
        return None
    total = round(whole["value"] - whole["year_ago"], 3)
    rows.sort(key=lambda r: -abs(r["change"]))
    return {
        "status": "observed",
        "total": total,
        "rows": rows,
        "rest": round(total - sum(r["change"] for r in rows), 3),
    }


def attribution(
    cases: list[dict[str, Any]],
    measures: dict[str, dict[str, Any]],
    series: dict[str, Series],
    sure: dict[str, float],
) -> list[dict[str, Any]]:
    """Test every hypothesis of every case. What the data cannot decide is said, not hidden."""
    out = []
    for case in cases:
        subject = case["subject"]
        m = measures.get(subject)
        if m is None or m["change"] is None:
            out.append(
                {
                    "id": case["id"],
                    "title": case["title"],
                    "subject": subject,
                    "state": "no-data",
                    "small": False,
                    "parts": None,
                    "hypotheses": [],
                    "unidentified": "ยังไม่มีข้อมูลของเรื่องนี้",
                }
            )
            continue
        up = m["change"] > 0
        ends = period_end(m["period"])
        small = m["change_unit"] == "%" and abs(m["change"]) < SMALL_CHANGE
        rows = []
        for h in case["hypotheses"]:
            if h.get("no_data"):
                rows.append(
                    {
                        "id": h["id"],
                        "name": h["name"],
                        "verdict": "untestable",
                        "score": None,
                        "confidence": 0.0,
                        "why": h["no_data"],
                        "signals": [],
                        "ceiling": None,
                    }
                )
                continue
            signals = [_signal(rule, up, ends, measures, sure) for rule in h["signals"]]
            total = sum(s["weight"] for s in signals)
            seen = [
                s for s in signals if s["result"] in ("supports", "contradicts", "flat")
            ]
            weight = sum(s["weight"] * (s["confidence"] or 0) for s in seen)
            push = sum(
                s["weight"]
                * (s["confidence"] or 0)
                * {"supports": 1, "contradicts": -1, "flat": 0}[s["result"]]
                for s in seen
            )
            score = push / weight if weight else 0.0
            covered = sum(s["weight"] for s in seen) / total if total else 0.0
            verdict = "undecided"
            if covered < 0.5:
                verdict = "untestable"
            elif small:
                verdict = "undecided"  # hardly anything changed, so there is nothing to explain
            elif score >= DECIDED:
                verdict = "supported"
            elif score <= -DECIDED:
                verdict = "contradicted"
            quality = weight / sum(s["weight"] for s in seen) if seen else 0.0
            rows.append(
                {
                    "id": h["id"],
                    "name": h["name"],
                    "verdict": verdict,
                    "score": round(score, 2),
                    "confidence": round(
                        HYPOTHESIS_CAP * covered * quality * abs(score), 2
                    ),
                    "why": "",
                    "signals": signals,
                    "ceiling": None
                    if small
                    else _ceiling(h.get("receivers", []), subject, measures, series),
                }
            )
        order = {"supported": 0, "undecided": 1, "contradicted": 2, "untestable": 3}
        rows.sort(key=lambda r: (order[r["verdict"]], -(r["score"] or 0), r["id"]))
        out.append(
            {
                "id": case["id"],
                "title": case["title"],
                "subject": subject,
                "state": "up" if up else "down",
                "small": small,
                "parts": _parts(case.get("parts", []), subject, measures),
                "hypotheses": rows,
                "unidentified": "ไม่มีแหล่งใดตามเงินรายก้อนได้ จึงบอกสัดส่วนที่แน่นอนไม่ได้ ส่วนที่เหลืออาจเป็นการลดงบ ใช้หนี้ ราคาที่เปลี่ยน หรือกิจกรรมที่หายไปเฉย ๆ",
            }
        )
    return out


def coverage(
    series: dict[str, Series], missing: list[dict[str, str]], today: date
) -> list[dict[str, Any]]:
    """For every module: how much is measured, at which levels, and what is still missing."""
    rows = []
    for key, name in MODULES.items():
        own = [s for s in series.values() if s.module == key]
        fresh = [s for s in own if is_fresh(s, today)]
        sources = sorted({s.source for s in fresh})
        gaps = [
            {"what": g["what"], "why": g["why"]} for g in missing if g["module"] == key
        ]
        state = "missing"
        if fresh:
            state = "ready" if len(fresh) >= 5 and not gaps else "partial"
        if key == "opportunity-intelligence":
            state = "private"  # scored next to the owner's own businesses, never in this public repository
        rows.append(
            {
                "module": key,
                "name": name,
                "state": state,
                "series": len(own),
                "fresh": len(fresh),
                "sources": sources,
                "levels": sorted({s.level for s in own}),
                "gaps": gaps,
            }
        )
    return rows
