"""Shared shapes of the economy warehouse: one series, its periods and how sure we are of it.

Spec: docs/specs/economy.md.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

SCHEMA = "solo-empire.economy.v1"

LEVELS = ("world", "country", "industry", "business", "platform", "asset")
KINDS = ("flow", "level", "index", "price", "share", "count")
FREQS = ("D", "W", "M", "Q", "A")
STATUSES = ("observed", "estimated")

# The sixteen modules of the platform. Every series names one; analysis.coverage says what is missing.
MODULES: dict[str, str] = {
    "global-liquidity": "สภาพคล่องโลก",
    "capital-flow": "เงินทุนไหล",
    "asset-rotation": "การสลับสินทรัพย์",
    "sector-rotation": "การสลับกลุ่มธุรกิจ",
    "industry-intelligence": "อุตสาหกรรม",
    "business-spending": "การใช้เงินของธุรกิจ",
    "consumer-spending": "การใช้เงินของผู้บริโภค",
    "labor-market": "ตลาดแรงงาน",
    "freelance-economy": "งานฟรีแลนซ์",
    "startup-vc": "ธุรกิจเกิดใหม่และเงินร่วมลงทุน",
    "platform-economy": "แพลตฟอร์ม",
    "attention-economy": "ความสนใจของคน",
    "technology-adoption": "การใช้เทคโนโลยี",
    "government-spending": "การใช้เงินของรัฐ",
    "global-trade": "การค้าโลก",
    "opportunity-intelligence": "โอกาสทางธุรกิจ",
}

_PERIOD = {
    "D": re.compile(r"\d{4}-\d{2}-\d{2}"),
    "W": re.compile(r"\d{4}-\d{2}-\d{2}"),
    "M": re.compile(r"\d{4}-(0[1-9]|1[0-2])"),
    "Q": re.compile(r"\d{4}-Q[1-4]"),
    "A": re.compile(r"\d{4}"),
}

# Observations in one year, and how many points the snapshot keeps for a chart.
PER_YEAR = {"D": 250, "W": 52, "M": 12, "Q": 4, "A": 1}
KEEP = {"D": 130, "W": 120, "M": 72, "Q": 32, "A": 16}
# After this many days past the end of its period a series counts as old (publication lag included).
FRESH_DAYS = {"D": 10, "W": 21, "M": 75, "Q": 150, "A": 730}


@dataclass
class Series:
    """One measured line. ``points`` run from old to new, one value for a period."""

    id: str
    source: str
    name: str
    module: str
    level: str
    entity: str
    unit: str
    freq: str
    kind: str
    points: list[tuple[str, float]]
    status: str = "observed"
    note: str = ""
    tags: list[str] = field(default_factory=list)

    def latest(self) -> tuple[str, float] | None:
        return self.points[-1] if self.points else None


@dataclass
class Link:
    """One measured flow between two named holders of money."""

    source: str
    target: str
    value: float


@dataclass
class Flow:
    """A diagram of flows that one publisher measured in one period."""

    id: str
    source: str
    name: str
    unit: str
    period: str
    links: list[Link]
    note: str
    module: str = "capital-flow"
    status: str = "observed"


def period_end(period: str) -> date:
    """Last day of a period such as 2026, 2026-Q3, 2026-11 or 2026-12-28."""
    if re.fullmatch(r"\d{4}", period):
        return date(int(period), 12, 31)
    quarter = re.fullmatch(r"(\d{4})-Q([1-4])", period)
    if quarter:
        year, month = int(quarter[1]), int(quarter[2]) * 3
    elif re.fullmatch(r"\d{4}-\d{2}", period):
        year, month = int(period[:4]), int(period[5:])
    else:
        return date.fromisoformat(period)
    after = date(year + month // 12, month % 12 + 1, 1)
    return after - timedelta(days=1)


def year_before(period: str) -> str:
    """The same period one year earlier (a day keeps its month and day; 29 February becomes 28)."""
    earlier = f"{int(period[:4]) - 1}{period[4:]}"
    return earlier[:-2] + "28" if earlier.endswith("-02-29") else earlier


def clean(
    points: dict[str, float] | list[tuple[str, float]],
) -> list[tuple[str, float]]:
    """Points in order of time, without empty or impossible numbers."""
    pairs = points.items() if isinstance(points, dict) else points
    kept = {p: float(v) for p, v in pairs if v is not None and math.isfinite(float(v))}
    return sorted(kept.items())


def check(series: Series) -> list[str]:
    """Every reason why a series may not enter the warehouse."""
    bad: list[str] = []
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]*", series.id):
        bad.append("id")
    if series.module not in MODULES:
        bad.append("module")
    if series.level not in LEVELS:
        bad.append("level")
    if series.kind not in KINDS:
        bad.append("kind")
    if series.status not in STATUSES:
        bad.append("status")
    if series.freq not in FREQS:
        return [*bad, "freq"]
    if len(series.points) < 2:
        bad.append("points")
    periods = [p for p, _ in series.points]
    if any(not _PERIOD[series.freq].fullmatch(p) for p in periods):
        return [*bad, "period"]
    if periods != sorted(set(periods)):
        bad.append("order")
    if any(not math.isfinite(v) for _, v in series.points):
        bad.append("value")
    if series.kind == "share" and any(
        not -0.001 <= v <= 100.001 for _, v in series.points
    ):
        bad.append("share outside 0-100")
    if series.kind in ("price", "count") and any(v < 0 for _, v in series.points):
        bad.append("negative")
    return bad


def as_dict(series: Series) -> dict[str, Any]:
    return {
        "id": series.id,
        "source": series.source,
        "name": series.name,
        "module": series.module,
        "level": series.level,
        "entity": series.entity,
        "unit": series.unit,
        "freq": series.freq,
        "kind": series.kind,
        "status": series.status,
        "note": series.note,
        "tags": series.tags,
        "points": [[p, v] for p, v in series.points],
    }


def from_dict(row: dict[str, Any]) -> Series:
    fields = {
        k: row[k] for k in Series.__dataclass_fields__ if k in row and k != "points"
    }
    return Series(points=[(str(p), float(v)) for p, v in row["points"]], **fields)
