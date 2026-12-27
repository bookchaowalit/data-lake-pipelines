#!/usr/bin/env python3
"""How far below the reference price are open IT tenders agreed, and can it be told before bidding?

Reads the Gold table ``egp_contracts`` (docs/specs/gov-procurement.md) or a CSV of it, keeps open e-bidding
contracts for IT work, and compares guesses of the discount (1 - total agreed price / reference price):

* ``overall``: the past discounts of every tender, the baseline;
* ``group``: past discounts of the same size and kind of work, pulled towards the overall ones when few;
* ``model``: gradient boosted quantiles on size, kind, topic and type of buyer.

The test is the tenders announced from a cut-off day on; the past is the contracts signed before that day. A tender
announced before it and signed after it is in neither, since a bidder on that day could not have known its price.
The score is the pinball loss of the 10, 25, 50, 75 and 90 % points (lower is better); the difference
to the baseline comes with a 95 % interval from resampling whole buyers, since one buyer's tenders are alike.
A guess is called better only when that interval stays below zero.

Only totals leave this script: no project, buyer or winner is named in the result.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import math
import os
import random
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any
from collections.abc import Iterable, Sequence

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT / "infra" / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "infra" / "scripts"))

OPEN_BIDDING = "e-bidding"
QUANTILES = (0.1, 0.25, 0.5, 0.75, 0.9)
TEST_SHARE = 0.3
SHRINK = 30  # a group counts as much as the overall guess once it has this many past tenders
DRAWS = 2000
# The lead keyword "พัฒนาระบบ" also finds water mains and roads, so the name must speak of IT. A rough filter: the README
# says how many names pass on "อิเล็กทรอนิกส์" alone, and that they were read.
IT_WORDS = re.compile(
    r"สารสนเทศ|ซอฟต์แวร์|ซอฟท์แวร์|แอปพลิเคชัน|แอพพลิเคชั่น|เว็บไซต์|ฐานข้อมูล|ปัญญาประดิษฐ์|คลาวด์|ดิจิทัล|คอมพิวเตอร์|แพลตฟอร์ม"
    r"|ออนไลน์|อิเล็กทรอนิกส์|software|platform|digital|cloud|data|\bAI\b|\bIT\b|system",
    re.I,
)
# Every name ends with how the tender is held, "ประกวดราคาอิเล็กทรอนิกส์", which says nothing about the work.
METHOD_WORDS = re.compile(r"[\s()]*".join(("(ประกวดราคา|e-bidding)", "(ด้วย)?", "(วิธี)?", "(การ)?", "(ทาง|แบบ|ระบบ)?", "อิเล็กทรอนิกส์")))
BUILDING_WORK = "จ้างก่อสร้าง"
BANDS = ((2e6, "under 2 million"), (math.nextafter(1e7, math.inf), "2 to 10 million"), (math.inf, "over 10 million"))
BUYERS = (
    ("university or school", re.compile("มหาวิทยาลัย|วิทยาลัย|โรงเรียน|สถาบัน")),
    ("hospital or health", re.compile("โรงพยาบาล|สาธารณสุข|การแพทย์")),
    ("local government", re.compile("เทศบาล|องค์การบริหารส่วน|กรุงเทพมหานคร|เมืองพัทยา")),
    ("state enterprise", re.compile("^การ|ธนาคาร|บริษัท|องค์การ")),
    ("department", re.compile("^กรม|สำนักงาน|กระทรวง|กองทัพ")),
)


def number(value: Any) -> float:
    try:
        found = float(value)
    except (TypeError, ValueError):
        return 0.0
    return found if math.isfinite(found) else 0.0


def day(value: Any) -> str:
    """The date as 2026-01-31, or nothing: text in the wrong column must not reach the published result."""
    try:
        return dt.date.fromisoformat(str(value)[:10]).isoformat()
    except ValueError:
        return ""


def select(rows: Iterable[dict[str, Any]], odd_prices: bool = True) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """The tenders the question is about, by announcement, and how many rows each rule left out.

    A price over 1.5 times or under a tenth of the reference price may be a typing error, which nobody has checked. It
    stays in: a bidder cannot tell beforehand which tender will end like that. Without ``odd_prices`` it is left out, to
    show how much those few rows weigh.
    """
    kept: list[dict[str, Any]] = []
    left_out: dict[str, int] = defaultdict(int)
    for row in rows:
        reference, agreed = number(row.get("price_build")), number(row.get("sum_price_agree"))
        name = " ".join(str(row.get("project_name") or "").split())
        announced, signed = day(row.get("announce_date")), day(row.get("transaction_date"))
        if OPEN_BIDDING not in str(row.get("purchase_method_name") or ""):
            left_out["not open e-bidding"] += 1
        elif row.get("project_type_name") == BUILDING_WORK or not IT_WORDS.search(METHOD_WORDS.sub(" ", name)):
            left_out["not IT work by its name"] += 1
        elif reference <= 0 or agreed <= 0 or not announced or not signed or signed < announced:
            left_out["no price or date"] += 1
        elif not odd_prices and not -0.5 <= 1 - agreed / reference <= 0.9:
            left_out["price far from the reference price, not checked"] += 1
        else:
            buyer = str(row.get("dept_name") or "")
            kept.append({
                "announced": announced, "signed": signed, "reference": reference,
                "discount": 1 - agreed / reference, "buyer": buyer,
                "band": next(label for top, label in BANDS if reference < top),
                "kind": "buy or rent" if row.get("project_type_name") in {"ซื้อ", "เช่า"} else "build or service",
                "buyer_type": next((label for label, words in BUYERS if words.search(buyer)), "other"),
                "ai": "ปัญญาประดิษฐ์" in name, "care": "บำรุงรักษา" in name,
            })
    return sorted(kept, key=lambda r: (r["announced"], r["signed"], r["reference"], r["discount"], r["buyer"], json.dumps(r, sort_keys=True))), dict(left_out)


def fingerprint(kept: Sequence[dict[str, Any]]) -> str:
    """Tells whether two runs used the same tenders. The Gold run changes daily, so the same command can read other data."""
    text = json.dumps([{**r, "discount": round(r["discount"], 9)} for r in kept], ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def split(rows: Sequence[dict[str, Any]], share: float = TEST_SHARE, cut: str = "") -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """What was signed before the cut-off day, and what was announced from that day on; rows come by announcement."""
    if len(rows) < 2:
        raise ValueError("not enough tenders to split")
    cut = cut or rows[int(len(rows) * (1 - share))]["announced"]
    past, test = [r for r in rows if r["signed"] < cut], [r for r in rows if r["announced"] >= cut]
    if not past or not test:
        raise ValueError("every tender is on one side of the split")
    return past, test


def quantile(values: Sequence[float], q: float) -> float:
    ordered = sorted(values)
    place = q * (len(ordered) - 1)
    low = math.floor(place)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (place - low)


def pinball(actual: float, guess: float, q: float) -> float:
    return q * (actual - guess) if actual >= guess else (1 - q) * (guess - actual)


def loss(actual: float, guesses: Sequence[float]) -> float:
    return sum(pinball(actual, g, q) for g, q in zip(guesses, QUANTILES, strict=True)) / len(QUANTILES)


def guess_overall(past: Sequence[dict[str, Any]], test: Sequence[dict[str, Any]]) -> list[list[float]]:
    points = [quantile([r["discount"] for r in past], q) for q in QUANTILES]
    return [points for _ in test]


def guess_group(past: Sequence[dict[str, Any]], test: Sequence[dict[str, Any]]) -> list[list[float]]:
    overall = guess_overall(past, [past[0]])[0]
    groups: dict[tuple[str, str], list[float]] = defaultdict(list)
    for row in past:
        groups[(row["band"], row["kind"])].append(row["discount"])
    points = {}
    for name, values in groups.items():
        weight = len(values) / (len(values) + SHRINK)
        points[name] = [weight * quantile(values, q) + (1 - weight) * o for q, o in zip(QUANTILES, overall, strict=True)]
    return [points.get((r["band"], r["kind"]), overall) for r in test]


def features(row: dict[str, Any]) -> list[float]:
    kinds = [label for label, _ in BUYERS] + ["other"]
    return [math.log10(row["reference"]), float(row["kind"] == "buy or rent"), float(row["ai"]), float(row["care"]),
            *[float(row["buyer_type"] == k) for k in kinds]]


def guess_model(past: Sequence[dict[str, Any]], test: Sequence[dict[str, Any]]) -> list[list[float]]:
    from sklearn.ensemble import HistGradientBoostingRegressor

    x, y, ask = [features(r) for r in past], [r["discount"] for r in past], [features(r) for r in test]
    columns = [
        HistGradientBoostingRegressor(
            loss="quantile", quantile=q, max_iter=80, learning_rate=0.05, max_leaf_nodes=6,
            min_samples_leaf=25, l2_regularization=1.0, early_stopping=False, random_state=0,
        ).fit(x, y).predict(ask)
        for q in QUANTILES
    ]
    # Sorted, so that the 90 % point is never below the 75 % point.
    return [sorted(float(c[i]) for c in columns) for i in range(len(test))]


def mean_by_buyer(test: Sequence[dict[str, Any]], values: Sequence[float], draws: int = DRAWS, seed: int = 0) -> tuple[float, float, float]:
    """The mean of one value a tender, with a 95 % interval from resampling whole buyers."""
    by_buyer: dict[str, list[float]] = defaultdict(list)
    for row, value in zip(test, values, strict=True):
        by_buyer[row["buyer"]].append(value)
    groups = [(sum(v), len(v)) for v in by_buyer.values()]
    rng = random.Random(seed)
    means = []
    for _ in range(draws):
        picked = rng.choices(groups, k=len(groups))
        means.append(sum(total for total, _ in picked) / sum(n for _, n in picked))
    return sum(t for t, _ in groups) / sum(n for _, n in groups), quantile(means, 0.025), quantile(means, 0.975)


def difference(test: Sequence[dict[str, Any]], guesses: Sequence[Sequence[float]], base: Sequence[Sequence[float]],
               draws: int = DRAWS, seed: int = 0) -> tuple[float, float, float]:
    """Mean loss minus the baseline's, with its 95 % interval."""
    return mean_by_buyer(test, [loss(r["discount"], g) - loss(r["discount"], o) for r, g, o in zip(test, guesses, base, strict=True)], draws, seed)


def study(rows: Iterable[dict[str, Any]], *, draws: int = DRAWS, with_model: bool = True, odd_prices: bool = True,
          cut: str = "") -> dict[str, Any]:
    kept, left_out = select(rows, odd_prices)
    past, test = split(kept, cut=cut)
    ways = {"overall": guess_overall, "group": guess_group} | ({"model": guess_model} if with_model else {})
    guesses = {name: way(past, test) for name, way in ways.items()}
    result: dict[str, Any] = {
        "tenders": len(kept), "data_fingerprint": fingerprint(kept), "left_out": left_out,
        "cut_off": cut or test[0]["announced"],
        "past": {"tenders": len(past), "signed_from": min(r["signed"] for r in past), "signed_to": max(r["signed"] for r in past)},
        "test": {"tenders": len(test), "announced_from": test[0]["announced"], "announced_to": test[-1]["announced"],
                 "buyers": len({r["buyer"] for r in test})},
        "in_neither": len(kept) - len(past) - len(test),
        "discount": {}, "guesses": {},
    }
    cuts: dict[str, list[float]] = {"all": [r["discount"] for r in kept]}
    for row in kept:
        for part in ("band", "kind", "buyer_type"):
            cuts.setdefault(row[part], []).append(row["discount"])
    for name, values in cuts.items():
        if name == "all" or len(values) >= 20:  # a smaller group says little and could point at one buyer
            result["discount"][name] = {"tenders": len(values), **{f"p{round(q * 100)}": round(quantile(values, q), 4) for q in QUANTILES},
                                        "under_1_percent": round(sum(v < 0.01 for v in values) / len(values), 3)}
    for name, guess in guesses.items():
        inside = mean_by_buyer(test, [float(g[0] <= r["discount"] <= g[-1]) for r, g in zip(test, guess, strict=True)], draws)
        entry = {"loss": round(sum(loss(r["discount"], g) for r, g in zip(test, guess, strict=True)) / len(test), 5),
                 "inside_80_percent_range": [round(v, 3) for v in inside]}
        if name != "overall":
            mean, low, high = difference(test, guess, guesses["overall"], draws)
            entry |= {"against_overall": [round(mean, 5), round(low, 5), round(high, 5)], "better": high < 0}
        result["guesses"][name] = entry
    return result


def both(rows: Sequence[dict[str, Any]], cut: str = "", **options: Any) -> dict[str, Any]:
    """The study on every tender, and beside it the same without the odd prices, split on the same day."""
    result = study(rows, cut=cut, **options)
    try:
        usual = study(rows, odd_prices=False, cut=result["cut_off"], **options)
    except ValueError:  # nothing is left on one side of that day: there is no such comparison
        return result | {"without_odd_prices": None}
    return result | {"without_odd_prices": {"tenders": usual["tenders"], "discount": usual["discount"]["all"], "guesses": usual["guesses"]}}


NAMES = {
    "all": "ทุกงาน", "under 2 million": "ต่ำกว่า 2 ล้านบาท", "2 to 10 million": "2 ถึง 10 ล้านบาท", "over 10 million": "เกิน 10 ล้านบาท",
    "build or service": "จ้างทำหรือบริการ", "buy or rent": "ซื้อหรือเช่า", "university or school": "สถานศึกษา",
    "hospital or health": "โรงพยาบาลและสาธารณสุข", "local government": "ท้องถิ่น", "state enterprise": "รัฐวิสาหกิจ",
    "department": "กรมและสำนักงาน", "other": "หน่วยงานอื่น",
}


def chart(result: dict[str, Any]) -> str:
    """The range most tenders fall in, one line a group: 10 to 90 % thin, 25 to 75 % thick, the middle one as a dot."""
    groups = [(name, result["discount"][name]) for name in NAMES if name in result["discount"]]
    left, width, row = 210, 520, 34
    top, height = 78, 78 + row * len(groups) + 44
    most = max(0.1, math.ceil(max(g["p90"] for _, g in groups) * 10) / 10)
    least = min(0.0, math.floor(min(g["p10"] for _, g in groups) * 10) / 10)  # below zero: agreed above the reference price

    def x(value: float) -> float:
        return round(left + (value - least) / (most - least) * width, 1)

    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {left + width + 70} {height}" role="img" '
             'font-family="Noto Sans Thai, Sarabun, sans-serif" font-size="14">',
             '<title>ราคาที่ตกลงต่ำกว่าราคากลางเท่าไร</title>', '<rect width="100%" height="100%" fill="#ffffff"/>',
             '<text x="16" y="28" font-size="18" font-weight="700" fill="#1d211f">ราคาที่ตกลงต่ำกว่าราคากลางเท่าไร</text>',
             '<text x="16" y="50" fill="#5a5f57">จุด = ตรงกลาง, เส้นหนา = ครึ่งหนึ่งของงาน, เส้นบาง = 8 ใน 10 งาน</text>']
    for tick in range(round(least * 10), round(most * 10) + 1):
        at = x(tick / 10)
        parts.append(f'<line x1="{at}" x2="{at}" y1="{top - 8}" y2="{height - 36}" stroke="#d3d4cb"/>')
        parts.append(f'<text x="{at}" y="{height - 14}" text-anchor="middle" fill="#5a5f57">{tick * 10}%</text>')
    for i, (name, g) in enumerate(groups):
        y = top + row * i + 12
        parts.append(f'<text x="16" y="{y + 5}" fill="#1d211f">{NAMES[name]} <tspan fill="#5a5f57">({g["tenders"]})</tspan></text>')
        for low, high, thick in (("p10", "p90", 2), ("p25", "p75", 10)):
            parts.append(f'<line x1="{x(g[low])}" x2="{x(g[high])}" y1="{y}" y2="{y}" stroke="#6f9440" stroke-width="{thick}"/>')
        parts.append(f'<circle cx="{x(g["p50"])}" cy="{y}" r="6" fill="#1d3318" stroke="#ffffff" stroke-width="2"/>')
    return "\n".join([*parts, "</svg>"]) + "\n"


def read(path: str) -> list[dict[str, Any]]:
    if path:
        with open(path, encoding="utf-8", newline="") as handle:
            return list(csv.DictReader(handle))
    from data_lake.gov_procurement_marts import read_gold_contracts

    return read_gold_contracts(os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", ""))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--csv", default="", help="a CSV of egp_contracts; without it the newest Gold run is read")
    parser.add_argument("--out", default="", help="write result.json and chart.svg into this folder")
    args = parser.parse_args(argv)
    rows = read(args.csv)
    result = {"measured_at": dt.date.today().isoformat()} | both(rows)
    text = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.out:
        Path(args.out).mkdir(parents=True, exist_ok=True)
        Path(args.out, "result.json").write_text(text, encoding="utf-8")
        Path(args.out, "chart.svg").write_text(chart(result), encoding="utf-8")
    print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
