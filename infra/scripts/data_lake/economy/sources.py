"""One reader for each publisher of economy-sources.yaml. A reader returns series and measured flows.

Every number comes from the publisher named in ``source``. What is worked out here (a sum over a year,
a year-on-year change, a quarter taken out of a year-to-date figure) says so in ``note``.
"""

from __future__ import annotations

import re
import urllib.parse
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

from .fetch import Fetch, SourceError, as_csv, as_json, as_sheets, unzip, zip_rows
from .model import Flow, Link, Series, clean

MONTHS = (
    "jan",
    "feb",
    "mar",
    "apr",
    "may",
    "jun",
    "jul",
    "aug",
    "sep",
    "oct",
    "nov",
    "dec",
)


@dataclass
class Batch:
    series: list[Series] = field(default_factory=list)
    flows: list[Flow] = field(default_factory=list)
    # Series that did not answer this time, and why: the snapshot keeps their last good points.
    unread: dict[str, str] = field(default_factory=dict)


def number(text: Any) -> float | None:
    """A number out of a cell; None for an empty, hidden or not available one."""
    if isinstance(text, (int, float)) and not isinstance(text, bool):
        return float(text)
    value = str(text or "").strip().replace(",", "").rstrip("%")
    if re.fullmatch(r"[-+]?\d*\.?\d+(e[-+]?\d+)?", value, re.I):
        return float(value)
    return None


def _need(found: Any, what: str) -> None:
    if not found:
        raise SourceError(f"nothing found: {what}")


def rolling(
    points: list[tuple[str, float]], size: int, scale: float = 1.0
) -> list[tuple[str, float]]:
    """Sum of the last ``size`` months or quarters. A gap inside the window gives no sum, never a wrong one."""

    def place(period: str) -> int:
        year, part = period.split("-")
        return (
            int(year) * 4 + int(part[1])
            if part.startswith("Q")
            else int(year) * 12 + int(part)
        )

    return [
        (points[i][0], sum(v for _, v in points[i - size + 1 : i + 1]) * scale)
        for i in range(size - 1, len(points))
        if place(points[i][0]) - place(points[i - size + 1][0]) == size - 1
    ]


def one_period(rows: list[tuple[str, Link]]) -> tuple[str, list[Link], str]:
    """Only the links of the newest period: a holder that stopped reporting may not lend its old figure to a new diagram."""
    period = max((p for p, _ in rows), default="")
    late = sorted({f"{x.source} → {x.target}" for p, x in rows if p != period})
    note = f" ไม่รวมรายการที่ยังไม่มีงวดนี้: {', '.join(late)}" if late else ""
    return period, [x for p, x in rows if p == period], note


# --- Federal Reserve: money stock -------------------------------------------------------------

H6_URL = (
    "https://www.federalreserve.gov/datadownload/Output.aspx?rel=H6&series=798e2796917702a5f8423426ba7e6b42"
    "&lastobs=84&from=&to=&filetype=csv&label=include&layout=seriescolumn"
)


def fed_h6(fetch: Fetch) -> Batch:
    rows = as_csv(fetch(H6_URL))
    head = next((r for r in rows if r and r[0] == "Time Period"), None)
    if head is None:
        raise SourceError("no header")
    out = Batch()
    for code, sid, name in (
        ("M2.M", "us-m2", "ปริมาณเงินสหรัฐ M2"),
        ("M1.M", "us-m1", "ปริมาณเงินสหรัฐ M1"),
        ("MMFGB.M", "us-retail-mmf", "กองทุนตลาดเงินรายย่อยสหรัฐ"),
    ):
        _need(code in head, code)
        at = head.index(code)
        points = {
            r[0]: v
            for r in rows
            if re.fullmatch(r"\d{4}-\d{2}", r[0] if r else "")
            and (v := number(r[at])) is not None
        }
        out.series.append(
            Series(
                sid,
                "fed-h6",
                name,
                "global-liquidity",
                "country",
                "USA",
                "พันล้าน USD",
                "M",
                "level",
                clean(points),
                tags=["cash"],
            )
        )
    return out


# --- Federal Reserve: Financial Accounts (who bought which asset) --------------------------------

Z1_URL = "https://www.federalreserve.gov/releases/z1/current/z1_csv_files.zip"
Z1_HOLDERS: dict[str, tuple[str, dict[str, str]]] = {
    "households": (
        "ครัวเรือน",
        {
            "cash": "FA153020005 FA153030005",
            "mmf": "FA153034005",
            "treasuries": "FA153061105",
            "bonds": "FA153063005",
            "stocks": "FA153064105",
            "funds": "FA153064205",
        },
    ),
    "companies": (
        "บริษัท (ไม่ใช่การเงิน)",
        {
            "cash": "FA103020005 FA103030003",
            "mmf": "FA103034000",
            "treasuries": "FA103061103",
            "stocks": "FA103064103",
            "funds": "FA103064203",
        },
    ),
    "foreigners": (
        "ต่างชาติ",
        {
            "cash": "FA263020005 FA263030005",
            "mmf": "FA263034003",
            "treasuries": "FA263061105",
            "bonds": "FA263063005",
            "stocks": "FA263064105",
            "funds": "FA263064203",
        },
    ),
    "banks": (
        "ธนาคาร",
        {"treasuries": "FA703061105", "bonds": "FA703063005", "stocks": "FA703064105"},
    ),
    "central-bank": ("ธนาคารกลางสหรัฐ", {"treasuries": "FA713061103"}),
    "money-funds": (
        "กองทุนตลาดเงิน",
        {"treasuries": "FA633061105", "bonds": "FA633063005"},
    ),
    "mutual-funds": (
        "กองทุนรวม",
        {"treasuries": "FA653061105", "bonds": "FA653063005", "stocks": "FA653064100"},
    ),
    "etfs": (
        "กองทุน ETF",
        {"treasuries": "FA563061103", "bonds": "FA563063003", "stocks": "FA563064100"},
    ),
    "insurers": (
        "ประกันชีวิต",
        {"treasuries": "FA543061105", "bonds": "FA543063005", "stocks": "FA543064105"},
    ),
}
Z1_ASSETS = {
    "cash": "เงินฝากและเงินสด",
    "mmf": "กองทุนตลาดเงิน",
    "treasuries": "พันธบัตรรัฐบาลสหรัฐ",
    "bonds": "หุ้นกู้เอกชน",
    "stocks": "หุ้น",
    "funds": "กองทุนรวม",
}
Z1_BORROWERS = {
    "households": ("FA154104005", "ครัวเรือน"),
    "business": ("FA144104005", "ธุรกิจ"),
    "federal": ("FA314104005", "รัฐบาลกลางสหรัฐ"),
    "states": ("FA214104005", "รัฐและท้องถิ่น"),
    "homes": ("FA153165105", "ครัวเรือน (สินเชื่อที่มีบ้านค้ำ)"),
}


def fed_z1(fetch: Fetch) -> Batch:
    archive = unzip(fetch(Z1_URL))
    wanted = {
        c
        for _, assets in Z1_HOLDERS.values()
        for codes in assets.values()
        for c in codes.split()
    }
    wanted |= {code for code, _ in Z1_BORROWERS.values()}
    found: dict[str, dict[str, float]] = {}
    for name in archive.namelist():
        if (
            not name.startswith("csv/")
            or not name.endswith(".csv")
            or wanted <= found.keys()
        ):
            continue
        rows = as_csv(archive.read(name))
        if not rows or not rows[0]:
            continue
        for at, code in enumerate(rows[0]):
            code = code.removesuffix(".Q")
            if code in wanted and code not in found:
                found[code] = {
                    r[0].replace(":", "-"): v
                    for r in rows[1:]
                    if len(r) > at and (v := number(r[at])) is not None
                }
    missing = sorted(wanted - found.keys())
    if missing:
        raise SourceError(f"codes missing: {' '.join(missing[:5])}")

    out = Batch()
    note = "ซื้อสุทธิเฉลี่ย 4 ไตรมาสล่าสุด คิดเป็นต่อปี ไม่รวมกำไรขาดทุนจากราคา"
    found_links: list[tuple[str, Link]] = []
    for holder, (holder_name, assets) in Z1_HOLDERS.items():
        for asset, codes in assets.items():
            parts = [found[c] for c in codes.split()]
            shared = set.intersection(*(set(p) for p in parts))
            quarterly = clean({q: sum(p[q] for p in parts) / 1000 for q in shared})
            points = rolling(quarterly, 4, 0.25)
            _need(points, f"{holder} {asset}")
            out.series.append(
                Series(
                    f"us-buy-{holder}-{asset}",
                    "fed-z1",
                    f"{holder_name}ซื้อสุทธิ: {Z1_ASSETS[asset]}",
                    "capital-flow",
                    "asset",
                    asset,
                    "พันล้าน USD ต่อปี",
                    "Q",
                    "flow",
                    points,
                    note=note,
                    tags=[asset, holder],
                )
            )
            last, value = points[-1]
            if value > 0:
                found_links.append(
                    (last, Link(holder_name, f"ซื้อ {Z1_ASSETS[asset]}", value))
                )
            elif value < 0:
                found_links.append(
                    (last, Link(f"ขาย {Z1_ASSETS[asset]}", holder_name, -value))
                )
    period, links, late = one_period(found_links)
    out.flows.append(
        Flow(
            "us-who-buys-what",
            "fed-z1",
            "สหรัฐ: ใครขายอะไร แล้วซื้ออะไรแทน",
            "พันล้าน USD ต่อปี",
            period,
            links,
            note
            + " ซ้ายคือสิ่งที่ขายสุทธิ ขวาคือสิ่งที่ซื้อสุทธิ เงินเข้าออกของแต่ละกลุ่มไม่เท่ากัน เพราะมีเงินออมและเงินกู้ใหม่ด้วย"
            + late,
        )
    )
    for borrower, (code, borrower_name) in Z1_BORROWERS.items():
        points = rolling(clean({q: v / 1000 for q, v in found[code].items()}), 4, 0.25)
        out.series.append(
            Series(
                f"us-borrow-{borrower}",
                "fed-z1",
                f"กู้สุทธิ: {borrower_name}",
                "global-liquidity",
                "asset",
                "credit",
                "พันล้าน USD ต่อปี",
                "Q",
                "flow",
                points,
                note=note.replace("ซื้อสุทธิ", "กู้เพิ่มสุทธิ"),
                tags=["credit", borrower],
            )
        )
    return out


# --- US Treasury: foreign purchases of US securities ---------------------------------------------

TIC_URL = "https://ticdata.treasury.gov/resource-center/data-chart-center/tic/Documents/slt_table1.txt"
TIC_COUNTRIES = {
    "Japan": ("JPN", "ญี่ปุ่น"),
    "China, Mainland": ("CHN", "จีน"),
    "United Kingdom": ("GBR", "สหราชอาณาจักร"),
    "Canada": ("CAN", "แคนาดา"),
    "Cayman Islands": ("CYM", "หมู่เกาะเคย์แมน"),
    "Luxembourg": ("LUX", "ลักเซมเบิร์ก"),
    "Ireland": ("IRL", "ไอร์แลนด์"),
    "Belgium": ("BEL", "เบลเยียม"),
    "France": ("FRA", "ฝรั่งเศส"),
    "Germany": ("DEU", "เยอรมนี"),
    "Switzerland": ("CHE", "สวิตเซอร์แลนด์"),
    "Singapore": ("SGP", "สิงคโปร์"),
    "Hong Kong": ("HKG", "ฮ่องกง"),
    "Taiwan": ("TWN", "ไต้หวัน"),
    "Korea, South": ("KOR", "เกาหลีใต้"),
    "India": ("IND", "อินเดีย"),
    "Thailand": ("THA", "ไทย"),
    "Norway": ("NOR", "นอร์เวย์"),
    "Saudi Arabia": ("SAU", "ซาอุดีอาระเบีย"),
    "Brazil": ("BRA", "บราซิล"),
}
TIC_ASSETS = {
    "treas": "พันธบัตรรัฐบาลสหรัฐ",
    "agcy": "หุ้นกู้หน่วยงานรัฐ",
    "corp": "หุ้นกู้เอกชน",
    "eqty": "หุ้น",
}


def us_tic(fetch: Fetch) -> Batch:
    rows = as_csv(fetch(TIC_URL), "\t")
    head = next((r for r in rows if r[:3] == ["country", "country_code", "date"]), None)
    if head is None:
        raise SourceError("no header")
    columns = {
        asset: head.index(f"for_lt_{asset}_net") for asset in ("total", *TIC_ASSETS)
    }
    data: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)
    for r in rows:
        if len(r) < len(head) or not re.fullmatch(r"\d{4}-\d{2}", r[2].strip()):
            continue
        country = r[0].strip()
        if country == "Grand Total":
            country = "All"
        for asset, at in columns.items():
            if (v := number(r[at])) is not None:
                data[country, asset][r[2].strip()] = v / 1000
    _need(data.get(("All", "total")), "Grand Total")
    out = Batch()
    note = "ซื้อสุทธิรวม 12 เดือน แยกตามประเทศที่ฝากหลักทรัพย์ไว้ ซึ่งอาจไม่ใช่ประเทศของเจ้าของเงิน"
    found_links: list[tuple[str, Link]] = []
    for country, (iso, name) in {
        "All": ("WLD", "ต่างชาติทั้งหมด"),
        **TIC_COUNTRIES,
    }.items():
        points = rolling(clean(data.get((country, "total"), {})), 12)
        if not points:
            continue
        out.series.append(
            Series(
                f"tic-net-{iso.lower()}",
                "us-tic",
                f"{name}ซื้อหลักทรัพย์สหรัฐสุทธิ",
                "capital-flow",
                "world" if iso == "WLD" else "country",
                iso,
                "พันล้าน USD ใน 12 เดือน",
                "M",
                "flow",
                points,
                note=note,
                tags=["foreign"],
            )
        )
        for asset, asset_name in TIC_ASSETS.items():
            yearly = rolling(clean(data.get((country, asset), {})), 12)
            if not yearly:
                continue
            if iso == "WLD":
                out.series.append(
                    Series(
                        f"tic-net-wld-{asset}",
                        "us-tic",
                        f"ต่างชาติซื้อสุทธิ: {asset_name}",
                        "capital-flow",
                        "world",
                        asset,
                        "พันล้าน USD ใน 12 เดือน",
                        "M",
                        "flow",
                        yearly,
                        note=note,
                        tags=["foreign", asset],
                    )
                )
                continue
            last, value = yearly[-1]
            if value > 0:
                found_links.append((last, Link(name, f"ซื้อ {asset_name}", value)))
            elif value < 0:
                found_links.append((last, Link(f"ขาย {asset_name}", name, -value)))
    _need(len(out.series) > 12, "countries")
    period, links, late = one_period(found_links)
    out.flows.append(
        Flow(
            "foreign-into-us",
            "us-tic",
            "เงินต่างชาติเข้าออกหลักทรัพย์สหรัฐ รายประเทศ",
            "พันล้าน USD ใน 12 เดือน",
            period,
            links,
            note + late,
        )
    )
    return out


# --- CFTC: how large traders are positioned -------------------------------------------------------

CFTC_TFF = "https://publicreporting.cftc.gov/resource/gpe5-46if.json"
CFTC_COMMODITY = "https://publicreporting.cftc.gov/resource/72hh-3qpy.json"
CFTC_FINANCIAL = {
    "13874+": ("stocks", "หุ้นสหรัฐ S&P 500", "asset-rotation", "asset"),
    "20974+": ("nasdaq", "หุ้นเทคโนโลยี Nasdaq", "asset-rotation", "asset"),
    "043602": ("treasuries", "พันธบัตรสหรัฐ 10 ปี", "asset-rotation", "asset"),
    "133741": ("bitcoin", "บิตคอยน์", "asset-rotation", "asset"),
    "146021": ("ether", "อีเธอร์", "asset-rotation", "asset"),
    "099741": ("eur", "เงินยูโร", "asset-rotation", "asset"),
    "097741": ("jpy", "เงินเยน", "asset-rotation", "asset"),
    "098662": ("usd", "ดอลลาร์สหรัฐ", "asset-rotation", "asset"),
}
# S&P sector futures. The code and the sector are read from the contract name, never assumed.
CFTC_SECTORS = {
    "TECHNOLOGY": ("technology", "เทคโนโลยี"),
    "FINANCIAL": ("financials", "การเงิน"),
    "HEALTH": ("health", "สุขภาพ"),
    "ENERGY": ("energy", "พลังงาน"),
    "INDUSTRIAL": ("industrials", "อุตสาหกรรม"),
    "UTILITIES": ("utilities", "สาธารณูปโภค"),
    "STAPLES": ("staples", "สินค้าจำเป็น"),
    "DISCRETIONARY": ("discretionary", "สินค้าฟุ่มเฟือย"),
    "MATERIALS": ("materials", "วัสดุ"),
    "COMMUNICATION": ("communication", "สื่อสาร"),
    "REAL ESTATE": ("real-estate", "อสังหาริมทรัพย์"),
}
CFTC_NOTE = "ซื้อหักขายของผู้จัดการกองทุน เทียบกับสัญญาทั้งหมด เป็นการวางเดิมพัน ไม่ใช่เงินที่ไหลเข้าจริง"


def _cftc(fetch: Fetch, base: str, where: str) -> list[dict[str, Any]]:
    query = urllib.parse.urlencode(
        {"$where": where, "$order": "report_date_as_yyyy_mm_dd", "$limit": "20000"}
    )
    rows = as_json(fetch(f"{base}?{query}"))
    if not isinstance(rows, list):
        raise SourceError("unexpected answer")
    return rows


def _net_share(row: dict[str, Any], long_key: str, short_key: str) -> float | None:
    long, short, total = (
        number(row.get(long_key)),
        number(row.get(short_key)),
        number(row.get("open_interest_all")),
    )
    if long is None or short is None or not total:
        return None
    return round((long - short) / total * 100, 2)


def cftc(fetch: Fetch) -> Batch:
    since = f"report_date_as_yyyy_mm_dd > '{date.today() - timedelta(days=5 * 365)}'"
    codes = ",".join(f"'{c}'" for c in CFTC_FINANCIAL)
    out = Batch()
    rows = _cftc(fetch, CFTC_TFF, f"cftc_contract_market_code in({codes}) AND {since}")
    lines: dict[str, dict[str, float]] = defaultdict(dict)
    for r in rows:
        value = _net_share(r, "asset_mgr_positions_long", "asset_mgr_positions_short")
        if value is not None:
            lines[r["cftc_contract_market_code"].strip()][
                r["report_date_as_yyyy_mm_dd"][:10]
            ] = value
    for code, (key, name, module, level) in CFTC_FINANCIAL.items():
        if len(lines.get(code, {})) > 1:
            out.series.append(
                Series(
                    f"cftc-{key}",
                    "cftc",
                    f"กองทุนถือสุทธิ: {name}",
                    module,
                    level,
                    key,
                    "% ของสัญญา",
                    "W",
                    "level",
                    clean(lines[code]),
                    note=CFTC_NOTE,
                    tags=[key, "positioning"],
                )
            )
    sectors: dict[str, dict[str, float]] = defaultdict(dict)
    size: dict[str, dict[str, float]] = defaultdict(dict)
    for r in _cftc(
        fetch, CFTC_TFF, f"market_and_exchange_names like '%SECTOR%' AND {since}"
    ) + _cftc(
        fetch,
        CFTC_TFF,
        f"market_and_exchange_names like 'E-MINI S&P%INDEX%' AND {since}",
    ):
        market = str(r.get("market_and_exchange_names", "")).upper()
        name_key = next((k for k in CFTC_SECTORS if k in market), None)
        value = _net_share(r, "asset_mgr_positions_long", "asset_mgr_positions_short")
        if name_key is None or value is None or "MICRO" in market:
            continue
        day, total = (
            r["report_date_as_yyyy_mm_dd"][:10],
            number(r.get("open_interest_all")) or 0,
        )
        if total > size[name_key].get(
            day, 0
        ):  # two contracts for one sector: keep the larger
            size[name_key][day] = total
            sectors[name_key][day] = value
    for name_key, points in sectors.items():
        key, name = CFTC_SECTORS[name_key]
        if len(points) > 26:
            out.series.append(
                Series(
                    f"cftc-sector-{key}",
                    "cftc",
                    f"กองทุนถือสุทธิ: กลุ่ม{name}",
                    "sector-rotation",
                    "industry",
                    key,
                    "% ของสัญญา",
                    "W",
                    "level",
                    clean(points),
                    note=CFTC_NOTE,
                    tags=["sector", "positioning"],
                )
            )
    metals = {
        "088691": ("gold", "ทองคำ"),
        "084691": ("silver", "เงิน (โลหะ)"),
        "085692": ("copper", "ทองแดง"),
        "067651": ("oil", "น้ำมันดิบ WTI"),
    }
    codes = ",".join(f"'{c}'" for c in metals)
    lines = defaultdict(dict)
    for r in _cftc(
        fetch, CFTC_COMMODITY, f"cftc_contract_market_code in({codes}) AND {since}"
    ):
        value = _net_share(
            r, "m_money_positions_long_all", "m_money_positions_short_all"
        )
        if value is not None:
            lines[r["cftc_contract_market_code"].strip()][
                r["report_date_as_yyyy_mm_dd"][:10]
            ] = value
    for code, (key, name) in metals.items():
        if len(lines.get(code, {})) > 1:
            out.series.append(
                Series(
                    f"cftc-{key}",
                    "cftc",
                    f"กองทุนถือสุทธิ: {name}",
                    "asset-rotation",
                    "asset",
                    key,
                    "% ของสัญญา",
                    "W",
                    "level",
                    clean(lines[code]),
                    note=CFTC_NOTE,
                    tags=[key, "positioning"],
                )
            )
    _need(len(out.series) > 8, "contracts")
    return out


# --- Bureau of Labor Statistics -------------------------------------------------------------------

BLS_URL = "https://api.bls.gov/publicAPI/v1/timeseries/data/"
BLS_JOBS = {
    "CES0000000001": ("total", "ทุกสาขา"),
    "CES2000000001": ("construction", "ก่อสร้าง"),
    "CES3000000001": ("manufacturing", "โรงงาน"),
    "CES4142000001": ("wholesale", "ค้าส่ง"),
    "CES4200000001": ("retail", "ค้าปลีก"),
    "CES4300000001": ("transport", "ขนส่งและคลังสินค้า"),
    "CES5000000001": ("information", "สื่อและข้อมูล"),
    "CES5500000001": ("finance", "การเงิน"),
    "CES6000000001": ("professional", "บริการธุรกิจ"),
    "CES6054120001": ("accounting", "บัญชี"),
    "CES6054150001": ("it-services", "รับทำระบบคอมพิวเตอร์"),
    "CES6054160001": ("consulting", "ที่ปรึกษา"),
    "CES6054180001": ("advertising", "โฆษณา"),
    "CES6056132001": ("temp-help", "พนักงานชั่วคราว"),
    "CES6500000001": ("education-health", "การศึกษาและสุขภาพ"),
    "CES7000000001": ("leisure", "ท่องเที่ยว โรงแรม ร้านอาหาร"),
    "CES9000000001": ("government", "รัฐบาล"),
}


def bls(fetch: Fetch) -> Batch:
    extra = {
        "LNS14000000": ("us-unemployment", "อัตราว่างงานสหรัฐ", "%", "level"),
        "LNS12027714": (
            "us-self-employed",
            "ผู้ทำงานอิสระในสหรัฐ (ไม่จดบริษัท)",
            "พันคน",
            "count",
        ),
        "CES0500000003": ("us-hourly-pay", "ค่าแรงเฉลี่ยต่อชั่วโมงสหรัฐ", "USD", "price"),
        "CUUR0000SA0": ("us-cpi", "ดัชนีราคาผู้บริโภคสหรัฐ", "ดัชนี", "index"),
    }
    ids = [*BLS_JOBS, *extra]
    this_year = date.today().year
    answer = as_json(
        fetch(
            BLS_URL,
            {
                "seriesid": ids,
                "startyear": str(this_year - 6),
                "endyear": str(this_year),
            },
        )
    )
    if not isinstance(answer, dict) or answer.get("status") != "REQUEST_SUCCEEDED":
        raise SourceError("request refused (25 a day without a key)")
    lines = {}
    for item in answer["Results"]["series"]:
        lines[item["seriesID"]] = clean(
            {
                f"{d['year']}-{d['period'][1:]}": v
                for d in item["data"]
                if re.fullmatch(r"M(0[1-9]|1[0-2])", d["period"])
                and (v := number(d["value"])) is not None
            }
        )
    out = Batch()
    for code, (key, name) in BLS_JOBS.items():
        if lines.get(code):
            out.series.append(
                Series(
                    f"us-jobs-{key}",
                    "bls",
                    f"จำนวนงานในสหรัฐ: {name}",
                    "labor-market",
                    "country" if key == "total" else "industry",
                    "USA" if key == "total" else key,
                    "พันคน",
                    "M",
                    "count",
                    lines[code],
                    tags=["jobs", key],
                )
            )
    for code, (sid, name, unit, kind) in extra.items():
        if lines.get(code):
            module = (
                "freelance-economy" if sid == "us-self-employed" else "labor-market"
            )
            out.series.append(
                Series(
                    sid,
                    "bls",
                    name,
                    module,
                    "country",
                    "USA",
                    unit,
                    "M",
                    kind,
                    lines[code],
                    tags=["jobs"],
                )
            )
    _need(len(out.series) > 15, "series")
    return out


# --- Bureau of Economic Analysis: what companies and consumers spend on ---------------------------

BEA_URL = "https://apps.bea.gov/national/Release/TXT/NipaDataQ.txt"
BEA_BUSINESS = {
    "B009RC": ("structures", "อาคารและโรงงาน"),
    "B935RC": ("computers", "คอมพิวเตอร์"),
    "Y033RC": ("equipment", "เครื่องจักรและอุปกรณ์ทั้งหมด"),
    "Y034RC": ("info-equipment", "อุปกรณ์ข้อมูลและสื่อสาร"),
    "B985RC": ("software", "ซอฟต์แวร์"),
    "Y006RC": ("research", "วิจัยและพัฒนา"),
    "Y020RC": ("entertainment", "หนัง เพลง หนังสือ และสื่อ"),
}
BEA_CONSUMER = {
    "DMOTRC": ("vehicles", "รถยนต์"),
    "DFDHRC": ("furnishings", "ของใช้ในบ้าน"),
    "DREQRC": ("recreation-goods", "อุปกรณ์บันเทิงและคอมพิวเตอร์"),
    "DFXARC": ("groceries", "อาหารซื้อกลับบ้าน"),
    "DCLORC": ("clothing", "เสื้อผ้า"),
    "DGOERC": ("fuel", "น้ำมันและพลังงาน"),
    "DHUTRC": ("housing", "ที่อยู่อาศัยและค่าน้ำค่าไฟ"),
    "DHLCRC": ("health", "สุขภาพ"),
    "DTRSRC": ("transport", "ขนส่ง"),
    "DRCARC": ("recreation", "บันเทิงและสันทนาการ"),
    "DFSARC": ("eating-out", "กินนอกบ้านและที่พัก"),
    "DIFSRC": ("finance", "การเงินและประกัน"),
    "DOTSRC": ("other-services", "บริการอื่น (การศึกษา สื่อสาร ฯลฯ)"),
}
BEA_TOTALS = {
    "A191RC": ("us-gdp", "ผลผลิตรวมสหรัฐ (GDP)", "industry-intelligence"),
    "DPCERC": ("us-consumer-total", "ผู้บริโภคสหรัฐใช้เงินรวม", "consumer-spending"),
    "A008RC": ("us-business-total", "ธุรกิจสหรัฐลงทุนรวม", "business-spending"),
    "A011RC": ("us-housing-investment", "การสร้างและซื้อบ้านใหม่ในสหรัฐ", "asset-rotation"),
    "B020RC": ("us-exports", "สหรัฐส่งออก", "global-trade"),
    "B021RC": ("us-imports", "สหรัฐนำเข้า", "global-trade"),
}


def bea(fetch: Fetch) -> Batch:
    wanted = BEA_BUSINESS.keys() | BEA_CONSUMER.keys() | BEA_TOTALS.keys()
    lines: dict[str, dict[str, float]] = defaultdict(dict)
    for row in as_csv(fetch(BEA_URL)):
        if (
            len(row) == 3
            and row[0] in wanted
            and (m := re.fullmatch(r"(\d{4})Q([1-4])", row[1]))
        ):
            value = number(row[2])
            if value is not None and int(m[1]) >= 2010:
                lines[row[0]][f"{m[1]}-Q{m[2]}"] = value / 1000
    missing = sorted(wanted - lines.keys())
    if missing:
        raise SourceError(f"codes missing: {' '.join(missing)}")
    out = Batch()
    unit = "พันล้าน USD ต่อปี"
    for groups, module, prefix, payer in (
        (BEA_BUSINESS, "business-spending", "us-business", "ธุรกิจสหรัฐ"),
        (BEA_CONSUMER, "consumer-spending", "us-consumer", "ผู้บริโภคสหรัฐ"),
    ):
        found_links: list[tuple[str, Link]] = []
        for code, (key, name) in groups.items():
            points = clean(lines[code])
            out.series.append(
                Series(
                    f"{prefix}-{key}",
                    "bea",
                    f"{payer}จ่าย: {name}",
                    module,
                    "industry",
                    key,
                    unit,
                    "Q",
                    "flow",
                    points,
                    tags=["spending", key],
                )
            )
            if (
                key != "computers" and key != "info-equipment"
            ):  # both are inside equipment
                found_links.append((points[-1][0], Link(payer, name, points[-1][1])))
        period, links, late = one_period(found_links)
        whole = lines["A008RC" if groups is BEA_BUSINESS else "DPCERC"].get(period)
        rest = (whole or 0) - sum(x.value for x in links)
        if rest > 1:
            links.append(Link(payer, "อื่น ๆ ที่ไม่ได้แยกไว้", rest))
            late += " รายการอื่น ๆ คำนวณจากยอดรวมลบรายการที่แยก"
        out.flows.append(
            Flow(
                f"{prefix}-spending",
                "bea",
                f"{payer}จ่ายเงินไปกับอะไร",
                unit,
                period,
                links,
                "บัญชีรายได้ประชาชาติ ปรับฤดูกาลแล้ว ยังไม่หักเงินเฟ้อ" + late,
                module=module,
            )
        )
    for code, (sid, name, module) in BEA_TOTALS.items():
        out.series.append(
            Series(
                sid,
                "bea",
                name,
                module,
                "country",
                "USA",
                unit,
                "Q",
                "flow",
                clean(lines[code]),
                tags=["total"],
            )
        )
    return out


# --- Census Bureau: new businesses, shops and what companies say ----------------------------------

BFS_URL = "https://www.census.gov/econ/bfs/csv/bfs_monthly.csv"
MARTS_URL = "https://www.census.gov/econ_getzippedfile/?programCode=MARTS"
BTOS_NATIONAL = "https://www.census.gov/hfp/btos/downloads/National.xlsx"
BTOS_SECTOR = "https://www.census.gov/hfp/btos/downloads/Sector.xlsx"
NAICS = {
    "11": ("farming", "เกษตร"),
    "21": ("mining", "เหมืองและพลังงาน"),
    "22": ("utilities", "สาธารณูปโภค"),
    "23": ("construction", "ก่อสร้าง"),
    "42": ("wholesale", "ค้าส่ง"),
    "51": ("information", "สื่อและซอฟต์แวร์"),
    "52": ("finance", "การเงินและประกัน"),
    "53": ("real-estate", "อสังหาริมทรัพย์และให้เช่า"),
    "54": ("professional", "บริการวิชาชีพและที่ปรึกษา"),
    "56": ("admin-support", "บริการสนับสนุนธุรกิจ"),
    "61": ("education", "การศึกษา"),
    "62": ("health", "สุขภาพ"),
    "71": ("arts", "ศิลปะและบันเทิง"),
    "72": ("food-lodging", "ร้านอาหารและที่พัก"),
    "81": ("other-services", "บริการอื่น"),
    "31": ("manufacturing", "โรงงาน"),
    "44": ("retail", "ค้าปลีก"),
    "48": ("transport", "ขนส่งและคลังสินค้า"),
    "MNF": ("manufacturing", "โรงงาน"),
    "RET": ("retail", "ค้าปลีก"),
    "TW": ("transport", "ขนส่งและคลังสินค้า"),
}


def census_bfs(fetch: Fetch) -> Batch:
    lines: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)
    for row in as_csv(fetch(BFS_URL))[1:]:
        if (
            len(row) == 17
            and row[0] == "A"
            and row[3] == "US"
            and row[2] in ("BA_BA", "BA_HBA")
        ):
            for month, cell in enumerate(row[5:], 1):
                if (v := number(cell)) is not None:
                    lines[row[1].removeprefix("NAICS"), row[2]][
                        f"{row[4]}-{month:02d}"
                    ] = v
    _need(lines.get(("TOTAL", "BA_BA")), "total")
    note = "จำนวนคำขอเปิดกิจการ ปรับฤดูกาลแล้ว ไม่ใช่จำนวนเงินลงทุน"
    out = Batch()
    for (sector, kind), points in lines.items():
        if sector == "TOTAL":
            sid, name = (
                ("us-new-business", "คำขอเปิดกิจการใหม่ในสหรัฐ")
                if kind == "BA_BA"
                else ("us-new-business-likely", "คำขอเปิดกิจการที่น่าจะจ้างคน")
            )
            out.series.append(
                Series(
                    sid,
                    "census-bfs",
                    name,
                    "startup-vc",
                    "country",
                    "USA",
                    "คำขอต่อเดือน",
                    "M",
                    "count",
                    clean(points),
                    note=note,
                )
            )
        elif kind == "BA_BA" and sector in NAICS:
            key, name = NAICS[sector]
            out.series.append(
                Series(
                    f"us-new-business-{key}",
                    "census-bfs",
                    f"กิจการเปิดใหม่ในสหรัฐ: {name}",
                    "startup-vc",
                    "industry",
                    key,
                    "คำขอต่อเดือน",
                    "M",
                    "count",
                    clean(points),
                    note=note,
                    tags=["new-business", key],
                )
            )
    return out


MARTS = {
    "44X72": ("us-retail-total", "ค้าปลีกและร้านอาหารสหรัฐรวม", "country", "USA"),
    "454": (
        "us-retail-online",
        "ร้านออนไลน์และขายไม่ผ่านหน้าร้าน",
        "industry",
        "online-retail",
    ),
    "4522": ("us-retail-department", "ห้างสรรพสินค้า", "industry", "department-stores"),
    "722": ("us-retail-restaurants", "ร้านอาหารและเครื่องดื่ม", "industry", "restaurants"),
    "4451": ("us-retail-grocery", "ร้านขายของชำ", "industry", "grocery"),
    "448": ("us-retail-clothing", "ร้านเสื้อผ้า", "industry", "clothing"),
    "443": ("us-retail-electronics", "ร้านเครื่องใช้ไฟฟ้า", "industry", "electronics"),
    "442": ("us-retail-furniture", "ร้านเฟอร์นิเจอร์", "industry", "furniture"),
    "444": ("us-retail-building", "วัสดุก่อสร้างและสวน", "industry", "building-materials"),
    "446": ("us-retail-health", "ร้านสุขภาพและความงาม", "industry", "health-retail"),
    "451": ("us-retail-hobby", "กีฬา งานอดิเรก เครื่องดนตรี หนังสือ", "industry", "hobby"),
}


def census_marts(fetch: Fetch) -> Batch:
    archive = unzip(fetch(MARTS_URL))
    name = next((n for n in archive.namelist() if n.lower().endswith(".csv")), None)
    if name is None:
        raise SourceError("no data file")
    section = ""
    categories: dict[str, str] = {}
    periods: dict[str, str] = {}
    lines: dict[str, dict[str, float]] = defaultdict(dict)
    for row in as_csv(archive.read(name)):
        if len(row) == 1:
            section = row[0].strip()
        elif section == "CATEGORIES" and row and row[0].isdigit():
            categories[row[0]] = row[1]
        elif section == "TIME PERIODS" and row and row[0].isdigit():
            month, year = row[1].split("-")
            periods[row[0]] = f"{year}-{MONTHS.index(month.lower()) + 1:02d}"
        elif section == "DATA" and len(row) == 7 and row[0].isdigit():
            # sales (dt 1), a value and not its error (et 0), adjusted for the season
            if (
                row[2] == "1"
                and row[3] == "0"
                and row[5] == "1"
                and (v := number(row[6])) is not None
            ):
                lines[categories.get(row[1], "")][periods[row[0]]] = v / 1000
    out = Batch()
    for code, (sid, label, level, entity) in MARTS.items():
        points = clean(lines.get(code, {}))
        if len(points) > 24:
            out.series.append(
                Series(
                    sid,
                    "census-marts",
                    f"ยอดขาย: {label}",
                    "consumer-spending",
                    level,
                    entity,
                    "พันล้าน USD ต่อเดือน",
                    "M",
                    "flow",
                    points,
                    note="ปรับฤดูกาลแล้ว เดือนล่าสุดเป็นตัวเลขเบื้องต้น",
                    tags=["retail", entity],
                )
            )
    _need(len(out.series) > 7, "categories")
    return out


def _btos_period(cycle: str) -> str:
    """A survey round such as 202625 covers two weeks; its period is given as the end of that round."""
    year, number_ = int(cycle[:4]), int(cycle[4:])
    return (date(year, 1, 1) + timedelta(days=14 * number_ - 1)).isoformat()


def _btos_lines(
    rows: list[list[Any]], wanted: Callable[[list[Any]], str | None], first: int
) -> dict[str, list[tuple[str, float]]]:
    head = [str(c or "").strip() for c in rows[0]]
    cycles = {
        i: _btos_period(c)
        for i, c in enumerate(head)
        if i >= first and re.fullmatch(r"20\d{4}", c)
    }
    lines = {}
    for row in rows[1:]:
        key = wanted(row)
        if key is not None:
            lines[key] = clean(
                {
                    p: v
                    for i, p in cycles.items()
                    if i < len(row) and (v := number(row[i])) is not None
                }
            )
    return lines


def census_btos(fetch: Fetch) -> Batch:
    national, sector = as_sheets(fetch(BTOS_NATIONAL)), as_sheets(fetch(BTOS_SECTOR))
    note = (
        "แบบสำรวจธุรกิจทุก 2 สัปดาห์ วันที่เป็นวันโดยประมาณของรอบ ถ้อยคำของคำถามเรื่อง AI เคยเปลี่ยน"
    )
    out = Batch()

    def ai_question(row: list[Any], at: int) -> str | None:
        question, answer = str(row[at] or "").lower(), str(row[at + 2] or "")
        if answer != "Yes" or "intelligence" not in question:
            return None
        if question.startswith("in the last two weeks, did this business use"):
            return "now"
        return "next" if question.startswith("during the next six months") else None

    lines = _btos_lines(national["Response Estimates"], lambda r: ai_question(r, 1), 4)
    for key, sid, name in (
        ("now", "us-ai-use", "ธุรกิจสหรัฐที่ใช้ AI แล้ว"),
        ("next", "us-ai-plan", "ธุรกิจสหรัฐที่จะใช้ AI ใน 6 เดือน"),
    ):
        _need(lines.get(key), f"AI question {key}")
        out.series.append(
            Series(
                sid,
                "census-btos",
                name,
                "technology-adoption",
                "country",
                "USA",
                "% ของธุรกิจ",
                "W",
                "share",
                lines[key],
                note=note,
                tags=["ai"],
            )
        )
    index = _btos_lines(
        national["Index Estimates"],
        lambda r: str(r[0]) if r[0] in ("Revenues", "Demand") else None,
        1,
    )
    for key, sid, name in (
        ("Demand", "us-demand-index", "ความต้องการซื้อที่ธุรกิจสหรัฐเห็น"),
        ("Revenues", "us-revenue-index", "รายได้ที่ธุรกิจสหรัฐเห็น"),
    ):
        _need(index.get(key), key)
        out.series.append(
            Series(
                sid,
                "census-btos",
                name,
                "business-spending",
                "country",
                "USA",
                "ดัชนี (50 = ทรงตัว)",
                "W",
                "index",
                index[key],
                note=note,
            )
        )
    for code, points in _btos_lines(
        sector["Response Estimates"],
        lambda r: str(r[0]) if ai_question(r, 2) == "now" else None,
        5,
    ).items():
        if code in NAICS and len(points) > 12:
            key, name = NAICS[code]
            out.series.append(
                Series(
                    f"us-ai-use-{key}",
                    "census-btos",
                    f"ใช้ AI แล้ว: {name}",
                    "technology-adoption",
                    "industry",
                    key,
                    "% ของธุรกิจ",
                    "W",
                    "share",
                    points,
                    note=note,
                    tags=["ai", key],
                )
            )
    demand = _btos_lines(
        sector["Index Estimates"],
        lambda r: str(r[0]) if len(r) > 1 and r[1] == "Demand" else None,
        2,
    )
    for code, points in demand.items():
        if code in NAICS and len(points) > 12:
            key, name = NAICS[code]
            out.series.append(
                Series(
                    f"us-demand-{key}",
                    "census-btos",
                    f"ความต้องการซื้อ: {name}",
                    "industry-intelligence",
                    "industry",
                    key,
                    "ดัชนี (50 = ทรงตัว)",
                    "W",
                    "index",
                    points,
                    note=note,
                    tags=["demand", key],
                )
            )
    return out


# --- SEC: what listed companies earned and what went into gold and crypto funds -------------------

SEC_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{:010d}.json"
REVENUE_TAGS = (
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "Revenues",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
)
# cik: (key, name, module, level, group)
COMPANIES: dict[int, tuple[str, str, str, str, str]] = {
    1627475: ("upwork", "Upwork", "freelance-economy", "platform", "freelance"),
    1762301: ("fiverr", "Fiverr", "freelance-economy", "platform", "freelance"),
    315213: (
        "robert-half",
        "Robert Half (จัดหาคน)",
        "freelance-economy",
        "business",
        "staffing",
    ),
    871763: (
        "manpower",
        "ManpowerGroup (จัดหาคน)",
        "freelance-economy",
        "business",
        "staffing",
    ),
    1467373: (
        "accenture",
        "Accenture (ที่ปรึกษาและรับทำระบบ)",
        "business-spending",
        "business",
        "services",
    ),
    1352010: (
        "epam",
        "EPAM (รับทำซอฟต์แวร์)",
        "business-spending",
        "business",
        "services",
    ),
    1594805: ("shopify", "Shopify", "platform-economy", "platform", "commerce"),
    1370637: ("etsy", "Etsy", "platform-economy", "platform", "commerce"),
    1018724: ("amazon", "Amazon", "platform-economy", "platform", "commerce"),
    1559720: ("airbnb", "Airbnb", "platform-economy", "platform", "travel"),
    1543151: ("uber", "Uber", "platform-economy", "platform", "delivery"),
    1792789: ("doordash", "DoorDash", "platform-economy", "platform", "delivery"),
    1652044: (
        "alphabet",
        "Alphabet (Google และ YouTube)",
        "attention-economy",
        "platform",
        "ads",
    ),
    1326801: (
        "meta",
        "Meta (Facebook และ Instagram)",
        "attention-economy",
        "platform",
        "ads",
    ),
    1713445: ("reddit", "Reddit", "attention-economy", "platform", "ads"),
    1671933: (
        "trade-desk",
        "The Trade Desk (โฆษณา)",
        "attention-economy",
        "platform",
        "ads",
    ),
    1065280: ("netflix", "Netflix", "attention-economy", "platform", "media"),
    71691: ("nyt", "The New York Times", "attention-economy", "business", "media"),
    789019: ("microsoft", "Microsoft", "technology-adoption", "business", "software"),
    1108524: (
        "salesforce",
        "Salesforce",
        "technology-adoption",
        "business",
        "software",
    ),
    796343: ("adobe", "Adobe", "technology-adoption", "business", "software"),
    1404655: ("hubspot", "HubSpot", "technology-adoption", "business", "software"),
    1477333: (
        "cloudflare",
        "Cloudflare",
        "technology-adoption",
        "business",
        "software",
    ),
    1045810: ("nvidia", "NVIDIA", "technology-adoption", "business", "ai-hardware"),
    1651562: ("coursera", "Coursera", "industry-intelligence", "platform", "education"),
    1562088: ("duolingo", "Duolingo", "industry-intelligence", "platform", "education"),
    1364954: ("chegg", "Chegg", "industry-intelligence", "platform", "education"),
}
# cik: (asset, name, tags of money in, tags of money out, tags of the net figure)
TRUSTS: dict[int, tuple[str, str]] = {
    1222333: ("gold", "SPDR Gold Shares"),
    1278680: ("gold", "iShares Gold Trust"),
    1330568: ("silver", "iShares Silver Trust"),
    1980994: ("bitcoin", "iShares Bitcoin Trust"),
    1588489: ("bitcoin", "Grayscale Bitcoin Trust"),
    1852317: ("bitcoin", "Fidelity Bitcoin Fund"),
    2000638: ("ether", "iShares Ethereum Trust"),
    1327068: ("oil", "United States Oil Fund"),
    1383151: ("usd", "Invesco DB US Dollar Index Bullish Fund"),
}
TRUST_NET = "TemporaryEquityIssuePeriodIncreaseOrDecrease"
TRUST_IN = (
    "StockIssuedDuringPeriodValueNewIssues",
    "TemporaryEquityStockIssuedDuringPeriodValueNewIssues",
    "PartnersCapitalAccountContributions",
)
TRUST_OUT = (
    "StockRepurchasedAndRetiredDuringPeriodValue",
    "StockRedeemedOrCalledDuringPeriodValue",
    "PartnersCapitalAccountRedemptions",
)
# The dollar fund files redemptions as cash paid. Other funds do not mix this way of counting in.
TRUST_OUT_CASH = {"usd": ("PaymentsForRepurchaseOfCommonStock",)}


def quarters(facts: list[dict[str, Any]]) -> dict[str, float]:
    """Quarter values from filings that give three, six, nine and twelve months since the same start."""
    spans: dict[str, dict[str, tuple[str, float]]] = defaultdict(dict)
    for f in facts:
        if not f.get("start") or not isinstance(f.get("val"), (int, float)):
            continue
        old = spans[f["start"]].get(f["end"])
        if (
            old is None or f.get("filed", "") >= old[0]
        ):  # a later filing corrects an earlier one
            spans[f["start"]][f["end"]] = (f.get("filed", ""), float(f["val"]))
    found: dict[str, tuple[str, float]] = {}
    for start, ends in spans.items():
        before = date.fromisoformat(start) - timedelta(days=1)
        total = 0.0
        for end in sorted(ends):
            filed, value = ends[end]
            finish = date.fromisoformat(end)
            if 80 <= (finish - before).days <= 100:
                middle = before + (finish - before) / 2
                period = f"{middle.year}-Q{(middle.month - 1) // 3 + 1}"
                if period not in found or filed >= found[period][0]:
                    found[period] = (filed, value - total)
            before, total = finish, value
    return {p: v for p, (_, v) in found.items()}


def _facts(fetch: Fetch, cik: int) -> dict[str, list[dict[str, Any]]]:
    answer = as_json(fetch(SEC_URL.format(cik)))
    tags = (
        answer.get("facts", {}).get("us-gaap", {}) if isinstance(answer, dict) else {}
    )
    return {
        tag: item["units"]["USD"]
        for tag, item in tags.items()
        if "USD" in item.get("units", {})
    }


def sec(fetch: Fetch) -> Batch:
    out = Batch()
    note = "จากงบที่บริษัทยื่นต่อ ก.ล.ต. สหรัฐ ไตรมาสที่ไม่ได้รายงานแยกคำนวณจากยอดสะสม"
    for cik, (key, name, module, level, group) in COMPANIES.items():
        facts = _facts(fetch, cik)
        points: dict[str, float] = {}
        for tag in REVENUE_TAGS:
            for period, value in quarters(facts.get(tag, [])).items():
                points.setdefault(period, value / 1e6)
        line = clean(points)
        freq = "Q"
        if len(line) < 8:  # a foreign filer reports years only
            years: dict[str, float] = {}
            for tag in REVENUE_TAGS:
                for f in facts.get(tag, []):
                    if (
                        f.get("start")
                        and 350
                        <= (
                            date.fromisoformat(f["end"])
                            - date.fromisoformat(f["start"])
                        ).days
                        <= 380
                    ):
                        years[f["end"][:4]] = f["val"] / 1e6
            line, freq = clean(years), "A"
        if len(line) > 1:
            out.series.append(
                Series(
                    f"revenue-{key}",
                    "sec-xbrl",
                    f"รายได้ {name}",
                    module,
                    level,
                    key,
                    "ล้าน USD" + (" ต่อไตรมาส" if freq == "Q" else " ต่อปี"),
                    freq,
                    "flow",
                    line,
                    note=note,
                    tags=["revenue", group],
                )
            )
        if key == "upwork":
            for tag, sid, label in (
                (
                    "SellingAndMarketingExpense",
                    "upwork-marketing",
                    "Upwork ใช้เงินทำการตลาด",
                ),
                (
                    "ResearchAndDevelopmentExpense",
                    "upwork-research",
                    "Upwork ใช้เงินพัฒนาระบบ",
                ),
            ):
                spend = clean(
                    {p: v / 1e6 for p, v in quarters(facts.get(tag, [])).items()}
                )
                if len(spend) > 4:
                    out.series.append(
                        Series(
                            sid,
                            "sec-xbrl",
                            label,
                            "freelance-economy",
                            "platform",
                            "upwork",
                            "ล้าน USD ต่อไตรมาส",
                            "Q",
                            "flow",
                            spend,
                            note=note,
                        )
                    )
    _need(len(out.series) > 20, "companies")

    totals: dict[str, list[dict[str, float]]] = defaultdict(list)
    for cik, (asset, _) in TRUSTS.items():
        facts = _facts(fetch, cik)
        net = quarters(facts.get(TRUST_NET, []))
        if len(net) < 2:
            money_in: dict[str, float] = {}
            money_out: dict[str, float] = {}
            for tag in TRUST_IN:
                money_in = {**quarters(facts.get(tag, [])), **money_in}
            for tag in (*TRUST_OUT, *TRUST_OUT_CASH.get(asset, ())):
                money_out = {**quarters(facts.get(tag, [])), **money_out}
            net = {
                p: money_in[p] - money_out[p]
                for p in money_in.keys() & money_out.keys()
            }
        totals[asset].append({p: v / 1e9 for p, v in net.items()})
    names = {
        "gold": "ทองคำ",
        "silver": "เงิน (โลหะ)",
        "bitcoin": "บิตคอยน์",
        "ether": "อีเธอร์",
        "oil": "น้ำมัน",
        "usd": "ที่เก็งดอลลาร์แข็ง",
    }
    futures = {"oil", "usd"}
    for asset, funds in totals.items():
        shared = set.intersection(*(set(f) for f in funds))
        line = clean({p: sum(f[p] for f in funds) for p in shared})
        members = " + ".join(n for a, n in TRUSTS.values() if a == asset)
        if len(line) > 1:
            out.series.append(
                Series(
                    f"fund-flow-{asset}",
                    "sec-xbrl",
                    f"เงินเข้าออกกองทุน{names[asset]}ในสหรัฐ",
                    "asset-rotation",
                    "asset",
                    asset,
                    "พันล้าน USD ต่อไตรมาส",
                    "Q",
                    "flow",
                    line,
                    note=f"หน่วยลงทุนที่ออกใหม่หักที่ไถ่ถอน ของ {members} ไม่ใช่ทั้งตลาด"
                    + (" กองทุนถือสัญญาล่วงหน้า ไม่ได้ถือของจริง" if asset in futures else ""),
                    tags=[asset, "fund"],
                )
            )
    return out


# --- World Bank -----------------------------------------------------------------------------------

COUNTRIES = {
    "WLD": "โลก",
    "USA": "สหรัฐ",
    "CHN": "จีน",
    "JPN": "ญี่ปุ่น",
    "DEU": "เยอรมนี",
    "GBR": "สหราชอาณาจักร",
    "IND": "อินเดีย",
    "KOR": "เกาหลีใต้",
    "AUS": "ออสเตรเลีย",
    "SGP": "สิงคโปร์",
    "THA": "ไทย",
    "VNM": "เวียดนาม",
    "IDN": "อินโดนีเซีย",
    "MYS": "มาเลเซีย",
    "PHL": "ฟิลิปปินส์",
    "BRA": "บราซิล",
    "MEX": "เม็กซิโก",
    "ARE": "สหรัฐอาหรับเอมิเรตส์",
}
WB_INDICATORS = {
    "NY.GDP.MKTP.KD.ZG": (
        "growth",
        "เศรษฐกิจโต",
        "industry-intelligence",
        "% ต่อปี",
        "level",
        1.0,
    ),
    "BX.KLT.DINV.CD.WD": (
        "fdi",
        "เงินลงทุนตรงจากต่างประเทศเข้า",
        "capital-flow",
        "พันล้าน USD ต่อปี",
        "flow",
        1e-9,
    ),
    "BX.PEF.TOTL.CD.WD": (
        "equity-inflow",
        "เงินต่างชาติเข้าหุ้น",
        "capital-flow",
        "พันล้าน USD ต่อปี",
        "flow",
        1e-9,
    ),
    "NE.EXP.GNFS.CD": (
        "exports",
        "ส่งออก",
        "global-trade",
        "พันล้าน USD ต่อปี",
        "flow",
        1e-9,
    ),
    "BX.GSR.CCIS.CD": (
        "digital-exports",
        "ส่งออกบริการคอมพิวเตอร์และสื่อสาร",
        "freelance-economy",
        "พันล้าน USD ต่อปี",
        "flow",
        1e-9,
    ),
    "GC.XPN.TOTL.GD.ZS": (
        "gov-spending",
        "รัฐใช้จ่ายเทียบ GDP",
        "government-spending",
        "% ของ GDP",
        "level",
        1.0,
    ),
    "BM.GSR.ROYL.CD": (
        "license-payments",
        "จ่ายค่าลิขสิทธิ์ให้ต่างประเทศ",
        "business-spending",
        "พันล้าน USD ต่อปี",
        "flow",
        1e-9,
    ),
}
WB_API = "https://api.worldbank.org/v2/country/{}/indicator/{}?format=json&per_page=1000&date=2008:{}"
WB_COMMODITY_PAGE = "https://www.worldbank.org/en/research/commodity-markets"
WB_COMMODITIES = {
    "GOLD": ("gold", "ทองคำ", "asset-rotation"),
    "SILVER": ("silver", "เงิน (โลหะ)", "asset-rotation"),
    "COPPER": ("copper", "ทองแดง", "asset-rotation"),
    "CRUDE OIL, AVERAGE": ("oil", "น้ำมันดิบ", "asset-rotation"),
    "NATURAL GAS, US": ("gas", "ก๊าซธรรมชาติสหรัฐ", "asset-rotation"),
    "COFFEE, ARABICA": ("coffee", "กาแฟอาราบิกา", "global-trade"),
    "COCOA": ("cocoa", "โกโก้", "global-trade"),
    "RICE, THAI 5%": ("rice", "ข้าวไทย 5%", "global-trade"),
    "SUGAR, WORLD": ("sugar", "น้ำตาล", "global-trade"),
    "PALM OIL": ("palm-oil", "น้ำมันปาล์ม", "global-trade"),
    "RUBBER, RSS3": ("rubber", "ยางพารา", "global-trade"),
}


def world_bank(fetch: Fetch) -> Batch:
    out = Batch()
    for code, (key, label, module, unit, kind, scale) in WB_INDICATORS.items():
        answer = as_json(
            fetch(WB_API.format(";".join(COUNTRIES), code, date.today().year))
        )
        if not isinstance(answer, list) or len(answer) < 2 or not answer[1]:
            raise SourceError(f"no rows for {code}")
        lines: dict[str, dict[str, float]] = defaultdict(dict)
        for row in answer[1]:
            if row.get("value") is not None:
                lines[row["countryiso3code"]][row["date"]] = float(row["value"]) * scale
        for iso, name in COUNTRIES.items():
            points = clean(lines.get(iso, {}))
            if len(points) > 1:
                out.series.append(
                    Series(
                        f"wb-{key}-{iso.lower()}",
                        "world-bank",
                        f"{label}: {name}",
                        module,
                        "world" if iso == "WLD" else "country",
                        iso,
                        unit,
                        "A",
                        kind,
                        points,
                        tags=[key],
                    )
                )
    return out


def world_bank_prices(fetch: Fetch) -> Batch:
    page = fetch(WB_COMMODITY_PAGE).decode("utf-8", "replace")
    link = re.search(
        r"https://thedocs\.worldbank\.org/[^\"'\s]*CMO-Historical-Data-Monthly\.xlsx",
        page,
    )
    if link is None:
        raise SourceError("no link to the price file")
    sheets = as_sheets(fetch(link[0]))
    rows = next(
        (r for t, r in sheets.items() if t.lower().startswith("monthly prices")), None
    )
    if rows is None:
        raise SourceError("no price sheet")
    head = next(
        (
            r
            for r in rows
            if any(
                str(c or "").strip().upper().startswith("CRUDE OIL, AVERAGE") for c in r
            )
        ),
        None,
    )
    if head is None:
        raise SourceError("no header")
    units = rows[rows.index(head) + 1]
    titles = {
        re.sub(r"[\s*]+$", "", str(c or "").strip().upper()): i
        for i, c in enumerate(head)
    }
    out = Batch()
    for title, (key, name, module) in WB_COMMODITIES.items():
        at = titles.get(title)
        if at is None:
            continue
        points = {}
        for row in rows:
            m = re.fullmatch(r"(\d{4})M(\d{2})", str(row[0] or ""))
            if (
                m
                and int(m[1]) >= 2010
                and at < len(row)
                and (v := number(row[at])) is not None
            ):
                points[f"{m[1]}-{m[2]}"] = v
        unit = str(units[at] or "").strip("() $").replace("/", "ต่อ ")
        out.series.append(
            Series(
                f"price-{key}",
                "world-bank-prices",
                f"ราคา{name}",
                module,
                "asset",
                key,
                f"USD {unit}".strip(),
                "M",
                "price",
                clean(points),
                tags=[key, "price"],
            )
        )
    _need(len(out.series) > 7, "commodities")
    return out


# --- Bank for International Settlements -------------------------------------------------------------

BIS_BULK = "https://data.bis.org/static/bulk/{}_csv_flat.zip"
BIS_AREAS = {
    "XW": "WLD", "US": "USA", "CN": "CHN", "JP": "JPN", "DE": "DEU", "GB": "GBR", "IN": "IND",
    "KR": "KOR", "AU": "AUS", "SG": "SGP", "TH": "THA", "ID": "IDN", "MY": "MYS", "PH": "PHL", "BR": "BRA", "MX": "MEX",
}  # fmt: skip


def _bis(
    fetch: Fetch, name: str, match: dict[str, str], area: str
) -> dict[str, dict[str, float]]:
    """Values by area code, of the rows whose columns start with the asked codes."""
    rows = zip_rows(fetch(BIS_BULK.format(name)))
    head = [c.split(":")[0] for c in next(rows)]
    checks = [(head.index(column), code + ":") for column, code in match.items()]
    at_area, at_time, at_value = (
        head.index(area),
        head.index("TIME_PERIOD"),
        head.index("OBS_VALUE"),
    )
    lines: dict[str, dict[str, float]] = defaultdict(dict)
    for row in rows:
        if (
            all(row[i].startswith(code) for i, code in checks)
            and (v := number(row[at_value])) is not None
        ):
            lines[row[at_area].split(":")[0]][row[at_time]] = v
    _need(lines, name)
    return lines


def bis(fetch: Fetch) -> Batch:
    out = Batch()
    credit = _bis(
        fetch,
        "WS_GLI",
        {
            "CURR_DENOM": "USD",
            "BORROWERS_SECTOR": "N",
            "LENDERS_SECTOR": "A",
            "L_POS_TYPE": "I",
            "L_INSTR": "B",
            "UNIT_MEASURE": "USD",
        },
        "BORROWERS_CTY",
    )
    for code, sid, name, level, entity in (
        ("3P", "usd-credit-world", "หนี้สกุลดอลลาร์นอกสหรัฐ", "world", "WLD"),
        ("4T", "usd-credit-emerging", "หนี้สกุลดอลลาร์ของประเทศเกิดใหม่", "world", "EME"),
    ):
        points = clean({p: v / 1e6 for p, v in credit.get(code, {}).items()})
        _need(points, sid)
        out.series.append(
            Series(
                sid,
                "bis",
                name,
                "global-liquidity",
                level,
                entity,
                "ล้านล้าน USD",
                "Q",
                "level",
                points,
                tags=["credit"],
            )
        )
    homes = _bis(fetch, "WS_SPP", {"VALUE": "R", "UNIT_MEASURE": "771"}, "REF_AREA")
    for code, points_ in homes.items():
        iso = BIS_AREAS.get(code)
        if iso:
            out.series.append(
                Series(
                    f"home-price-{iso.lower()}",
                    "bis",
                    f"ราคาบ้านหักเงินเฟ้อ เทียบปีก่อน: {COUNTRIES[iso]}",
                    "asset-rotation",
                    "world" if iso == "WLD" else "country",
                    iso,
                    "% เทียบปีก่อน",
                    "Q",
                    "level",
                    clean(points_),
                    tags=["property"],
                )
            )
    debt = _bis(
        fetch,
        "WS_TC",
        {
            "FREQ": "Q",
            "TC_BORROWERS": "P",
            "TC_LENDERS": "A",
            "VALUATION": "M",
            "UNIT_TYPE": "770",
            "TC_ADJUST": "A",
        },
        "BORROWERS_CTY",
    )
    for code, points_ in debt.items():
        iso = BIS_AREAS.get(code)
        if iso and iso != "WLD" and len(points_) > 1:
            out.series.append(
                Series(
                    f"private-debt-{iso.lower()}",
                    "bis",
                    f"หนี้ภาคเอกชนเทียบ GDP: {COUNTRIES[iso]}",
                    "global-liquidity",
                    "country",
                    iso,
                    "% ของ GDP",
                    "Q",
                    "level",
                    clean(points_),
                    tags=["credit"],
                )
            )
    _need(len(out.series) > 15, "countries")
    return out


# --- Indeed Hiring Lab ------------------------------------------------------------------------------

INDEED = "https://raw.githubusercontent.com/hiring-lab/"
INDEED_COUNTRIES = {
    "US": "USA",
    "GB": "GBR",
    "DE": "DEU",
    "FR": "FRA",
    "CA": "CAN",
    "AU": "AUS",
}
INDEED_NAMES = {**COUNTRIES, "FRA": "ฝรั่งเศส", "CAN": "แคนาดา"}
INDEED_SECTORS = {
    "Software Development": ("software", "พัฒนาซอฟต์แวร์"),
    "Data & Analytics": ("data", "ข้อมูลและวิเคราะห์"),
    "IT Infrastructure, Operations & Support": ("it-support", "ดูแลระบบไอที"),
    "IT Systems & Solutions": ("it-systems", "ระบบไอที"),
    "Marketing": ("marketing", "การตลาด"),
    "Media & Communications": ("media", "สื่อและเขียนงาน"),
    "Arts & Entertainment": ("arts", "ศิลปะและบันเทิง"),
    "Accounting": ("accounting", "บัญชี"),
    "Administrative Assistance": ("admin", "ธุรการ"),
    "Customer Service": ("customer-service", "บริการลูกค้า"),
    "Sales": ("sales", "ขาย"),
    "Human Resources": ("hr", "บุคคล"),
    "Project Management": ("project-management", "บริหารโครงการ"),
    "Education & Instruction": ("education", "สอนและการศึกษา"),
    "Banking & Finance": ("finance", "การเงิน"),
    "Construction": ("construction", "ก่อสร้าง"),
    "Food Preparation & Service": ("food", "ร้านอาหาร"),
    "Hospitality & Tourism": ("tourism", "ท่องเที่ยวและโรงแรม"),
    "Retail": ("retail", "ค้าปลีก"),
    "Production & Manufacturing": ("manufacturing", "โรงงาน"),
    "Nursing": ("nursing", "พยาบาล"),
}


def _by_month(
    rows: dict[str, dict[str, list[float]]],
    digits: int = 2,
) -> dict[str, list[tuple[str, float]]]:
    """Monthly means. The month that is still running is left out: one day of it is no month."""
    running = f"{date.today():%Y-%m}"
    return {
        k: clean(
            {
                m: round(sum(v) / len(v), digits)
                for m, v in months.items()
                if m < running
            }
        )
        for k, months in rows.items()
    }


def indeed(fetch: Fetch) -> Batch:
    out = Batch()
    unit = "ดัชนี (ก.พ. 2020 = 100)"
    for code, iso in INDEED_COUNTRIES.items():
        rows = as_csv(
            fetch(
                f"{INDEED}job_postings_tracker/master/{code}/aggregate_job_postings_{code}.csv"
            )
        )
        head = rows[0]
        at_value = next(
            (i for i, c in enumerate(head) if c.endswith("_SA") and "index" in c), None
        )
        if at_value is None:
            raise SourceError("no index column")
        at_kind = head.index("variable")
        months: dict[str, dict[str, list[float]]] = defaultdict(
            lambda: defaultdict(list)
        )
        for r in rows[1:]:
            if (
                r[at_kind] == "total postings"
                and (v := number(r[at_value])) is not None
            ):
                months["all"][r[0][:7]].append(v)
        points = _by_month(months).get("all", [])
        _need(points, code)
        out.series.append(
            Series(
                f"job-ads-{iso.lower()}",
                "indeed",
                f"ประกาศรับสมัครงาน: {INDEED_NAMES[iso]}",
                "labor-market",
                "country",
                iso,
                unit,
                "M",
                "index",
                points,
                note="เฉลี่ยรายเดือนจากดัชนีรายวัน",
                tags=["job-ads"],
            )
        )
    rows = as_csv(
        fetch(f"{INDEED}job_postings_tracker/master/US/job_postings_by_sector_US.csv")
    )
    head = rows[0]
    at_value = next((i for i, c in enumerate(head) if "index" in c), 2)
    at_kind, at_sector = head.index("variable"), head.index("display_name")
    sectors: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for r in rows[1:]:
        if (
            r[at_kind] == "total postings"
            and r[at_sector] in INDEED_SECTORS
            and (v := number(r[at_value])) is not None
        ):
            sectors[r[at_sector]][r[0][:7]].append(v)
    for sector, points in _by_month(sectors).items():
        key, name = INDEED_SECTORS[sector]
        out.series.append(
            Series(
                f"job-ads-us-{key}",
                "indeed",
                f"ประกาศรับสมัครงานในสหรัฐ: {name}",
                "labor-market",
                "industry",
                key,
                unit,
                "M",
                "index",
                points,
                note="เฉลี่ยรายเดือนจากดัชนีรายวัน",
                tags=["job-ads", key],
            )
        )
    rows = as_csv(fetch(f"{INDEED}ai-tracker/main/AI_posting.csv"))
    shares: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for r in rows[1:]:
        if r[1] in INDEED_COUNTRIES and (v := number(r[2])) is not None:
            shares[r[1]][r[0][:7]].append(v)
    for code, points in _by_month(shares).items():
        iso = INDEED_COUNTRIES[code]
        out.series.append(
            Series(
                f"ai-jobs-{iso.lower()}",
                "indeed",
                f"ประกาศงานที่พูดถึง AI: {INDEED_NAMES[iso]}",
                "technology-adoption",
                "country",
                iso,
                "% ของประกาศ",
                "M",
                "share",
                points,
                tags=["ai", "job-ads"],
            )
        )
    _need(len(out.series) > 20, "sectors")
    return out


# --- US Treasury: government money -------------------------------------------------------------------

MTS_URL = (
    "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/mts/mts_table_9"
    "?fields=record_date,classification_desc,current_fytd_rcpt_outly_amt,current_month_rcpt_outly_amt,record_type_cd,data_type_cd"
    "&filter=record_date:gte:{}&sort=record_date&page[size]=6000"
)
MTS_NAMES = {
    "Individual Income Taxes": "ภาษีเงินได้บุคคล",
    "Corporation Income Taxes": "ภาษีบริษัท",
    "Social Insurance and Retirement Receipts": "เงินสมทบประกันสังคม",
    "Excise Taxes": "ภาษีสรรพสามิต",
    "Customs Duties": "ภาษีนำเข้า",
    "Estate and Gift Taxes": "ภาษีมรดก",
    "Miscellaneous Receipts": "รายรับอื่น",
    "National Defense": "กลาโหม",
    "Health": "สุขภาพ",
    "Medicare": "ประกันสุขภาพผู้สูงอายุ",
    "Income Security": "ช่วยเหลือรายได้",
    "Social Security": "บำนาญประกันสังคม",
    "Net Interest": "ดอกเบี้ย",
    "Veterans Benefits and Services": "ทหารผ่านศึก",
    "Education, Training, Employment, and Social Services": "การศึกษาและฝึกงาน",
    "Transportation": "คมนาคม",
    "Administration of Justice": "ยุติธรรม",
    "International Affairs": "ต่างประเทศ",
    "Agriculture": "เกษตร",
    "Natural Resources and Environment": "ทรัพยากรและสิ่งแวดล้อม",
    "General Science, Space, and Technology": "วิทยาศาสตร์และอวกาศ",
    "Community and Regional Development": "พัฒนาชุมชน",
    "General Government": "งานทั่วไปของรัฐ",
    "Energy": "พลังงาน",
    "Commerce and Housing Credit": "พาณิชย์และสินเชื่อบ้าน",
    "Employment and General Retirement": "เงินสมทบประกันสังคม",
    "Unemployment Insurance": "เงินสมทบว่างงาน",
    "Other Retirement": "เงินสมทบบำนาญอื่น",
    "Undistributed Offsetting Receipts": "รายรับที่ใช้หักรายจ่าย",
}


def us_budget(fetch: Fetch) -> Batch:
    since = f"{date.today().year - 5}-01-01"
    answer = as_json(fetch(MTS_URL.format(since)))
    months: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)
    for r in answer.get("data", []) if isinstance(answer, dict) else []:
        value = number(r["current_month_rcpt_outly_amt"])
        kind = r["record_type_cd"]
        if value is not None and kind in ("RSG", "F") and r["data_type_cd"] == "D":
            months[kind, r["classification_desc"].strip()][r["record_date"][:7]] = (
                value / 1e9
            )
    _need(len(months) > 15, "rows")
    out = Batch()
    found_links: list[tuple[str, Link]] = []
    absent: list[str] = []
    note = "รวม 12 เดือนล่าสุด"
    for (kind, title), points in months.items():
        yearly = rolling(clean(points), 12)
        if not yearly:
            absent.append(MTS_NAMES.get(title, title))
            continue
        name = MTS_NAMES.get(title, title)
        key = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")
        last, value = yearly[-1]
        if kind == "F":
            out.series.append(
                Series(
                    f"us-gov-{key}",
                    "us-budget",
                    f"รัฐบาลสหรัฐจ่าย: {name}",
                    "government-spending",
                    "industry",
                    key,
                    "พันล้าน USD ใน 12 เดือน",
                    "M",
                    "flow",
                    yearly,
                    note=note,
                    tags=["government"],
                )
            )
            if value > 0:
                found_links.append((last, Link("รัฐบาลสหรัฐ", name, value)))
            elif value < 0:
                found_links.append((last, Link(f"หักลบ: {name}", "รัฐบาลสหรัฐ", -value)))
        elif value > 0:
            found_links.append((last, Link(name, "รัฐบาลสหรัฐ", value)))
    period, links, late = one_period(found_links)
    received = sum(x.value for x in links if x.target == "รัฐบาลสหรัฐ")
    spent = sum(x.value for x in links if x.source == "รัฐบาลสหรัฐ")
    # With a line missing the difference would be that line, not the deficit.
    whole = not absent and not late
    if whole and spent > received:
        links.append(Link("ส่วนที่จ่ายเกินรายรับ (ขาดดุล)", "รัฐบาลสหรัฐ", spent - received))
    out.flows.append(
        Flow(
            "us-government-budget",
            "us-budget",
            "เงินเข้าและออกของรัฐบาลสหรัฐ",
            "พันล้าน USD ใน 12 เดือน",
            period,
            links,
            note
            + (
                " ส่วนขาดดุลคำนวณจากรายจ่ายลบรายรับ"
                if whole
                else " ไม่แสดงส่วนขาดดุล เพราะบางรายการยังไม่ครบ 12 เดือน"
            )
            + (f": {', '.join(sorted(absent))}" if absent else "")
            + late,
            module="government-spending",
        )
    )
    return out


# --- Money funds, interest rates, currencies ---------------------------------------------------------


def money_funds(fetch: Fetch) -> Batch:
    rows = as_json(
        fetch(
            "https://data.financialresearch.gov/v1/series/timeseries?mnemonic=MMF-MMF_TOT-M"
        )
    )
    points = clean(
        {str(r[0])[:7]: float(r[1]) / 1e12 for r in rows if r[1] is not None}
    )
    _need(points, "money funds")
    return Batch(
        [
            Series(
                "us-money-funds",
                "ofr",
                "เงินพักในกองทุนตลาดเงินสหรัฐ",
                "global-liquidity",
                "asset",
                "cash",
                "ล้านล้าน USD",
                "M",
                "level",
                points,
                tags=["cash"],
            )
        ]
    )


def us_rates(fetch: Fetch) -> Batch:
    lines: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    names = {
        "3 Mo": ("us-rate-3m", "ดอกเบี้ยพันธบัตรสหรัฐ 3 เดือน"),
        "10 Yr": ("us-rate-10y", "ดอกเบี้ยพันธบัตรสหรัฐ 10 ปี"),
    }
    this_year = date.today().year
    for year in range(this_year - 4, this_year + 1):
        try:
            rows = as_csv(
                fetch(
                    f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/{year}/all"
                    f"?type=daily_treasury_yield_curve&field_tdr_date_value={year}&page&_format=csv"
                )
            )
        except SourceError as exc:
            # The file of a new year comes with its first trading day; until then the address answers 404.
            new_year = year == this_year and date.today().month == 1
            if new_year and str(exc) == "HTTP 404":
                continue
            raise
        if not rows or not rows[0] or rows[0][0] != "Date":
            if year == this_year:  # the first days of January have no rows yet
                continue
            raise SourceError("no header")
        for r in rows[1:]:
            for title in names:
                if r and (v := number(r[rows[0].index(title)])) is not None:
                    lines[title][f"{r[0][6:]}-{r[0][:2]}"].append(v)
    monthly = _by_month(lines)
    _need(monthly, "rates")
    return Batch(
        [
            Series(
                sid,
                "us-rates",
                name,
                "global-liquidity",
                "asset",
                "treasuries",
                "% ต่อปี",
                "M",
                "level",
                monthly[t],
                note="เฉลี่ยรายเดือน",
                tags=["treasuries", "rate"],
            )
            for t, (sid, name) in names.items()
        ]
    )


def currencies(fetch: Fetch) -> Batch:
    names = {
        "THB": "บาท",
        "EUR": "ยูโร",
        "JPY": "เยน",
        "CNY": "หยวน",
        "GBP": "ปอนด์",
        "INR": "รูปี",
    }
    start = f"{date.today().year - 5}-01-01"
    answer = as_json(
        fetch(
            f"https://api.frankfurter.dev/v1/{start}..?base=USD&symbols={','.join(names)}"
        )
    )
    lines: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for day, rates in answer.get("rates", {}).items():
        for code, value in rates.items():
            lines[code][day[:7]].append(float(value))
    out = Batch()
    for code, points in _by_month(lines, 5).items():
        out.series.append(
            Series(
                f"fx-usd-{code.lower()}",
                "ecb-fx",
                f"1 ดอลลาร์แลกได้กี่{names[code]}",
                "asset-rotation",
                "asset",
                "usd",
                code,
                "M",
                "price",
                points,
                note="เฉลี่ยรายเดือน ตัวเลขขึ้นแปลว่าดอลลาร์แข็ง",
                tags=["fx", "usd"],
            )
        )
    _need(len(out.series) == len(names), "currencies")
    return out


# --- What people look at, hire for and build with ------------------------------------------------------


def hn_hiring(fetch: Fetch) -> Batch:
    url = "https://hn.algolia.com/api/v1/search_by_date?tags=story,author_whoishiring&hitsPerPage=200"
    lines: dict[str, dict[str, float]] = defaultdict(dict)
    running = f"{date.today():%Y-%m}"  # its thread is still filling up
    for hit in as_json(fetch(url)).get("hits", []):
        m = re.fullmatch(
            r"Ask HN: (Who is hiring|Who wants to be hired)\? \((\w{3})\w* (\d{4})\)",
            hit.get("title") or "",
        )
        if m and hit.get("num_comments") is not None:
            month = f"{m[3]}-{MONTHS.index(m[2].lower()) + 1:02d}"
            if month < running:
                lines[m[1]][month] = float(hit["num_comments"])
    note = "จำนวนข้อความในกระทู้ประจำเดือนของ Hacker News นับเฉพาะจำนวน ไม่เก็บข้อความหรือชื่อคน"
    out = Batch()
    for title, sid, name in (
        ("Who is hiring", "hn-hiring", "บริษัทไอทีประกาศหาคน (Hacker News)"),
        ("Who wants to be hired", "hn-seeking", "คนไอทีประกาศหางาน (Hacker News)"),
    ):
        _need(len(lines[title]) > 12, title)
        out.series.append(
            Series(
                sid,
                "hacker-news",
                name,
                "freelance-economy",
                "industry",
                "software",
                "ข้อความต่อเดือน",
                "M",
                "count",
                clean(lines[title]),
                note=note,
                tags=["hiring"],
            )
        )
    return out


WIKI = "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/{}/monthly/{}0101/{}"
WIKI_TOPICS = {
    "Upwork": ("upwork", "Upwork", "freelance-economy", "platform"),
    "Fiverr": ("fiverr", "Fiverr", "freelance-economy", "platform"),
    "Freelancer": ("freelancer", "คำว่า Freelancer", "freelance-economy", "industry"),
    "ChatGPT": ("chatgpt", "ChatGPT", "attention-economy", "platform"),
    "Claude_(language_model)": ("claude", "Claude", "attention-economy", "platform"),
    "Shopify": ("shopify", "Shopify", "attention-economy", "platform"),
    "TikTok": ("tiktok", "TikTok", "attention-economy", "platform"),
    "YouTube": ("youtube", "YouTube", "attention-economy", "platform"),
    "Bitcoin": ("bitcoin", "บิตคอยน์", "attention-economy", "asset"),
    "Gold_as_an_investment": ("gold", "ทองคำเพื่อลงทุน", "attention-economy", "asset"),
    "Recession": ("recession", "เศรษฐกิจถดถอย", "attention-economy", "world"),
    "Matcha": ("matcha", "มัทฉะ", "attention-economy", "industry"),
}


def wikipedia(fetch: Fetch) -> Batch:
    today = date.today()
    end = (
        f"{today:%Y%m}01"  # the running month is not complete, so it is left out below
    )
    out = Batch()
    for title, (key, name, module, level) in WIKI_TOPICS.items():
        try:
            answer = as_json(
                fetch(
                    WIKI.format(urllib.parse.quote(title, safe=""), today.year - 4, end)
                )
            )
        except SourceError as exc:
            out.unread[f"attention-{key}"] = str(exc)
            continue
        points = {
            f"{i['timestamp'][:4]}-{i['timestamp'][4:6]}": float(i["views"])
            for i in answer.get("items", [])
        }
        points.pop(f"{today:%Y-%m}", None)
        if len(points) > 12:
            out.series.append(
                Series(
                    f"attention-{key}",
                    "wikimedia",
                    f"คนเปิดอ่านวิกิพีเดีย: {name}",
                    module,
                    level,
                    key,
                    "ครั้งต่อเดือน",
                    "M",
                    "count",
                    clean(points),
                    note="วิกิพีเดียภาษาอังกฤษ เป็นความสนใจ ไม่ใช่เงิน คนอ่านทั้งเว็บเปลี่ยนไปด้วย จึงควรเทียบข้ามหัวข้อ",
                    tags=["attention"],
                )
            )
    _need(len(out.series) > 6, "articles")
    return out


NPM = {
    "openai": ("npm-openai", "ชุดต่อ OpenAI"),
    "@anthropic-ai/sdk": ("npm-anthropic", "ชุดต่อ Claude"),
    "@modelcontextprotocol/sdk": ("npm-mcp", "ชุดต่อเครื่องมือกับ AI (MCP)"),
    "next": ("npm-next", "Next.js"),
    "stripe": ("npm-stripe", "ชุดรับเงิน Stripe"),
}


def npm(fetch: Fetch) -> Batch:
    out = Batch()
    yesterday = date.today().replace(day=1) - timedelta(days=1)
    for package, (sid, name) in NPM.items():
        days: dict[str, list[float]] = defaultdict(list)
        for back in (2, 1, 0):  # one answer covers at most eighteen months
            first = date(yesterday.year - back, 1, 1)
            last = min(date(yesterday.year - back, 12, 31), yesterday)
            answer = as_json(
                fetch(f"https://api.npmjs.org/downloads/range/{first}:{last}/{package}")
            )
            for d in answer.get("downloads", []):
                days[d["day"][:7]].append(float(d["downloads"]))
        points = {m: round(sum(v) / 1e6, 3) for m, v in days.items() if sum(v) > 0}
        if len(points) > 6:
            out.series.append(
                Series(
                    sid,
                    "npm",
                    f"นักพัฒนาดาวน์โหลด: {name}",
                    "technology-adoption",
                    "industry",
                    "software",
                    "ล้านครั้งต่อเดือน",
                    "M",
                    "count",
                    clean(points),
                    note="รวมการดาวน์โหลดโดยเครื่องอัตโนมัติ ซึ่งโตเร็วทุกชุด จึงควรเทียบกับชุดอื่น",
                    tags=["developers"],
                )
            )
    _need(len(out.series) > 2, "packages")
    return out


# --- Thailand: consumer prices of the Ministry of Commerce ----------------------------------------

TPSO_URL = "https://index-api.tpso.go.th/OpenApi/Cpig/Month"
TPSO_BASE = 2566  # base year of the index, in the Thai calendar (2023)
TPSO_YEARS = 7
TPSO_GROUPS = {
    "00000": ("all", "ทุกรายการ"),
    "93000": ("core", "ไม่รวมอาหารสดและพลังงาน"),
    "11000": ("food-home", "อาหารปรุงที่บ้าน"),
    "12000": ("food-ready", "อาหารสำเร็จรูป"),
    "20000": ("clothes", "เสื้อผ้าและรองเท้า"),
    "30000": ("housing", "ที่อยู่อาศัย"),
    "40000": ("health", "การรักษาและของใช้ส่วนตัว"),
    "50000": ("transport", "เดินทาง ขนส่ง และสื่อสาร"),
    "61000": ("entertainment", "บันเทิงและการอ่าน"),
    "62000": ("education", "การศึกษา"),
}


def thai_prices(fetch: Fetch) -> Batch:
    """One answer covers one Thai calendar year. Prices only: they do not say how much people bought."""
    points: dict[str, dict[str, float]] = defaultdict(dict)
    this_year = date.today().year + 543
    for year in range(this_year - TPSO_YEARS, this_year + 1):
        rows = as_json(
            fetch(
                TPSO_URL,
                {
                    "yearBase": TPSO_BASE,
                    "year": year,
                    "type": "TG",
                    "commodities": list(TPSO_GROUPS),
                },
            )
        )
        if not isinstance(rows, list):
            raise SourceError("answer is not a list of prices")
        for r in rows:
            code, value = str(r.get("commodityCode")), number(r.get("index"))
            asked = r.get("type") == "TG" and r.get("yearBase") == TPSO_BASE
            if asked and r.get("year") == year and code in TPSO_GROUPS and value:
                points[code][f"{year - 543}-{int(r['month']):02d}"] = value
    missing = sorted(TPSO_GROUPS.keys() - points.keys())
    if missing:
        raise SourceError(f"groups missing: {' '.join(missing[:5])}")
    return Batch(
        [
            Series(
                f"th-price-{key}",
                "tpso",
                f"ราคาที่คนไทยจ่าย: {name}",
                "consumer-spending",
                "country",
                "THA",
                "ดัชนี (2023 = 100)",
                "M",
                "level",
                clean(points[code]),
                note="ดัชนีราคาผู้บริโภคทั้งประเทศ บอกว่าราคาเปลี่ยนเท่าไร ไม่ได้บอกว่าคนซื้อมากขึ้นหรือน้อยลง",
                tags=["prices", "thailand"],
            )
            for code, (key, name) in TPSO_GROUPS.items()
        ]
    )


COLLECTORS: dict[str, Callable[[Fetch], Batch]] = {
    "fed-h6": fed_h6,
    "fed-z1": fed_z1,
    "us-tic": us_tic,
    "cftc": cftc,
    "bls": bls,
    "bea": bea,
    "census-bfs": census_bfs,
    "census-marts": census_marts,
    "census-btos": census_btos,
    "sec-xbrl": sec,
    "world-bank": world_bank,
    "world-bank-prices": world_bank_prices,
    "bis": bis,
    "indeed": indeed,
    "us-budget": us_budget,
    "ofr": money_funds,
    "us-rates": us_rates,
    "ecb-fx": currencies,
    "hacker-news": hn_hiring,
    "wikimedia": wikipedia,
    "npm": npm,
    "tpso": thai_prices,
}
