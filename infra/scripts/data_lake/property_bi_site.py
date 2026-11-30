#!/usr/bin/env python3
"""Property appraisal site: the newest property Gold run → plain Thai HTML (docs/specs/property-bi.md).

For the condo and house agency: look up the Treasury appraisal of a condo project, compare it with its district,
price a house's building, and see transfers by province. Script-free like the revenue site, with the jobs site's
CSS, design-floor tokens and strict CSP, plus Thai line height. The same Gold run gives the same bytes.
Output prints the Gold run id and page count only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import os
import shutil
import sys
import tempfile
from dataclasses import dataclass
from decimal import Decimal
from html import escape
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS_DIR = ROOT / "infra" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from data_lake import property_marts  # noqa: E402
from data_lake.jobs_bi_site import ASSETS as JOBS_ASSETS  # noqa: E402
from data_lake.jobs_bi_site import HEADERS, STYLESHEETS, _table  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

SITE_DIR = ROOT / "infra" / "bi" / "property"
DEFAULT_OUT = SITE_DIR / "build"
SITE_NAME = "ราคาประเมินอสังหาฯ"
NAV = [("/", "คอนโดรายจังหวัด"), ("/building-cost/", "ค่าก่อสร้าง"), ("/transfers/", "การโอน")]
SKIP_ASSETS = shutil.ignore_patterns("filter.js")
MARKER = ".property-bi-site"  # marks a build folder this script may replace
ATTRIBUTION = (
    "ที่มา: กรมธนารักษ์ (ราคาประเมินห้องชุดและสิ่งปลูกสร้าง) และศูนย์ข้อมูลที่อยู่อาศัยแห่งชาติ "
    "(การโอนกรรมสิทธิ์) ผ่าน data.go.th สัญญาอนุญาต Open Data Common"
)


@dataclass(frozen=True)
class Snapshot:
    gold_run_id: str
    condo_file_date: str | None  # the catalog's last_modified of the Treasury condo file (YYYY-MM-DD)
    projects: list[dict[str, Any]]
    districts: list[dict[str, Any]]
    building: list[dict[str, Any]]
    transfers: list[dict[str, Any]]


def slug(name: str) -> str:
    """A stable ASCII path segment for a Thai place name."""
    return hashlib.sha256(name.encode("utf-8")).hexdigest()[:10]


def _read(store: ObjectStore, parts: dict[str, str], mart: str, workdir: Path) -> list[dict[str, Any]]:
    import duckdb  # type: ignore

    if mart not in parts:
        raise RuntimeError(f"no Gold part for {mart}")
    path = workdir / f"{mart}.parquet"
    path.write_bytes(store.get_bytes(parts[mart]))
    con = duckdb.connect()
    try:
        cursor = con.execute(f"select * from read_parquet('{path}')")
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]
    finally:
        con.close()


def load_snapshot(store: ObjectStore) -> Snapshot:
    pointers = store.list_keys(property_marts.GOLD_POINTER_PREFIX)
    if not pointers:
        raise RuntimeError("no property Gold published yet")
    # One pointer, one manifest: all four marts come from the same Gold run even if a new one lands meanwhile.
    pointer = json.loads(store.get_bytes(max(pointers)))
    manifest = json.loads(store.get_bytes(pointer["manifest_key"]))
    if manifest.get("gold_run_id") != pointer["gold_run_id"]:
        raise RuntimeError("pointer and manifest disagree")
    if manifest.get("marts_version") != property_marts.MARTS_VERSION:
        # An older Gold means other column meanings: wait for the homelab to build a current one.
        raise RuntimeError("Gold marts version is not the one this site reads")
    modified = (manifest["input"]["datasets"].get("treasury-condo-valuation") or {}).get("resource_modified")
    parts = {entry["dataset"]: entry["key"] for entry in manifest["marts"]}
    with tempfile.TemporaryDirectory(prefix="property-bi-") as temp_dir:
        workdir = Path(temp_dir)
        return Snapshot(
            gold_run_id=pointer["gold_run_id"],
            condo_file_date=str(modified)[:10] if modified else None,
            projects=_clean(_read(store, parts, "property_condo_projects", workdir), "condo_name", "province",
                            "district"),
            districts=_clean(_read(store, parts, "property_condo_by_district", workdir), "province", "district"),
            building=_clean(_read(store, parts, "property_building_cost", workdir), "province", "building_type"),
            transfers=_clean(_read(store, parts, "property_house_transfers", workdir), "province", "house_type"),
        )


UNKNOWN = "ไม่ระบุ"


def _clean(rows: list[dict[str, Any]], *names: str) -> list[dict[str, Any]]:
    """A blank name in the source (a few Treasury rows have none) reads "ไม่ระบุ", never None."""
    return [{**row, **{n: (row[n] or UNKNOWN) for n in names}} for row in rows]


def _baht(value: Any) -> str:
    if value is None:
        return "–"
    number = Decimal(str(value))
    return f"{number:,.0f}" if number == number.to_integral_value() else f"{number:,.2f}"


_BRACKET = re.compile(r"\([^()<>]{1,40}\)")


def _name(text: str) -> str:
    """Escaped name whose short bracketed parts never break across lines."""
    return _BRACKET.sub(lambda m: f'<span class="nowrap">{m.group(0)}</span>', escape(text))


def _num(value: Any) -> str:
    return "–" if value is None else f"{int(value):,}"


def _td(value: str, numeric: bool = False) -> str:
    return f'<td class="num">{value}</td>' if numeric else f"<td>{value}</td>"


def _page(title: str, path: str, body: str, snapshot: Snapshot, crumbs: list[tuple[str, str]] | None = None) -> str:
    links = "".join(
        f'<li><a href="{href}"{" aria-current=\"page\"" if href == path else ""}>{escape(name)}</a></li>'
        for href, name in NAV
    )
    styles = "".join(f'<link rel="stylesheet" href="{href}">' for href in [*STYLESHEETS, "/assets/property.css"])
    trail = ""
    if crumbs:
        items = "".join(f'<li><a href="{href}">{escape(name)}</a></li>' for href, name in crumbs)
        trail = f'<nav aria-label="ตำแหน่ง"><ol class="crumbs">{items}</ol></nav>\n'
    return (
        '<!doctype html>\n<html lang="th">\n<head>\n<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        '<meta name="robots" content="noindex, nofollow">\n'
        f"<title>{escape(title)} · {SITE_NAME}</title>\n{styles}\n</head>\n<body>\n"
        '<a class="skip-link" href="#main">ข้ามไปที่เนื้อหา</a>\n'
        f'<header><div class="bar"><a class="brand" href="/">{SITE_NAME}</a>'
        f'<nav aria-label="เมนูหลัก"><ul>{links}</ul></nav></div></header>\n'
        f'<main id="main" tabindex="-1">\n{trail}{body}\n</main>\n'
        f"<footer>{escape(ATTRIBUTION)} · Gold run {escape(snapshot.gold_run_id)}</footer>\n"
        "</body>\n</html>\n"
    )


def price_note(snapshot: Snapshot) -> str:
    # The round is not in the file, so the page names the file's date from the catalog instead of a fixed round.
    dated = (f' <span class="nowrap">(ไฟล์ปรับปรุงเมื่อ {escape(snapshot.condo_file_date)})</span>'
             if snapshot.condo_file_date else "")
    return (
        f'<p class="note">ราคาประเมินห้องชุดของกรมธนารักษ์{dated} หน่วยบาทต่อตารางเมตร ใช้คำนวณค่าธรรมเนียมและภาษี '
        "ไม่ใช่ราคาตลาด ราคาซื้อขายจริงมักสูงกว่า ค่ากลางของเขตคิดจากค่ากลางของแต่ละโครงการที่มีราคาห้องพักอาศัย "
        '<span class="nowrap">(โครงการละหนึ่งเสียง)</span></p>'
    )


def _provinces(snapshot: Snapshot) -> list[dict[str, Any]]:
    by: dict[str, dict[str, Any]] = {}
    for row in snapshot.projects:
        entry = by.setdefault(row["province"], {"province": row["province"], "projects": 0, "priced": [],
                                                "districts": set()})
        entry["projects"] += 1
        entry["districts"].add(row["district"])
        if row["residential_price_median"] is not None:
            entry["priced"].append(int(row["residential_price_median"]))
    out = []
    for entry in by.values():
        prices = sorted(entry["priced"])
        median = None
        if prices:
            mid = len(prices) // 2
            median = prices[mid] if len(prices) % 2 else round((prices[mid - 1] + prices[mid]) / 2)
        out.append({"province": entry["province"], "projects": entry["projects"],
                    "districts": len(entry["districts"]), "median": median})
    return sorted(out, key=lambda r: (-r["projects"], r["province"]))


def render_overview(snapshot: Snapshot) -> str:
    provinces = _provinces(snapshot)
    priced = sum(1 for r in snapshot.projects if r["residential_price_median"] is not None)
    kpis = (
        '<dl class="kpis">'
        f'<div class="kpi"><dt>โครงการคอนโด</dt><dd>{len(snapshot.projects):,}</dd></div>'
        f'<div class="kpi"><dt>มีราคาห้องพักอาศัย</dt><dd>{priced:,}</dd></div>'
        f'<div class="kpi"><dt>จังหวัด</dt><dd>{len(provinces):,}</dd></div>'
        f'<div class="kpi"><dt>เขต/อำเภอ</dt><dd>{sum(r["districts"] for r in provinces):,}</dd></div>'
        "</dl>"
    )
    rows = [
        "<tr>" + _td(f'<a href="/p/{slug(r["province"])}/">{escape(r["province"])}</a>')
        + _td(_num(r["projects"]), True) + _td(_num(r["districts"]), True) + _td(_baht(r["median"]), True) + "</tr>"
        for r in provinces
    ]
    table = _table("provinces", "คอนโดตามจังหวัด เรียงตามจำนวนโครงการ",
                   [("จังหวัด", False), ("โครงการ", True), ("เขต/อำเภอ", True), ("ค่ากลาง (บาท/ตร.ม.)", True)],
                   rows, "ตารางจังหวัด", tall=True)
    body = (
        "<h1>ราคาประเมินคอนโด</h1>\n"
        '<p class="lede">เลือกจังหวัด แล้วเลือกเขต เพื่อดูราคาประเมินของแต่ละโครงการเทียบกับเขตเดียวกัน '
        "ใช้คำสั่งค้นหาในหน้าของเบราว์เซอร์ <span class=\"nowrap\">(Ctrl+F)</span> เพื่อหาชื่อโครงการ</p>\n"
        f"{kpis}\n<h2>จังหวัด</h2>\n{table}\n{price_note(snapshot)}"
    )
    return _page("คอนโดรายจังหวัด", "/", body, snapshot)


def _project_counts(snapshot: Snapshot) -> dict[tuple[str, str], int]:
    counts: dict[tuple[str, str], int] = {}
    for p in snapshot.projects:
        key = (p["province"], p["district"])
        counts[key] = counts.get(key, 0) + 1
    return counts


def _district_rows(snapshot: Snapshot, province: str) -> list[str]:
    counts = _project_counts(snapshot)
    rows = sorted((d for d in snapshot.districts if d["province"] == province),
                  key=lambda d: (-int(d["price_median"]), d["district"]))
    return [
        "<tr>" + _td(f'<a href="/p/{slug(province)}/d/{slug(d["district"])}/">{escape(d["district"])}</a>')
        + _td(_num(counts.get((province, d["district"]), 0)), True) + _td(_num(d["projects"]), True)
        + _td(_baht(d["price_p25"]), True) + _td(_baht(d["price_median"]), True)
        + _td(_baht(d["price_p75"]), True) + _td(_baht(d["price_max"]), True) + "</tr>"
        for d in rows
    ]


DISTRICT_HEAD = [("เขต/อำเภอ", False), ("โครงการ", True), ("มีราคาพักอาศัย", True), ("p25", True),
                 ("ค่ากลาง", True), ("p75", True), ("สูงสุด", True)]


def render_province(snapshot: Snapshot, province: str) -> str:
    rows = _district_rows(snapshot, province)
    unpriced = sorted({p["district"] for p in snapshot.projects if p["province"] == province}
                      - {d["district"] for d in snapshot.districts if d["province"] == province})
    extra = ""
    if unpriced:
        links = ", ".join(f'<a href="/p/{slug(province)}/d/{slug(name)}/">{escape(name)}</a>' for name in unpriced)
        extra = f'<p class="note">เขตที่มีแต่ห้องพาณิชย์ (ไม่มีราคาห้องพักอาศัย): {links}</p>'
    table = _table("districts", f"ราคาประเมินห้องพักอาศัยตามเขต บาทต่อตารางเมตร · {province}", DISTRICT_HEAD, rows,
                   "ตารางเขต", tall=True)
    body = f"<h1>{escape(province)}</h1>\n{table}\n{extra}\n{price_note(snapshot)}"
    return _page(province, f"/p/{slug(province)}/", body, snapshot, [("/", "จังหวัด")])


def render_district(snapshot: Snapshot, province: str, district: str) -> str:
    stats = next((d for d in snapshot.districts if d["province"] == province and d["district"] == district), None)
    projects = sorted((p for p in snapshot.projects if p["province"] == province and p["district"] == district),
                      key=lambda p: (p["residential_price_median"] is None, -(p["residential_price_median"] or 0),
                                     p["condo_name"]))
    summary = ""
    if stats:
        summary = (
            '<dl class="kpis six">'
            f'<div class="kpi"><dt>โครงการ</dt><dd>{len(projects):,}</dd></div>'
            f'<div class="kpi"><dt>มีราคาพักอาศัย</dt><dd>{_num(stats["projects"])}</dd></div>'
            f'<div class="kpi"><dt>p25 (บาท/ตร.ม.)</dt><dd>{_baht(stats["price_p25"])}</dd></div>'
            f'<div class="kpi"><dt>ค่ากลาง</dt><dd>{_baht(stats["price_median"])}</dd></div>'
            f'<div class="kpi"><dt>p75</dt><dd>{_baht(stats["price_p75"])}</dd></div>'
            f'<div class="kpi"><dt>สูงสุด</dt><dd>{_baht(stats["price_max"])}</dd></div>'
            "</dl>"
        )
    rows = [
        "<tr>" + _td(_name(p["condo_name"]) + (' <span class="nowrap">(ตากอากาศ)</span>' if p["has_resort_units"] else ""))
        + _td(_name(p["subdistrict"] or "–")) + _td(_num(p["buildings"]), True)
        + _td(_baht(p["residential_price_min"]), True) + _td(_baht(p["residential_price_median"]), True)
        + _td(_baht(p["residential_price_max"]), True) + _td(_baht(p["commercial_price_median"]), True) + "</tr>"
        for p in projects
    ]
    table = _table("projects", f"โครงการใน{district} เรียงตามค่ากลางราคาห้องพักอาศัย บาทต่อตารางเมตร",
                   [("โครงการ", False), ("แขวง/ตำบล", False), ("อาคาร", True), ("ต่ำสุด", True),
                    ("ค่ากลาง", True), ("สูงสุด", True), ("ห้องพาณิชย์", True)], rows, "ตารางโครงการ", tall=True)
    body = f"<h1>{escape(district)}</h1>\n{summary}\n<h2>โครงการ</h2>\n{table}\n{price_note(snapshot)}"
    return _page(district, f"/p/{slug(province)}/d/{slug(district)}/", body, snapshot,
                 [("/", "จังหวัด"), (f"/p/{slug(province)}/", province)])


def render_building_index(snapshot: Snapshot) -> str:
    provinces = sorted({(r["province_code"], r["province"]) for r in snapshot.building}, key=lambda r: r[1])
    rows = ["<tr>" + _td(f'<a href="/building-cost/{escape(code)}/">{escape(name)}</a>') + "</tr>"
            for code, name in provinces]
    table = _table("building-provinces", "เลือกจังหวัด", [("จังหวัด", False)], rows, "ตารางจังหวัด", tall=True)
    body = (
        "<h1>ราคาประเมินสิ่งปลูกสร้าง</h1>\n"
        '<p class="lede">ราคาประเมินค่าก่อสร้างต่อตารางเมตรของกรมธนารักษ์ตามประเภทอาคาร ใช้ตีราคาตัวบ้านหรือทาวน์เฮาส์ '
        "<span class=\"nowrap\">(ที่ดินประเมินแยกต่างหาก)</span></p>\n"
        f"{table}"
    )
    return _page("ค่าก่อสร้าง", "/building-cost/", body, snapshot)


def render_building_province(snapshot: Snapshot, code: str) -> str:
    rows_data = sorted((r for r in snapshot.building if r["province_code"] == code),
                       key=lambda r: (r["building_type"], r["building_type_id"]))
    name = rows_data[0]["province"]
    rows = ["<tr>" + _td(_name(r["building_type"])) + _td(_baht(r["price_per_sqm"]), True) + "</tr>"
            for r in rows_data]
    table = _table("building", f"ค่าก่อสร้างตามประเภทอาคาร บาทต่อตารางเมตร · {name}",
                   [("ประเภทอาคาร", False), ("บาท/ตร.ม.", True)], rows, "ตารางค่าก่อสร้าง", tall=True)
    note = ('<p class="note">ราคาประเมินค่าก่อสร้างของกรมธนารักษ์ ใช้คำนวณค่าธรรมเนียมและภาษี '
            "ไม่ใช่ราคาก่อสร้างหรือราคาตลาดจริง</p>")
    return _page(name, f"/building-cost/{code}/", f"<h1>ค่าก่อสร้าง {escape(name)}</h1>\n{table}\n{note}", snapshot,
                 [("/building-cost/", "ค่าก่อสร้าง")])


def render_transfers(snapshot: Snapshot) -> str:
    # The newest year that has a transfer figure (0 counts): new registrations can arrive for a year first.
    years = sorted({r["year_be"] for r in snapshot.transfers if r["transfers"] is not None})
    if not years:
        return _page("การโอน", "/transfers/", "<h1>การโอนกรรมสิทธิ์</h1>\n<p>ยังไม่มีข้อมูล</p>", snapshot)
    latest = years[-1]
    # Condos first (the agency's main product), then houses; any new type the source adds goes last by name.
    preferred = ["อาคารชุด", "บ้านเดี่ยว", "บ้านแฝด", "ทาวน์เฮ้าส์", "อาคารพาณิชย์", "อพาร์ทเม้นท์"]
    found = {r["house_type"] for r in snapshot.transfers}
    types = [t for t in preferred if t in found] + sorted(found - set(preferred))
    table_data: dict[str, dict[str, Any]] = {}
    for r in snapshot.transfers:
        if r["year_be"] == latest:
            table_data.setdefault(r["province"], {})[r["house_type"]] = r["transfers"]
    order = sorted(table_data, key=lambda p: (-sum(v or 0 for v in table_data[p].values()), p))
    rows = ["<tr>" + _td(escape(p)) + "".join(_td(_num(table_data[p].get(t)), True) for t in types) + "</tr>"
            for p in order]
    table = _table("transfers", f"จำนวนหน่วยที่โอนกรรมสิทธิ์ ปี {latest} ตามจังหวัดและประเภท",
                   [("จังหวัด", False), *[(t, True) for t in types]], rows, "ตารางการโอน", tall=True)
    body = (
        "<h1>การโอนกรรมสิทธิ์ที่อยู่อาศัย</h1>\n"
        f'<p class="lede">ข้อมูลศูนย์ข้อมูลที่อยู่อาศัยแห่งชาติ ปีที่มี: {", ".join(str(y) for y in years)} '
        "ช่องที่เป็น – คือไม่มีข้อมูล</p>\n"
        f"{table}"
    )
    return _page("การโอน", "/transfers/", body, snapshot)


def render_not_found(snapshot: Snapshot) -> str:
    return _page("ไม่พบหน้า", "/404", '<h1>ไม่พบหน้านี้</h1>\n<p><a href="/">กลับหน้าแรก</a></p>', snapshot)


def build_site(snapshot: Snapshot, out_dir: Path) -> dict[str, Any]:
    pages: dict[str, str] = {
        "index.html": render_overview(snapshot),
        "building-cost/index.html": render_building_index(snapshot),
        "transfers/index.html": render_transfers(snapshot),
        "404.html": render_not_found(snapshot),
    }
    places = sorted({(p["province"], p["district"]) for p in snapshot.projects})
    for province in sorted({p for p, _ in places}):
        pages[f"p/{slug(province)}/index.html"] = render_province(snapshot, province)
    for province, district in places:
        pages[f"p/{slug(province)}/d/{slug(district)}/index.html"] = render_district(snapshot, province, district)
    for code in sorted({r["province_code"] for r in snapshot.building}):
        if not code.isdigit():  # the code is a path segment: digits only
            raise RuntimeError("unexpected province code")
        pages[f"building-cost/{code}/index.html"] = render_building_province(snapshot, code)
    # Only a folder this builder made (it holds the marker) or an empty one is replaced: --out . must never
    # delete a checkout.
    marker = out_dir / MARKER
    if out_dir.exists():
        if not out_dir.is_dir() or (any(out_dir.iterdir()) and not marker.is_file()):
            raise RuntimeError("out dir is not an earlier property site build")
        shutil.rmtree(out_dir)
    for relative, html in pages.items():
        target = out_dir / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(html, encoding="utf-8")
    shutil.copytree(JOBS_ASSETS, out_dir / "assets", ignore=SKIP_ASSETS)
    shutil.copy(SITE_DIR / "assets" / "property.css", out_dir / "assets" / "property.css")
    (out_dir / "_headers").write_text(HEADERS.replace("script-src 'self'", "script-src 'none'"), encoding="utf-8")
    marker.write_text("built by property_bi_site.py\n", encoding="utf-8")
    return {"gold_run_id": snapshot.gold_run_id, "pages": len(pages), "out_dir": str(out_dir)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                     allow_abbrev=False)
    parser.add_argument("--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", ""))
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args(argv)
    if not args.data_lake_uri:
        print(json.dumps({"status": "failed", "error": "no data lake URI"}))
        return 2
    try:
        result = build_site(load_snapshot(ObjectStore(args.data_lake_uri)), args.out)
    except Exception as exc:  # noqa: BLE001 - the class only; the log is public
        print(json.dumps({"status": "failed", "error": type(exc).__name__}))
        return 1
    print(json.dumps({"status": "ok", "gold_run_id": result["gold_run_id"], "pages": result["pages"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
