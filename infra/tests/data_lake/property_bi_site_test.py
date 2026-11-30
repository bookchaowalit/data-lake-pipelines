"""property_bi_site.py: Gold rows → Thai static pages (no network, no dbt)."""

from __future__ import annotations

import dataclasses
import json
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake import property_bi_site as site  # noqa: E402

BKK = "กรุงเทพมหานคร"


def project(
    cid: str, name: str | None, district: str, median: int | None, **over: object
) -> dict:
    row = {
        "condo_id": cid,
        "condo_name": name,
        "province": BKK,
        "district": district,
        "subdistrict": "ลุมพินี",
        "buildings": 1,
        "residential_rows": 3,
        "has_resort_units": False,
        "residential_price_min": Decimal("100000.50") if median else None,
        "residential_price_median": median,
        "residential_price_max": Decimal("140000.00") if median else None,
        "commercial_price_median": None,
    }
    row.update(over)
    return row


def snapshot() -> site.Snapshot:
    projects = [
        project("1", "เดอะ <วัน>", "ปทุมวัน", 120000),
        project("2", "ทู", "ปทุมวัน", 80000, has_resort_units=True, subdistrict=None),
        project("3", None, "บางรัก", 90000),
        project("4", "โฟร์", "สาทร", None, commercial_price_median=50000),
    ]
    districts = [
        {
            "province": BKK,
            "district": "ปทุมวัน",
            "projects": 2,
            "price_p25": 90000,
            "price_median": 100000,
            "price_p75": 110000,
            "price_max": 120000,
        },
        {
            "province": BKK,
            "district": "บางรัก",
            "projects": 1,
            "price_p25": 90000,
            "price_median": 90000,
            "price_p75": 90000,
            "price_max": 90000,
        },
    ]
    building = [
        {
            "province_code": "10",
            "province": BKK,
            "building_type_id": "105",
            "building_type": "บ้านพักอาศัยตึกสองชั้น",
            "price_per_sqm": Decimal("8350.00"),
        }
    ]
    transfers = [
        {
            "year_be": 2567,
            "year_ce": 2024,
            "province": BKK,
            "house_type": "บ้านเดี่ยว",
            "transfers": 11851,
            "new_registered": 12718,
        },
        {
            "year_be": 2567,
            "year_ce": 2024,
            "province": BKK,
            "house_type": "อาคารชุด",
            "transfers": 53318,
            "new_registered": 29742,
        },
        {
            "year_be": 2567,
            "year_ce": 2024,
            "province": BKK,
            "house_type": "อพาร์ทเม้นท์",
            "transfers": None,
            "new_registered": None,
        },
    ]
    clean = site._clean
    return site.Snapshot(
        gold_run_id="gold-test",
        condo_file_date="2024-08-15",
        projects=clean(projects, "condo_name", "province", "district"),
        districts=clean(districts, "province", "district"),
        building=clean(building, "province", "building_type"),
        transfers=clean(transfers, "province", "house_type"),
    )


class PropertySiteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.out = Path(self.tmp.name) / "build"
        self.result = site.build_site(snapshot(), self.out)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def page(self, relative: str) -> str:
        return (self.out / relative).read_text(encoding="utf-8")

    def test_pages_and_assets(self) -> None:
        # index, building index, transfers, 404, 1 province, 3 districts, 1 building province
        self.assertEqual(self.result["pages"], 4 + 1 + 3 + 1)
        self.assertTrue((self.out / "assets" / "property.css").exists())
        self.assertFalse((self.out / "assets" / "filter.js").exists())
        headers = self.page("_headers")
        self.assertIn("script-src 'none'", headers)
        self.assertIn("X-Robots-Tag: noindex", headers)

    def test_thai_pages_link_province_to_district_to_projects(self) -> None:
        index = self.page("index.html")
        self.assertIn('<html lang="th">', index)
        province_href = f"/p/{site.slug(BKK)}/"
        self.assertIn(province_href, index)
        province = self.page(f"p/{site.slug(BKK)}/index.html")
        self.assertIn(f"{province_href}d/{site.slug('ปทุมวัน')}/", province)
        self.assertIn(
            "สาทร", province
        )  # commercial-only district listed under the note
        district = self.page(f"p/{site.slug(BKK)}/d/{site.slug('ปทุมวัน')}/index.html")
        self.assertLess(
            district.index("เดอะ"), district.index("ทู")
        )  # higher median first
        self.assertIn("(ตากอากาศ)", district)
        self.assertIn("100,000.50", district)  # exact decimals kept
        self.assertIn("120,000", district)

    def test_names_are_escaped_and_blanks_read_unknown(self) -> None:
        district = self.page(f"p/{site.slug(BKK)}/d/{site.slug('ปทุมวัน')}/index.html")
        self.assertIn("เดอะ &lt;วัน&gt;", district)
        self.assertNotIn("<วัน>", district)
        self.assertIn("<td>–</td>", district)  # a missing subdistrict
        bangrak = self.page(f"p/{site.slug(BKK)}/d/{site.slug('บางรัก')}/index.html")
        self.assertIn(site.UNKNOWN, bangrak)
        for path in self.out.rglob("*.html"):
            self.assertNotIn("None", path.read_text(encoding="utf-8"), path.name)

    def test_transfers_put_condos_first_and_mark_missing(self) -> None:
        page = self.page("transfers/index.html")
        self.assertLess(page.index(">อาคารชุด<"), page.index(">บ้านเดี่ยว<"))
        self.assertIn("53,318", page)
        self.assertIn('<td class="num">–</td>', page)

    def test_building_cost_page(self) -> None:
        page = self.page("building-cost/10/index.html")
        self.assertIn("บ้านพักอาศัยตึกสองชั้น", page)
        self.assertIn("8,350", page)

    def test_same_snapshot_same_bytes(self) -> None:
        other = Path(self.tmp.name) / "again"
        site.build_site(snapshot(), other)
        for path in self.out.rglob("*"):
            if path.is_file():
                self.assertEqual(
                    path.read_bytes(),
                    (other / path.relative_to(self.out)).read_bytes(),
                    path.name,
                )

    def test_out_dir_must_be_an_earlier_build_or_empty(self) -> None:
        checkout = Path(self.tmp.name) / "checkout"
        checkout.mkdir()
        (checkout / "keep.py").write_text("x", encoding="utf-8")
        with self.assertRaises(RuntimeError):
            site.build_site(snapshot(), checkout)
        self.assertTrue((checkout / "keep.py").exists())
        site.build_site(snapshot(), self.out)  # an earlier build is replaced
        empty = Path(self.tmp.name) / "empty"
        empty.mkdir()
        site.build_site(snapshot(), empty)

    def test_district_kpi_counts_every_district(self) -> None:
        self.assertIn("<dt>เขต/อำเภอ</dt><dd>3</dd>", self.page("index.html"))

    def test_transfers_use_the_newest_year_with_transfer_figures(self) -> None:
        snap = snapshot()
        newer = {"year_be": 2568, "year_ce": 2025, "province": BKK, "house_type": "อาคารชุด", "transfers": None,
                 "new_registered": 100}
        snap = dataclasses.replace(snap, transfers=[*snap.transfers, newer])
        self.assertIn("ปี 2567", site.render_transfers(snap))

    def test_building_page_says_appraisal_not_market(self) -> None:
        self.assertIn("ไม่ใช่ราคาก่อสร้างหรือราคาตลาดจริง", self.page("building-cost/10/index.html"))

    def test_unknown_building_count_reads_dash(self) -> None:
        snap = snapshot()
        projects = [{**p, "buildings": None} if p["condo_id"] == "1" else p for p in snap.projects]
        page = site.render_district(dataclasses.replace(snap, projects=projects), BKK, "ปทุมวัน")
        self.assertIn('<td>เดอะ &lt;วัน&gt;</td><td>ลุมพินี</td><td class="num">–</td>', page)

    def test_project_counts_include_unpriced_projects(self) -> None:
        snap = snapshot()
        extra = {**snap.projects[3], "condo_id": "5", "district": "ปทุมวัน", "condo_name": "ไฟว์"}
        page = site.render_district(dataclasses.replace(snap, projects=[*snap.projects, extra]), BKK, "ปทุมวัน")
        self.assertIn("<dt>โครงการ</dt><dd>3</dd>", page)  # 2 priced + 1 commercial only
        self.assertIn("<dt>มีราคาพักอาศัย</dt><dd>2</dd>", page)
        province = site.render_province(dataclasses.replace(snap, projects=[*snap.projects, extra]), BKK)
        self.assertIn('ปทุมวัน</a></td><td class="num">3</td><td class="num">2</td>', province)

    def test_price_note_names_the_file_date_not_a_fixed_round(self) -> None:
        index = self.page("index.html")
        self.assertIn("ไฟล์ปรับปรุงเมื่อ 2024-08-15", index)
        self.assertNotIn("2566–2569", index)
        undated = site.render_overview(dataclasses.replace(snapshot(), condo_file_date=None))
        self.assertNotIn("ไฟล์ปรับปรุงเมื่อ", undated)

    def test_older_gold_is_refused(self) -> None:
        from data_lake import property_marts as pm
        from data_lake.storage import ObjectStore

        store = ObjectStore(tempfile.mkdtemp(dir=self.tmp.name))
        manifest = {"gold_run_id": "gold-old", "marts_version": "property-marts.v1", "marts": [],
                    "input": {"datasets": {}}}
        store.put_bytes("control/manifests/gold/x.json", json.dumps(manifest).encode())
        store.put_bytes(f"{pm.GOLD_POINTER_PREFIX}published_at=20261130T000000Z-gold-old-x.json",
                        json.dumps({"gold_run_id": "gold-old", "manifest_key": "control/manifests/gold/x.json"}).encode())
        with self.assertRaisesRegex(RuntimeError, "version"):
            site.load_snapshot(store)

    def test_slug_is_stable_ascii(self) -> None:
        self.assertEqual(site.slug(BKK), site.slug(BKK))
        self.assertRegex(site.slug(BKK), r"^[0-9a-f]{10}$")
        self.assertNotEqual(site.slug("ปทุมวัน"), site.slug("บางรัก"))


if __name__ == "__main__":
    unittest.main(verbosity=1)
