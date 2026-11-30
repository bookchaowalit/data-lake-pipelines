"""property_marts.py: property-gov Bronze → dbt marts → Gold (no network; runs dbt on DuckDB)."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from data_lake import property_gov as pg  # noqa: E402
from data_lake import property_marts as pm  # noqa: E402
from data_lake.jobs_marts import resolve_dbt_bin  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

NOW = datetime(2026, 11, 30, 2, 0, tzinfo=timezone.utc)
HEADER = (
    "CONDO_ID,CONDO_NAME,BUILD_NAME,CHANGWAT_CODE,CHANGWAT_NAME,AMPHUR_CODE,AMPHUR_NAME,TUMBON_CODE,"
    "TUMBON_NAME,BRANCH_CODE,BRANCH_NAME,OFLEVEL,USE_CATG,VAL_AMT_P_MET"
)


def condo_csv() -> bytes:
    lines = [HEADER]
    # Project 1 in ปทุมวัน: residential 100k, 120k, 140k (median 120k), one commercial 200k, one balcony-only row.
    for floor, price in ((1, 100000), (2, 120000), (3, 140000)):
        lines.append(
            f"1,เดอะ วัน,เอ,10,กรุงเทพมหานคร,7,ปทุมวัน,1,ลุมพินี,1,สนง,{floor},ห้องชุดพักอาศัย,{price}"
        )
    lines.append(
        "1,เดอะ วัน,บี,10,กรุงเทพมหานคร,7,ปทุมวัน,1,ลุมพินี,1,สนง,1,ห้องชุดเพื่อประกอบการค้า(ห้องชุดพาณิชยกรรม),200000"
    )
    lines.append("1,เดอะ วัน,บี,10,กรุงเทพมหานคร,7,ปทุมวัน,1,ลุมพินี,1,สนง,1,พื้นที่ระเบียง,1")
    # Project 2 in ปทุมวัน (median 80k); project 3 in บางรัก, resort units; project 4 commercial only.
    lines.append(
        '2,ทู,เอ,10,กรุงเทพมหานคร,7,ปทุมวัน,1,ลุมพินี,1,สนง,"1,2",ห้องชุดพักอาศัย/พื้นที่ระเบียง,80000'
    )
    lines.append(
        "3,ทรี,เอ,10,กรุงเทพมหานคร,4,บางรัก,1,สีลม,1,สนง,5,ห้องชุดพักอาศัยตากอากาศ,90000"
    )
    lines.append(
        "4,โฟร์,เอ,10,กรุงเทพมหานคร,4,บางรัก,1,สีลม,1,สนง,1,ห้องชุดเพื่อประกอบการค้า(ห้องชุดพาณิชยกรรม),50000"
    )
    return ("\n".join(lines) + "\n").encode("cp874")


def building_csv() -> bytes:
    lines = [
        "ID_CONSTR,NAME_CONSTR,CHANGWAT_CODE,CHANGWAT_NAME,PRICE_CONSTR",
        "105,บ้านพักอาศัยตึกสองชั้น,10,กรุงเทพมหานคร,8350",
        "106,ทาวน์เฮาส์สองชั้น,10,กรุงเทพมหานคร,7650",
    ]
    return ("﻿" + "\n".join(lines) + "\n").encode("utf-8")


def transfer_json() -> bytes:
    items = [
        {
            "mid": 1,
            "year": "2567",
            "province_name": "กรุงเทพมหานคร",
            "dataset_type": "ข้อมูลโอนกรรมสิทธิ์",
            "house_type": "อาคารชุด",
            "unit": "53,318",
        },
        {
            "mid": 2,
            "year": "2567",
            "province_name": "กรุงเทพมหานคร",
            "dataset_type": "ที่อยู่อาศัยสร้างเสร็จจดทะเบียนใหม่",
            "house_type": "อาคารชุด",
            "unit": "29,742",
        },
        {
            "mid": 3,
            "year": "2567",
            "province_name": "กรุงเทพมหานคร",
            "dataset_type": "ข้อมูลโอนกรรมสิทธิ์",
            "house_type": "อพาร์ทเม้นท์",
            "unit": "-",
        },
        {
            "mid": 4,
            "year": "",
            "province_name": "",
            "dataset_type": "",
            "house_type": "",
            "unit": "",
        },
    ]
    return json.dumps(
        {"success": True, "result": {"items": items}}, ensure_ascii=False
    ).encode("utf-8")


def land(store: ObjectStore, name: str, raw: bytes, ext: str) -> None:
    """A Bronze copy and its check, as property_gov.py writes them."""
    import hashlib

    digest = hashlib.sha256(raw).hexdigest()
    key = store.put_bytes(
        f"bronze/source=property-gov/dataset={name}/sha256={digest}.{ext}", raw
    ).key
    check = {
        "bronze_key": key,
        "sha256": digest,
        "rows": 1,
        "licence": "Open Data Common",
        "checked_at": "2026-11-30T01:00:00Z",
    }
    store.put_bytes(
        f"control/state/source=property-gov/dataset={name}/checked_at=20261130T010000Z.json",
        json.dumps(check).encode(),
    )


@unittest.skipIf(resolve_dbt_bin() is None, "dbt not installed (uv sync --all-extras)")
class PropertyMartsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ObjectStore(self.tmp.name)
        land(self.store, "treasury-condo-valuation", condo_csv(), "csv")
        land(self.store, "treasury-building-valuation", building_csv(), "csv")
        land(self.store, "nhic-house-transfer", transfer_json(), "json")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def rows(self, mart: str) -> list[dict]:
        import duckdb  # type: ignore

        data = pm.read_gold(self.store, mart)
        assert data is not None
        path = Path(self.tmp.name) / f"{mart}.parquet"
        path.write_bytes(data)
        con = duckdb.connect()
        try:
            cur = con.execute(f"select * from '{path}'")
            names = [d[0] for d in cur.description]
            return [dict(zip(names, row)) for row in cur.fetchall()]
        finally:
            con.close()

    def test_marts_compute_appraisal_and_transfers(self) -> None:
        result = pm.run_property_marts(self.store, now=NOW)
        self.assertEqual(result["status"], "success")
        projects = {r["condo_id"]: r for r in self.rows("property_condo_projects")}
        one = projects["1"]
        self.assertEqual(
            (
                one["residential_price_min"],
                one["residential_price_median"],
                one["residential_price_max"],
            ),
            (100000, 120000, 140000),
        )  # balcony-only and commercial rows are not residential
        self.assertEqual(
            (one["commercial_price_median"], one["buildings"], one["residential_rows"]),
            (200000, 2, 3),
        )
        self.assertTrue(projects["3"]["has_resort_units"])
        self.assertIsNone(projects["4"]["residential_price_median"])  # commercial only
        districts = {
            (r["province"], r["district"]): r
            for r in self.rows("property_condo_by_district")
        }
        pathum = districts[("กรุงเทพมหานคร", "ปทุมวัน")]
        self.assertEqual(
            (pathum["projects"], pathum["price_median"]), (2, 100000)
        )  # median of 120k and 80k
        self.assertEqual(
            districts[("กรุงเทพมหานคร", "บางรัก")]["projects"], 1
        )  # project 4 has no residential price
        transfers = {r["house_type"]: r for r in self.rows("property_house_transfers")}
        self.assertEqual(
            (transfers["อาคารชุด"]["transfers"], transfers["อาคารชุด"]["new_registered"]),
            (53318, 29742),
        )
        self.assertEqual(transfers["อาคารชุด"]["year_ce"], 2024)
        self.assertIsNone(
            transfers["อพาร์ทเม้นท์"]["transfers"]
        )  # "-" is missing, not zero
        self.assertEqual(len(self.rows("property_building_cost")), 2)

    def test_replay_writes_nothing_new(self) -> None:
        first = pm.run_property_marts(self.store, now=NOW)
        second = pm.run_property_marts(self.store, now=NOW.replace(hour=3))
        self.assertEqual(first["gold_run_id"], second["gold_run_id"])
        self.assertTrue(second["pointer_existed"])
        self.assertTrue(all(m["existed"] for m in second["marts"].values()))

    def test_manifest_records_inputs_and_licence(self) -> None:
        result = pm.run_property_marts(self.store, now=NOW)
        manifest = json.loads(self.store.get_bytes(result["manifest_key"]))
        self.assertEqual(set(manifest["input"]["datasets"]), set(pg.DATASETS))
        self.assertIn("Open Data Common", manifest["licence"])
        self.assertEqual(manifest["privacy_class"], "public")
        self.assertEqual(manifest["marts_version"], pm.MARTS_VERSION)

    def test_missing_bronze_copy_fails_before_dbt(self) -> None:
        empty = ObjectStore(tempfile.mkdtemp(dir=self.tmp.name))
        with self.assertRaises(pm.PropertyMartsError):
            pm.run_property_marts(empty, now=NOW)

    def lake_with(self, *, condo: bytes | None = None, transfer: bytes | None = None) -> ObjectStore:
        store = ObjectStore(tempfile.mkdtemp(dir=self.tmp.name))
        land(store, "treasury-condo-valuation", condo or condo_csv(), "csv")
        land(store, "treasury-building-valuation", building_csv(), "csv")
        land(store, "nhic-house-transfer", transfer or transfer_json(), "json")
        return store

    def transfers_with(self, *extra: dict) -> bytes:
        body = json.loads(transfer_json())
        body["result"]["items"].extend(extra)
        return json.dumps(body, ensure_ascii=False).encode("utf-8")

    def test_source_changes_the_marts_cannot_read_fail_the_build(self) -> None:
        row = {"year": "2567", "province_name": "นนทบุรี", "house_type": "อาคารชุด"}
        bad_lakes = {
            "unknown dataset_type": self.lake_with(transfer=self.transfers_with(
                {**row, "dataset_type": "ข้อมูลใหม่", "unit": "5"})),
            "figures disagree": self.lake_with(transfer=self.transfers_with(
                {**row, "dataset_type": "ข้อมูลโอนกรรมสิทธิ์", "unit": "100"},
                {**row, "dataset_type": "ข้อมูลโอนกรรมสิทธิ์", "unit": "120"})),
            "condo rows disagree": self.lake_with(condo=condo_csv() + (
                "1,เดอะ วัน,ซี,10,กรุงเทพมหานคร,4,บางรัก,1,สีลม,1,สนง,9,ห้องชุดพักอาศัย,130000\n").encode("cp874")),
            "nhic year unreadable": self.lake_with(transfer=self.transfers_with(
                {**row, "year": "2567/2568", "dataset_type": "ข้อมูลโอนกรรมสิทธิ์", "unit": "5"})),
            "nhic units unreadable": self.lake_with(transfer=self.transfers_with(
                {**row, "dataset_type": "ข้อมูลโอนกรรมสิทธิ์", "unit": "105.4"})),
            "condo row without id": self.lake_with(condo=condo_csv() + (
                ",ไม่มีรหัส,เอ,10,กรุงเทพมหานคร,7,ปทุมวัน,1,ลุมพินี,1,สนง,1,ห้องชุดพักอาศัย,90000\n").encode("cp874")),
            "commercial price not positive": self.lake_with(condo=condo_csv() + (
                "5,ไฟว์,เอ,10,กรุงเทพมหานคร,4,บางรัก,1,สีลม,1,สนง,1,ห้องชุดเพื่อประกอบการค้า(ห้องชุดพาณิชยกรรม),0\n"
            ).encode("cp874")),
        }
        for label, store in bad_lakes.items():
            with self.subTest(label), self.assertRaisesRegex(Exception, "property_marts_quality"):
                pm.run_property_marts(store, now=NOW)
            self.assertEqual(store.list_keys(pm.GOLD_POINTER_PREFIX), [], label)  # nothing published

    def test_subdistrict_is_the_one_most_rows_carry(self) -> None:
        extra = "1,เดอะ วัน,ซี,10,กรุงเทพมหานคร,7,ปทุมวัน,2,วังใหม่,1,สนง,9,ห้องชุดพักอาศัย,130000\n"
        store = self.lake_with(condo=condo_csv() + extra.encode("cp874"))
        pm.run_property_marts(store, now=NOW)
        self.store = store
        one = [r for r in self.rows("property_condo_projects") if r["condo_id"] == "1"][0]
        self.assertEqual(one["subdistrict"], "ลุมพินี")  # 5 rows against 1

    def test_equal_duplicates_and_json_zero_are_kept(self) -> None:
        row = {"year": "2567", "province_name": "นนทบุรี", "house_type": "อาคารชุด",
               "dataset_type": "ข้อมูลโอนกรรมสิทธิ์"}
        store = self.lake_with(transfer=self.transfers_with({**row, "unit": 0}, {**row, "unit": 0}))
        pm.run_property_marts(store, now=NOW)
        self.store = store
        nonthaburi = [r for r in self.rows("property_house_transfers") if r["province"] == "นนทบุรี"]
        self.assertEqual([r["transfers"] for r in nonthaburi], [0])  # zero, not missing

    def test_exact_prices_keep_their_decimals(self) -> None:
        extra = "6,ซิกซ์,เอ,10,กรุงเทพมหานคร,4,บางรัก,1,สีลม,1,สนง,1,ห้องชุดพักอาศัย,85000.50\n"
        store = self.lake_with(condo=condo_csv() + extra.encode("cp874"))
        pm.run_property_marts(store, now=NOW)
        self.store = store
        six = [r for r in self.rows("property_condo_projects") if r["condo_id"] == "6"][0]
        self.assertEqual(str(six["residential_price_min"]), "85000.50")
        self.assertEqual(six["residential_price_median"], 85001)  # medians are whole baht

    def test_manifest_names_bronze_inputs_by_key(self) -> None:
        result = pm.run_property_marts(self.store, now=NOW)
        manifest = json.loads(self.store.get_bytes(result["manifest_key"]))
        for entry in manifest["input"]["datasets"].values():
            self.assertTrue(entry["key"].startswith("bronze/source=property-gov/"))

    def test_tampered_bronze_copy_is_refused(self) -> None:
        check_key = [
            k
            for k in self.store.list_keys(
                "control/state/source=property-gov/dataset=nhic-house-transfer/"
            )
            if "checked_at=" in k
        ][0]
        check = json.loads(self.store.get_bytes(check_key))
        check["sha256"] = "0" * 64
        self.store.put_bytes(
            check_key.replace("010000Z", "020000Z"), json.dumps(check).encode()
        )
        with self.assertRaises(pm.PropertyMartsError):
            pm.run_property_marts(self.store, now=NOW)


if __name__ == "__main__":
    unittest.main(verbosity=1)
