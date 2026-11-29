#!/usr/bin/env python3
"""Offline tests for the e-GP contract capture (spec: docs/specs/gov-procurement.md)."""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import sys
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake import gov_procurement as gp  # noqa: E402

KEY = "test-key-should-never-print"
COMPANY_TIN = "0105561234567"
PERSON_TIN = "3100500123456"
PERSON_NAME = "นายสมชาย ใจดี"


def project(
    pid: str,
    *,
    tin: str | None = COMPANY_TIN,
    name: str = "บริษัท ตัวอย่าง จำกัด",
    tx: str = "7 ก.พ. 68",
) -> dict:
    return {
        "project_id": pid,
        "project_name": f"จ้างพัฒนาระบบสารสนเทศ {pid}",
        "project_type_name": "จ้างทำของ/จ้างเหมาบริการ",
        "dept_name": "กรมตัวอย่าง",
        "dept_sub_name": "กองเทคโนโลยี",
        "purchase_method_group_name": "วิธีการจัดหา ประกาศเชิญชวนทั่วไป คัดเลือก เฉพาะเจาะจง",
        "purchase_method_name": "ประกวดราคาอิเล็กทรอนิกส์ (e-bidding)",
        "announce_date": "4 ธ.ค. 67",
        "project_money": 5000000,
        "price_build": 4990000.5,
        "sum_price_agree": 4900000,
        "year": 2568,
        "transaction_date": tx,
        "province": "กรุงเทพมหานคร",
        "district": "ดุสิต",
        "subdistrict": "ดุสิต",
        "project_status": "ระหว่างดำเนินการ",
        "project_location": {"lat": 13.77, "lon": 100.51},
        "geom": "POINT(100.51 13.77)",
        "contract": [
            {
                "winner_tin": tin,
                "winner_name": name,
                "contract_no": "1/2568",
                "contract_date": tx,
                "contract_finish_date": "-",
                "price_agree": 4900000,
                "status": "ระหว่างดำเนินการ",
            }
        ],
    }


class FakeApi:
    """fetch(params) -> response body. ``totals`` maps keyword -> number of rows the API holds."""

    def __init__(
        self,
        totals: dict[str, int] | None = None,
        rows: dict[str, list[dict]] | None = None,
    ):
        self.calls: list[dict] = []
        self.totals = totals or {}
        self.rows = rows or {}

    def __call__(self, params: dict) -> dict:
        self.calls.append(dict(params))
        keyword = params.get("keyword", "")
        offset, limit = int(params["offset"]), int(params["limit"])
        if keyword in self.rows:
            data = self.rows[keyword][offset : offset + limit]
            total = len(self.rows[keyword])
        else:
            total = self.totals.get(keyword, 0)
            data = [
                project(f"{keyword}-{i}")
                for i in range(offset, min(offset + limit, total))
            ]
        return {"success": True, "code": 200, "total": total, "data": data}


class DateTests(unittest.TestCase):
    def test_thai_short_dates(self):
        self.assertEqual(gp.thai_date("7 ก.พ. 68"), "2025-02-07")
        self.assertEqual(gp.thai_date("4 ธ.ค. 67"), "2024-12-04")
        self.assertEqual(gp.thai_date("31 ต.ค. 69"), "2026-10-31")
        self.assertEqual(gp.thai_date("1 มี.ค. 2569"), "2026-03-01")

    def test_unknown_dates_are_none(self):
        for value in ("-", "", None, "32 ม.ค. 68", "7 Feb 68", "abc"):
            self.assertIsNone(gp.thai_date(value), value)

    def test_fiscal_years(self):
        self.assertEqual(gp.fiscal_years(dt.date(2026, 11, 29)), [2570, 2569])
        self.assertEqual(gp.fiscal_years(dt.date(2026, 12, 15)), [2570])
        self.assertEqual(gp.fiscal_years(dt.date(2027, 1, 15)), [2570])
        self.assertEqual(gp.fiscal_years(dt.date(2026, 9, 30)), [2569])
        self.assertEqual(gp.fiscal_years(dt.date(2026, 10, 1)), [2570, 2569])


class PrivacyTests(unittest.TestCase):
    def test_individual_winner_is_masked_company_is_kept(self):
        person = gp.trim_project(project("p1", tin=PERSON_TIN, name=PERSON_NAME))
        company = gp.trim_project(project("p2"))
        self.assertIsNone(person["contracts"][0]["winner_tin"])
        self.assertEqual(person["contracts"][0]["winner_name"], gp.INDIVIDUAL_LABEL)
        self.assertFalse(person["contracts"][0]["winner_is_juristic"])
        self.assertEqual(company["contracts"][0]["winner_tin"], COMPANY_TIN)
        self.assertTrue(company["contracts"][0]["winner_is_juristic"])

    def test_zero_prefixed_non_juristic_ids_are_masked(self):
        # Juristic ids: 0 + 2-digit registrar office + type 3/5/7, or 099x issued by the Revenue Department.
        for tin in ("0000123456789", "0100123456789", "0801123456789", "0362123456789"):
            row = gp.trim_project(project("p", tin=tin, name="ร้านตัวอย่าง"))
            self.assertIsNone(row["contracts"][0]["winner_tin"], tin)
        for tin in ("0105561234567", "0543561234567", "0994000123456", "0107537000123"):
            row = gp.trim_project(project("p", tin=tin))
            self.assertEqual(row["contracts"][0]["winner_tin"], tin)

    def test_personal_title_is_masked_even_with_juristic_looking_id(self):
        for name in ("นายสมชาย ใจดี", "นางสาวสมหญิง ใจดี", "นาง สมศรี", "Mr. John Doe"):
            row = gp.trim_project(project("p", tin=COMPANY_TIN, name=name))
            self.assertIsNone(row["contracts"][0]["winner_tin"], name)
            self.assertEqual(row["contracts"][0]["winner_name"], gp.INDIVIDUAL_LABEL)

    def test_malformed_tin_is_treated_as_individual(self):
        for tin in ("", None, "0123", "01055612345678", "010556123456x"):
            row = gp.trim_project(project("p", tin=tin, name=PERSON_NAME))
            self.assertIsNone(row["contracts"][0]["winner_tin"], tin)
            self.assertEqual(row["contracts"][0]["winner_name"], gp.INDIVIDUAL_LABEL)

    def test_no_personal_data_in_collected_rows(self):
        api = FakeApi(
            rows={
                "ระบบสารสนเทศ": [
                    project("p1", tin=PERSON_TIN, name=PERSON_NAME),
                    project("p2"),
                ]
            }
        )
        rows, _ = gp.collect(
            api,
            keywords=["ระบบสารสนเทศ"],
            years=[2569],
            max_requests=10,
            sleep=lambda s: None,
        )
        blob = json.dumps(rows, ensure_ascii=False)
        self.assertNotIn(PERSON_TIN, blob)
        self.assertNotIn(PERSON_NAME, blob)
        self.assertIn(COMPANY_TIN, blob)

    def test_person_names_in_project_name_are_redacted(self):
        cases = {
            "จ้างเหมาบริการบุคคลภายนอก (นางสาวสมหญิง ใจดี) ปฏิบัติงานพัฒนาระบบ": "(<ชื่อบุคคล>)",
            "จ้างเหมาบริการ นาย สมชาย ใจดี ดูแลเว็บไซต์": "<ชื่อบุคคล>",
            "จ้างที่ปรึกษา ดร.สมศักดิ์ รักไทย พัฒนาฐานข้อมูล": "<ชื่อบุคคล>",
            "จ้างเหมา น.ส.มาลี ดีงาม บันทึกข้อมูล": "<ชื่อบุคคล>",
            "Hire Mr. John Smith for the website": "<ชื่อบุคคล>",
            "จ้างเหมาบริการนางสาวสมหญิง ใจดี ปฏิบัติงาน": "บริการ<ชื่อบุคคล>",
            "จ้างพัฒนาระบบ โดยนายสมชาย ใจดี": "โดย<ชื่อบุคคล>",
            "จ้างเหมานายสมศักดิ์ รักไทย ดูแลระบบ": "จ้างเหมา<ชื่อบุคคล>",
            "จ้างเหมาบุคคล เดือนมีนาคม 2569 รายนางวัลย์ ใจดี": "ราย<ชื่อบุคคล>",
            "จ้างที่ปรึกษา ร.ต.อ.มาลี ดีงาม": "<ชื่อบุคคล>",
            "จ้างที่ปรึกษา พล.ต.ท. สมชาย ใจดี": "<ชื่อบุคคล>",
            "จ้างเหมาบริการ นายกิตติ ใจดี": "<ชื่อบุคคล>",
            "จ้างเหมาบริการ นางงามตา ใจดี": "<ชื่อบุคคล>",
            "จ้างเหมาบริการ นางฟ้าใส ใจดี": "<ชื่อบุคคล>",
            "จ้างเหมาบริการ นายรองเมือง ใจดี": "<ชื่อบุคคล>",
            "Hire Mr.John Smith": "<ชื่อบุคคล>",
            "Hire MR. JOHN SMITH": "<ชื่อบุคคล>",
            "Hire Ms. John Smith": "<ชื่อบุคคล>",
            "จ้างเหมาโครงการ (Prof. John Smith)": "(<ชื่อบุคคล>)",
        }
        for text, marker in cases.items():
            out = gp.redact_person_names(text)
            self.assertIn(marker, out, text)
            for name in ("สมหญิง", "สมชาย", "สมศักดิ์", "มาลี", "วัลย์", "กิตติ", "งามตา", "ฟ้าใส", "รองเมือง",
                         "John", "JOHN", "ใจดี", "รักไทย", "ดีงาม", "Smith", "SMITH"):
                self.assertNotIn(name, out, text)

    def test_redaction_keeps_ordinary_words(self):
        for text in (
            "จ้างพัฒนาระบบประกันคุณภาพการศึกษา ประจำปีงบประมาณ พ.ศ. 2569",
            "ซื้อระบบสารสนเทศ สำนักงานนายกรัฐมนตรี",
            "จ้างปรับปรุงเว็บไซต์ อำเภอนางรอง",
            "จ้างพัฒนาระบบงานทะเบียน (นายทะเบียน) เทศบาล",
            "จ้างเหมาบริการพยาบาล (นางพยาบาล) โรงพยาบาลนาง",
            "ซื้อโปรแกรมนายอำเภอออนไลน์",
            "จ้างที่ปรึกษาการพัฒนางานสารสนเทศ ระหว่างเดือนมิถุนายน 2569",
            "จ้างพัฒนายุทธศาสตร์ด้านข้อมูล",
            "จ้างพัฒนาระบบ ปีงบประมาณ พ.ศ. 2569 (ส.ค. - ก.ย.)",
            "ระบบสารสนเทศ นายกเทศมนตรีเมือง",
            "จ้างพัฒนาระบบ (นายจ้าง) และ (นายหน้า)",
            "ระบบงาน นายช่างโยธา",
            "จ้างลงโปรแกรม MS Office และ MS SQL Server",
        ):
            self.assertEqual(gp.redact_person_names(text), text, text)

    def test_trim_project_redacts_project_name(self):
        item = project("p")
        item["project_name"] = "จ้างเหมาบริการ นางสาวสมหญิง ใจดี ปฏิบัติงาน"
        self.assertNotIn("สมหญิง", gp.trim_project(item)["project_name"])

    def test_trim_shape(self):
        row = gp.trim_project(project("p9"))
        self.assertEqual(row["id"], "p9")
        self.assertEqual(row["transaction_date_iso"], "2025-02-07")
        self.assertEqual(row["announce_date_iso"], "2024-12-04")
        self.assertEqual(row["lat"], 13.77)
        self.assertNotIn("geom", row)
        self.assertEqual(row["contracts"][0]["contract_finish_date_iso"], None)


class CollectTests(unittest.TestCase):
    def test_pages_until_total(self):
        api = FakeApi(totals={"เว็บไซต์": 2500})
        rows, stats = gp.collect(
            api,
            keywords=["เว็บไซต์"],
            years=[2569],
            max_requests=10,
            sleep=lambda s: None,
        )
        self.assertEqual([c["offset"] for c in api.calls], [0, 1000, 2000])
        self.assertTrue(all(c["limit"] == gp.PAGE_LIMIT for c in api.calls))
        self.assertEqual(len(rows), 2500)
        self.assertEqual(stats["requests"], 3)
        self.assertFalse(stats["truncated"])
        self.assertEqual(
            stats["slices"][0],
            {"year": 2569, "keyword": "เว็บไซต์", "total": 2500, "fetched": 2500, "complete": True},
        )

    def test_request_budget_stops_and_marks_truncated(self):
        api = FakeApi(totals={"a": 5000, "b": 10})
        rows, stats = gp.collect(
            api, keywords=["a", "b"], years=[2569], max_requests=2, sleep=lambda s: None
        )
        self.assertEqual(stats["requests"], 2)
        self.assertTrue(stats["truncated"])
        self.assertEqual(len(rows), 2000)

    def test_same_project_from_two_keywords_is_one_row(self):
        shared = project("same")
        api = FakeApi(rows={"a": [shared], "b": [shared, project("other")]})
        rows, _ = gp.collect(
            api,
            keywords=["b", "a"],
            years=[2569],
            max_requests=10,
            sleep=lambda s: None,
        )
        by_id = {r["id"]: r for r in rows}
        self.assertEqual(sorted(by_id), ["other", "same"])
        self.assertEqual(by_id["same"]["keywords"], ["a", "b"])
        self.assertEqual([r["id"] for r in rows], sorted(r["id"] for r in rows))

    def test_years_and_params(self):
        api = FakeApi(totals={"k": 1})
        gp.collect(
            api,
            keywords=["k"],
            years=[2570, 2569],
            max_requests=10,
            sleep=lambda s: None,
        )
        self.assertEqual(
            [(c["year"], c["keyword"], c["offset"]) for c in api.calls],
            [(2570, "k", 0), (2569, "k", 0)],
        )

    def test_pauses_between_requests(self):
        pauses: list[float] = []
        gp.collect(
            FakeApi(totals={"k": 1500}),
            keywords=["k"],
            years=[2569],
            max_requests=10,
            sleep=pauses.append,
        )
        self.assertEqual(pauses, [gp.PAUSE_SECONDS])

    def test_empty_page_before_total_stops(self):
        api = FakeApi(totals={"k": 3000})
        original = api.__call__

        def short(params):
            body = original(params)
            if params["offset"] >= 1000:
                body["data"] = []
            return body

        rows, stats = gp.collect(
            short, keywords=["k"], years=[2569], max_requests=10, sleep=lambda s: None
        )
        self.assertEqual(len(rows), 1000)
        self.assertEqual(stats["requests"], 2)
        self.assertEqual(stats["incomplete_slices"], 1)

    def test_rows_without_id_are_counted_as_rejected(self):
        bad = project("x")
        bad["project_id"] = None
        api = FakeApi(rows={"k": [project("ok"), bad]})
        rows, stats = gp.collect(api, keywords=["k"], years=[2569], max_requests=10, sleep=lambda s: None)
        self.assertEqual([r["id"] for r in rows], ["ok"])
        self.assertEqual(stats["rejected"], 1)
        self.assertEqual(stats["slices"][0]["fetched"], 1)

    def test_complete_run_has_no_incomplete_slices(self):
        _, stats = gp.collect(FakeApi(totals={"k": 1500, "z": 0}), keywords=["k", "z"], years=[2569],
                              max_requests=10, sleep=lambda s: None)
        self.assertEqual(stats["incomplete_slices"], 0)
        self.assertEqual(stats["rejected"], 0)


class HttpTests(unittest.TestCase):
    def _response(self, body: dict):
        response = mock.MagicMock()
        response.read.return_value = json.dumps(body).encode("utf-8")
        response.__enter__.return_value = response
        return response

    def test_url_has_fixed_host_and_key(self):
        with mock.patch(
            "urllib.request.urlopen",
            return_value=self._response(
                {"success": True, "code": 200, "total": 0, "data": []}
            ),
        ) as urlopen:
            gp.http_fetch(KEY)(
                {"year": 2569, "keyword": "เว็บไซต์", "offset": 0, "limit": 1000}
            )
        url = urlopen.call_args[0][0].full_url
        self.assertTrue(url.startswith(gp.API + "?"))
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        self.assertEqual(query["api-key"], [KEY])
        self.assertEqual(query["keyword"], ["เว็บไซต์"])

    def test_api_error_body_raises_without_key(self):
        with mock.patch(
            "urllib.request.urlopen",
            return_value=self._response(
                {"success": False, "code": 401, "message": f"bad {KEY}"}
            ),
        ):
            with self.assertRaises(gp.GovSpendingError) as ctx:
                gp.http_fetch(KEY)({"year": 2569, "offset": 0, "limit": 1})
        self.assertNotIn(KEY, str(ctx.exception))
        self.assertIn("401", str(ctx.exception))

    def test_http_error_raises_without_url(self):
        import urllib.error

        err = urllib.error.HTTPError(
            f"{gp.API}?api-key={KEY}", 404, "Not Found", {}, None
        )
        with mock.patch("urllib.request.urlopen", side_effect=err):
            with self.assertRaises(gp.GovSpendingError) as ctx:
                gp.http_fetch(KEY)({"year": 2569, "offset": 0, "limit": 1})
        self.assertNotIn(KEY, str(ctx.exception))
        self.assertEqual(str(ctx.exception), "HTTP 404")

    def test_non_json_page_raises(self):
        response = mock.MagicMock()
        response.read.return_value = b"<!DOCTYPE html><html>Drupal 404</html>"
        response.__enter__.return_value = response
        with mock.patch("urllib.request.urlopen", return_value=response):
            with self.assertRaises(gp.GovSpendingError):
                gp.http_fetch(KEY)({"year": 2569, "offset": 0, "limit": 1})


class CaptureTests(unittest.TestCase):
    def test_capture_is_idempotent(self):
        api = FakeApi(totals={"k": 3})
        with tempfile.TemporaryDirectory() as tmp:
            first = gp.capture(
                api,
                keywords=["k"],
                years=[2569],
                data_lake_uri=tmp,
                max_requests=5,
                sleep=lambda s: None,
            )
            second = gp.capture(
                api,
                keywords=["k"],
                years=[2569],
                data_lake_uri=tmp,
                max_requests=5,
                sleep=lambda s: None,
            )
        self.assertEqual(first["status"], "captured")
        self.assertTrue(first["datasets"][gp.DATASET]["new"])
        self.assertFalse(second["datasets"][gp.DATASET]["new"])
        self.assertEqual(first["datasets"][gp.DATASET]["records"], 3)

    def _no_publish(self, fetch, **kw):
        with tempfile.TemporaryDirectory() as tmp:
            report = gp.capture(fetch, keywords=kw.get("keywords", ["k"]), years=[2569], data_lake_uri=tmp,
                                max_requests=kw.get("max_requests", 10), sleep=lambda s: None)
            self.assertEqual(list(Path(tmp).iterdir()), [])
        self.assertEqual(report["status"], "incomplete")
        self.assertNotIn("datasets", report)
        return report

    def test_budget_cut_publishes_nothing(self):
        report = self._no_publish(FakeApi(totals={"k": 5000}), max_requests=2)
        self.assertTrue(report["truncated"])

    def test_short_page_publishes_nothing(self):
        api = FakeApi(totals={"k": 3000})
        original = api.__call__

        def short(params):
            body = original(params)
            if params["offset"] >= 1000:
                body["data"] = []
            return body

        self.assertEqual(self._no_publish(short)["incomplete_slices"], 1)

    def test_rejected_rows_publish_nothing(self):
        bad = project("x")
        bad["project_id"] = ""
        self.assertEqual(self._no_publish(FakeApi(rows={"k": [project("ok"), bad]}))["rejected"], 1)

    def test_extra_empty_keyword_keeps_batch_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = gp.capture(FakeApi(totals={"k": 3}), keywords=["k"], years=[2569], data_lake_uri=tmp,
                               max_requests=5, sleep=lambda s: None)
            second = gp.capture(FakeApi(totals={"k": 3}), keywords=["k", "empty"], years=[2569],
                                data_lake_uri=tmp, max_requests=5, sleep=lambda s: None)
        self.assertEqual(second["status"], "captured")
        self.assertFalse(second["datasets"][gp.DATASET]["new"])
        self.assertEqual(first["datasets"][gp.DATASET]["manifest_key"], second["datasets"][gp.DATASET]["manifest_key"])

    def test_dry_run_writes_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = gp.capture(
                FakeApi(totals={"k": 2}),
                keywords=["k"],
                years=[2569],
                data_lake_uri=tmp,
                max_requests=5,
                sleep=lambda s: None,
                dry_run=True,
            )
            self.assertEqual(list(Path(tmp).iterdir()), [])
        self.assertEqual(report["status"], "dry-run")
        self.assertEqual(report["records"], 2)


class MainTests(unittest.TestCase):
    def _run(self, argv, env, fetch=None):
        out = io.StringIO()
        with (
            mock.patch.dict("os.environ", env, clear=True),
            contextlib.redirect_stdout(out),
        ):
            code = gp.main(argv, fetch=fetch, sleep=lambda s: None)
        return code, out.getvalue()

    def test_missing_key_fails(self):
        code, out = self._run(["--dry-run"], {})
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out)["error"], "ApiKeyNotConfigured")

    def test_require_cloud_refuses_local_uri(self):
        code, out = self._run(
            ["--require-cloud", "--data-lake-uri", "/tmp/x"],
            {"DATA_GO_TH_API_KEY": KEY},
        )
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out)["error"], "LakeUriNotConfigured")

    def test_dry_run_prints_counts_only(self):
        api = FakeApi(totals={"k": 2})
        code, out = self._run(
            ["--dry-run", "--keywords", "k", "--years", "2569"],
            {"DATA_GO_TH_API_KEY": KEY},
            fetch=api,
        )
        self.assertEqual(code, 0)
        report = json.loads(out)
        self.assertEqual(report["records"], 2)
        self.assertNotIn(KEY, out)
        self.assertNotIn("บริษัท", out)

    def test_incomplete_run_exits_3(self):
        code, out = self._run(["--dry-run", "--keywords", "k", "--years", "2569", "--max-requests", "1"],
                              {"DATA_GO_TH_API_KEY": KEY}, fetch=FakeApi(totals={"k": 5000}))
        self.assertEqual(code, 3)
        self.assertEqual(json.loads(out)["status"], "dry-run")

    def test_error_prints_type_only(self):
        def boom(params):
            raise gp.GovSpendingError("HTTP 500")

        code, out = self._run(
            ["--dry-run", "--keywords", "k", "--years", "2569"],
            {"DATA_GO_TH_API_KEY": KEY},
            fetch=boom,
        )
        self.assertEqual(code, 2)
        self.assertEqual(
            json.loads(out), {"status": "error", "error": "GovSpendingError", "detail": "HTTP 500"}
        )

    def test_unsafe_error_detail_is_not_printed(self):
        def boom(params):
            raise gp.GovSpendingError(f"leak {KEY}")

        code, out = self._run(["--dry-run", "--keywords", "k", "--years", "2569"],
                              {"DATA_GO_TH_API_KEY": KEY}, fetch=boom)
        self.assertEqual(code, 2)
        self.assertNotIn(KEY, out)
        self.assertEqual(json.loads(out), {"status": "error", "error": "GovSpendingError"})

    def test_default_keywords_and_years(self):
        args = gp.build_parser().parse_args([])
        self.assertEqual(gp.parse_keywords(args.keywords), list(gp.DEFAULT_KEYWORDS))
        self.assertIsNone(args.years)
        self.assertLessEqual(args.max_requests, 900)


if __name__ == "__main__":
    unittest.main()
