#!/usr/bin/env python3
"""Offline tests for the weekly e-GP digest (spec: docs/specs/gov-procurement.md, section Digest)."""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake import gov_procurement as gp  # noqa: E402
from data_lake import gov_procurement_digest as dg  # noqa: E402

NOW = dt.datetime(2026, 12, 7, 1, 30, tzinfo=dt.timezone.utc)  # Monday 08:30 Bangkok


def row(pid: str, *, money: float = 1_000_000, tx: str = "2026-10-20", dept: str = "กรมตัวอย่าง",
        name: str = "จ้างพัฒนาระบบสารสนเทศ", winner: str = "บริษัท ตัวอย่าง จำกัด",
        keywords: list[str] | None = None) -> dict:
    return {
        "id": pid, "project_name": f"{name} {pid}", "dept_name": dept, "dept_sub_name": "กอง",
        "purchase_method_name": "ประกวดราคาอิเล็กทรอนิกส์ (e-bidding)", "transaction_date_iso": tx,
        "project_money": money, "sum_price_agree": money * 0.98, "province": "กรุงเทพมหานคร",
        "contracts": [{"winner_name": winner, "winner_is_juristic": True, "winner_tin": "0105561234567",
                       "price_agree": money * 0.98}],
        "keywords": keywords or ["ระบบสารสนเทศ"],
    }


def seen(r: dict, at: str) -> dict:
    return {"id": r["id"], "received_at": at, "payload": r}


class SelectTests(unittest.TestCase):
    def test_new_excludes_baseline_and_old(self):
        base, older, fresh = row("a"), row("b"), row("c")
        rows = [
            seen(base, "2026-11-29T08:00:00Z"),   # first batch: baseline, never "new"
            seen(older, "2026-11-25T08:00:00Z"),  # would be baseline too (earliest)
            seen(base, "2026-12-05T08:00:00Z"),
            seen(older, "2026-11-30T08:00:00Z"),
            seen(fresh, "2026-12-03T08:00:00Z"),
        ]
        sel = dg.select(rows, now=NOW, days=7)
        self.assertEqual([r["id"] for r in sel["new"]], ["c"])
        self.assertEqual(sel["baseline_at"], "2026-11-25T08:00:00Z")

    def test_new_sorted_by_money_and_uses_latest_payload(self):
        r1, r2 = row("x", money=5), row("y", money=50)
        r2_late = dict(r2, project_money=70)
        rows = [seen(row("base"), "2026-11-01T00:00:00Z"), seen(r1, "2026-12-02T00:00:00Z"),
                seen(r2, "2026-12-02T00:00:00Z"), seen(r2_late, "2026-12-04T00:00:00Z")]
        sel = dg.select(rows, now=NOW, days=7)
        self.assertEqual([r["id"] for r in sel["new"]], ["y", "x"])
        self.assertEqual(sel["new"][0]["project_money"], 70)

    def test_recent_top_is_last_30_days_of_data(self):
        rows = [seen(row("old", money=9e9, tx="2026-08-01"), "2026-11-29T00:00:00Z"),
                seen(row("r1", money=3e6, tx="2026-10-30"), "2026-11-29T00:00:00Z"),
                seen(row("r2", money=8e6, tx="2026-10-05"), "2026-11-29T00:00:00Z"),
                seen(row("nodate", money=9e9, tx=None), "2026-11-29T00:00:00Z")]
        sel = dg.select(rows, now=NOW, days=7)
        self.assertEqual(sel["as_of"], "2026-10-30")
        self.assertEqual([r["id"] for r in sel["recent"]], ["r2", "r1"])

    def test_empty(self):
        sel = dg.select([], now=NOW, days=7)
        self.assertEqual((sel["new"], sel["recent"], sel["as_of"]), ([], [], None))


class RenderTests(unittest.TestCase):
    def _sel(self, **kw):
        base = {"new": [row("n1", money=12_500_000)], "recent": [row("r1", money=2_000_000)],
                "as_of": "2026-10-31", "baseline_at": "2026-11-29T08:00:00Z", "rows": 3}
        base.update(kw)
        return base

    def test_thai_message_has_header_as_of_and_items(self):
        text = "\n".join(dg.render(self._sel(), now=NOW))
        self.assertIn("สัญญาจัดซื้อจัดจ้างภาครัฐ", text)
        self.assertIn("ข้อมูลถึง 31 ต.ค. 2569", text)
        self.assertIn("12.5 ล้าน", text)
        self.assertIn("กรมตัวอย่าง", text)
        self.assertIn("บริษัท ตัวอย่าง จำกัด", text)
        self.assertIn("n1", text)  # project id, to look the record up

    def test_html_is_escaped(self):
        bad = row("e1", name="<b>x</b> & y", winner="A&B <Co>")
        text = "\n".join(dg.render(self._sel(new=[bad], recent=[]), now=NOW))
        self.assertNotIn("<b>x</b>", text)
        self.assertIn("&lt;b&gt;x&lt;/b&gt; &amp; y", text)
        self.assertIn("A&amp;B &lt;Co&gt;", text)

    def test_no_tax_ids_in_message(self):
        text = "\n".join(dg.render(self._sel(), now=NOW))
        self.assertNotIn("0105561234567", text)

    def test_empty_new_section_says_so(self):
        text = "\n".join(dg.render(self._sel(new=[]), now=NOW))
        self.assertIn("ยังไม่มีสัญญาใหม่", text)

    def test_long_lists_are_capped_and_split(self):
        many = [row(f"p{i}", money=1e6 + i, name="จ้างพัฒนาระบบ" + "ก" * 200) for i in range(60)]
        parts = dg.render(self._sel(new=many, recent=many), now=NOW)
        self.assertTrue(all(len(p) <= dg.MAX_MESSAGE for p in parts))
        text = "\n".join(parts)
        self.assertIn(f"และอีก {60 - dg.MAX_ITEMS} รายการ", text)

    def test_individual_winner_label_kept(self):
        r = row("i1")
        r["contracts"] = [{"winner_name": gp.INDIVIDUAL_LABEL, "winner_is_juristic": False, "winner_tin": None}]
        self.assertIn(gp.INDIVIDUAL_LABEL, "\n".join(dg.render(self._sel(new=[r]), now=NOW)))


class LakeTests(unittest.TestCase):
    def test_reads_committed_batches_from_a_local_lake(self):
        class Api:
            def __init__(self, ids):
                self.ids = ids

            def __call__(self, params):
                data = [{"project_id": i, "project_name": f"จ้าง {i}", "dept_name": "กรม",
                         "transaction_date": "30 ต.ค. 69", "project_money": 1000.0,
                         "contract": [{"winner_tin": "0105561234567", "winner_name": "บริษัท ก จำกัด"}]}
                        for i in self.ids]
                return {"success": True, "code": 200, "total": len(data), "data": data[params["offset"]:]}

        with tempfile.TemporaryDirectory() as tmp:
            gp.capture(Api(["a", "b"]), keywords=["k"], years=[2570], data_lake_uri=tmp, max_requests=5,
                       sleep=lambda s: None)
            gp.capture(Api(["a", "b", "c"]), keywords=["k"], years=[2570], data_lake_uri=tmp, max_requests=5,
                       sleep=lambda s: None)
            rows = dg.load_rows(tmp)
        self.assertEqual(sorted({r["id"] for r in rows}), ["a", "b", "c"])
        self.assertTrue(all(isinstance(r["payload"], dict) and r["received_at"] for r in rows))


class MainTests(unittest.TestCase):
    def _run(self, argv, env, rows, send=None):
        out = io.StringIO()
        with mock.patch.dict("os.environ", env, clear=True), \
                mock.patch.object(dg, "load_rows", return_value=rows), contextlib.redirect_stdout(out):
            code = dg.main(argv, now=NOW, send=send)
        return code, out.getvalue()

    ROWS = [seen(row("base"), "2026-11-29T00:00:00Z"), seen(row("new1"), "2026-12-03T00:00:00Z")]
    ENV = {"TELEGRAM_BOT_TOKEN": "tok-should-not-print", "TELEGRAM_CHAT_ID": "123",
           "SOLO_EMPIRE_DATA_LAKE_URI": "s3://bucket/lake"}

    def test_sends_and_records_week(self):
        sent: list[str] = []
        with tempfile.TemporaryDirectory() as tmp:
            state = str(Path(tmp) / "state")
            code, out = self._run(["--state-file", state], self.ENV, self.ROWS, send=lambda t, c, text: sent.append(text))
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(out)["status"], "sent")
            self.assertTrue(sent and "new1" in sent[0])
            self.assertEqual(Path(state).read_text().strip(), "2026-W50")
            code, out = self._run(["--state-file", state], self.ENV, self.ROWS, send=lambda t, c, text: sent.append(text))
            self.assertEqual(json.loads(out)["status"], "skipped")
            self.assertEqual(len(sent), 1)
        self.assertNotIn("tok-should-not-print", out)

    def test_dry_run_sends_nothing_and_needs_no_token(self):
        def boom(*a):
            raise AssertionError("must not send")

        env = {"SOLO_EMPIRE_DATA_LAKE_URI": "s3://bucket/lake"}
        code, out = self._run(["--dry-run"], env, self.ROWS, send=boom)
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out.splitlines()[0])["status"], "dry-run")

    def test_missing_token_fails(self):
        code, out = self._run([], {"SOLO_EMPIRE_DATA_LAKE_URI": "s3://b/l"}, self.ROWS)
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out)["error"], "TelegramNotConfigured")

    def test_send_error_prints_type_only(self):
        def fail(*a):
            raise dg.DigestError("HTTP 400")

        with tempfile.TemporaryDirectory() as tmp:
            code, out = self._run(["--state-file", str(Path(tmp) / "s")], self.ENV, self.ROWS, send=fail)
            self.assertFalse((Path(tmp) / "s").exists())
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out), {"status": "error", "error": "DigestError", "detail": "HTTP 400"})


if __name__ == "__main__":
    unittest.main()
