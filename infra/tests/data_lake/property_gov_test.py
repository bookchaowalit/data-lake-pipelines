"""property_gov.py: official property datasets into Bronze (no network)."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake import property_gov as pg  # noqa: E402
from data_lake.storage import ObjectStore  # noqa: E402

NOW = datetime(2026, 11, 30, 1, 0, tzinfo=timezone.utc)
CONDO_URL = "https://catalog.treasury.go.th/dataset/a/resource/b/download/condo_all_20240805.csv"
BUILDING_URL = (
    "https://catalog.treasury.go.th/dataset/c/resource/d/download/building.csv"
)
NHIC_URL = pg.DATASETS["nhic-house-transfer"].url
ROBOTS = "User-agent: *\nDisallow: /api/\nCrawl-Delay: 10\n"


def condo_csv(rows: int = 10_000, bad: int = 0) -> bytes:
    lines = [
        "CONDO_ID,CONDO_NAME,BUILD_NAME,CHANGWAT_CODE,CHANGWAT_NAME,AMPHUR_CODE,AMPHUR_NAME,TUMBON_CODE,"
        "TUMBON_NAME,BRANCH_CODE,BRANCH_NAME,OFLEVEL,USE_CATG,VAL_AMT_P_MET"
    ]
    for i in range(rows):
        price = "n/a" if i < bad else str(50_000 + i)
        lines.append(
            f'{i},เมก้า พลาซ่า,เอ,10,กรุงเทพมหานคร,1,พระนคร,2,วังบูรพาภิรมย์,10000000,สำนักงานที่ดิน,"1,2",'
            f"ห้องชุดพักอาศัย,{price}"
        )
    return ("\n".join(lines) + "\n").encode("cp874")


def building_csv(rows: int = 600) -> bytes:
    lines = ["ID_CONSTR,NAME_CONSTR,CHANGWAT_CODE,CHANGWAT_NAME,PRICE_CONSTR"]
    lines += [f"{i},บ้านเดี่ยวสองชั้น,90,สงขลา,{8000 + i}" for i in range(rows)]
    return ("﻿" + "\n".join(lines) + "\n").encode("utf-8")


def nhic_json(rows: int = 600, blank: int = 1000) -> bytes:
    items = [
        {
            "mid": i,
            "year": "2567",
            "province_name": "กรุงเทพมหานคร",
            "dataset_type": "ข้อมูลโอนกรรมสิทธิ์",
            "house_type": "บ้านเดี่ยว",
            "unit": "12,703",
        }
        for i in range(rows)
    ]
    items += [
        {
            "mid": rows + i,
            "year": "",
            "province_name": "",
            "dataset_type": "",
            "house_type": "",
            "unit": "",
        }
        for i in range(blank)
    ]
    return json.dumps(
        {"success": True, "result": {"total_rows": len(items), "items": items}}
    ).encode("utf-8")


def ckan(url: str, modified: str = "2024-08-15T00:00:00", licence: str = "Open Data Common") -> bytes:
    return json.dumps(
        {
            "result": {
                "license_id": licence,
                "resources": [
                    {
                        "id": "old",
                        "format": "CSV",
                        "url": url.replace(".csv", "_old.csv"),
                        "last_modified": "2020-01-01T00:00:00",
                    },
                    {
                        "id": "pdf",
                        "format": "PDF",
                        "url": url.replace(".csv", ".pdf"),
                        "last_modified": "2030-01-01T00:00:00",
                    },
                    {
                        "id": "elsewhere",
                        "format": "CSV",
                        "url": "https://evil.example/download/x.csv",
                        "last_modified": "2030-01-01T00:00:00",
                    },
                    {
                        "id": "new",
                        "format": "CSV",
                        "url": url,
                        "last_modified": modified,
                    },
                ]
            }
        }
    ).encode("utf-8")


class FakeWeb:
    def __init__(self, pages: dict[str, bytes | Exception]):
        self.pages = pages
        self.calls: list[str] = []

    def __call__(self, url: str) -> bytes:
        self.calls.append(url)
        page = self.pages.get(url)
        if page is None:
            raise pg.PropertyGovError("HTTP 404")
        if isinstance(page, Exception):
            raise page
        return page


NHIC_PACKAGE = json.dumps({"result": {"license_id": "Open Data Common"}}).encode()


def default_pages(**overrides: bytes | Exception) -> dict[str, bytes | Exception]:
    pages: dict[str, bytes | Exception] = {
        "https://data.go.th/robots.txt": b"User-agent: *\nAllow: /\nCrawl-Delay: 10\n",
        "https://catalog.treasury.go.th/robots.txt": ROBOTS.encode(),
        f"{pg.CKAN_API}?id=condominium-valuation": ckan(CONDO_URL),
        f"{pg.CKAN_API}?id=building-valuation": ckan(BUILDING_URL),
        f"{pg.CKAN_API}?id=house-transfer": NHIC_PACKAGE,
        CONDO_URL: condo_csv(),
        BUILDING_URL: building_csv(),
        NHIC_URL: nhic_json(),
    }
    pages.update(overrides)
    return pages


class PropertyGovTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = ObjectStore(self.tmp.name)
        self.sleeps: list[float] = []

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_once(self, web: FakeWeb, now: datetime = NOW, **kwargs: object) -> dict:
        return pg.run(self.store, web, now, sleep=self.sleeps.append, **kwargs)  # type: ignore[arg-type]

    def test_first_run_lands_all_three_with_manifests(self) -> None:
        report = self.run_once(FakeWeb(default_pages()))
        self.assertEqual(
            {k: v["status"] for k, v in report.items()},
            {
                "treasury-condo-valuation": "fresh",
                "treasury-building-valuation": "fresh",
                "nhic-house-transfer": "fresh",
            },
        )
        self.assertEqual(
            report["nhic-house-transfer"]["rows"], 600
        )  # blank padding rows not counted
        condo_key = report["treasury-condo-valuation"]["key"]
        self.assertTrue(
            condo_key.startswith(
                "bronze/source=property-gov/dataset=treasury-condo-valuation/sha256="
            )
        )
        self.assertEqual(
            self.store.get_bytes(condo_key), condo_csv()
        )  # raw bytes kept as published
        manifests = [
            k
            for k in self.store.list_keys(
                "control/manifests/bronze/source=property-gov/"
            )
            if k.endswith(".json")
        ]
        self.assertEqual(len(manifests), 3)
        manifest = json.loads(
            self.store.get_bytes(
                [m for m in manifests if "treasury-condo-valuation" in m][0]
            )
        )
        self.assertEqual(
            (manifest["key"], manifest["encoding"], manifest["licence"]),
            (condo_key, "cp874", "Open Data Common"),
        )

    def test_newest_csv_on_the_file_host_is_chosen(self) -> None:
        web = FakeWeb(default_pages())
        self.run_once(web)
        self.assertIn(CONDO_URL, web.calls)
        self.assertFalse(
            any(
                "evil.example" in c or c.endswith(".pdf") or "_old" in c
                for c in web.calls
            )
        )

    def test_crawl_delay_is_kept_between_requests_to_one_host(self) -> None:
        clock = iter(range(0, 1000, 1))
        polite = pg.Polite(
            FakeWeb(default_pages()),
            sleep=self.sleeps.append,
            clock=lambda: float(next(clock)),
        )
        polite.get(f"{pg.CKAN_API}?id=condominium-valuation")
        polite.get(f"{pg.CKAN_API}?id=building-valuation")
        self.assertTrue(self.sleeps and all(s >= 8 for s in self.sleeps))

    def test_within_a_week_nothing_is_asked(self) -> None:
        self.run_once(FakeWeb(default_pages()))
        web = FakeWeb(default_pages())
        report = self.run_once(web, NOW + timedelta(days=6))
        self.assertEqual(web.calls, [])
        self.assertEqual({v["status"] for v in report.values()}, {"cached"})

    def test_unchanged_catalog_entry_skips_the_download(self) -> None:
        self.run_once(FakeWeb(default_pages()))
        web = FakeWeb(default_pages())
        report = self.run_once(web, NOW + timedelta(days=8))
        self.assertEqual(report["treasury-condo-valuation"]["status"], "unchanged")
        self.assertNotIn(CONDO_URL, web.calls)

    def test_a_new_round_is_downloaded(self) -> None:
        self.run_once(FakeWeb(default_pages()))
        new_url = CONDO_URL.replace("20240805", "20270101")
        web = FakeWeb(
            default_pages(
                **{
                    f"{pg.CKAN_API}?id=condominium-valuation": ckan(
                        new_url, "2027-01-02"
                    ),
                    new_url: condo_csv(rows=10_001),
                }
            )
        )
        report = self.run_once(web, NOW + timedelta(days=8))
        self.assertEqual(report["treasury-condo-valuation"]["status"], "fresh")
        self.assertEqual(report["treasury-condo-valuation"]["rows"], 10_001)

    def test_robots_disallow_stops_the_host(self) -> None:
        pages = default_pages(
            **{
                "https://catalog.treasury.go.th/robots.txt": b"User-agent: *\nDisallow: /\n"
            }
        )
        report = self.run_once(FakeWeb(pages))
        self.assertEqual(
            report["treasury-condo-valuation"],
            {"status": "missing", "error": "robots disallow"},
        )
        self.assertEqual(
            report["nhic-house-transfer"]["status"], "fresh"
        )  # other sources still run

    def test_unreadable_robots_fails_closed(self) -> None:
        pages = default_pages(
            **{"https://data.go.th/robots.txt": pg.PropertyGovError("HTTP 503")}
        )
        report = self.run_once(FakeWeb(pages))
        self.assertEqual(
            report["treasury-condo-valuation"]["error"], "robots unreadable"
        )

    def test_missing_robots_allows(
        self,
    ) -> None:  # nhicservices answers 404 for /robots.txt
        report = self.run_once(FakeWeb(default_pages()))
        self.assertEqual(report["nhic-house-transfer"]["status"], "fresh")

    def test_bad_files_are_refused_and_previous_copy_kept(self) -> None:
        first = self.run_once(FakeWeb(default_pages()))
        cases = {
            "wrong encoding": "�".join(["x"] * 3).encode("utf-8") + b"\xff\xfe",
            "too few rows": condo_csv(rows=50),
            "prices unreadable": condo_csv(bad=200),
        }
        for minute, (label, body) in enumerate(cases.items()):
            with self.subTest(label):
                new_url = CONDO_URL.replace(".csv", f"_{len(label)}.csv")
                web = FakeWeb(
                    default_pages(
                        **{
                            f"{pg.CKAN_API}?id=condominium-valuation": ckan(
                                new_url, "2027"
                            ),
                            new_url: body,
                        }
                    )
                )
                report = self.run_once(
                    web,
                    NOW + timedelta(days=8, minutes=minute),
                    force=True,
                    only=["treasury-condo-valuation"],
                )
                entry = report["treasury-condo-valuation"]
                self.assertEqual(entry["status"], "fallback")
                self.assertEqual(entry["key"], first["treasury-condo-valuation"]["key"])

    def test_failure_is_not_retried_inside_a_day(self) -> None:
        pages = default_pages(**{NHIC_URL: pg.PropertyGovError("HTTP 500")})
        self.assertEqual(
            self.run_once(FakeWeb(pages))["nhic-house-transfer"]["status"], "missing"
        )
        web = FakeWeb(default_pages())
        self.run_once(web, NOW + timedelta(hours=12), only=["nhic-house-transfer"])
        self.assertEqual(web.calls, [])

    def test_json_shape_change_is_refused(self) -> None:
        body = json.dumps(
            {"success": True, "result": {"items": [{"year": "2567"}] * 600}}
        ).encode()
        report = self.run_once(FakeWeb(default_pages(**{NHIC_URL: body})))
        self.assertEqual(report["nhic-house-transfer"]["error"], "item keys changed")

    def test_blank_and_non_finite_prices_count_as_bad(self) -> None:
        dataset = pg.DATASETS["treasury-building-valuation"]
        lines = ["ID_CONSTR,NAME_CONSTR,CHANGWAT_CODE,CHANGWAT_NAME,PRICE_CONSTR"]
        lines += [
            f"{i},บ้าน,90,สงขลา,{'' if i % 3 == 0 else ('nan' if i % 3 == 1 else 'inf')}"
            for i in range(600)
        ]
        with self.assertRaises(pg.PropertyGovError):
            pg.validate_csv(("\n".join(lines) + "\n").encode("utf-8"), dataset)

    def test_without_last_modified_the_file_is_downloaded_again(self) -> None:
        def no_modified(url: str) -> bytes:
            body = json.loads(ckan(url))
            for resource in body["result"]["resources"]:
                resource["created"] = resource.pop("last_modified")  # same order, no last_modified
            return json.dumps(body).encode()

        key = f"{pg.CKAN_API}?id=condominium-valuation"
        self.run_once(FakeWeb(default_pages(**{key: no_modified(CONDO_URL)})))
        web = FakeWeb(
            default_pages(
                **{key: no_modified(CONDO_URL), CONDO_URL: condo_csv(rows=10_002)}
            )
        )
        report = self.run_once(
            web, NOW + timedelta(days=8), only=["treasury-condo-valuation"]
        )
        self.assertIn(CONDO_URL, web.calls)
        self.assertEqual(report["treasury-condo-valuation"]["rows"], 10_002)

    def test_failed_last_attempt_stays_fallback_until_the_retry(self) -> None:
        self.run_once(FakeWeb(default_pages()))
        pages = default_pages(**{NHIC_URL: pg.PropertyGovError("HTTP 500")})
        self.run_once(FakeWeb(pages), NOW + timedelta(days=8))
        web = FakeWeb(default_pages())
        report = self.run_once(web, NOW + timedelta(days=8, hours=12))
        self.assertEqual(web.calls, [])
        self.assertEqual(report["nhic-house-transfer"]["status"], "fallback")
        self.assertEqual(report["nhic-house-transfer"]["error"], "HTTP 500")
        self.assertEqual(report["treasury-condo-valuation"]["status"], "cached")

    def test_interrupted_run_counts_as_an_attempt(self) -> None:
        self.run_once(FakeWeb(default_pages()))

        class Killed(BaseException):
            pass

        def killer(url: str) -> bytes:
            raise Killed()

        with self.assertRaises(Killed):
            self.run_once(killer, NOW + timedelta(days=8), only=["nhic-house-transfer"])  # type: ignore[arg-type]
        web = FakeWeb(default_pages())
        report = self.run_once(
            web, NOW + timedelta(days=8, hours=12), only=["nhic-house-transfer"]
        )
        self.assertEqual(web.calls, [])
        self.assertEqual(
            report["nhic-house-transfer"],
            {
                **report["nhic-house-transfer"],
                "status": "fallback",
                "error": "interrupted",
            },
        )

    def test_redirect_hops_go_through_robots_and_allowlist(self) -> None:
        moved = "https://catalog.treasury.go.th/private/condo.csv"
        pages = default_pages(
            **{
                "https://catalog.treasury.go.th/robots.txt": b"User-agent: *\nDisallow: /private/\n",
                CONDO_URL: pg.Redirect(moved),
            }
        )
        report = self.run_once(FakeWeb(pages))
        self.assertEqual(report["treasury-condo-valuation"]["error"], "robots disallow")
        off_list = default_pages(
            **{CONDO_URL: pg.Redirect("https://evil.example/condo.csv")}
        )
        report = self.run_once(FakeWeb(off_list), NOW + timedelta(minutes=1), force=True)
        self.assertEqual(report["treasury-condo-valuation"]["error"], "url not allowed")

    def test_redirect_hop_waits_for_the_crawl_delay(self) -> None:
        target = CONDO_URL.replace(".csv", "_v2.csv")
        clock = iter(range(0, 1000))
        web = FakeWeb(default_pages(**{CONDO_URL: pg.Redirect(target), target: b"ok"}))
        polite = pg.Polite(
            web, sleep=self.sleeps.append, clock=lambda: float(next(clock))
        )
        self.assertEqual(polite.get(CONDO_URL), b"ok")
        self.assertEqual(web.calls[-2:], [CONDO_URL, target])
        self.assertTrue(len(self.sleeps) >= 2 and all(s >= 8 for s in self.sleeps))

    def test_changed_licence_is_refused_even_when_the_file_is_unchanged(self) -> None:
        first = self.run_once(FakeWeb(default_pages()))
        key = f"{pg.CKAN_API}?id=condominium-valuation"
        web = FakeWeb(default_pages(**{key: ckan(CONDO_URL, licence="cc-nc")}))
        report = self.run_once(web, NOW + timedelta(days=8))
        entry = report["treasury-condo-valuation"]
        self.assertEqual((entry["status"], entry["error"]), ("fallback", "licence not allowed"))
        self.assertEqual(entry["key"], first["treasury-condo-valuation"]["key"])
        self.assertNotIn(CONDO_URL, web.calls)
        other = json.dumps({"result": {"license_id": "x"}}).encode()
        nhic = default_pages(**{f"{pg.CKAN_API}?id=house-transfer": other})
        later = NOW + timedelta(days=8, minutes=1)
        report = self.run_once(FakeWeb(nhic), later, force=True, only=["nhic-house-transfer"])
        self.assertEqual(report["nhic-house-transfer"]["error"], "licence not allowed")

    def test_short_body_is_refused(self) -> None:
        class Response:
            def __init__(self, body: bytes, length: str | None):
                self.body, self.headers = body, ({"Content-Length": length} if length else {})

            def read(self, limit: int) -> bytes:
                return self.body[:limit]

        self.assertEqual(pg.read_complete(Response(b"abcd", "4")), b"abcd")
        self.assertEqual(pg.read_complete(Response(b"abcd", None)), b"abcd")
        with self.assertRaises(pg.PropertyGovError):
            pg.read_complete(Response(b"ab", "4"))

    def test_robots_uses_most_specific_rule_and_decimal_delay(self) -> None:
        robots = b"User-agent: *\nAllow: /*.csv\nDisallow: /dataset/private\nCrawl-delay: 12.5\n"
        target = "https://catalog.treasury.go.th/dataset/private/x.csv"
        clock = iter(range(0, 1000))
        web = FakeWeb(default_pages(**{"https://catalog.treasury.go.th/robots.txt": robots, CONDO_URL: b"ok"}))
        polite = pg.Polite(web, sleep=self.sleeps.append, clock=lambda: float(next(clock)))
        with self.assertRaises(pg.PropertyGovError):
            polite.get(target)
        polite.get(CONDO_URL)
        self.assertTrue(self.sleeps and max(self.sleeps) > 10)

    def test_a_reservation_held_by_another_process_stands_down(self) -> None:
        stamp = NOW.strftime("%Y%m%dT%H%M%SZ")
        prefix = "control/state/source=property-gov/dataset=nhic-house-transfer/"
        self.store.put_bytes(f"{prefix}attempted_at={stamp}.json", b'{"started": true, "token": "other"}\n')
        web = FakeWeb(default_pages())
        report = self.run_once(web, NOW, force=True, only=["nhic-house-transfer"])
        self.assertEqual(report["nhic-house-transfer"], {"status": "busy"})
        self.assertEqual(web.calls, [])

    def test_unclosed_quote_is_malformed(self) -> None:
        dataset = pg.DATASETS["treasury-building-valuation"]
        body = building_csv(rows=600) + b'999,"broken'
        with self.assertRaises(pg.PropertyGovError) as caught:
            pg.validate_csv(body, dataset)
        self.assertEqual(str(caught.exception), "malformed CSV")

    def test_nhic_answer_must_be_utf8(self) -> None:
        with self.assertRaises(pg.PropertyGovError):
            pg.validate_json(nhic_json().decode("utf-8").encode("utf-16"), pg.DATASETS["nhic-house-transfer"])

    def test_each_dataset_counts_its_week_from_its_own_time(self) -> None:
        times = iter([NOW + timedelta(minutes=30), NOW + timedelta(minutes=60)])
        self.run_once(FakeWeb(default_pages()), clock=lambda: next(times))
        # 7 days after the process start but before 7 days after NHIC was reached (minute 60): not due.
        web = FakeWeb(default_pages())
        later = iter([NOW + timedelta(days=7, minutes=1), NOW + timedelta(days=7, minutes=2)])
        report = self.run_once(web, NOW + timedelta(days=7), only=None, clock=lambda: next(later))
        self.assertEqual(report["nhic-house-transfer"]["status"], "cached")
        self.assertNotIn(NHIC_URL, web.calls)

    def test_unreadable_state_skips_only_that_dataset(self) -> None:
        original = self.store.list_keys

        def flaky(prefix: str = "") -> list[str]:
            if "treasury-condo-valuation" in prefix:
                raise OSError("R2 down")
            return original(prefix)

        self.store.list_keys = flaky  # type: ignore[method-assign]
        web = FakeWeb(default_pages())
        report = self.run_once(web)
        self.assertEqual(report["treasury-condo-valuation"], {"status": "missing", "error": "state: OSError"})
        self.assertEqual(report["nhic-house-transfer"]["status"], "fresh")
        self.assertNotIn(CONDO_URL, web.calls)

    def test_robots_redirect_is_followed_inside_the_allowlist(self) -> None:
        moved = "https://catalog.treasury.go.th/static/robots.txt"
        pages = default_pages(**{"https://catalog.treasury.go.th/robots.txt": pg.Redirect(moved),
                                 moved: b"User-agent: *\nDisallow: /dataset/\n"})
        report = self.run_once(FakeWeb(pages))
        self.assertEqual(report["treasury-condo-valuation"]["error"], "robots disallow")
        off = default_pages(**{"https://catalog.treasury.go.th/robots.txt": pg.Redirect("https://evil.example/r")})
        report = self.run_once(FakeWeb(off), NOW + timedelta(minutes=1), force=True)
        self.assertEqual(report["treasury-condo-valuation"]["error"], "robots unreadable")

    def test_rows_with_wrong_field_count_are_malformed(self) -> None:
        dataset = pg.DATASETS["treasury-building-valuation"]
        for extra in (b"999,x,90,y,12,500\n", b"999,x,90\n"):
            with self.subTest(extra), self.assertRaises(pg.PropertyGovError):
                pg.validate_csv(building_csv(rows=600) + extra, dataset)

    def test_partial_content_is_refused(self) -> None:
        class Response:
            status = 206
            headers = {"Content-Length": "4"}

            def read(self, limit: int) -> bytes:
                return b"abcd"

        with self.assertRaises(pg.PropertyGovError):
            pg.read_complete(Response())

    def test_robots_redirect_hops_are_paced(self) -> None:
        moved = "https://catalog.treasury.go.th/static/robots.txt"
        clock = iter(range(0, 1000))
        web = FakeWeb(default_pages(**{"https://catalog.treasury.go.th/robots.txt": pg.Redirect(moved),
                                       moved: b"User-agent: *\nAllow: /\n", CONDO_URL: b"ok"}))
        polite = pg.Polite(web, sleep=self.sleeps.append, clock=lambda: float(next(clock)))
        polite.get(CONDO_URL)
        self.assertEqual(web.calls, ["https://catalog.treasury.go.th/robots.txt", moved, CONDO_URL])
        self.assertEqual(len(self.sleeps), 2)  # before the robots hop and before the file
        self.assertTrue(all(s >= 8 for s in self.sleeps))

    def test_a_failed_source_is_tried_again_the_next_day(self) -> None:
        self.run_once(FakeWeb(default_pages(**{NHIC_URL: pg.PropertyGovError("HTTP 500")})))
        web = FakeWeb(default_pages())
        report = self.run_once(web, NOW + timedelta(days=1, minutes=1), only=["nhic-house-transfer"])
        self.assertIn(NHIC_URL, web.calls)
        self.assertEqual(report["nhic-house-transfer"]["status"], "fresh")

    def test_only_allowed_hosts_and_https(self) -> None:
        fetch = pg.http_fetch()
        for url in (
            "http://data.go.th/x",
            "https://example.com/x",
            "https://data.go.th.evil.example/x",
            "https://data.go.th:8443/x",
            "https://data.go.th:bad/x",
        ):
            with self.subTest(url), self.assertRaises(pg.PropertyGovError):
                fetch(url)


if __name__ == "__main__":
    unittest.main(verbosity=1)
