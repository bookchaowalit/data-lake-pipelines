#!/usr/bin/env python3
"""Capture Thai government procurement contracts (e-GP) into Bronze (spec: docs/specs/gov-procurement.md).

Source: the govspending API of DGA (``EGP-CONTRACT``), which publishes signed e-GP contracts with
their winners. One dataset under ``domain=gov-procurement``, ``source=govspending``:

* ``egp_contracts`` — one row per project, for the current fiscal year (and the previous one during
  October and November), limited to keyword slices (v0 is a lead digest, not a full-year copy).

Personal data never lands: a winner is kept only when its tax id is a juristic id and its name
has no personal title; any other winner's id and name are dropped before ingest. A partial answer
(budget cut, short page, row without id) is never published. e-GP web pages are never
crawled (gprocurement.go.th robots.txt disallows every agent). The API allows 1,000 requests a day
per key, so a run stops at ``--max-requests``. The API key never reaches the output: errors print
an HTTP status or an exception type only, because the workflow log is public.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any
from collections.abc import Callable, Iterable

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "infra" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake.ingest import ingest_records  # noqa: E402

SOURCE = "govspending"
DOMAIN = "gov-procurement"
DATASET = "egp_contracts"
API = "https://opend.data.go.th/govspending/service/egp-contract"
DEFAULT_LAKE_URI = str(ROOT / "data" / "lake")
PAGE_LIMIT = 1000  # the API maximum
PAUSE_SECONDS = 1.0
TIMEOUT_SECONDS = 90
DEFAULT_MAX_REQUESTS = (
    200  # well under the 1,000 requests/day the data.go.th terms allow
)
INDIVIDUAL_LABEL = "บุคคลธรรมดา"
# Juristic ids: 0 + 2-digit registrar office + type (3 partnership, 5 company, 7 public company),
# or 099x issued by the Revenue Department. Other ids starting with 0 can belong to people.
JURISTIC_TIN_RE = re.compile(r"^0(?:\d\d[357]|99\d)\d{9}$")
PERSONAL_TITLE_RE = re.compile(r"^\s*(?:นาย|นาง|น\.ส\.|ด\.ช\.|ด\.ญ\.|mr\b|mrs\b|ms\b|miss\b)", re.IGNORECASE)

# v0 lead keywords (SPEC-001 D-4 draft): software, websites, data and AI work.
DEFAULT_KEYWORDS = (
    "ระบบสารสนเทศ",
    "เว็บไซต์",
    "แอปพลิเคชัน",
    "ซอฟต์แวร์",
    "ฐานข้อมูล",
    "ปัญญาประดิษฐ์",
    "คลาวด์",
    "พัฒนาระบบ",
)

THAI_MONTHS = {
    "ม.ค.": 1,
    "ก.พ.": 2,
    "มี.ค.": 3,
    "เม.ย.": 4,
    "พ.ค.": 5,
    "มิ.ย.": 6,
    "ก.ค.": 7,
    "ส.ค.": 8,
    "ก.ย.": 9,
    "ต.ค.": 10,
    "พ.ย.": 11,
    "ธ.ค.": 12,
}

# fetch(params) -> decoded JSON body of one API page
Fetch = Callable[[dict[str, Any]], dict[str, Any]]
Sleep = Callable[[float], None]


class GovSpendingError(RuntimeError):
    """The govspending API answered with an error or an unexpected shape (never carries the key)."""


def thai_date(value: Any) -> str | None:
    """'7 ก.พ. 68' or '7 ก.พ. 2568' (Buddhist era) -> '2025-02-07'; anything else -> None."""
    if not isinstance(value, str):
        return None
    parts = value.split()
    if (
        len(parts) != 3
        or parts[1] not in THAI_MONTHS
        or not parts[0].isdigit()
        or not parts[2].isdigit()
    ):
        return None
    year_be = int(parts[2])
    if year_be < 100:
        year_be += 2500
    try:
        return dt.date(year_be - 543, THAI_MONTHS[parts[1]], int(parts[0])).isoformat()
    except ValueError:
        return None


def fiscal_years(today: dt.date) -> list[int]:
    """Thai fiscal year (Buddhist era) starts on 1 October; keep the previous one in Oct and Nov."""
    current = today.year + 543 + (1 if today.month >= 10 else 0)
    return [current, current - 1] if today.month in (10, 11) else [current]


def _number(value: Any) -> float | None:
    return (
        float(value)
        if isinstance(value, (int, float)) and not isinstance(value, bool)
        else None
    )


PERSON_PLACEHOLDER = "<ชื่อบุคคล>"
_THAI = "\u0e01-\u0e59"
# Words that start like a title but are roles, places or ordinary nouns (นายก, นายทะเบียน, นางรอง, ...).
# Only whole compounds that no given name starts with: privacy over precision, so anything not
# listed here is treated as a name (นายกิตติ, นางงามตา are people; นายกเทศมนตรี is a role).
_NOT_A_NAME = (
    "กรัฐมนตรี|กเทศมนตรี|กองค์การ|กสมาคม|กสภา|กอบต|กอบจ|อำเภอ|ทะเบียน|ช่าง|สิบ|ร้อยตรี|ร้อยโท|ร้อยเอก|"
    "ท้ายเรือ|ประกัน|จ้าง|หน้า|ทุนใหญ่|ตรวจ|แบบ|ด่าน|พยาบาล|เลิ้ง|พญา|กวัก"
)
PERSON_NAME_RE = re.compile(
    # นางสาว / น.ส. are never part of another word, so they match even when glued to the word before.
    rf"(?:นางสาว|น\.ส\."
    # นาย / นาง hide inside words (พัฒนางาน, มิถุนายน): only after a word boundary or a hiring word.
    rf"|(?:(?<=บริการ)|(?<=จ้างเหมา)|(?<=รับจ้าง)|(?<=โดย)|(?<=ราย)|(?<![{_THAI}A-Za-z.]))(?:นาง|นาย)(?!{_NOT_A_NAME})"
    rf"|(?<![{_THAI}A-Za-z.])(?:ด\.ช\.|ด\.ญ\.|(?:พล\.|[พรจส]\.)[ตทอ]\.(?:[ตทอ]\.)?|(?:ผศ\.|รศ\.|ศ\.)?ดร\.|ผศ\.|รศ\.|ศ\.|คุณ(?=\s)))"
    rf"\s*[{_THAI}]+(?:\s+[{_THAI}]+)?"
    rf"|(?<![A-Za-z])(?:(?i:mrs|mr|miss|dr|prof)|Ms)(?:\.\s*|\s+)[A-Za-z][A-Za-z'-]*(?:\s+[A-Za-z][A-Za-z'-]*)?"
)


def redact_person_names(text: Any) -> Any:
    """Replace a personal title and the name after it with a placeholder (privacy over precision)."""
    if not isinstance(text, str):
        return text
    return PERSON_NAME_RE.sub(PERSON_PLACEHOLDER, text)


def trim_contract(contract: dict[str, Any]) -> dict[str, Any]:
    tin = contract.get("winner_tin")
    name = contract.get("winner_name")
    # Keep a winner only when both the id and the name say juristic person; mask on any doubt.
    juristic = (
        isinstance(tin, str)
        and bool(JURISTIC_TIN_RE.match(tin))
        and isinstance(name, str)
        and not PERSONAL_TITLE_RE.match(name)
    )
    return {
        "winner_tin": tin if juristic else None,
        "winner_name": name if juristic else INDIVIDUAL_LABEL,
        "winner_is_juristic": juristic,
        "contract_no": contract.get("contract_no"),
        "contract_date_iso": thai_date(contract.get("contract_date")),
        "contract_finish_date_iso": thai_date(contract.get("contract_finish_date")),
        "price_agree": _number(contract.get("price_agree")),
        "status": contract.get("status"),
    }


def trim_project(item: dict[str, Any]) -> dict[str, Any]:
    location = item.get("project_location") or {}
    raw_contracts = item.get("contract")
    contracts: list[Any] = raw_contracts if isinstance(raw_contracts, list) else []
    return {
        "id": str(item.get("project_id") or ""),
        "project_name": redact_person_names(item.get("project_name")),
        "project_type_name": item.get("project_type_name"),
        "dept_name": item.get("dept_name"),
        "dept_sub_name": item.get("dept_sub_name"),
        "purchase_method_group_name": item.get("purchase_method_group_name"),
        "purchase_method_name": item.get("purchase_method_name"),
        "announce_date_iso": thai_date(item.get("announce_date")),
        "transaction_date_iso": thai_date(item.get("transaction_date")),
        "fiscal_year": item.get("year"),
        "project_money": _number(item.get("project_money")),
        "price_build": _number(item.get("price_build")),
        "sum_price_agree": _number(item.get("sum_price_agree")),
        "province": item.get("province"),
        "district": item.get("district"),
        "subdistrict": item.get("subdistrict"),
        "project_status": item.get("project_status"),
        "lat": _number(location.get("lat")) if isinstance(location, dict) else None,
        "lon": _number(location.get("lon")) if isinstance(location, dict) else None,
        "contracts": [trim_contract(c) for c in contracts if isinstance(c, dict)],
    }


def http_fetch(api_key: str) -> Fetch:
    def fetch(params: dict[str, Any]) -> dict[str, Any]:
        query = urllib.parse.urlencode({"api-key": api_key, **params})
        # Fixed https host and path: no other scheme or host can reach urlopen.
        request = urllib.request.Request(  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
            f"{API}?{query}",
            headers={
                "User-Agent": "data-lake-pipelines-gov-procurement",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
                body = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise GovSpendingError(f"HTTP {exc.code}") from None
        except (
            urllib.error.URLError,
            TimeoutError,
            UnicodeDecodeError,
            json.JSONDecodeError,
        ) as exc:
            raise GovSpendingError(type(exc).__name__) from None
        if (
            not isinstance(body, dict)
            or body.get("success") is not True
            or not isinstance(body.get("data"), list)
        ):
            code = body.get("code") if isinstance(body, dict) else None
            raise GovSpendingError(
                f"API error {code if isinstance(code, int) else 'unknown'}"
            )
        return body

    return fetch


def collect(
    fetch: Fetch,
    *,
    keywords: Iterable[str],
    years: Iterable[int],
    max_requests: int,
    sleep: Sleep = time.sleep,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    slices: list[dict[str, Any]] = []
    requests = 0
    rejected = 0
    truncated = False
    for year in years:
        for keyword in keywords:
            offset, total, fetched = 0, None, 0
            while total is None or offset < total:
                if requests >= max_requests:
                    truncated = True
                    break
                if requests:
                    sleep(PAUSE_SECONDS)
                body = fetch(
                    {
                        "year": year,
                        "keyword": keyword,
                        "offset": offset,
                        "limit": PAGE_LIMIT,
                    }
                )
                requests += 1
                total = int(body.get("total") or 0)
                data = [item for item in body["data"] if isinstance(item, dict)]
                for item in data:
                    row = trim_project(item)
                    if not row["id"]:
                        rejected += 1  # counted, and the run is not published (see capture)
                        continue
                    fetched += 1
                    existing = rows.setdefault(row["id"], {**row, "keywords": []})
                    if keyword not in existing["keywords"]:
                        existing["keywords"].append(keyword)
                if not data:
                    break  # a short answer before ``total``: the slice is marked incomplete below
                offset += PAGE_LIMIT
            slices.append(
                {
                    "year": year,
                    "keyword": keyword,
                    "total": total or 0,
                    "fetched": fetched,
                    "complete": not truncated and offset >= (total or 0),
                }
            )
            if truncated:
                break
        if truncated:
            break
    ordered = []
    for row_id in sorted(rows):
        row = rows[row_id]
        row["keywords"] = sorted(row["keywords"])
        ordered.append(row)
    incomplete = sum(1 for item in slices if not item["complete"] and not truncated)
    return ordered, {
        "requests": requests,
        "truncated": truncated,
        "incomplete_slices": incomplete,
        "rejected": rejected,
        "slices": slices,
    }


def capture(
    fetch: Fetch,
    *,
    keywords: list[str],
    years: list[int],
    data_lake_uri: str,
    max_requests: int,
    sleep: Sleep = time.sleep,
    dry_run: bool = False,
) -> dict[str, Any]:
    rows, stats = collect(
        fetch, keywords=keywords, years=years, max_requests=max_requests, sleep=sleep
    )
    report: dict[str, Any] = {
        "years": years,
        "requests": stats["requests"],
        "truncated": stats["truncated"],
        "incomplete_slices": stats["incomplete_slices"],
        "rejected": stats["rejected"],
        "slices": stats["slices"],
        "records": len(rows),
    }
    if dry_run:
        return {"status": "dry-run", **report}
    if stats["truncated"] or stats["incomplete_slices"] or stats["rejected"]:
        # A partial answer must never look like a full one: the manifest is the commit signal, so
        # nothing is written and the run fails (exit 3) for the heartbeat.
        return {"status": "incomplete", **report}
    if not rows:
        return {
            "status": "captured",
            **report,
            "datasets": {DATASET: {"records": 0, "new": False, "manifest_key": None}},
        }
    result = ingest_records(
        rows,
        source=SOURCE,
        domain=DOMAIN,
        dataset=DATASET,
        data_lake_uri=data_lake_uri,
        source_record_id_field="id",
        event_time_field="transaction_date_iso",
        # Constant metadata keeps the batch id a pure content hash (re-runs on unchanged data write
        # nothing). The requested years and keywords live in each row and in the run report instead.
        metadata={"provider": SOURCE, "service": "EGP-CONTRACT"},
        privacy_class="public",
        retention_class="operational",
    )
    return {
        "status": "captured",
        **report,
        "datasets": {
            DATASET: {
                "records": len(rows),
                "new": not result["manifest_existed"],
                "manifest_key": result["manifest_key"],
            }
        },
    }


def parse_keywords(value: str | None) -> list[str]:
    if not value:
        return list(DEFAULT_KEYWORDS)
    return [k.strip() for k in value.split(",") if k.strip()]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--keywords",
        default=None,
        help="comma-separated; default: the v0 lead keywords",
    )
    parser.add_argument(
        "--years",
        default=None,
        help="comma-separated Buddhist-era fiscal years; default: current (+ previous in Oct/Nov)",
    )
    parser.add_argument("--max-requests", type=int, default=DEFAULT_MAX_REQUESTS)
    parser.add_argument(
        "--data-lake-uri",
        default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", DEFAULT_LAKE_URI),
    )
    parser.add_argument(
        "--require-cloud",
        action="store_true",
        help="fail unless the lake URI is s3:// (scheduled runs must never fall back to a local path)",
    )
    parser.add_argument("--dry-run", action="store_true")
    return parser


# Error details we build ourselves: an HTTP status, an API code or an exception type, never a URL.
SAFE_DETAIL_RE = re.compile(r"^(?:HTTP \d{3}|API error (?:\d{1,4}|unknown)|[A-Za-z]{1,40})$")


def _error(name: str, detail: str | None = None) -> int:
    body = {"status": "error", "error": name}
    if detail and SAFE_DETAIL_RE.match(detail):
        body["detail"] = detail
    print(json.dumps(body))
    return 2


def main(
    argv: list[str] | None = None, fetch: Fetch | None = None, sleep: Sleep = time.sleep
) -> int:
    args = build_parser().parse_args(argv)
    api_key = (os.environ.get("DATA_GO_TH_API_KEY") or "").strip()
    if not api_key:
        return _error("ApiKeyNotConfigured")
    uri = (args.data_lake_uri or "").strip()
    if (args.require_cloud and not uri.startswith("s3://")) or (
        not args.dry_run and not uri
    ):
        # An empty or unset secret must fail the run, not write into the runner's checkout.
        return _error("LakeUriNotConfigured")
    try:
        years = (
            [int(y) for y in args.years.split(",")]
            if args.years
            else fiscal_years(dt.date.today())
        )
        if not 1 <= args.max_requests <= 900:
            raise ValueError("max-requests must be 1..900")
        report = capture(
            fetch or http_fetch(api_key),
            keywords=parse_keywords(args.keywords),
            years=years,
            data_lake_uri=uri,
            max_requests=args.max_requests,
            sleep=sleep,
            dry_run=args.dry_run,
        )
    except Exception as exc:  # noqa: BLE001 — public log: the exception type (and our own safe detail) only
        detail = str(exc) if isinstance(exc, GovSpendingError) else None
        return _error(type(exc).__name__, detail)
    print(json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False))
    partial = report["truncated"] or report["incomplete_slices"] or report["rejected"]
    return 3 if partial else 0


if __name__ == "__main__":
    sys.exit(main())
