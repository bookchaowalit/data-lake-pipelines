#!/usr/bin/env python3
"""Official Thai property datasets into Bronze, for the property agency marts.

Spec: docs/specs/property-gov.md. Open government data only (no login, no key, no listing sites):

- Treasury Department appraisal prices of condominium units and of buildings (data.go.th packages
  ``condominium-valuation`` and ``building-valuation``, files on catalog.treasury.go.th),
- National Housing Information Center ownership transfers and new registrations by province and
  housing type (nhicservices.nha.co.th).

Each dataset is asked at most once a week. The raw bytes land in Bronze, content-addressed and write-once,
with a manifest; a check object under control/state names the newest good copy, and a failed request
leaves an attempted_at marker so the source is not asked again inside the week. robots.txt is read
first (a disallow or an unreadable file stops that host) and its Crawl-Delay is kept between requests.
Only keys, counts and error class names are reported.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import http.client
import io
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from collections.abc import Callable

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT / "infra" / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from crawl_gateway.robots import Robots  # noqa: E402
from data_lake.storage import ObjectStore, StorageConflict, StorageError  # noqa: E402

SOURCE = "property-gov"
ROBOTS_AGENT = "data-lake-pipelines-property-gov"
USER_AGENT = f"{ROBOTS_AGENT}/1.0 (+https://bookchaowalit.com/crawler)"
TIMEOUT_SECONDS = 120
MAX_BYTES = 64 * 1024 * 1024  # the condo appraisal file is about 19 MB
REFRESH = timedelta(days=7)
RETRY_AFTER_FAILURE = timedelta(days=1)  # a failed or interrupted attempt is tried again the next day
DEFAULT_PAUSE_SECONDS = 10.0  # data.go.th and catalog.treasury.go.th ask for Crawl-Delay: 10
CKAN_API = "https://data.go.th/api/3/action/package_show"
ALLOWED_HOSTS = frozenset({"data.go.th", "catalog.treasury.go.th", "nhicservices.nha.co.th"})
# Licences (data.go.th license_id) under which a package may be landed: the Thai Open Government Data licence.
# A package whose licence changes to anything else is refused, never landed under the old one.
ALLOWED_LICENCES = frozenset({"Open Data Common"})


@dataclass(frozen=True)
class Dataset:
    kind: str  # "ckan-csv" (file resolved from a data.go.th package) or "json" (fixed API)
    publisher: str
    columns: tuple[str, ...]  # required CSV columns or JSON item keys
    min_rows: int
    package: str = ""  # ckan-csv: data.go.th package id
    file_host: str = ""  # ckan-csv: the host the CSV must be served from
    encoding: str = "utf-8-sig"
    numeric: str = ""  # a column that must be a number wherever it is filled
    url: str = ""  # json: the API URL


DATASETS: dict[str, Dataset] = {
    "treasury-condo-valuation": Dataset(
        kind="ckan-csv",
        publisher="กรมธนารักษ์",
        package="condominium-valuation",
        file_host="catalog.treasury.go.th",
        encoding="cp874",  # TIS-620 / Windows-874
        columns=("CONDO_ID", "CONDO_NAME", "BUILD_NAME", "CHANGWAT_NAME", "AMPHUR_NAME", "TUMBON_NAME",
                 "OFLEVEL", "USE_CATG", "VAL_AMT_P_MET"),
        numeric="VAL_AMT_P_MET",
        min_rows=10_000,
    ),
    "treasury-building-valuation": Dataset(
        kind="ckan-csv",
        publisher="กรมธนารักษ์",
        package="building-valuation",
        file_host="catalog.treasury.go.th",
        columns=("ID_CONSTR", "NAME_CONSTR", "CHANGWAT_CODE", "CHANGWAT_NAME", "PRICE_CONSTR"),
        numeric="PRICE_CONSTR",
        min_rows=500,
    ),
    "nhic-house-transfer": Dataset(
        kind="json",
        publisher="ศูนย์ข้อมูลที่อยู่อาศัยแห่งชาติ (การเคหะแห่งชาติ)",
        package="house-transfer",  # licence check only; the rows come from the API below
        url="https://nhicservices.nha.co.th/common/services/house_transfer/mid",
        columns=("year", "province_name", "dataset_type", "house_type", "unit"),
        min_rows=500,
    ),
}

Fetch = Callable[[str], bytes]


class PropertyGovError(RuntimeError):
    """A source answered with an error or a file that does not look like the dataset."""


def _check_url(url: str) -> urllib.parse.SplitResult:
    parts = urllib.parse.urlsplit(url)
    try:
        port = parts.port
    except ValueError:
        raise PropertyGovError("url not allowed") from None
    # Port 443 only, so the robots.txt read from https://<host>/ is the one for the service we call.
    if parts.scheme != "https" or (parts.hostname or "") not in ALLOWED_HOSTS or port not in (None, 443):
        raise PropertyGovError("url not allowed")
    return parts


MAX_REDIRECTS = 3


class Redirect(PropertyGovError):
    """A 3xx answer. Polite.get follows it as a new request (robots, allowlist and delay apply)."""

    def __init__(self, location: str):
        super().__init__("redirect")
        self.location = location


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        raise Redirect(newurl)


def read_complete(response: Any) -> bytes:
    """The whole body, refused when larger than MAX_BYTES or shorter than its Content-Length."""
    status = getattr(response, "status", 200)
    if status != 200:  # 206 Partial Content (or any other 2xx) is never the whole file
        raise PropertyGovError(f"HTTP {status}")
    declared = response.headers.get("Content-Length")
    data: bytes = response.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise PropertyGovError("body too large")
    if declared is not None and str(declared).strip().isdigit() and int(declared) != len(data):
        raise PropertyGovError("incomplete body")  # a cut connection must never land as a short file
    return data


def http_fetch() -> Fetch:
    opener = urllib.request.build_opener(_NoRedirect())

    def fetch(url: str) -> bytes:
        _check_url(url)
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with opener.open(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
                return read_complete(response)
        except urllib.error.HTTPError as exc:
            raise PropertyGovError(f"HTTP {exc.code}") from None
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError) as exc:
            raise PropertyGovError(type(exc).__name__) from None  # IncompleteRead is an HTTPException

    return fetch


class Polite:
    """robots.txt per host (fail closed) and a pause between requests to the same host."""

    def __init__(self, fetch: Fetch, *, sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic):
        self._fetch = fetch
        self._sleep = sleep
        self._clock = clock
        self._robots: dict[str, Robots | None] = {}
        self._last: dict[str, float] = {}

    def _rules(self, host: str) -> Robots:
        if host not in self._robots:
            text: str | None = None
            url = f"https://{host}/robots.txt"
            for _ in range(MAX_REDIRECTS + 1):  # RFC 9309: follow up to five redirects; we allow three
                try:
                    text = self._paced(url).decode("utf-8", errors="replace")
                    break
                except Redirect as hop:
                    url = urllib.parse.urljoin(url, hop.location)
                    try:
                        _check_url(url)  # only to https:443 on an allowed host
                    except PropertyGovError:
                        break
                except PropertyGovError as exc:
                    if str(exc) == "HTTP 404":  # no robots.txt: everything allowed
                        text = ""
                    break
            if text is None:
                self._robots[host] = None
                raise PropertyGovError("robots unreadable")
            parser = Robots(text, ROBOTS_AGENT)
            self._robots[host] = None if parser.too_large else parser  # too large: fail closed
        rules = self._robots[host]
        if rules is None:
            raise PropertyGovError("robots unreadable")
        return rules

    def get(self, url: str) -> bytes:
        for _ in range(MAX_REDIRECTS + 1):
            try:
                return self._get_one(url)
            except Redirect as hop:
                url = urllib.parse.urljoin(url, hop.location)
        raise PropertyGovError("too many redirects")

    def _get_one(self, url: str) -> bytes:
        host = _check_url(url).hostname or ""
        rules = self._rules(host)
        parts = urllib.parse.urlsplit(url)
        if not rules.can_fetch((parts.path or "/") + (f"?{parts.query}" if parts.query else "")):
            raise PropertyGovError("robots disallow")
        return self._paced(url)

    def _paced(self, url: str) -> bytes:
        """Every request, robots.txt and its redirect hops included: wait out the host's delay, then send."""
        host = _check_url(url).hostname or ""
        known = self._robots.get(host)
        delay = max(DEFAULT_PAUSE_SECONDS, known.crawl_delay if known is not None else 0.0)
        if host in self._last:
            wait = self._last[host] + delay - self._clock()
            if wait > 0:
                self._sleep(wait)
        try:
            return self._fetch(url)
        finally:
            self._last[host] = self._clock()


def _package(polite: Polite, dataset: Dataset) -> dict[str, Any]:
    """The data.go.th package, refused unless its licence is still one we may land under."""
    raw = polite.get(f"{CKAN_API}?{urllib.parse.urlencode({'id': dataset.package})}")
    try:
        result = json.loads(raw)["result"]
    except (ValueError, KeyError, TypeError):
        raise PropertyGovError("catalog answer not understood") from None
    if not isinstance(result, dict):
        raise PropertyGovError("catalog answer not understood")
    if str(result.get("license_id") or "") not in ALLOWED_LICENCES:
        raise PropertyGovError("licence not allowed")
    return result


def resolve_resource(polite: Polite, dataset: Dataset, package: dict[str, Any]) -> dict[str, str]:
    """The newest CSV resource of a data.go.th package served from the dataset's file host."""
    resources = package.get("resources")
    candidates = []
    for resource in resources if isinstance(resources, list) else []:
        if not isinstance(resource, dict) or str(resource.get("format", "")).upper() != "CSV":
            continue
        url = str(resource.get("url") or "")
        parts = urllib.parse.urlsplit(url)
        if parts.scheme != "https" or parts.hostname != dataset.file_host or "/download/" not in parts.path:
            continue
        candidates.append({"url": url, "modified": str(resource.get("last_modified") or ""),
                           "order": str(resource.get("last_modified") or resource.get("created") or ""),
                           "resource_id": str(resource.get("id") or "")})
    if not candidates:
        raise PropertyGovError("no CSV resource on the expected host")
    newest = max(candidates, key=lambda c: c["order"])
    newest.pop("order")
    return newest


def validate_csv(raw: bytes, dataset: Dataset) -> int:
    try:
        text = raw.decode(dataset.encoding)
    except UnicodeDecodeError:
        raise PropertyGovError("not the expected encoding") from None
    text = text.lstrip("﻿")
    reader = csv.DictReader(io.StringIO(text), strict=True)  # an unclosed quote is an error, not a field
    header = [name.strip() for name in (reader.fieldnames or [])]
    missing = [c for c in dataset.columns if c not in header]
    if missing:
        raise PropertyGovError(f"missing columns: {', '.join(missing)}")
    reader.fieldnames = header
    rows = bad = 0
    try:
        all_rows = list(reader)
    except csv.Error:
        raise PropertyGovError("malformed CSV") from None
    for row in all_rows:
        # DictReader keeps extra fields under the key None and fills missing ones with None.
        if None in row or any(value is None for value in row.values()):
            raise PropertyGovError("malformed CSV")
        rows += 1
        if dataset.numeric:
            value = (row.get(dataset.numeric) or "").strip().replace(",", "")
            try:
                good = math.isfinite(float(value))
            except ValueError:
                good = False
            bad += not good
    if rows < dataset.min_rows:
        raise PropertyGovError(f"only {rows} rows")
    if bad > rows // 100:  # more than 1 % unreadable prices: not the file we know
        raise PropertyGovError("too many missing or non-numeric prices")
    return rows


def validate_json(raw: bytes, dataset: Dataset) -> int:
    try:
        body = json.loads(raw.decode("utf-8"))  # the manifest says utf-8, so the bytes must be utf-8
        items = body["result"]["items"]
    except (ValueError, KeyError, TypeError):  # UnicodeDecodeError is a ValueError
        raise PropertyGovError("answer not understood") from None
    if body.get("success") is not True or not isinstance(items, list):
        raise PropertyGovError("answer not successful")
    rows = 0
    for item in items:
        if not isinstance(item, dict) or any(key not in item for key in dataset.columns):
            raise PropertyGovError("item keys changed")
        if str(item.get("year") or "").strip():  # the API pads the list with blank rows
            rows += 1
    if rows < dataset.min_rows:
        raise PropertyGovError(f"only {rows} rows")
    return rows


def _state_prefix(name: str) -> str:
    return f"control/state/source={SOURCE}/dataset={name}/"


def _stamp(now: datetime) -> str:
    return now.strftime("%Y%m%dT%H%M%SZ")


def _latest_check(store: ObjectStore, name: str) -> dict[str, Any] | None:
    keys = [k for k in store.list_keys(_state_prefix(name))
            if k.rsplit("/", 1)[-1].startswith("checked_at=") and k.endswith(".json")]
    return json.loads(store.get_bytes(max(keys))) if keys else None


def _stamps(store: ObjectStore, name: str, kind: str) -> list[str]:
    return [k.rsplit("=", 1)[-1].removesuffix(".json") for k in store.list_keys(_state_prefix(name))
            if k.rsplit("/", 1)[-1].startswith(f"{kind}=") and k.endswith(".json")]


def _latest_attempt(store: ObjectStore, name: str) -> datetime | None:
    """When the source was last asked: an attempted_at marker is written before any request."""
    stamps = [s for kind in ("attempted_at", "checked_at") for s in _stamps(store, name, kind)]
    if not stamps:
        return None
    return datetime.strptime(max(stamps), "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)


def _last_attempt_failed(store: ObjectStore, name: str) -> str | None:
    """The error of the newest attempt when it did not end in a check (failed or interrupted), else None."""
    attempts, checks = _stamps(store, name, "attempted_at"), _stamps(store, name, "checked_at")
    if not attempts or (checks and max(checks) >= max(attempts)):
        return None
    failed = [s for s in _stamps(store, name, "failed_at") if s == max(attempts)]
    if failed:
        body = json.loads(store.get_bytes(f"{_state_prefix(name)}failed_at={failed[0]}.json"))
        return str(body.get("error") or "failed")
    return "interrupted"


def _present(store: ObjectStore, key: str) -> bool:
    try:
        return store.object_size(key) > 0
    except StorageError:
        return False


def _put_json(store: ObjectStore, key: str, value: dict[str, Any], *, marker: bool = False) -> None:
    data = (json.dumps(value, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
    try:
        store.put_bytes(key, data, content_type="application/json")
    except StorageConflict:
        if not marker:  # a manifest or check must never differ from what is already there
            raise
        # Two attempts in the same second: the first marker stands (keys are write-once).


def _refresh(store: ObjectStore, polite: Polite, name: str, dataset: Dataset, now: datetime,
             latest: dict[str, Any] | None) -> tuple[dict[str, Any], str]:
    resource: dict[str, str] = {}
    package = _package(polite, dataset)  # licence first, on every path (also before "unchanged")
    licence = str(package["license_id"])
    if dataset.kind == "ckan-csv":
        resource = resolve_resource(polite, dataset, package)
        # Only a real last_modified proves the file is the same; without one the file is downloaded again.
        if latest and resource["modified"] and latest.get("resource_url") == resource["url"] \
                and latest.get("resource_modified") == resource["modified"] and _present(store, latest["bronze_key"]):
            check = {**latest, "licence": licence, "checked_at": now.strftime("%Y-%m-%dT%H:%M:%SZ")}
            _put_json(store, f"{_state_prefix(name)}checked_at={_stamp(now)}.json", check)
            return check, "unchanged"  # the catalog says the file is the same: no 19 MB download
        raw = polite.get(resource["url"])
        rows, ext, content_type = validate_csv(raw, dataset), "csv", "text/csv"
    else:
        raw = polite.get(dataset.url)
        rows, ext, content_type = validate_json(raw, dataset), "json", "application/json"
    digest = hashlib.sha256(raw).hexdigest()
    bronze = store.put_bytes(f"bronze/source={SOURCE}/dataset={name}/sha256={digest}.{ext}", raw,
                             content_type=content_type)
    # The manifest names the file (field "key", read by the lake audit) before any check points at it.
    _put_json(store, f"control/manifests/bronze/source={SOURCE}/dataset={name}/sha256={digest}.json", {
        "layer": "bronze", "source": SOURCE, "dataset": name, "key": bronze.key, "sha256": digest,
        "rows": rows, "licence": licence, "publisher": dataset.publisher, "privacy_class": "public",
        "encoding": dataset.encoding if ext == "csv" else "utf-8",
    })
    check = {"bronze_key": bronze.key, "sha256": digest, "rows": rows, "licence": licence,
             "checked_at": now.strftime("%Y-%m-%dT%H:%M:%SZ")}
    if resource:
        check.update(resource_url=resource["url"], resource_modified=resource["modified"])
    _put_json(store, f"{_state_prefix(name)}checked_at={_stamp(now)}.json", check)
    return check, "fresh"


def run(store: ObjectStore, fetch: Fetch, now: datetime, *, force: bool = False,
        only: list[str] | None = None, sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], datetime] | None = None) -> dict[str, dict[str, Any]]:
    """Refresh each due dataset; one failing source, or one unreadable state, never stops the others.

    ``now`` is the time of the first dataset; ``clock`` (the CLI passes the wall clock) gives each later dataset
    its own time, so a long download before it cannot shorten its 7-day interval.
    """
    polite = Polite(fetch, sleep=sleep)
    report: dict[str, dict[str, Any]] = {}
    first = True
    for name, dataset in DATASETS.items():
        if only and name not in only:
            continue
        current = now if first or clock is None else clock()
        first = False
        try:
            report[name] = _run_one(store, polite, name, dataset, current, force=force)
        except Exception as exc:  # noqa: BLE001 - state unreadable or unwritable: report it, ask nothing, go on
            report[name] = {"status": "missing", "error": f"state: {type(exc).__name__}"}
    return report


def _run_one(store: ObjectStore, polite: Polite, name: str, dataset: Dataset, now: datetime, *,
             force: bool) -> dict[str, Any]:
    latest = _latest_check(store, name)
    attempted = _latest_attempt(store, name)
    failed = _last_attempt_failed(store, name)
    wait = RETRY_AFTER_FAILURE if failed else REFRESH
    entry: dict[str, Any]
    if not force and attempted is not None and now - attempted < wait:
        entry = {"status": ("fallback" if latest else "missing") if failed else ("cached" if latest else "missing")}
        if failed:
            entry["error"] = failed
    else:
        # Reserve the attempt before any request, so a run killed mid-way still counts as an attempt.
        # The token makes the marker unique: when another process wrote this second's marker, we stand down.
        # Runs in different seconds are kept apart by the homelab wrapper's flock (property-gov-run.sh).
        try:
            store.put_bytes(f"{_state_prefix(name)}attempted_at={_stamp(now)}.json",
                            (json.dumps({"started": True, "token": os.urandom(8).hex()}) + "\n").encode(),
                            content_type="application/json")
        except StorageConflict:
            return {"status": "busy"}
        try:
            latest, status = _refresh(store, polite, name, dataset, now, latest)
            entry = {"status": status}
        except Exception as exc:  # noqa: BLE001 - one source being down must not stop the rest
            reason = str(exc) if isinstance(exc, PropertyGovError) else type(exc).__name__
            entry = {"status": "fallback" if latest else "missing", "error": reason}
            try:
                _put_json(store, f"{_state_prefix(name)}failed_at={_stamp(now)}.json", {"error": reason}, marker=True)
            except Exception:  # noqa: BLE001 - the attempted_at marker already stops a retry this week
                pass
    if latest:
        entry.update(key=latest["bronze_key"], rows=latest["rows"])
    return entry


def main() -> int:
    # allow_abbrev=False: the homelab wrapper matches --data-lake-uri exactly, so no shorter spelling may work.
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                     allow_abbrev=False)
    parser.add_argument("--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", ""))
    parser.add_argument("--force", action="store_true", help="ask now, even within a week of the last request")
    parser.add_argument("--only", action="append", choices=sorted(DATASETS), help="limit to one dataset (repeatable)")
    args = parser.parse_args()
    if not args.data_lake_uri:
        print(json.dumps({"status": "failed", "error": "no data lake URI"}))
        return 2
    report = run(ObjectStore(args.data_lake_uri), http_fetch(), datetime.now(timezone.utc),
                 force=args.force, only=args.only, clock=lambda: datetime.now(timezone.utc))
    ok = all(entry["status"] in ("fresh", "cached", "unchanged", "busy") for entry in report.values())
    print(json.dumps({"status": "ok" if ok else "degraded", "datasets": report}, sort_keys=True, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
