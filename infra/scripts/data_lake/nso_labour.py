#!/usr/bin/env python3
"""NSO Labour Force Survey tables (employment and wages by industry) into Bronze, for the jobs marts.

Spec: docs/specs/jobs-thai-pay-growth.md. Two CSV tables from the NSO catalog API (licence CC BY, no
credential), fetched at most once per 24 h. The raw bytes land in Bronze, content-addressed and write-once; a
check object under control/state names the newest copy. A failed fetch falls back to that copy, so the jobs
marts never fail because the NSO is down. Only keys, counts and error class names are reported.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import re
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from collections.abc import Callable

import argparse
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT / "infra" / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "infra" / "scripts"))

from data_lake.storage import ObjectNotFound, ObjectStore  # noqa: E402

SOURCE = "nso-lfs"
API = "https://catalogapi.nso.go.th/api/index"
# A descriptive name; the NSO edge answers 418 to a User-Agent that carries a URL.
USER_AGENT = "data-lake-pipelines-nso-lfs/1.0"
TIMEOUT_SECONDS = 60
REFRESH = timedelta(hours=24)
MIN_ROWS = 100
# Bump when normalise() changes the bytes dbt reads for the same Bronze file (it is part of the Gold run id).
NORMALISE_VERSION = "nso-csv.v1"
# Logical name → (NSO table, columns the CSV must carry, lower case).
TABLES: dict[str, tuple[str, tuple[str, ...]]] = {
    "employment": ("OS_02_0002_05", ("year", "quarter", "region", "industry", "value")),
    "wages": ("LFS_02_20545_18", ("year", "quarter", "region", "industry", "value")),
}

Fetch = Callable[[str], bytes]


class NsoError(RuntimeError):
    """The NSO answered with an error or a file that does not look like the table."""


def http_fetch() -> Fetch:
    def fetch(table: str) -> bytes:
        known = {name for name, _ in TABLES.values()}
        if table not in known:  # only the fixed tables on the fixed https host reach urlopen
            raise NsoError("unknown table")
        request = urllib.request.Request(
            f"{API}?table={table}&format=csv", headers={"User-Agent": USER_AGENT, "Accept": "text/csv"}
        )  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
                return response.read()
        except urllib.error.HTTPError as exc:
            raise NsoError(f"HTTP {exc.code}") from None
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise NsoError(type(exc).__name__) from None

    return fetch


def entrypoint_fetch() -> Fetch | None:
    """The fetcher the CLI and Dagster runs use: the NSO API, or none when SOLO_EMPIRE_NSO_FETCH=0 (tests)."""
    return None if os.environ.get("SOLO_EMPIRE_NSO_FETCH", "1") == "0" else http_fetch()


COLUMNS = ("year", "quarter", "region", "industry", "value")
# The whole quarter cell, as the NSO writes it ("ไตรมาส 3", "ไตรมาสที่ 3"); dbt reads the digit with the same rule.
QUARTER = re.compile(r"ไตรมาส(?:ที่)?\s*([1-4])")


def _reader(raw: bytes) -> csv.DictReader:
    text = raw.decode("utf-8")
    while text.startswith("\ufeff"):  # the NSO sends one or two byte-order marks
        text = text[1:]
    reader = csv.DictReader(io.StringIO(text))
    reader.fieldnames = [name.strip().lower() for name in (reader.fieldnames or [])]
    return reader


def normalise(raw: bytes) -> bytes:
    """The CSV as dbt reads it: the five columns the mart uses, in a fixed order, with a lower-case header."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(COLUMNS)
    for row in _reader(raw):
        writer.writerow([(row.get(column) or "").strip() for column in COLUMNS])
    return out.getvalue().encode("utf-8")


def validate(raw: bytes, columns: tuple[str, ...]) -> int:
    """Row count of a fetched table; raises NsoError when it is not the table we expect."""
    try:
        reader = _reader(raw)
    except UnicodeDecodeError:
        raise NsoError("not UTF-8") from None
    missing = [c for c in columns if c not in (reader.fieldnames or [])]
    if missing:
        raise NsoError(f"missing columns: {', '.join(missing)}")
    rows = 0
    for row in reader:
        # The key columns the marts group by: a file whose keys do not parse would empty the mart.
        year = (row.get("year") or "").strip()
        if not (year.isdigit() and 2500 <= int(year) <= 2700):  # Buddhist era
            raise NsoError("bad year")
        if not QUARTER.fullmatch((row.get("quarter") or "").strip()):
            raise NsoError("bad quarter")
        if not (row.get("region") or "").strip() or not (row.get("industry") or "").strip():
            raise NsoError("missing region or industry")
        value = (row.get("value") or "").strip()
        if value:  # a blank cell is a suppressed figure; dbt drops it
            try:
                number = float(value)
            except ValueError:
                raise NsoError("non-numeric value") from None
            # Counts and wages are never negative or infinite; such a file would fail the marts' quality test.
            if not math.isfinite(number) or number < 0:
                raise NsoError("value out of range")
        rows += 1
    if rows < MIN_ROWS:
        raise NsoError(f"only {rows} rows")
    return rows


def _state_prefix(table: str) -> str:
    return f"control/state/source={SOURCE}/dataset={table}/"


def _latest_check(store: ObjectStore, table: str) -> dict[str, Any] | None:
    """The newest good copy (checked_at=...): what the marts read."""
    # list_keys takes a folder prefix on a local lake, so filter the file names here.
    keys = [k for k in store.list_keys(_state_prefix(table))
            if k.rsplit("/", 1)[-1].startswith("checked_at=") and k.endswith(".json")]
    if not keys:
        return None
    return json.loads(store.get_bytes(max(keys)))


def _latest_attempt(store: ObjectStore, table: str) -> datetime | None:
    """When the NSO was last asked, whether or not it answered with a good file."""
    keys = [k for k in store.list_keys(_state_prefix(table)) if k.endswith(".json")]
    stamps = [k.rsplit("=", 1)[-1].removesuffix(".json") for k in keys]
    if not stamps:
        return None
    return datetime.strptime(max(stamps), "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)


def _refresh(store: ObjectStore, fetch: Fetch, table: str, columns: tuple[str, ...], now: datetime) -> dict[str, Any]:
    raw = fetch(table)
    rows = validate(raw, columns)
    digest = hashlib.sha256(raw).hexdigest()
    bronze = store.put_bytes(f"bronze/source={SOURCE}/dataset={table}/sha256={digest}.csv", raw, content_type="text/csv")
    # A manifest names the file (field "key", read by the lake audit) before any check points at it.
    store.put_bytes(
        f"control/manifests/bronze/source={SOURCE}/dataset={table}/sha256={digest}.json",
        (json.dumps({"layer": "bronze", "source": SOURCE, "dataset": table, "key": bronze.key, "sha256": digest,
                     "rows": rows, "licence": "CC-BY", "privacy_class": "public"}, sort_keys=True) + "\n").encode("utf-8"),
        content_type="application/json",
    )
    check = {
        "bronze_key": bronze.key,
        "sha256": bronze.sha256,
        "rows": rows,
        "checked_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "licence": "CC-BY",
    }
    store.put_bytes(
        f"{_state_prefix(table)}checked_at={now.strftime('%Y%m%dT%H%M%SZ')}.json",
        (json.dumps(check, sort_keys=True) + "\n").encode("utf-8"),
        content_type="application/json",
    )
    return check


def resolve(
    store: ObjectStore, fetch: Fetch | None, workdir: Path, now: datetime, *, force: bool = False
) -> dict[str, Any]:
    """Local normalised CSVs for dbt plus what was used, per logical table.

    Returns ``{"employment": {...}, "wages": {...}}`` where each entry has ``path`` (local file), ``bronze_key``,
    ``sha256`` and ``status`` (fresh, cached, fallback or missing). A missing table gets a header-only file, and
    then both do, so the mart is empty rather than half built. ``fetch`` None never touches the network: only
    copies already in Bronze are used (library callers and tests; the entry points pass entrypoint_fetch()).
    """
    used: dict[str, dict[str, Any]] = {}
    for name, (table, columns) in TABLES.items():
        latest = _latest_check(store, table)
        status, error = "cached", None
        # At most one request a day, counting failed ones (a failure leaves an attempted_at marker).
        attempted = _latest_attempt(store, table)
        due = force or attempted is None or now - attempted >= REFRESH
        if not due or fetch is None:
            status = "cached" if latest else "missing"
        else:
            try:
                latest, status = _refresh(store, fetch, table, columns, now), "fresh"
            except Exception as exc:  # noqa: BLE001 - the NSO being down must not stop jobs Gold
                error = f"{type(exc).__name__}: {exc}"
                status = "fallback" if latest else "missing"
                store.put_bytes(
                    f"{_state_prefix(table)}attempted_at={now.strftime('%Y%m%dT%H%M%SZ')}.json",
                    (json.dumps({"error": type(exc).__name__}, sort_keys=True) + "\n").encode("utf-8"),
                    content_type="application/json",
                )
        used[name] = {"table": table, "status": status, **({"error": error} if error else {})}
        if latest:
            used[name].update(bronze_key=latest["bronze_key"], sha256=latest["sha256"])
    complete = all("bronze_key" in entry for entry in used.values())
    for name, (table, columns) in TABLES.items():
        path = workdir / f"nso_{name}.csv"
        entry = used[name]
        if complete:
            try:
                path.write_bytes(normalise(store.get_bytes(entry["bronze_key"])))
            except ObjectNotFound:
                complete = False
        entry["path"] = path
    if not complete:  # both tables or neither: never an employment table without its wages
        for name, (table, columns) in TABLES.items():
            used[name]["path"].write_text(",".join(columns) + "\n", encoding="utf-8")
            used[name]["status"] = "missing"
            used[name].pop("bronze_key", None)
            used[name].pop("sha256", None)
    return used


def main() -> int:
    """Refresh the Bronze copies (at most once a day). The NSO answers GitHub-hosted runners with errors, so this
    runs on the homelab (deploy/homelab/gov-procurement); the jobs marts run then reads the Bronze copies."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", ""))
    parser.add_argument("--force", action="store_true", help="ask the NSO now, even within 24 h of the last request")
    args = parser.parse_args()
    if not args.data_lake_uri:
        print(json.dumps({"status": "failed", "error": "no data lake URI"}))
        return 2
    with tempfile.TemporaryDirectory(prefix="nso-lfs-") as temp_dir:
        used = resolve(
            ObjectStore(args.data_lake_uri), http_fetch(), Path(temp_dir), datetime.now(timezone.utc), force=args.force
        )
    # Statuses, keys and error classes only (the log may be public).
    tables = {
        name: {"status": entry["status"], "key": entry.get("bronze_key"),
               "error": entry["error"].split(":")[0] if entry.get("error") else None}
        for name, entry in used.items()
    }
    ok = all(entry["status"] in ("fresh", "cached") for entry in tables.values())
    print(json.dumps({"status": "ok" if ok else "degraded", "tables": tables}, sort_keys=True))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
