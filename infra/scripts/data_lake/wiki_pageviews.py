#!/usr/bin/env python3
"""Daily top Wikipedia articles (Thai and English) into Bronze.

Spec: docs/specs/wiki-pageviews.md. Wikimedia Analytics API (pageviews/top), data CC0 1.0,
no credential, one request at a time with a descriptive User-Agent as the access policy asks.
One Bronze dataset ``wiki_top_articles`` under ``domain=market-intelligence``,
``source=wikimedia``. A day's ranking is published the day after, so the default date is
two days back (UTC). Only counts and object keys are printed (public log).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, TypeGuard
from collections.abc import Callable

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "infra" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake.ingest import canonical_json, ingest_records  # noqa: E402
from data_lake.storage import ObjectNotFound, ObjectStore  # noqa: E402
from data_lake.verify_bronze import verify_public_batch  # noqa: E402

SOURCE = "wikimedia"
DOMAIN = "market-intelligence"
DATASET = "wiki_top_articles"
API = "https://wikimedia.org/api/rest_v1/metrics/pageviews/top"
PROJECTS = ("th.wikipedia", "en.wikipedia")
TOP_N = 200
LAG_DAYS = 2
PAUSE_SECONDS = 1.0
TIMEOUT_SECONDS = 30
USER_AGENT = "data-lake-pipelines-wiki-pageviews (https://github.com/bookchaowalit/data-lake-pipelines)"
DEFAULT_LAKE_URI = str(ROOT / "data" / "lake")

Fetch = Callable[[str], Any]


class WikimediaError(RuntimeError):
    """The Analytics API answered with an error or an unexpected shape."""


def http_fetch() -> Fetch:
    headers = {"Accept": "application/json", "User-Agent": USER_AGENT}

    def fetch(url: str) -> Any:
        # Only the fixed https API host: no file:// or other scheme can reach urlopen.
        if not url.startswith(API + "/"):
            raise WikimediaError("URL outside the Wikimedia API host")
        request = urllib.request.Request(
            url, headers=headers
        )  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise WikimediaError(f"HTTP {exc.code}") from None
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            raise WikimediaError(type(exc).__name__) from None

    return fetch


def _url(project: str, day: date) -> str:
    return f"{API}/{urllib.parse.quote(project)}/all-access/{day:%Y/%m/%d}"


def collect(
    fetch: Fetch, day: date, *, pause: float = PAUSE_SECONDS
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for index, project in enumerate(PROJECTS):
        if index:
            time.sleep(pause)  # one request at a time, as the access policy asks
        body = fetch(_url(project, day))
        try:
            item_group = body["items"][0]
            articles = item_group["articles"]
        except (KeyError, IndexError, TypeError):
            raise WikimediaError("unexpected response shape") from None
        expected = {
            "project": project,
            "access": "all-access",
            "year": f"{day:%Y}",
            "month": f"{day:%m}",
            "day": f"{day:%d}",
        }
        if any(item_group.get(key) != value for key, value in expected.items()):
            raise WikimediaError("response date or project does not match the request")
        if not isinstance(articles, list) or not articles:
            raise WikimediaError(f"empty ranking for {project}")
        before = len(rows)
        for item in articles[:TOP_N]:
            # A malformed entry fails the run: skipping it would store a partial ranking and the
            # marker would then close the day for good.
            if (
                not isinstance(item, dict)
                or not isinstance(item.get("article"), str)
                or not item["article"]
            ):
                raise WikimediaError(f"malformed ranking entry for {project}")
            title = item["article"]
            rank, views = item.get("rank"), item.get("views")
            # A malformed ranking must fail before Bronze or the marker close the day for good.
            if not _count(rank) or rank < 1 or not _count(views):
                raise WikimediaError(f"bad rank or views for {project}")
            rows.append(
                {
                    "id": f"{project}:{title}@{day.isoformat()}",
                    "project": project,
                    "article": title,
                    "namespace_page": ":"
                    in title,  # Special:, Wikipedia: and similar, kept but flagged
                    "rank": rank,
                    "views": views,
                    "view_date": day.isoformat(),
                }
            )
        if len(rows) == before:
            raise WikimediaError(f"no usable rows for {project}")
    return rows


def _count(value: Any) -> TypeGuard[int]:
    """A non-negative int (bool is an int subclass, so it is refused explicitly)."""
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _marker_key(day: date) -> str:
    return f"control/state/source={SOURCE}/dataset={DATASET}/view_date={day.isoformat()}.json"


def _snapshot_key(day: date) -> str:
    return f"control/state/source={SOURCE}/dataset={DATASET}/view_date={day.isoformat()}.snapshot.json"


def _validate_snapshot(rows: Any, day: date) -> list[dict[str, Any]]:
    if not isinstance(rows, list):
        raise WikimediaError("ranking snapshot must be a list")
    counts = dict.fromkeys(PROJECTS, 0)
    seen: set[str] = set()
    view_date = day.isoformat()
    for row in rows:
        if not isinstance(row, dict):
            raise WikimediaError("ranking snapshot contains an invalid entry")
        project, title = row.get("project"), row.get("article")
        rank, views = row.get("rank"), row.get("views")
        if (
            not isinstance(project, str)
            or project not in PROJECTS
            or not isinstance(title, str)
            or not title
            or row.get("view_date") != view_date
            or row.get("namespace_page") is not (":" in title)
            or not _count(rank)
            or rank < 1
            or not _count(views)
        ):
            raise WikimediaError(
                "ranking snapshot does not match the date and project contract"
            )
        record_id = f"{project}:{title}@{view_date}"
        if row.get("id") != record_id or record_id in seen:
            raise WikimediaError(
                "ranking snapshot has unexpected or repeated article IDs"
            )
        counts[project] += 1
        seen.add(record_id)
    if any(not 1 <= count <= TOP_N for count in counts.values()):
        raise WikimediaError("ranking snapshot has an unexpected project row count")
    return rows


def capture(
    fetch: Fetch,
    data_lake_uri: str,
    *,
    day: date,
    dry_run: bool = False,
    pause: float = PAUSE_SECONDS,
    observed_at: datetime | None = None,
) -> dict[str, Any]:
    observed_at = observed_at or datetime.now(timezone.utc)
    store = ObjectStore(data_lake_uri)
    if dry_run:
        preview = _validate_snapshot(collect(fetch, day, pause=pause), day)
        return {
            "status": "dry-run",
            "view_date": day.isoformat(),
            "records": len(preview),
        }
    marker = _marker_key(day)
    try:
        done = json.loads(store.get_bytes(marker))
        if (
            not isinstance(done, dict)
            or not isinstance(done.get("manifest_key"), str)
            or not _count(done.get("records"))
        ):
            raise WikimediaError("invalid ranking marker")
    except ObjectNotFound:
        done = None

    snapshot = _snapshot_key(day)
    rows: list[dict[str, Any]] | None
    try:
        rows = _validate_snapshot(json.loads(store.get_bytes(snapshot)), day)
    except ObjectNotFound:
        rows = None

    if done is not None:
        # Older committed days predate the snapshot file. Their immutable JSONL landing
        # can supply the original rows, keeping this path read-only and independent of the API.
        result = done
    else:
        if rows is None:
            rows = _validate_snapshot(collect(fetch, day, pause=pause), day)
            store.put_bytes(
                snapshot,
                canonical_json(rows).encode("utf-8"),
                content_type="application/json",
            )
        result = ingest_records(
            rows,
            source=SOURCE,
            domain=DOMAIN,
            dataset=DATASET,
            data_lake_uri=data_lake_uri,
            source_record_id_field="id",
            event_time_field="view_date",
            metadata={"provider": SOURCE, "licence": "CC0-1.0"},
            privacy_class="public",
            retention_class="operational",
        )

    verified = verify_public_batch(
        store,
        result,
        rows,
        source=SOURCE,
        domain=DOMAIN,
        dataset=DATASET,
        event_time_field="view_date",
    )
    if rows is None:
        _validate_snapshot(verified, day)
    records = len(verified)
    if done is not None:
        if done["records"] != records:
            raise WikimediaError("ranking marker record count does not match")
    else:
        store.put_bytes(
            marker,
            canonical_json(
                {"manifest_key": result["manifest_key"], "records": records}
            ).encode("utf-8"),
            content_type="application/json",
        )
    return {
        "status": "exists" if done is not None else "captured",
        "view_date": day.isoformat(),
        "records": records,
        "new": done is None and not result["manifest_existed"],
        "manifest_key": result["manifest_key"],
        "bronze_snapshot": {
            "observed_at": observed_at.astimezone(timezone.utc)
            .isoformat(timespec="seconds")
            .replace("+00:00", "Z"),
            "snapshot_date": day.isoformat(),
            "datasets": {DATASET: records},
        },
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--data-lake-uri",
        default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", DEFAULT_LAKE_URI),
    )
    parser.add_argument(
        "--require-cloud",
        action="store_true",
        help="fail unless the lake URI is s3:// (scheduled runs must never fall back to a local path)",
    )
    parser.add_argument(
        "--date", help=f"YYYY-MM-DD; defaults to {LAG_DAYS} days ago (UTC)"
    )
    parser.add_argument("--dry-run", action="store_true")
    return parser


def main(
    argv: list[str] | None = None,
    fetch: Fetch | None = None,
    pause: float = PAUSE_SECONDS,
) -> int:
    args = build_parser().parse_args(argv)
    uri = (args.data_lake_uri or "").strip()
    if not uri or (args.require_cloud and not uri.startswith("s3://")):
        print(json.dumps({"status": "error", "error": "LakeUriNotConfigured"}))
        return 2
    try:
        observed_at = datetime.now(timezone.utc)
        day = (
            datetime.strptime(args.date, "%Y-%m-%d").date()
            if args.date
            else observed_at.date() - timedelta(days=LAG_DAYS)
        )
        report = capture(
            fetch or http_fetch(),
            uri,
            day=day,
            dry_run=args.dry_run,
            pause=pause,
            observed_at=observed_at,
        )
    except Exception as exc:  # noqa: BLE001 — public log: the exception type only
        print(json.dumps({"status": "error", "error": type(exc).__name__}))
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
