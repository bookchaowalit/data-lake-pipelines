#!/usr/bin/env python3
"""Daily snapshot of Hugging Face trending models, datasets and spaces into Bronze.

Spec: docs/specs/hf-trending.md. Public Hub API, no token (robots.txt allows all; the
anonymous limit is 500 requests per 5 minutes, a run makes 3). One Bronze dataset per
kind under ``domain=market-intelligence``, ``source=huggingface``. Free-text fields
(descriptions, card data) are dropped. A record id is ``<repo id>@<snapshot date>`` so
every day is its own snapshot, and a same-day re-run with unchanged numbers writes nothing.
Only counts and object keys are printed, because the workflow log is public.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "infra" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake.ingest import canonical_json, ingest_records  # noqa: E402
from data_lake.storage import ObjectStore, StorageError  # noqa: E402

SOURCE = "huggingface"
DOMAIN = "market-intelligence"
API = "https://huggingface.co/api"
KINDS = ("models", "datasets", "spaces")
LIMIT = 100
MAX_TAGS = 20
TIMEOUT_SECONDS = 30
DEFAULT_LAKE_URI = str(ROOT / "data" / "lake")

Fetch = Callable[[str], Any]


class HubError(RuntimeError):
    """The Hub API answered with an error or an unexpected shape."""


class BronzeVerificationError(RuntimeError):
    """The committed Bronze snapshot does not match this capture."""


def http_fetch() -> Fetch:
    headers = {
        "Accept": "application/json",
        "User-Agent": "data-lake-pipelines-hf-trending",
    }

    def fetch(url: str) -> Any:
        # Only the fixed https API host: no file:// or other scheme can reach urlopen.
        if not url.startswith(API + "/"):
            raise HubError("URL outside the Hugging Face API host")
        request = urllib.request.Request(
            url, headers=headers
        )  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise HubError(f"HTTP {exc.code}") from None
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            raise HubError(type(exc).__name__) from None

    return fetch


def _row(
    kind: str, item: dict[str, Any], rank: int, snapshot_date: str
) -> dict[str, Any]:
    repo_id = item.get("id")
    if repo_id is None or repo_id == "":
        repo_id = item.get("modelId")
    if (
        not isinstance(repo_id, str)
        or not repo_id
        or any(char.isspace() for char in repo_id)
    ):
        raise HubError("item without a valid repository id")
    for field in (
        "author",
        "pipeline_tag",
        "library_name",
        "sdk",
        "createdAt",
        "lastModified",
    ):
        value = item.get(field)
        if value is not None and not isinstance(value, str):
            raise HubError(f"invalid {field}")
    for field in ("trendingScore", "likes", "downloads"):
        number = item.get(field)
        if number is not None and not (
            type(number) is int or (type(number) is float and math.isfinite(number))
        ):
            raise HubError(f"invalid {field}")
    tags = item.get("tags")
    if tags is not None and (
        not isinstance(tags, list) or not all(isinstance(tag, str) for tag in tags)
    ):
        raise HubError("invalid tags")
    gated = item.get("gated")
    if gated is not None and not isinstance(gated, (bool, str)):
        raise HubError("invalid gated")
    return {
        "id": f"{kind.rstrip('s')}:{repo_id}@{snapshot_date}",
        "repo_id": repo_id,
        "kind": kind.rstrip("s"),
        "author": item.get("author") or repo_id.split("/")[0],
        "rank": rank,
        "snapshot_date": snapshot_date,
        "trending_score": item.get("trendingScore"),
        "likes": item.get("likes"),
        "downloads": item.get("downloads"),
        "pipeline_tag": item.get("pipeline_tag"),
        "library_name": item.get("library_name"),
        "sdk": item.get("sdk"),
        "gated": gated,
        "tags": (tags or [])[:MAX_TAGS],
        "created_at": item.get("createdAt"),
        "last_modified": item.get("lastModified"),
    }


def collect(fetch: Fetch, snapshot_date: str) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for kind in KINDS:
        body = fetch(f"{API}/{kind}?sort=trendingScore&limit={LIMIT}")
        if not isinstance(body, list) or len(body) > LIMIT:
            raise HubError(f"expected a JSON list of at most {LIMIT} items")
        items = []
        for item in body:
            if not isinstance(item, dict) or (
                "private" in item and not isinstance(item["private"], bool)
            ):
                raise HubError(f"malformed {kind} item")
            if not item.get("private"):
                items.append(item)
        if not items:
            # The top-100 list is never empty; an empty answer is an outage, not a quiet day.
            raise HubError(f"empty {kind} list")
        rows = [
            _row(kind, item, rank, snapshot_date)
            for rank, item in enumerate(items, start=1)
        ]
        if len({row["id"] for row in rows}) != len(rows):
            raise HubError(f"duplicate {kind} repository id")
        out[f"hf_trending_{kind}"] = rows
    return out


def verify_snapshot(
    store: ObjectStore,
    result: dict[str, Any],
    dataset: str,
    day: str,
    rows: list[dict[str, Any]],
) -> None:
    """Read the commit marker and part, and verify the public snapshot's grain."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    try:
        manifest = json.loads(store.get_bytes(result["manifest_key"]))
        if not isinstance(manifest, dict):
            raise BronzeVerificationError("manifest root must be an object")
        expected = {
            "source": SOURCE,
            "domain": DOMAIN,
            "dataset": dataset,
            "privacy_class": "public",
        }
        if manifest.get("manifest_version") != "1" or any(
            manifest.get(key) != value for key, value in expected.items()
        ):
            raise BronzeVerificationError("manifest dataset does not match")
        count = manifest.get("record_count")
        if type(count) is not int or count != len(rows):
            raise BronzeVerificationError("manifest record count does not match")
        part = manifest.get("bronze")
        if not isinstance(part, dict) or part.get("key") != result["bronze_key"]:
            raise BronzeVerificationError(
                "manifest does not name the committed Bronze part"
            )
        body = store.get_bytes(result["bronze_key"])
        size = part.get("bytes")
        if (
            type(size) is not int
            or size != len(body)
            or part.get("sha256") != hashlib.sha256(body).hexdigest()
        ):
            raise BronzeVerificationError(
                "Bronze part does not match manifest bytes and checksum"
            )

        columns = {key: {value} for key, value in expected.items()}
        table = pq.ParquetFile(io.BytesIO(body)).read(
            columns=[*columns, "event_time", "source_record_id", "payload_json"]
        )
        if table.num_rows != count or any(
            set(table[key].to_pylist()) != values for key, values in columns.items()
        ):
            raise BronzeVerificationError("Bronze rows do not match manifest")
        if set(table["event_time"].to_pylist()) != {day}:
            raise BronzeVerificationError("Bronze snapshot date does not match")
        committed_records = set(
            zip(
                table["source_record_id"].to_pylist(),
                table["payload_json"].to_pylist(),
                strict=True,
            )
        )
        if committed_records != {(row["id"], canonical_json(row)) for row in rows}:
            raise BronzeVerificationError(
                "Bronze record identities or payloads do not match"
            )
    except (StorageError, OSError, ValueError, KeyError, pa.ArrowException) as exc:
        raise BronzeVerificationError(
            "could not verify committed Bronze snapshot"
        ) from exc


def capture(
    fetch: Fetch,
    data_lake_uri: str,
    *,
    snapshot_date: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    day = snapshot_date or datetime.now(timezone.utc).date().isoformat()
    records = collect(fetch, day)
    if dry_run:
        return {
            "status": "dry-run",
            "snapshot_date": day,
            "datasets": {k: {"records": len(v)} for k, v in records.items()},
        }
    store = ObjectStore(data_lake_uri)
    results: dict[str, Any] = {}
    for dataset, rows in records.items():
        result = ingest_records(
            rows,
            source=SOURCE,
            domain=DOMAIN,
            dataset=dataset,
            data_lake_uri=data_lake_uri,
            source_record_id_field="id",
            event_time_field="snapshot_date",
            metadata={"provider": SOURCE},
            privacy_class="public",
            retention_class="operational",
        )
        verify_snapshot(store, result, dataset, day, rows)
        results[dataset] = {
            "records": len(rows),
            "new": not result["manifest_existed"],
            "manifest_key": result["manifest_key"],
            "verified_snapshot_date": day,
        }
    return {"status": "captured", "snapshot_date": day, "datasets": results}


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
    parser.add_argument("--snapshot-date", help="YYYY-MM-DD; defaults to today (UTC)")
    parser.add_argument("--dry-run", action="store_true")
    return parser


def main(argv: list[str] | None = None, fetch: Fetch | None = None) -> int:
    args = build_parser().parse_args(argv)
    uri = (args.data_lake_uri or "").strip()
    if not uri or (args.require_cloud and not uri.startswith("s3://")):
        print(json.dumps({"status": "error", "error": "LakeUriNotConfigured"}))
        return 2
    try:
        if args.snapshot_date:
            datetime.strptime(args.snapshot_date, "%Y-%m-%d")
        report = capture(
            fetch or http_fetch(),
            uri,
            snapshot_date=args.snapshot_date,
            dry_run=args.dry_run,
        )
    except Exception as exc:  # noqa: BLE001 — public log: the exception type only
        print(json.dumps({"status": "error", "error": type(exc).__name__}))
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
