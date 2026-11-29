#!/usr/bin/env python3
"""News Gold → the Agency CRM's Radar news brief (sales-crm SPEC-006).

Loads one news Gold manifest through ``news_bi_snapshot.build_bi_snapshot`` (every part's sha256 checked),
takes ``news_latest_articles`` (headline and link only, never article text) and POSTs it in batches to
``CRM_NEWS_INGEST_URL`` with ``CRM_NEWS_INGEST_TOKEN``. That token opens only this one CRM route; the CRM keeps
just the headlines that name a company on its Radar. Public repository: the output is counts only.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import urllib.request
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS_DIR = ROOT / "infra" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from data_lake.news_bi_snapshot import build_bi_snapshot  # noqa: E402

BATCH = 40  # the CRM takes at most 100 per request and 64 KiB per body; Thai headlines are ~3 bytes a character
TIMEOUT_SECONDS = 30

Post = Callable[[str, str, dict[str, Any]], dict[str, Any]]


def articles_from_snapshot(path: Path) -> list[dict[str, str]]:
    """``news_latest_articles`` rows as the CRM's ingest body items (UTC ISO 8601 ``published_at``)."""
    import duckdb  # type: ignore

    con = duckdb.connect(str(path), read_only=True)
    try:
        rows = con.execute(
            """select publisher, section, headline, canonical_url,
                      strftime(published_at, '%Y-%m-%dT%H:%M:%SZ') as published_at
               from news_latest_articles order by publisher, rank"""
        ).fetchall()
    finally:
        con.close()
    articles = []
    for publisher, section, headline, url, published_at in rows:
        item = {"publisher": publisher, "headline": headline, "canonical_url": url, "published_at": published_at}
        if section and section != "unspecified":
            item["section"] = section
        articles.append(item)
    return articles


def http_post(url: str, token: str, body: dict[str, Any]) -> dict[str, Any]:
    request = urllib.request.Request(
        url, data=json.dumps(body, ensure_ascii=False).encode("utf-8"), method="POST",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json; charset=utf-8"})
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310 - https URL from a secret
        return json.loads(response.read() or b"{}")


def push(articles: list[dict[str, str]], url: str, token: str, *, post: Post | None = None) -> dict[str, int]:
    """Send every article in batches; sum the CRM's counts (it answers counts, never headlines)."""
    if not url.startswith("https://"):
        raise ValueError("CRM_NEWS_INGEST_URL must be https")
    post = post or http_post
    totals = {"batches": 0, "received": 0, "stored": 0}
    for start in range(0, len(articles), BATCH):
        answer = post(url, token, {"articles": articles[start:start + BATCH]})
        totals["batches"] += 1
        totals["received"] += int(answer.get("received") or 0)
        totals["stored"] += int(answer.get("stored") or 0)
    return totals


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-key", required=True)
    parser.add_argument("--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", ""))
    args = parser.parse_args()
    url = os.environ.get("CRM_NEWS_INGEST_URL", "").strip()
    token = os.environ.get("CRM_NEWS_INGEST_TOKEN", "").strip()
    if not url or not token:
        print(json.dumps({"status": "skipped", "reason": "CRM_NEWS_INGEST_URL or CRM_NEWS_INGEST_TOKEN not set"}))
        return 0
    try:
        with tempfile.TemporaryDirectory(prefix="solo-empire-news-crm-") as temp_dir:
            snapshot = Path(temp_dir) / "news.duckdb"
            build_bi_snapshot(args.manifest_key, snapshot, data_lake_uri=args.data_lake_uri)
            articles = articles_from_snapshot(snapshot)
        totals = push(articles, url, token)
    except Exception as exc:  # noqa: BLE001 - concise fail-closed CLI boundary (public log: type only)
        print(json.dumps({"status": "failed", "error": type(exc).__name__}))
        return 2
    print(json.dumps({"status": "success", "articles": len(articles), **totals}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
