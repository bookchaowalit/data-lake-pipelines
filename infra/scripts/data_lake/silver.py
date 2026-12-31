#!/usr/bin/env python3
"""Deterministic Bronze → Silver transformation for the lake-first pilots.

This module keeps the physical interchange format as Parquet and makes the
first domain schema explicit for ``book-job-data``. It reads Bronze only,
deduplicates by the stable source record identity, validates required job
fields, writes an immutable Silver part, and records input lineage in a
Silver manifest. No CSV, API, or external consumer is touched here.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS_DIR = ROOT / "infra" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from data_lake.product_adapter import (  # noqa: E402
    LakeProductContract,
    default_data_lake_uri,
    is_remote_lake_uri,
    parse_payload_json,
    read_bronze_rows,
    resolve_lake_root,
    select_latest_bronze_rows,
)
from data_lake.query import query_parquet  # noqa: E402
from data_lake.storage import ObjectStore, PutResult, StorageConflict  # noqa: E402


SILVER_SCHEMA_VERSION = "1"
JOB_SILVER_PRODUCT_SCHEMA = "job.silver.v2"
JOB_TRANSFORM_VERSION = "job-postings-silver.v2"
CRYPTO_SILVER_PRODUCT_SCHEMA = "crypto.silver.v1"
CRYPTO_TRANSFORM_VERSION = "crypto-prices-silver.v1"
STOCK_SILVER_PRODUCT_SCHEMA = "stock.silver.v1"
STOCK_TRANSFORM_VERSION = "stock-prices-silver.v1"
FX_SILVER_PRODUCT_SCHEMA = "fx.silver.v1"
FX_TRANSFORM_VERSION = "fx-rates-silver.v1"
CRYPTO_OHLCV_SILVER_PRODUCT_SCHEMA = "crypto-ohlcv.silver.v1"
CRYPTO_OHLCV_TRANSFORM_VERSION = "crypto-ohlcv-silver.v1"
CRYPTO_FUNDING_SILVER_PRODUCT_SCHEMA = "crypto-funding.silver.v1"
CRYPTO_FUNDING_TRANSFORM_VERSION = "crypto-funding-silver.v1"
COMMON_SILVER_COLUMNS = (
    "record_id",
    "source",
    "source_record_id",
    "domain",
    "dataset",
    "silver_schema_version",
    "received_at",
    "event_time",
    "raw_object_key",
    "raw_sha256",
    "bronze_ingest_run_id",
    "silver_run_id",
    "privacy_class",
    "retention_class",
    "payload_json",
    "quality_status",
    "quality_errors",
)
JOB_SILVER_COLUMNS = COMMON_SILVER_COLUMNS + (
    "provider",
    "title",
    "company",
    "canonical_url",
    "location",
    "salary_text",
    "posted_at",
    "board",
    "tags",
    "keyword",
)
CRYPTO_SILVER_COLUMNS = COMMON_SILVER_COLUMNS + (
    "coin_id",
    "currency",
    "price",
    "change_24h_pct",
    "volume_24h",
    "market_cap",
    "last_updated_at",
)
STOCK_SILVER_COLUMNS = COMMON_SILVER_COLUMNS + (
    "symbol",
    "price",
    "prev_close",
    "change",
    "change_pct",
    "currency",
    "exchange",
    "quote_timestamp",
)
FX_SILVER_COLUMNS = COMMON_SILVER_COLUMNS + (
    "base_currency",
    "quote_currency",
    "rate",
    "inverse_rate",
    "rate_date",
    "trend_7d",
    "trend_change_pct",
)
CRYPTO_OHLCV_SILVER_COLUMNS = COMMON_SILVER_COLUMNS + (
    "venue",
    "symbol",
    "interval",
    "open_time_ms",
    "close_time_ms",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume",
    "trades",
)
CRYPTO_FUNDING_SILVER_COLUMNS = COMMON_SILVER_COLUMNS + (
    "venue",
    "symbol",
    "funding_time_ms",
    "funding_rate",
    "mark_price",
)
NEWS_SILVER_COLUMNS = COMMON_SILVER_COLUMNS + (
    "publisher",
    "article_id",
    "headline",
    "canonical_url",
    "published_at",
    "section",
    "author",
    "feed_url",
    "image_url",
)
# e-GP signed contracts (docs/specs/gov-procurement.md, Silver and Gold).
EGP_SILVER_COLUMNS = COMMON_SILVER_COLUMNS + (
    "project_name",
    "project_type_name",
    "dept_name",
    "dept_sub_name",
    "purchase_method_group_name",
    "purchase_method_name",
    "announce_date",
    "transaction_date",
    "fiscal_year",
    "project_money",
    "price_build",
    "sum_price_agree",
    "province",
    "district",
    "subdistrict",
    "project_status",
    "lat",
    "lon",
    "contracts_json",
    "keywords_json",
)
SILVER_COLUMNS = JOB_SILVER_COLUMNS


class SilverQualityError(ValueError):
    """Raised when a row cannot satisfy the Silver domain contract."""


class SilverRuntimeUnavailable(RuntimeError):
    """Raised when the optional PyArrow writer is not installed."""


@dataclass(frozen=True)
class SilverProductContract:
    """Domain-owned Silver contract layered on the shared Bronze envelope."""

    source: str = "book-job-data"
    domain: str = "jobs"
    bronze_dataset: str = "job_postings"
    silver_dataset: str = "job_postings"
    product_schema_version: str = JOB_SILVER_PRODUCT_SCHEMA
    bronze_product_schema_version: str = "job.v1"
    bronze_schema_version: str = "1"
    silver_schema_version: str = SILVER_SCHEMA_VERSION
    transform_version: str = JOB_TRANSFORM_VERSION
    normalizer: str = "job_postings"
    required_fields: tuple[str, ...] = ("source_record_id", "title", "canonical_url")
    privacy_class: str = "internal"
    retention_class: str = "operational"
    # 0.0 keeps the transform fail-closed. A positive ratio lets invalid rows
    # go to a ``<dataset>_rejects`` Silver part as long as they stay within it.
    max_invalid_ratio: float = 0.0
    # Bronze rows whose payload ``provider`` is listed here are test captures
    # that reached a real lake; they are counted but never published.
    excluded_providers: tuple[str, ...] = ("offline_fixture",)
    # True publishes every kept Bronze row (a history view) instead of the
    # newest row per record.
    keep_all_versions: bool = False
    # Pick each record's latest version by arrival (received_at) instead of event_time first. For
    # sources whose event_time is a business date that a correction can move back (e-GP).
    latest_by_received_at: bool = False


def _pyarrow():
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise SilverRuntimeUnavailable(
            "Silver Parquet requires PyArrow; install infra/requirements-data-lake.txt"
        ) from exc
    return pa, pq


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _text(value: Any) -> str:
    return str(value or "").strip()


def _first_text(payload: dict[str, Any], *keys: str) -> str:
    for key in keys:
        value = _text(payload.get(key))
        if value:
            return value
    return ""


def _numeric_errors(value: str, field: str, *, positive: bool = False) -> list[str]:
    """Validate a numeric field without allowing NaN or infinity through."""
    if not value:
        return [f"missing {field}"]
    try:
        number = float(value)
    except ValueError:
        return [f"{field} is not numeric"]
    if not math.isfinite(number):
        return [f"{field} must be finite"]
    if positive and number <= 0:
        return [f"{field} must be positive"]
    return []


def _tag_list(value: Any) -> list[str]:
    """Return board tags as a clean list from a comma string or a JSON list."""
    items = value if isinstance(value, list) else str(value or "").split(",")
    return [tag for tag in (_text(item) for item in items) if tag]


def _canonical_url(value: str) -> str:
    """Normalize a job URL without retaining tracking/query state."""
    value = value.strip()
    if not value:
        return ""
    parsed = urlsplit(value)
    if not parsed.scheme or not parsed.netloc:
        return value.rstrip("/")
    host = parsed.netloc.lower()
    path = parsed.path.rstrip("/") or "/"
    return urlunsplit((parsed.scheme.lower(), host, path, "", ""))


TRACKING_PARAMS = ("fbclid", "gclid", "dclid", "msclkid", "mc_cid", "mc_eid", "igshid")


def _article_url(value: str) -> str:
    """Normalize a news article URL: keep the query (it can identify the article, e.g. ?p=123),
    drop only tracking parameters and the fragment."""
    value = value.strip()
    if not value:
        return ""
    parsed = urlsplit(value)
    if not parsed.scheme or not parsed.netloc:
        return value.rstrip("/")
    query = [
        (key, val)
        for key, val in parse_qsl(parsed.query, keep_blank_values=True)
        if not key.lower().startswith("utm_") and key.lower() not in TRACKING_PARAMS
    ]
    path = parsed.path if parsed.path == "/" else parsed.path.rstrip("/") or "/"
    return urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), path, urlencode(query), ""))


def _safe_component(value: str) -> str:
    result = re.sub(r"[^A-Za-z0-9_-]+", "-", value.strip().lower()).strip("-._")
    return result or "unknown"


def _event_partition(rows: list[dict[str, Any]]) -> str:
    dates = {
        _text(row.get("event_time"))[:10]
        for row in rows
        if _text(row.get("event_time"))[:10]
    }
    if len(dates) == 1 and next(iter(dates)).count("-") == 2:
        return next(iter(dates))
    return "mixed"


def _common_silver_fields(
    row: dict[str, Any],
    *,
    silver_run_id: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    return {
        "record_id": _text(row.get("source_record_id")) or "hash:" + hashlib.sha256(
            _canonical_json(payload).encode("utf-8")
        ).hexdigest()[:20],
        "source": _text(row.get("source")),
        "source_record_id": _text(row.get("source_record_id")) or _text(payload.get("id")),
        "domain": _text(row.get("domain")),
        "dataset": _text(row.get("dataset")),
        "silver_schema_version": SILVER_SCHEMA_VERSION,
        "received_at": _text(row.get("received_at")),
        "event_time": _text(row.get("event_time")),
        "raw_object_key": _text(row.get("raw_object_key")),
        "raw_sha256": _text(row.get("raw_sha256")),
        "bronze_ingest_run_id": _text(row.get("ingest_run_id")),
        "silver_run_id": silver_run_id,
        "privacy_class": _text(row.get("privacy_class")),
        "retention_class": _text(row.get("retention_class")),
        "payload_json": _canonical_json(payload),
    }


def normalize_job_row(
    row: dict[str, Any],
    *,
    silver_run_id: str,
) -> tuple[dict[str, Any], list[str]]:
    """Map one generic Bronze envelope into the job Silver schema."""
    payload = parse_payload_json(row)
    source_record_id = _text(row.get("source_record_id")) or _text(payload.get("id"))
    title = _first_text(payload, "title", "job_title", "position", "name")
    company = _first_text(payload, "company", "company_name", "employer", "vendor")
    url = _canonical_url(
        _first_text(payload, "canonical_url", "url", "source_url", "apply_url", "link")
    )
    location = _first_text(payload, "location", "city", "address")
    salary = _first_text(payload, "salary", "salary_text", "compensation")
    posted_at = _first_text(payload, "posted_at", "posted", "created_date", "date")
    provider = _first_text(payload, "provider", "board", "source")
    board = _first_text(payload, "source", "board")
    errors = []
    if not source_record_id:
        errors.append("missing source_record_id")
    if not title:
        errors.append("missing title")
    if not url:
        errors.append("missing canonical_url")
    output = {
        **_common_silver_fields(row, silver_run_id=silver_run_id, payload=payload),
        "source_record_id": source_record_id,
        "provider": provider,
        "title": title,
        "company": company,
        "canonical_url": url,
        "location": location,
        "salary_text": salary,
        "posted_at": posted_at,
        "board": board,
        "tags": _canonical_json(_tag_list(payload.get("tags"))),
        "keyword": _text(payload.get("keyword")),
        "quality_status": "invalid" if errors else "valid",
        "quality_errors": _canonical_json(errors),
    }
    return output, errors


def normalize_crypto_row(
    row: dict[str, Any],
    *,
    silver_run_id: str,
) -> tuple[dict[str, Any], list[str]]:
    """Map one generic Bronze envelope into the crypto Silver schema."""
    payload = parse_payload_json(row)
    source_record_id = _text(row.get("source_record_id")) or _text(payload.get("id"))
    coin_id = _first_text(payload, "coin_id", "id")
    currency = _first_text(payload, "currency", "vs_currency")
    price = _first_text(payload, "price")
    errors: list[str] = []
    if not source_record_id:
        errors.append("missing source_record_id")
    if not coin_id:
        errors.append("missing coin_id")
    if not currency:
        errors.append("missing currency")
    errors.extend(_numeric_errors(price, "price"))
    output = {
        **_common_silver_fields(row, silver_run_id=silver_run_id, payload=payload),
        "record_id": source_record_id or "hash:" + hashlib.sha256(
            _canonical_json(payload).encode("utf-8")
        ).hexdigest()[:20],
        "source_record_id": source_record_id,
        "coin_id": coin_id,
        "currency": currency.lower(),
        "price": price,
        "change_24h_pct": _first_text(payload, "change_24h_pct", "price_change_24h"),
        "volume_24h": _first_text(payload, "volume_24h", "usd_24h_vol"),
        "market_cap": _first_text(payload, "market_cap", "usd_market_cap"),
        "last_updated_at": _first_text(payload, "last_updated_at"),
        "quality_status": "invalid" if errors else "valid",
        "quality_errors": _canonical_json(errors),
    }
    return output, errors


def normalize_stock_row(
    row: dict[str, Any],
    *,
    silver_run_id: str,
) -> tuple[dict[str, Any], list[str]]:
    """Map one generic Bronze envelope into the stock Silver schema."""
    payload = parse_payload_json(row)
    source_record_id = _text(row.get("source_record_id")) or _text(payload.get("id"))
    symbol = _first_text(payload, "symbol", "ticker").upper()
    price = _first_text(payload, "price", "close")
    currency = _first_text(payload, "currency", "currency_code").upper()
    errors: list[str] = []
    if not source_record_id:
        errors.append("missing source_record_id")
    if not symbol:
        errors.append("missing symbol")
    errors.extend(_numeric_errors(price, "price"))
    if not currency:
        errors.append("missing currency")
    output = {
        **_common_silver_fields(row, silver_run_id=silver_run_id, payload=payload),
        "record_id": source_record_id or "hash:" + hashlib.sha256(
            _canonical_json(payload).encode("utf-8")
        ).hexdigest()[:20],
        "source_record_id": source_record_id,
        "symbol": symbol,
        "price": price,
        "prev_close": _first_text(payload, "prev_close", "previous_close"),
        "change": _first_text(payload, "change"),
        "change_pct": _first_text(payload, "change_pct", "change_percent"),
        "currency": currency,
        "exchange": _first_text(payload, "exchange", "market"),
        "quote_timestamp": _first_text(payload, "timestamp", "quote_timestamp"),
        "quality_status": "invalid" if errors else "valid",
        "quality_errors": _canonical_json(errors),
    }
    return output, errors


def normalize_fx_row(
    row: dict[str, Any],
    *,
    silver_run_id: str,
) -> tuple[dict[str, Any], list[str]]:
    """Map one generic Bronze envelope into the FX Silver schema."""
    payload = parse_payload_json(row)
    source_record_id = _text(row.get("source_record_id")) or _text(payload.get("id"))
    base_currency = _first_text(payload, "base", "base_currency").upper()
    quote_currency = _first_text(payload, "currency", "quote", "quote_currency").upper()
    rate = _first_text(payload, "rate")
    errors: list[str] = []
    if not source_record_id:
        errors.append("missing source_record_id")
    if not base_currency:
        errors.append("missing base_currency")
    if not quote_currency:
        errors.append("missing quote_currency")
    errors.extend(_numeric_errors(rate, "rate", positive=True))
    output = {
        **_common_silver_fields(row, silver_run_id=silver_run_id, payload=payload),
        "record_id": source_record_id or "hash:" + hashlib.sha256(
            _canonical_json(payload).encode("utf-8")
        ).hexdigest()[:20],
        "source_record_id": source_record_id,
        "base_currency": base_currency,
        "quote_currency": quote_currency,
        "rate": rate,
        "inverse_rate": _first_text(payload, "inverse", "inverse_rate"),
        "rate_date": _first_text(payload, "date", "rate_date"),
        "trend_7d": _first_text(payload, "trend_7d", "trend"),
        "trend_change_pct": _first_text(payload, "trend_change_pct"),
        "quality_status": "invalid" if errors else "valid",
        "quality_errors": _canonical_json(errors),
    }
    return output, errors


def _raw_text(value: Any) -> str:
    """Like ``_text`` but keeps numeric zero (e.g. ``trades=0``)."""
    return "" if value is None else str(value).strip()


def _int_errors(value: str, field: str) -> list[str]:
    if not value:
        return [f"missing {field}"]
    try:
        int(value)
    except ValueError:
        return [f"{field} is not an integer"]
    return []


def normalize_crypto_ohlcv_row(
    row: dict[str, Any],
    *,
    silver_run_id: str,
) -> tuple[dict[str, Any], list[str]]:
    """Map one closed-bar Bronze envelope into the OHLCV Silver schema."""
    payload = parse_payload_json(row)
    source_record_id = _text(row.get("source_record_id")) or _text(payload.get("id"))
    fields = {key: _raw_text(payload.get(key)) for key in (
        "venue", "symbol", "interval", "open_time_ms", "close_time_ms",
        "open", "high", "low", "close", "volume", "quote_volume", "trades",
    )}
    errors: list[str] = []
    if not source_record_id:
        errors.append("missing source_record_id")
    for key in ("venue", "symbol", "interval"):
        if not fields[key]:
            errors.append(f"missing {key}")
    errors.extend(_int_errors(fields["open_time_ms"], "open_time_ms"))
    errors.extend(_int_errors(fields["close_time_ms"], "close_time_ms"))
    for key in ("open", "high", "low", "close"):
        errors.extend(_numeric_errors(fields[key], key, positive=True))
    errors.extend(_numeric_errors(fields["volume"], "volume"))
    if not errors:
        o, h, lo, c = (float(fields[k]) for k in ("open", "high", "low", "close"))
        if h < max(o, c, lo) or lo > min(o, c):
            errors.append("high/low do not bound open/close")
        if float(fields["volume"]) < 0:
            errors.append("volume must not be negative")
        if int(fields["close_time_ms"]) <= int(fields["open_time_ms"]):
            errors.append("close_time_ms must be after open_time_ms")
    output = {
        **_common_silver_fields(row, silver_run_id=silver_run_id, payload=payload),
        "record_id": source_record_id,
        "source_record_id": source_record_id,
        **fields,
        "symbol": fields["symbol"].upper(),
        "quality_status": "invalid" if errors else "valid",
        "quality_errors": _canonical_json(errors),
    }
    return output, errors


def normalize_crypto_funding_row(
    row: dict[str, Any],
    *,
    silver_run_id: str,
) -> tuple[dict[str, Any], list[str]]:
    """Map one funding-rate Bronze envelope into the funding Silver schema."""
    payload = parse_payload_json(row)
    source_record_id = _text(row.get("source_record_id")) or _text(payload.get("id"))
    fields = {key: _raw_text(payload.get(key)) for key in (
        "venue", "symbol", "funding_time_ms", "funding_rate", "mark_price",
    )}
    errors: list[str] = []
    if not source_record_id:
        errors.append("missing source_record_id")
    if not fields["symbol"]:
        errors.append("missing symbol")
    errors.extend(_int_errors(fields["funding_time_ms"], "funding_time_ms"))
    errors.extend(_numeric_errors(fields["funding_rate"], "funding_rate"))
    output = {
        **_common_silver_fields(row, silver_run_id=silver_run_id, payload=payload),
        "record_id": source_record_id,
        "source_record_id": source_record_id,
        **fields,
        "symbol": fields["symbol"].upper(),
        "quality_status": "invalid" if errors else "valid",
        "quality_errors": _canonical_json(errors),
    }
    return output, errors


def normalize_jobs_envelope_row(
    row: dict[str, Any],
    *,
    silver_run_id: str,
) -> tuple[dict[str, Any], list[str]]:
    """Common Silver columns only: job_matches and job_leads keep their payload verbatim."""
    payload = parse_payload_json(row)
    fields = _common_silver_fields(row, silver_run_id=silver_run_id, payload=payload)
    errors = [] if fields["source_record_id"] else ["missing source_record_id"]
    output = {
        **fields,
        "quality_status": "invalid" if errors else "valid",
        "quality_errors": _canonical_json(errors),
    }
    return output, errors


def normalize_news_row(
    row: dict[str, Any],
    *,
    silver_run_id: str,
) -> tuple[dict[str, Any], list[str]]:
    """Map one news Bronze envelope into the news Silver schema (docs/specs/news-marts.md)."""
    payload = parse_payload_json(row)
    fields = _common_silver_fields(row, silver_run_id=silver_run_id, payload=payload)
    headline = _first_text(payload, "headline", "title")
    url = _article_url(_first_text(payload, "canonical_url", "url", "link"))
    published_at = _first_text(payload, "published_at", "published")
    errors = []
    if not fields["source_record_id"]:
        errors.append("missing source_record_id")
    if not headline:
        errors.append("missing headline")
    if not url:
        errors.append("missing canonical_url")
    if not published_at:
        errors.append("missing published_at")
    else:
        try:
            parsed = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
        except ValueError:
            errors.append("unparseable published_at")
        else:
            # fromisoformat takes forms DuckDB cannot cast (basic format, comma
            # fractions), so Silver stores one canonical UTC form; no offset = UTC.
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            published_at = parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    output = {
        **fields,
        "publisher": _first_text(payload, "source", "publisher"),
        "article_id": _text(payload.get("article_id")),
        "headline": headline,
        "canonical_url": url,
        "published_at": published_at,
        "section": _text(payload.get("section")),
        "author": _text(payload.get("author")),
        "feed_url": _first_text(payload, "source_feed_url", "source_url"),
        "image_url": _text(payload.get("image_url")),
        "quality_status": "invalid" if errors else "valid",
        "quality_errors": _canonical_json(errors),
    }
    return output, errors


def _number_text(value: Any) -> str | None:
    """A JSON number as text (Silver columns are strings); anything else is None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return repr(float(value)) if isinstance(value, float) else str(value)


def _fiscal_year_text(value: Any) -> str | None:
    """A Buddhist-era fiscal year sent as a number or as digit text ("2570")."""
    if isinstance(value, str) and value.strip().isdigit():
        return value.strip()
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return None


def normalize_egp_contract_row(
    row: dict[str, Any],
    *,
    silver_run_id: str,
) -> tuple[dict[str, Any], list[str]]:
    """Map one e-GP Bronze row into the egp_contracts Silver schema (docs/specs/gov-procurement.md).

    Bronze is already privacy-masked by the capture (individual winners and names in project
    names), so this only types and checks; it adds no personal data.
    """
    payload = parse_payload_json(row)
    fields = _common_silver_fields(row, silver_run_id=silver_run_id, payload=payload)
    errors = []
    if not fields["source_record_id"]:
        errors.append("missing source_record_id")
    transaction_date = _text(payload.get("transaction_date_iso"))
    if not transaction_date:
        errors.append("missing transaction_date")
    project_money = _number_text(payload.get("project_money"))
    if project_money is None:
        errors.append("project_money is not a number")
    contracts = payload.get("contracts")
    keywords = payload.get("keywords")
    output = {
        **fields,
        "project_name": _text(payload.get("project_name")),
        "project_type_name": _text(payload.get("project_type_name")),
        "dept_name": _text(payload.get("dept_name")),
        "dept_sub_name": _text(payload.get("dept_sub_name")),
        "purchase_method_group_name": _text(payload.get("purchase_method_group_name")),
        "purchase_method_name": _text(payload.get("purchase_method_name")),
        "announce_date": _text(payload.get("announce_date_iso")),
        "transaction_date": transaction_date,
        "fiscal_year": _fiscal_year_text(payload.get("fiscal_year")),
        "project_money": project_money,
        "price_build": _number_text(payload.get("price_build")),
        "sum_price_agree": _number_text(payload.get("sum_price_agree")),
        "province": _text(payload.get("province")),
        "district": _text(payload.get("district")),
        "subdistrict": _text(payload.get("subdistrict")),
        "project_status": _text(payload.get("project_status")),
        "lat": _number_text(payload.get("lat")),
        "lon": _number_text(payload.get("lon")),
        "contracts_json": _canonical_json(contracts if isinstance(contracts, list) else []),
        "keywords_json": _canonical_json(sorted(str(k) for k in keywords) if isinstance(keywords, list) else []),
        "quality_status": "invalid" if errors else "valid",
        "quality_errors": _canonical_json(errors),
    }
    return output, errors


NORMALIZERS = {
    "jobs_envelope": (normalize_jobs_envelope_row, COMMON_SILVER_COLUMNS),
    "news_articles": (normalize_news_row, NEWS_SILVER_COLUMNS),
    "crypto_ohlcv": (normalize_crypto_ohlcv_row, CRYPTO_OHLCV_SILVER_COLUMNS),
    "crypto_funding": (normalize_crypto_funding_row, CRYPTO_FUNDING_SILVER_COLUMNS),
    "egp_contracts": (normalize_egp_contract_row, EGP_SILVER_COLUMNS),
}


def _write_silver_parquet(
    rows: list[dict[str, Any]],
    destination: Path,
    *,
    columns: tuple[str, ...],
) -> None:
    pa, pq = _pyarrow()
    schema = pa.schema([(column, pa.string()) for column in columns])
    arrays = [
        pa.array([row.get(column) for row in rows], type=pa.string())
        for column in columns
    ]
    table = pa.Table.from_arrays(arrays, schema=schema)
    destination.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, destination, compression="zstd", version="2.6")


def _same_rows(stored: bytes, built: bytes) -> bool:
    """True when two Parquet files hold the same columns and the same rows in the same order."""
    pa, pq = _pyarrow()
    try:
        old, new = (pq.read_table(pa.BufferReader(data)) for data in (stored, built))
    except (pa.ArrowException, OSError):  # OSError: a damaged compressed block
        return False
    return bool(old.schema.equals(new.schema) and old.equals(new))


def _contract_as_bronze(contract: SilverProductContract) -> LakeProductContract:
    return LakeProductContract(
        source=contract.source,
        domain=contract.domain,
        product_schema_version=contract.bronze_product_schema_version,
        privacy_class=contract.privacy_class,
        retention_class=contract.retention_class,
        bronze_schema_version=contract.bronze_schema_version,
        datasets=(contract.bronze_dataset,),
    )


def read_silver_rows(
    *,
    data_lake_uri: str,
    domain: str,
    dataset: str,
    silver_schema_version: str = SILVER_SCHEMA_VERSION,
    sql: str | None = None,
) -> list[dict[str, Any]]:
    """Read Silver Parquet directly from local storage or an S3-compatible lake.

    This is intentionally path-based, just like the Bronze reader. Silver is
    an immutable Parquet projection and does not require an Iceberg catalog for
    the local/API parity pilot. The caller owns the product-specific API
    mapping and decides whether a read is diagnostic or serving traffic.
    """
    uri = default_data_lake_uri(data_lake_uri=data_lake_uri)
    prefix = (
        f"silver/domain={_safe_component(domain)}/"
        f"dataset={_safe_component(dataset)}/"
        f"schema_version={_safe_component(silver_schema_version)}/"
        "event_date="
    )
    if is_remote_lake_uri(uri):
        paths: str | list[str] = f"{uri.rstrip('/')}/{prefix}*/part-*.parquet"
    else:
        base = resolve_lake_root(uri) / prefix
        files = sorted(base.parent.glob(f"{base.name}*/part-*.parquet"))
        if not files:
            return []
        paths = [str(path) for path in files]
    statement = sql or (
        "SELECT * FROM lake_table "
        "ORDER BY event_time NULLS LAST, received_at NULLS LAST, record_id"
    )
    return query_parquet(paths, statement)


def _select_latest_by_received_at(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Latest row per source_record_id by received_at (then event_id, raw_sha256 for ties)."""

    def rank(row: dict[str, Any]) -> tuple[float, str, str]:
        raw = _text(row.get("received_at")) or ""
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            instant = parsed.timestamp()
        except ValueError:
            instant = float("-inf")
        return (instant, _text(row.get("event_id")) or "", _text(row.get("raw_sha256")) or "")

    best: dict[str, dict[str, Any]] = {}
    for row in rows:
        key = _text(row.get("source_record_id")) or ""
        if key not in best or rank(row) >= rank(best[key]):
            best[key] = row
    return [best[key] for key in sorted(best)]


def transform_bronze_to_silver(
    contract: SilverProductContract = SilverProductContract(),
    *,
    data_lake_uri: str = "",
) -> dict[str, Any]:
    """Read one Bronze dataset and publish one deterministic Silver part."""
    ratio = contract.max_invalid_ratio
    if not (isinstance(ratio, (int, float)) and math.isfinite(ratio) and 0.0 <= ratio <= 1.0):
        raise ValueError(f"max_invalid_ratio must be a finite number in [0, 1], got {ratio!r}")
    uri = default_data_lake_uri(data_lake_uri=data_lake_uri)
    bronze_contract = _contract_as_bronze(contract)
    bronze_rows = read_bronze_rows(
        bronze_contract,
        contract.bronze_dataset,
        data_lake_uri=uri,
    )
    if not bronze_rows:
        raise SilverQualityError(
            f"Bronze dataset is empty: {contract.source}/{contract.bronze_dataset}"
        )
    # Exclude before choosing the latest version per record, so a newer test
    # capture that shares an id can never hide the real row behind it.
    excluded = set(contract.excluded_providers)
    kept_rows: list[dict[str, Any]] = []
    excluded_rows: list[dict[str, Any]] = []
    for row in bronze_rows:
        is_excluded = _text(parse_payload_json(row).get("provider")) in excluded
        (excluded_rows if is_excluded else kept_rows).append(row)
    excluded_count = len(excluded_rows)
    if contract.keep_all_versions:
        # Bronze reads can return rows tied on (event_time, received_at, event_id)
        # in any order; a full canonical key keeps the run id replay-stable.
        latest_rows = sorted(
            kept_rows,
            key=lambda row: tuple(
                _text(row.get(field))
                for field in (
                    "event_time",
                    "received_at",
                    "event_id",
                    "source_record_id",
                    "ingest_run_id",
                    "raw_object_key",
                    "raw_sha256",
                    "payload_json",
                )
            ),
        )
    elif contract.latest_by_received_at:
        latest_rows = _select_latest_by_received_at(kept_rows)
    else:
        latest_rows = select_latest_bronze_rows(kept_rows) if kept_rows else []
    # The v1 manifest shape is kept byte-for-byte unless this run actually
    # quarantines or excludes, so replays of existing runs stay idempotent.
    extended_quality = bool(contract.max_invalid_ratio or excluded_count)
    if not latest_rows:
        raise SilverQualityError(
            f"No publishable Bronze rows after exclusions: {contract.source}/{contract.bronze_dataset}"
        )
    columns = (
        NORMALIZERS[contract.normalizer][1]
        if contract.normalizer in NORMALIZERS
        else CRYPTO_SILVER_COLUMNS
        if contract.normalizer == "crypto_prices"
        else STOCK_SILVER_COLUMNS
        if contract.normalizer == "stock_prices"
        else FX_SILVER_COLUMNS
        if contract.normalizer == "fx_rates"
        else JOB_SILVER_COLUMNS
    )
    fingerprint_input = [
        {
            "source_record_id": _text(row.get("source_record_id")),
            "event_time": _text(row.get("event_time")),
            "received_at": _text(row.get("received_at")),
            "payload_json": _text(row.get("payload_json")),
            "bronze_ingest_run_id": _text(row.get("ingest_run_id")),
        }
        for row in latest_rows
    ]
    fingerprint_body: dict[str, Any] = {"transform": contract.transform_version, "rows": fingerprint_input}
    if contract.keep_all_versions:
        # The manifest records the mode, so a history run must not share a run id
        # with a latest run over the same rows (absent otherwise: old ids are kept).
        fingerprint_body["keep_all_versions"] = True
    if extended_quality:
        # The manifest records the policy and the excluded rows, and objects
        # are write-once, so any change to either must get its own run id.
        fingerprint_body["policy"] = {
            "max_invalid_ratio": contract.max_invalid_ratio,
            "excluded_providers": sorted(excluded),
            "excluded_rows": sorted(
                (_text(row.get("source_record_id")), _text(row.get("raw_sha256")))
                for row in excluded_rows
            ),
        }
    fingerprint = hashlib.sha256(_canonical_json(fingerprint_body).encode("utf-8")).hexdigest()
    silver_run_id = f"silver-{fingerprint[:24]}"
    normalized: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for row in latest_rows:
        if contract.normalizer in NORMALIZERS:
            item, row_errors = NORMALIZERS[contract.normalizer][0](row, silver_run_id=silver_run_id)
        elif contract.normalizer == "crypto_prices":
            item, row_errors = normalize_crypto_row(row, silver_run_id=silver_run_id)
        elif contract.normalizer == "job_postings":
            item, row_errors = normalize_job_row(row, silver_run_id=silver_run_id)
        elif contract.normalizer == "stock_prices":
            item, row_errors = normalize_stock_row(row, silver_run_id=silver_run_id)
        elif contract.normalizer == "fx_rates":
            item, row_errors = normalize_fx_row(row, silver_run_id=silver_run_id)
        else:
            raise ValueError(f"unsupported Silver normalizer: {contract.normalizer}")
        (rejected if row_errors else normalized).append(item)
        if row_errors:
            errors.append({
                "source_record_id": _text(row.get("source_record_id")),
                "errors": row_errors,
            })
    def sort_key(item: dict[str, Any]) -> tuple[str, str, str]:
        return (item["record_id"], item["event_time"], item["source_record_id"])

    normalized.sort(key=sort_key)
    rejected.sort(key=sort_key)
    invalid_ratio = len(errors) / len(latest_rows)
    if errors and (invalid_ratio > contract.max_invalid_ratio or not normalized):
        raise SilverQualityError(
            "Silver quality gate failed: "
            + _canonical_json({
                "invalid_ratio": round(invalid_ratio, 6),
                "max_invalid_ratio": contract.max_invalid_ratio,
                "invalid_rows": errors,
            })
        )

    store = ObjectStore(uri)
    partition = _event_partition(normalized)
    silver_key = (
        f"silver/domain={_safe_component(contract.domain)}/"
        f"dataset={_safe_component(contract.silver_dataset)}/"
        f"schema_version={_safe_component(contract.silver_schema_version)}/"
        f"event_date={partition}/part-{silver_run_id}.parquet"
    )
    def put_part(key: str, rows: list[dict[str, Any]]):
        with tempfile.TemporaryDirectory(prefix="solo-empire-silver-") as temp_dir:
            parquet_path = Path(temp_dir) / "part.parquet"
            _write_silver_parquet(rows, parquet_path, columns=columns)
            parquet_bytes = parquet_path.read_bytes()
        try:
            result = store.put_bytes(key, parquet_bytes, content_type="application/vnd.apache.parquet")
        except StorageConflict:
            # PyArrow writes its own version into every file, so after an upgrade the same rows give
            # other bytes. The part that is there stays, and the manifest names it as it is.
            stored = store.get_bytes(key)
            if not _same_rows(stored, parquet_bytes):
                raise
            return PutResult(key=key, existed=True, sha256=hashlib.sha256(stored).hexdigest()), len(stored)
        return result, len(parquet_bytes)

    rejects_result = None
    rejects_key = ""
    rejects_bytes = 0
    if rejected:
        rejects_key = (
            f"silver/domain={_safe_component(contract.domain)}/"
            f"dataset={_safe_component(contract.silver_dataset + '_rejects')}/"
            f"schema_version={_safe_component(contract.silver_schema_version)}/"
            f"event_date={_event_partition(rejected)}/part-{silver_run_id}.parquet"
        )
        rejects_result, rejects_bytes = put_part(rejects_key, rejected)
    silver_result, silver_bytes = put_part(silver_key, normalized)
    raw_keys = sorted({_text(row.get("raw_object_key")) for row in latest_rows if _text(row.get("raw_object_key"))})
    ingest_runs = sorted({_text(row.get("ingest_run_id")) for row in latest_rows if _text(row.get("ingest_run_id"))})
    manifest: dict[str, Any] = {
        "manifest_version": "1",
        "layer": "silver",
        "source": contract.source,
        "domain": contract.domain,
        "dataset": contract.silver_dataset,
        "schema_version": contract.silver_schema_version,
        "product_schema_version": contract.product_schema_version,
        "transform_version": contract.transform_version,
        "silver_run_id": silver_run_id,
        "input": {
            "layer": "bronze",
            "dataset": contract.bronze_dataset,
            "schema_version": contract.bronze_schema_version,
            "ingest_run_ids": ingest_runs,
            "raw_object_keys": raw_keys,
            "record_count": len(bronze_rows),
            "deduplicated_record_count": len(latest_rows),
        },
        "quality": {
            "status": "passed_with_rejects" if rejected else "passed",
            "invalid_count": len(rejected),
            "duplicate_count": len(kept_rows) - len(latest_rows),
            "output_record_count": len(normalized),
            "required_fields": list(contract.required_fields),
        },
        "silver": {
            "key": silver_key,
            "sha256": silver_result.sha256,
            "bytes": silver_bytes,
            "columns": list(columns),
        },
        "privacy_class": contract.privacy_class,
        "retention_class": contract.retention_class,
    }
    if extended_quality:
        manifest["quality"].update({
            "invalid_ratio": round(invalid_ratio, 6),
            "max_invalid_ratio": contract.max_invalid_ratio,
            "excluded_count": excluded_count,
            "excluded_providers": sorted(excluded),
        })
    if contract.keep_all_versions:
        manifest["quality"]["keep_all_versions"] = True
    if rejects_result:
        manifest["rejects"] = {
            "key": rejects_key,
            "sha256": rejects_result.sha256,
            "bytes": rejects_bytes,
            "record_count": len(rejected),
        }
    manifest_key = (
        f"control/manifests/silver/source={_safe_component(contract.source)}/"
        f"dataset={_safe_component(contract.silver_dataset)}/"
        f"transform_id={silver_run_id}.json"
    )
    manifest_result = store.put_bytes(
        manifest_key,
        (_canonical_json(manifest) + "\n").encode("utf-8"),
        content_type="application/json",
    )
    return {
        "status": "success",
        "layer": "silver",
        "data_lake": store.describe(),
        "silver_run_id": silver_run_id,
        "silver_key": silver_result.key,
        "manifest_key": manifest_result.key,
        "record_count": len(normalized),
        "input_record_count": len(bronze_rows),
        "duplicate_count": len(kept_rows) - len(latest_rows),
        "rejects_key": rejects_result.key if rejects_result else "",
        "rejects_existed": bool(rejects_result and rejects_result.existed),
        "silver_existed": silver_result.existed,
        "manifest_existed": manifest_result.existed,
        "quality": manifest["quality"],
        "lineage": manifest["input"],
        "csv_projection": "not-written",
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", ""))
    parser.add_argument("--source", default="book-job-data")
    parser.add_argument("--domain", default="jobs")
    parser.add_argument("--bronze-dataset", default="job_postings")
    parser.add_argument("--silver-dataset", default="job_postings")
    parser.add_argument("--bronze-product-schema", default="job.v1")
    parser.add_argument("--silver-product-schema", default=JOB_SILVER_PRODUCT_SCHEMA)
    parser.add_argument("--transform-version", default=JOB_TRANSFORM_VERSION)
    parser.add_argument(
        "--normalizer",
        choices=("job_postings", "crypto_prices", "stock_prices", "fx_rates", *NORMALIZERS),
        default="job_postings",
    )
    parser.add_argument("--privacy-class", default="internal")
    parser.add_argument("--retention-class", default="operational")
    parser.add_argument(
        "--max-invalid-ratio",
        type=float,
        default=0.0,
        help="Quarantine invalid rows up to this share of input (default 0: fail closed)",
    )
    parser.add_argument("--json", action="store_true", dest="as_json")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    contract = SilverProductContract(
        source=args.source,
        domain=args.domain,
        bronze_dataset=args.bronze_dataset,
        silver_dataset=args.silver_dataset,
        product_schema_version=args.silver_product_schema,
        bronze_product_schema_version=args.bronze_product_schema,
        transform_version=args.transform_version,
        normalizer=args.normalizer,
        privacy_class=args.privacy_class,
        retention_class=args.retention_class,
        max_invalid_ratio=args.max_invalid_ratio,
        required_fields=(
            ("source_record_id", "coin_id", "currency", "price")
            if args.normalizer == "crypto_prices"
            else ("source_record_id", "symbol", "price", "currency")
            if args.normalizer == "stock_prices"
            else ("source_record_id", "base_currency", "quote_currency", "rate")
            if args.normalizer == "fx_rates"
            else ("source_record_id", "symbol", "interval", "open_time_ms", "open", "high", "low", "close")
            if args.normalizer == "crypto_ohlcv"
            else ("source_record_id", "symbol", "funding_time_ms", "funding_rate")
            if args.normalizer == "crypto_funding"
            else ("source_record_id", "title", "canonical_url")
        ),
    )
    try:
        result = transform_bronze_to_silver(contract, data_lake_uri=args.data_lake_uri)
    except Exception as exc:  # noqa: BLE001 - concise fail-closed CLI boundary
        payload = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"}
        if args.as_json:
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        else:
            print(f"Silver transform: FAILED — {payload['error']}", file=sys.stderr)
        return 2
    if args.as_json:
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    else:
        print("Silver transform: SUCCESS")
        print(f"  dataset: {args.source}/{args.silver_dataset}")
        print(f"  records: {result['record_count']}")
        print(f"  duplicate Bronze rows: {result['duplicate_count']}")
        if result["rejects_key"]:
            print(f"  rejects: {result['quality']['invalid_count']} → {result['rejects_key']}")
        print(f"  Silver: {result['silver_key']}")
        print(f"  manifest: {result['manifest_key']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
