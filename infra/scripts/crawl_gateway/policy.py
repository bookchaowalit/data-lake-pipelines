"""Fixed crawl policy (SPEC-001 v2 R2-R5). These values are not configurable per lane on purpose.

The gateway identifies itself honestly and stops on any sign that the site does not want us.
There is no code path that changes identity, address or headers to get past a block.
"""

from __future__ import annotations

import math
import re
from datetime import timezone
from email.utils import parsedate_to_datetime
from urllib.parse import unquote, urljoin, urlsplit

import httpx

CRAWLER_VERSION = "0.1"
ROBOTS_AGENT = "bookchaowalit-crawler"
USER_AGENT = f"{ROBOTS_AGENT}/{CRAWLER_VERSION} (+https://bookchaowalit.com/crawler)"

T2_MIN_INTERVAL_SECONDS = 2.0
T1_MIN_INTERVAL_SECONDS = 1.0
REQUEST_TIMEOUT_SECONDS = 20.0
ROBOTS_TTL_SECONDS = 24 * 3600
RETRY_AFTER_FLOOR_SECONDS = 60.0
RETRY_AFTER_CEILING_SECONDS = 3600.0

# Statuses that mean "you are not allowed here": stop the lane (R4).
BLOCK_STATUSES = frozenset({401, 403, 407, 451})

# Markers of CAPTCHA or bot-challenge pages. Seeing one means the site is asking us to prove we
# are human: we stop instead (R4). Matched case-insensitively in the first 64 KiB of the body.
CHALLENGE_MARKERS = (
    "captcha",
    "cf-chl",
    "challenge-platform",
    "g-recaptcha",
    "h-captcha",
    "px-captcha",
    "datadome",
)
_BODY_SCAN_BYTES = 64 * 1024

_LOGIN_PATH = re.compile(
    r"/(login|log-in|signin|sign-in|sign_in|auth|account/login|member/login)(/|$|\?)",
    re.I,
)

# Only these caller headers survive on a T2 request (R2, AC8). Identity, cookies, credentials and
# forwarding headers are always dropped.
T2_HEADER_ALLOWLIST = frozenset(
    {"accept", "accept-language", "if-none-match", "if-modified-since"}
)


def filter_headers(headers: dict[str, str] | None) -> dict[str, str]:
    kept = {
        k: v for k, v in (headers or {}).items() if k.lower() in T2_HEADER_ALLOWLIST
    }
    kept["User-Agent"] = USER_AGENT
    return kept


def detect_block(response: httpx.Response, *, scan_body: bool = True) -> str | None:
    """Return a reason code when the response is a block signal, else None."""
    code = response.status_code
    if code in BLOCK_STATUSES:
        return f"http_{code}"
    if 300 <= code < 400:
        location = response.headers.get("location", "")
        try:
            base = str(response.request.url)
        except RuntimeError:  # a response built without a request
            base = "https://invalid/"
        resolved = urljoin(base, location)
        if _LOGIN_PATH.search(urlsplit(resolved).path + "?"):
            return "login_redirect"
    if not scan_body:  # API JSON: product titles may contain the word "captcha"
        return None
    body = response.content[:_BODY_SCAN_BYTES].decode("utf-8", errors="ignore").lower()
    if any(marker in body for marker in CHALLENGE_MARKERS):
        return "challenge_page"
    return None


def retry_after_seconds(response: httpx.Response, *, now: float) -> float:
    """Seconds to wait for a 429: delta-seconds or HTTP-date, never under the floor."""
    raw = response.headers.get("retry-after", "").strip()
    value = RETRY_AFTER_FLOOR_SECONDS
    try:
        value = float(raw)
    except ValueError:
        try:
            when = parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            when = None
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            value = when.timestamp() - now
    if not math.isfinite(value):
        value = RETRY_AFTER_CEILING_SECONDS + 1
    return max(RETRY_AFTER_FLOOR_SECONDS, value)


# Assets are never fetched unless a packet sets allow_assets (R5).
ASSET_EXTENSIONS = frozenset(
    {
        ".js", ".mjs", ".css", ".png", ".jpg", ".jpeg", ".gif", ".webp", ".avif", ".svg", ".ico",
        ".woff", ".woff2", ".ttf", ".otf", ".eot", ".mp4", ".webm", ".mp3", ".m4a", ".wasm", ".map",
    }
)


def is_asset(path: str) -> bool:
    """`path` is the decoded path (httpx.URL.path), so encoded extensions cannot hide."""
    lowered = unquote(path).lower().rstrip("/")
    return any(lowered.endswith(ext) for ext in ASSET_EXTENSIONS)
