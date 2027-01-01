"""Read the official files and APIs of the economy warehouse: fixed https hosts, no key, no login."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

# Only these hosts can be asked. Each belongs to a row of economy-sources.yaml.
HOSTS = frozenset(
    {
        "www.federalreserve.gov",
        "ticdata.treasury.gov",
        "home.treasury.gov",
        "api.fiscaldata.treasury.gov",
        "publicreporting.cftc.gov",
        "api.bls.gov",
        "apps.bea.gov",
        "www.census.gov",
        "data.sec.gov",
        "api.worldbank.org",
        "www.worldbank.org",
        "thedocs.worldbank.org",
        "data.bis.org",
        "raw.githubusercontent.com",
        "data.financialresearch.gov",
        "api.frankfurter.dev",
        "hn.algolia.com",
        "wikimedia.org",
        "api.npmjs.org",
        "index-api.tpso.go.th",
    }
)
USER_AGENT = "solo-empire-data-pipeline/1.0"
TIMEOUT_SECONDS = 120
MAX_BYTES = 120_000_000
TRIES = 3
LONGEST_WAIT = 60.0  # seconds; a source that asks for more is left for the next run

Fetch = Callable[..., bytes]


class SourceError(RuntimeError):
    """A source did not answer, or answered with a shape we do not know."""


class _SameHosts(urllib.request.HTTPRedirectHandler):
    """A redirect may not leave the list of hosts."""

    def redirect_request(
        self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> Any:
        _allowed(newurl)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _allowed(url: str) -> None:
    parts = urllib.parse.urlsplit(url)
    if parts.scheme != "https" or parts.hostname not in HOSTS:
        raise SourceError("address outside the list of sources")


def _asked_wait(headers: Any) -> float:
    """The seconds a busy source asks us to wait (Retry-After). A date or nothing gives 0: our own pause counts."""
    text = str((headers or {}).get("Retry-After") or "").strip()
    return float(text) if text.isascii() and text.isdigit() else 0.0


def http_fetch(cache: Path | None = None, pause: float = 0.3) -> Fetch:
    """A reader that asks one thing at a time. ``cache`` keeps answers on disk while developing."""
    opener = urllib.request.build_opener(_SameHosts())

    def fetch(url: str, body: dict[str, Any] | None = None) -> bytes:
        _allowed(url)
        data = json.dumps(body).encode() if body is not None else None
        saved = None
        if cache is not None:
            saved = cache / hashlib.sha256(url.encode() + (data or b"")).hexdigest()
            if saved.exists():
                return saved.read_bytes()
        headers = {"User-Agent": USER_AGENT, "Accept": "*/*"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        failure, asked = "no answer", 0.0
        for attempt in range(TRIES):
            time.sleep(pause if attempt == 0 else max(5.0 * attempt, asked))
            asked = 0.0
            request = urllib.request.Request(
                url, data=data, headers=headers
            )  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
            try:
                with opener.open(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310
                    content = response.read(MAX_BYTES + 1)
            except urllib.error.HTTPError as exc:
                failure = f"HTTP {exc.code}"
                asked = _asked_wait(exc.headers)
                if exc.code not in (429, 500, 502, 503, 504) or asked > LONGEST_WAIT:
                    break
                continue
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                failure = type(exc).__name__
                continue
            if len(content) > MAX_BYTES:
                raise SourceError("answer too large")
            if saved is not None:
                saved.parent.mkdir(parents=True, exist_ok=True)
                saved.write_bytes(content)
            return bytes(content)
        raise SourceError(failure)

    return fetch


def as_json(content: bytes) -> Any:
    try:
        return json.loads(content)
    except ValueError:
        raise SourceError("answer is not JSON") from None


def as_csv(content: bytes, delimiter: str = ",") -> list[list[str]]:
    return list(
        csv.reader(
            io.StringIO(content.decode("utf-8-sig", "replace")), delimiter=delimiter
        )
    )


def unzip(content: bytes) -> zipfile.ZipFile:
    try:
        return zipfile.ZipFile(io.BytesIO(content))
    except zipfile.BadZipFile:
        raise SourceError("answer is not a zip file") from None


def zip_rows(content: bytes) -> Iterator[list[str]]:
    """Rows of the first file of a zip, read as a stream (the BIS files are large)."""
    archive = unzip(content)
    with archive.open(archive.namelist()[0]) as handle:
        yield from csv.reader(io.TextIOWrapper(handle, "utf-8-sig"))


def as_sheets(content: bytes) -> dict[str, list[list[Any]]]:
    """Every sheet of an Excel file as rows of values."""
    import openpyxl

    try:
        book = openpyxl.load_workbook(
            io.BytesIO(content), read_only=True, data_only=True
        )
    except (zipfile.BadZipFile, KeyError, ValueError):
        raise SourceError("answer is not an Excel file") from None
    return {
        s.title: [list(r) for r in s.iter_rows(values_only=True)]
        for s in book.worksheets
    }
