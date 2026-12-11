#!/usr/bin/env python3
"""Run the local discovery acquisition and log metadata-only summaries."""

from __future__ import annotations

import json
import logging
from logging.handlers import RotatingFileHandler
from collections import Counter
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkstemp
from time import gmtime


ROOT = Path(__file__).resolve().parents[3]
PORTFOLIO = ROOT / "infra/scripts/discovery/portfolio.py"
LOG_FILE = ROOT / "data/logs/discovery-portfolio-scheduled.log"
STATUS_FILE = ROOT / "data/control/discovery-portfolio-scheduled.json"
STATUS_CONTRACT = "discovery.scheduled-acquisition.v1"
# Leave a minute to publish a timeout before the Windows task's hard stop.
ACQUISITION_TIMEOUT_SECONDS = 3 * 60 * 60 - 60


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def summarize_result(payload: dict) -> str:
    """Return counts and source IDs only; never include captured source data."""
    sources = payload.get("sources")
    if not isinstance(sources, list):
        sources = []

    counts = Counter(
        str(source.get("status", "unknown"))
        for source in sources
        if isinstance(source, dict)
    )
    rendered_counts = ",".join(f"{name}={counts[name]}" for name in sorted(counts)) or "none"
    failures = sorted(
        str(source.get("source_id") or source.get("product") or "unknown")
        for source in sources
        if isinstance(source, dict) and source.get("status") != "captured"
    )
    result = (
        f"sources={len(sources)}; statuses={rendered_counts}; "
        f"partial={str(bool(payload.get('partial', False))).lower()}"
    )
    if failures:
        result += "; non_captured_source_ids=" + ",".join(failures[:25])
        if len(failures) > 25:
            result += f",…(+{len(failures) - 25})"
    return result


def configure_logger() -> logging.Logger:
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("discovery.scheduled_acquisition")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    handler = RotatingFileHandler(
        LOG_FILE,
        maxBytes=2_000_000,
        backupCount=3,
        encoding="utf-8",
    )
    formatter = logging.Formatter("%(asctime)sZ %(levelname)s %(message)s")
    formatter.converter = gmtime
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger


def acquire(logger: logging.Logger) -> tuple[int, int, int]:
    try:
        completed = subprocess.run(
            [sys.executable, "-X", "utf8", str(PORTFOLIO), "acquire"],
            cwd=ROOT,
            env={**os.environ, "PYTHONIOENCODING": "utf-8"},
            capture_output=True,
            text=True,
            encoding="utf-8",
            stdin=subprocess.DEVNULL,
            timeout=ACQUISITION_TIMEOUT_SECONDS,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            check=False,
        )
    except subprocess.TimeoutExpired:
        logger.error("acquisition_timed_out_after_seconds=%s", ACQUISITION_TIMEOUT_SECONDS)
        return 124, 0, 0
    except OSError as error:
        logger.error("acquisition_runner_failed=%s", type(error).__name__)
        return 1, 0, 0
    except UnicodeError:
        logger.error("acquisition_output_invalid_encoding")
        return 1, 0, 0

    try:
        payload = json.loads(completed.stdout)
    except (json.JSONDecodeError, RecursionError):
        logger.error(
            "acquisition_output_invalid_json; exit_code=%s; stderr_present=%s",
            completed.returncode,
            bool(completed.stderr),
        )
        return completed.returncode or 1, 0, 0

    if (
        not isinstance(payload, dict)
        or payload.get("contract") != "discovery.portfolio.v1"
        or payload.get("command") != "acquire"
        or not isinstance(payload.get("sources"), list)
        or type(payload.get("partial")) is not bool
    ):
        logger.error("acquisition_output_contract_invalid; stderr_present=%s", bool(completed.stderr))
        return completed.returncode or 1, 0, 0

    logger.info("acquisition_result %s", summarize_result(payload))
    if completed.stderr:
        logger.warning("acquisition_stderr_present=true")
    sources = payload["sources"]
    captured = sum(isinstance(source, dict) and source.get("status") == "captured" for source in sources)
    exit_code = completed.returncode or int(payload["partial"] or not sources or captured != len(sources))
    return exit_code, len(sources), captured


def write_status(started: str, exit_code: int, sources: int, captured: int) -> None:
    status = {
        "contract": STATUS_CONTRACT,
        "status": "ok" if exit_code == 0 else "failed",
        "started_at": started,
        "finished_at": utc_timestamp(),
        "sources": sources,
        "captured": captured,
        "exit_code": exit_code,
    }
    STATUS_FILE.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = mkstemp(prefix=f".{STATUS_FILE.name}-", dir=STATUS_FILE.parent)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(status, handle)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, STATUS_FILE)
    finally:
        temporary.unlink(missing_ok=True)


def main() -> int:
    logger = configure_logger()
    started = utc_timestamp()
    logger.info("acquisition_started_at=%s", started)
    exit_code, sources, captured = acquire(logger)
    try:
        write_status(started, exit_code, sources, captured)
    except OSError as error:
        logger.error("acquisition_status_write_failed=%s", type(error).__name__)
        exit_code = exit_code or 1
    logger.info("acquisition_exit_code=%s", exit_code)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
