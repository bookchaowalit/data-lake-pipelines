#!/usr/bin/env python3
"""Read Telegram commit manifests without opening landing or Bronze payloads."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from stat import S_ISDIR, S_ISREG
from typing import Any
from collections.abc import Iterator

ROOT = Path(__file__).resolve().parents[3]
CONTRACT = "solo-empire.telegram-bronze.v1"
SCOPES = {
    "channels": ("telegram-channels", "channel-posts", "telegram"),
    "personal": ("telegram-personal", "personal-messages", "telegram-personal"),
}
BATCH_FILE = re.compile(r"batch_id=([a-f0-9]{24})\.json")
SCHEMA_SEGMENT = re.compile(r"[a-z0-9][a-z0-9_-]*")
SHA256 = re.compile(r"[a-f0-9]{64}")
MAX_MANIFEST_BYTES = 256 * 1024


class TelegramBronzeError(RuntimeError):
    """A sanitized reason code that is safe for the caller to report."""


@dataclass(frozen=True)
class Artifact:
    path: Path
    size: int

    def verify_size(self) -> Path:
        try:
            path = _safe_path(self.path)
            info = path.stat()
        except FileNotFoundError:
            raise TelegramBronzeError("object_missing") from None
        except OSError:
            raise TelegramBronzeError("object_unreadable") from None
        if not S_ISREG(info.st_mode):
            raise TelegramBronzeError("unsafe_path")
        if info.st_size != self.size:
            raise TelegramBronzeError("object_size_mismatch")
        return path


@dataclass(frozen=True)
class Commit:
    received_at: datetime
    record_count: int
    raw: Artifact
    bronze: Artifact


def _safe_path(path: Path) -> Path:
    try:
        if path.resolve() == path:
            return path
    except (OSError, RuntimeError):
        pass
    raise TelegramBronzeError("unsafe_path")


def _manifest(path: Path) -> dict[str, Any]:
    try:
        _safe_path(path)
        if not S_ISREG(path.stat().st_mode):
            raise TelegramBronzeError("unsafe_path")
        with path.open("rb") as handle:
            body = handle.read(MAX_MANIFEST_BYTES + 1)
    except OSError:
        raise TelegramBronzeError("manifest_unreadable") from None
    if len(body) > MAX_MANIFEST_BYTES:
        raise TelegramBronzeError("manifest_invalid")
    try:
        data = json.loads(body)
    except (ValueError, RecursionError):
        raise TelegramBronzeError("manifest_invalid") from None
    if not isinstance(data, dict):
        raise TelegramBronzeError("manifest_invalid")
    return data


def _artifact(root: Path, reference: object, expected_key: str) -> Artifact:
    if not isinstance(reference, dict) or reference.get("key") != expected_key:
        raise TelegramBronzeError("manifest_reference_invalid")
    size, checksum = reference.get("bytes"), reference.get("sha256")
    if type(size) is not int or size < 0 or not isinstance(checksum, str) or not SHA256.fullmatch(checksum):
        raise TelegramBronzeError("manifest_reference_invalid")
    return Artifact(root / expected_key, size)


def _commits(root: Path, scope: str) -> Iterator[Commit]:
    source, dataset, _ = SCOPES[scope]
    directory = root / "control" / "manifests" / f"source={source}"
    try:
        entries = sorted(_safe_path(directory).iterdir())
    except FileNotFoundError:
        return
    except OSError:
        raise TelegramBronzeError("manifest_unreadable") from None
    now = datetime.now(timezone.utc)
    for path in entries:
        if not path.name.startswith("batch_id=") or path.suffix != ".json":
            continue
        match = BATCH_FILE.fullmatch(path.name)
        if not match:
            raise TelegramBronzeError("manifest_invalid")
        batch_id = match[1]
        manifest = _manifest(path)
        identity = (manifest.get("manifest_version"), manifest.get("batch_id"),
                    manifest.get("source"), manifest.get("domain"), manifest.get("dataset"))
        if identity != ("1", batch_id, source, "communication", dataset):
            raise TelegramBronzeError("manifest_invalid")
        schema, count, received = (manifest.get("schema_version"), manifest.get("record_count"),
                                   manifest.get("received_at"))
        if not isinstance(schema, str) or not SCHEMA_SEGMENT.fullmatch(schema) or type(count) is not int or count < 0:
            raise TelegramBronzeError("manifest_invalid")
        if not isinstance(received, str) or "T" not in received or not received.endswith(("Z", "+00:00")):
            raise TelegramBronzeError("manifest_invalid")
        try:
            instant = datetime.fromisoformat(received.replace("Z", "+00:00"))
        except ValueError:
            raise TelegramBronzeError("manifest_invalid") from None
        if instant > now:
            raise TelegramBronzeError("manifest_invalid")
        raw_key = f"landing/source={source}/batch_id={batch_id}/payload.jsonl"
        bronze_key = (f"bronze/domain=communication/dataset={dataset}/schema_version={schema}/"
                      f"ingest_date={received[:10]}/source={source}/part-{batch_id}.parquet")
        yield Commit(instant, count, _artifact(root, manifest.get("raw"), raw_key),
                     _artifact(root, manifest.get("bronze"), bronze_key))


def committed_bronze_paths(lake: Path, scope: str) -> list[Path]:
    """Only return Bronze files referenced by final commit manifests."""
    return [commit.bronze.verify_size() for commit in _commits(lake.resolve(), scope)]


def observe(lake: Path, scope: str) -> dict[str, Any]:
    report: dict[str, Any] = {
        "contract": CONTRACT, "scope": scope, "status": "pending", "reason": "lake_unavailable",
        "received_at": None, "record_count": None,
    }
    try:
        root = lake.resolve()
        if not S_ISDIR(root.stat().st_mode):
            raise TelegramBronzeError("unsafe_path")
    except FileNotFoundError:
        return report
    except TelegramBronzeError as exc:
        return report | {"status": "failed", "reason": str(exc)}
    except (OSError, RuntimeError):
        return report | {"status": "failed", "reason": "unsafe_path"}
    try:
        latest = max(_commits(root, scope), key=lambda commit: commit.received_at, default=None)
        if latest is None:
            return report | {"reason": "no_commits"}
        latest.raw.verify_size()
        latest.bronze.verify_size()
    except TelegramBronzeError as exc:
        return report | {"status": "failed", "reason": str(exc)}
    return report | {
        "status": "observed", "reason": None,
        "received_at": latest.received_at.isoformat().replace("+00:00", "Z"),
        "record_count": latest.record_count,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", choices=SCOPES, required=True)
    parser.add_argument("--lake", type=Path, help="local lake directory for the selected scope")
    args = parser.parse_args()
    lake = args.lake or ROOT / "data" / "lake" / SCOPES[args.scope][2]
    print(json.dumps(observe(lake, args.scope)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
