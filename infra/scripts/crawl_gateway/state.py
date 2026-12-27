"""Durable gateway state: suspensions, denylist, cache and the audit trail (R4, R8, R12, R13).

Phase 0 keeps state in a local directory. Phase 2 points the same layout at R2 (`state/` prefix).
Every write is atomic (temp file + rename) so a crash never leaves half a JSON file.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from collections.abc import Callable, Iterator


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class StateStore:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        (self.root / "cache").mkdir(exist_ok=True)

    @contextlib.contextmanager
    def _locked(self) -> Iterator[None]:
        """Serialise read-modify-write across processes sharing this state directory."""
        with (self.root / ".lock").open("a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def _read(self, name: str) -> dict[str, Any]:
        path = self.root / name
        if not path.is_file():
            return {}
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}

    def _write(self, path: Path, data: Any) -> None:
        fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp-", suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, sort_keys=True)
        os.replace(tmp, path)

    # Audit trail (R13): one JSON line per event. Callers pass reason codes and hosts, never
    # URL paths, queries, headers or bodies.
    def audit(
        self,
        event: str,
        *,
        lane: str | None = None,
        reason: str | None = None,
        **extra: Any,
    ) -> None:
        line = {
            "at": _now_iso(),
            "event": event,
            "lane": lane,
            "reason": reason,
            **extra,
        }
        with (self.root / "audit.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(line, ensure_ascii=False, sort_keys=True) + "\n")

    # Suspensions (R4).
    def suspension(self, lane: str) -> dict[str, Any] | None:
        entry = self._read("suspended.json").get(lane)
        return entry if isinstance(entry, dict) else None

    def suspend(self, lane: str, reason: str, host: str) -> None:
        with self._locked():
            data = self._read("suspended.json")
            data[lane] = {"reason": reason, "host": host, "at": _now_iso()}
            self._write(self.root / "suspended.json", data)
        self.audit("lane.suspended", lane=lane, reason=reason, host=host)

    def clear_suspension(self, lane: str, *, actor: str, note: str) -> None:
        with self._locked():
            data = self._read("suspended.json")
            previous = data.pop(lane, None)
            self._write(self.root / "suspended.json", data)
        self.audit(
            "lane.cleared",
            lane=lane,
            reason=(previous or {}).get("reason"),
            actor=actor,
            note=note,
        )

    # Denylist (R12).
    def is_denylisted(self, host: str) -> bool:
        return host in self._read("denylist.json")

    def denylist(self, host: str, *, actor: str, note: str) -> None:
        with self._locked():
            data = self._read("denylist.json")
            data[host] = {"actor": actor, "note": note, "at": _now_iso()}
            self._write(self.root / "denylist.json", data)
        self.audit("host.denylisted", host=host, actor=actor, note=note)

    # Daily call quota for T1 lanes (R9). Reserved before the call; a refused call still counts.
    def consume_quota(self, lane: str, day_fn: Callable[[], str], limit: int) -> bool:
        with self._locked():
            day = day_fn()  # decided inside the lock, so two processes agree on the day
            data = self._read("quota.json")
            used = data.get(lane, {})
            if not isinstance(used, dict) or day not in used:
                used = {day: 0}  # a new day drops older counts
            if int(used[day]) >= limit:
                return False
            used[day] = int(used[day]) + 1
            data[lane] = used
            self._write(self.root / "quota.json", data)
            return True

    # Cache (R8): keyed by a hash, so file names never reveal the URL.
    def cache_get(self, key: str, *, now: float, ttl_seconds: float) -> dict[str, Any] | None:
        path = self.root / "cache" / f"{key}.json"
        with self._locked():
            try:
                entry = json.loads(path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                return None
            except (OSError, ValueError):
                path.unlink(missing_ok=True)
                return None
            if not isinstance(entry, dict) or now - float(entry.get("stored_at", 0)) > ttl_seconds:
                path.unlink(missing_ok=True)
                return None
            return entry

    def cache_sweep(self, *, now: float, max_age_seconds: float) -> int:
        """Delete cache entries older than max_age_seconds; return how many were removed."""
        removed = 0
        with self._locked():
            for path in (self.root / "cache").glob("*.json"):
                try:
                    entry = json.loads(path.read_text(encoding="utf-8"))
                    stored = float(entry.get("stored_at", 0)) if isinstance(entry, dict) else 0.0
                except FileNotFoundError:
                    continue
                except (OSError, ValueError):
                    stored = 0.0
                if now - stored > max_age_seconds:
                    path.unlink(missing_ok=True)
                    removed += 1
        return removed

    def cache_put(self, key: str, *, now: float, status_code: int, text: str) -> None:
        with self._locked():
            self._write(
                self.root / "cache" / f"{key}.json",
                {"stored_at": now, "status_code": status_code, "text": text},
            )
