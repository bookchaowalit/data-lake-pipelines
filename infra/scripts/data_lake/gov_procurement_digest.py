#!/usr/bin/env python3
"""Weekly Thai digest of e-GP contracts on Telegram (spec: docs/specs/gov-procurement.md, section Digest).

Reads the committed Bronze batches of ``domain=gov-procurement/egp_contracts`` (a manifest is the
commit marker) and sends two sections:

* new this week: projects first seen in the last ``--days`` days, not counting the very first batch
  (the baseline would make every project "new");
* latest contracts: the largest contracts in the 30 days before the newest transaction date in the
  data (the API lags about a month, so "data as of" is always shown).

Tax ids never reach the message (individual winners are already masked in Bronze). A state file
holds the ISO week last sent, so a re-run in the same week sends nothing unless ``--force``. The
bot token never reaches the output: errors print an exception type and our own safe detail only.
"""

from __future__ import annotations

import argparse
import datetime as dt
import html
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "infra" / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from data_lake.gov_procurement import DATASET, DOMAIN, SAFE_DETAIL_RE, SOURCE  # noqa: E402

BANGKOK = dt.timezone(dt.timedelta(hours=7))
MAX_MESSAGE = 3900  # Telegram allows 4096; leave room for HTML entities
MAX_ITEMS = 15
RECENT_DAYS = 30
NAME_CHARS = 110
DEFAULT_STATE = Path.home() / ".local" / "state" / "gov-procurement" / "digest-week"
THAI_MONTHS = (
    "ม.ค.",
    "ก.พ.",
    "มี.ค.",
    "เม.ย.",
    "พ.ค.",
    "มิ.ย.",
    "ก.ค.",
    "ส.ค.",
    "ก.ย.",
    "ต.ค.",
    "พ.ย.",
    "ธ.ค.",
)

# send(token, chat_id, text) -> None
Send = Callable[[str, str, str], None]


class DigestError(RuntimeError):
    """Reading the lake or sending to Telegram failed (never carries the token)."""


# ------------------------------------------------------------------------------------------ lake


def committed_parts(data_lake_uri: str) -> list[str]:
    """Bronze parts of egp_contracts named by a commit manifest (ADR-0001)."""
    from data_lake.storage import ObjectStore

    store = ObjectStore(data_lake_uri)
    parts = []
    for key, body in sorted(
        store.get_prefix(f"control/manifests/source={SOURCE}/").items()
    ):
        if "/batch_id=" not in key or not key.endswith(".json"):
            continue
        try:
            manifest = json.loads(body)
        except ValueError:
            continue
        if manifest.get("domain") != DOMAIN or manifest.get("dataset") != DATASET:
            continue
        bronze_key = (manifest.get("bronze") or {}).get("key")
        if bronze_key:
            uri = store.object_uri(bronze_key)
            parts.append(
                urllib.parse.unquote(uri[len("file://") :])
                if uri.startswith("file://")
                else uri
            )
    return parts


def load_rows(data_lake_uri: str) -> list[dict[str, Any]]:
    from data_lake.query import query_parquet

    parts = committed_parts(data_lake_uri)
    if not parts:
        return []
    found = query_parquet(
        parts,
        "SELECT source_record_id AS id, CAST(received_at AS VARCHAR) AS received_at, payload_json FROM lake_table",
    )
    rows = []
    for item in found:
        try:
            payload = json.loads(item["payload_json"] or "{}")
        except ValueError:
            continue
        if item.get("id") and item.get("received_at") and isinstance(payload, dict):
            rows.append(
                {
                    "id": str(item["id"]),
                    "received_at": str(item["received_at"]),
                    "payload": payload,
                }
            )
    return rows


# ---------------------------------------------------------------------------------------- select


def _when(value: str) -> dt.datetime:
    parsed = dt.datetime.fromisoformat(value.strip().replace(" ", "T"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=dt.timezone.utc)


def _money(row: dict[str, Any]) -> float:
    value = row.get("project_money")
    return (
        float(value)
        if isinstance(value, (int, float)) and not isinstance(value, bool)
        else 0.0
    )


def select(
    rows: list[dict[str, Any]], *, now: dt.datetime, days: int
) -> dict[str, Any]:
    first: dict[str, tuple[dt.datetime, str]] = {}
    latest: dict[str, tuple[dt.datetime, dict[str, Any]]] = {}
    for item in rows:
        at = _when(item["received_at"])
        rid = item["id"]
        if rid not in first or at < first[rid][0]:
            first[rid] = (at, item["received_at"])
        if rid not in latest or at >= latest[rid][0]:
            latest[rid] = (at, item["payload"])
    if not first:
        return {"new": [], "recent": [], "as_of": None, "baseline_at": None, "rows": 0}
    baseline_at, baseline_text = min(first.values())
    since = now - dt.timedelta(days=days)
    new = [
        latest[rid][1]
        for rid, (at, _) in first.items()
        if at > baseline_at and at >= since
    ]
    payloads = [p for _, p in latest.values()]
    dates: list[str] = [str(p["transaction_date_iso"]) for p in payloads if isinstance(p.get("transaction_date_iso"), str)]
    as_of = max(dates) if dates else None
    recent: list[dict[str, Any]] = []
    if as_of:
        floor = (
            dt.date.fromisoformat(as_of) - dt.timedelta(days=RECENT_DAYS)
        ).isoformat()
        recent = [
            p
            for p in payloads
            if isinstance(p.get("transaction_date_iso"), str)
            and p["transaction_date_iso"] >= floor
        ]
    order = lambda p: (-_money(p), str(p.get("id")))  # noqa: E731
    return {
        "new": sorted(new, key=order),
        "recent": sorted(recent, key=order),
        "as_of": as_of,
        "baseline_at": baseline_text,
        "rows": len(first),
    }


# ---------------------------------------------------------------------------------------- render


def thai_date(iso: str | None) -> str:
    if not iso:
        return "-"
    d = dt.date.fromisoformat(iso[:10])
    return f"{d.day} {THAI_MONTHS[d.month - 1]} {d.year + 543}"


def baht(value: float) -> str:
    if value >= 1_000_000:
        return f"{value / 1_000_000:,.1f} ล้าน"
    return f"฿{value:,.0f}"


def _e(value: Any) -> str:
    return html.escape(str(value or "-"), quote=False)


def _item(p: dict[str, Any]) -> str:
    name = str(p.get("project_name") or "-")
    if len(name) > NAME_CHARS:
        name = name[: NAME_CHARS - 1] + "…"
    winners = sorted(
        {
            str(c.get("winner_name") or "-")
            for c in p.get("contracts") or []
            if isinstance(c, dict)
        }
    )
    return (
        f"• <b>{_e(baht(_money(p)))}</b> · {_e(p.get('dept_name'))}\n"
        f"  {_e(name)}\n"
        f"  ผู้ชนะ: {_e(', '.join(winners) or '-')} · {_e(thai_date(p.get('transaction_date_iso')))}"
        f" · <code>{_e(p.get('id'))}</code>"
    )


def _section(title: str, items: list[dict[str, Any]], empty: str) -> list[str]:
    lines = [f"\n<b>{_e(title)}</b> ({len(items):,} รายการ)"]
    if not items:
        return lines + [_e(empty)]
    lines += [_item(p) for p in items[:MAX_ITEMS]]
    if len(items) > MAX_ITEMS:
        lines.append(f"และอีก {len(items) - MAX_ITEMS:,} รายการ")
    return lines


def render(sel: dict[str, Any], *, now: dt.datetime) -> list[str]:
    today = now.astimezone(BANGKOK).date().isoformat()
    lines = [
        "🏛️ <b>สรุปสัญญาจัดซื้อจัดจ้างภาครัฐ (งาน IT)</b>",
        f"ส่งเมื่อ {_e(thai_date(today))} · ข้อมูลถึง {_e(thai_date(sel.get('as_of')))}"
        f" · โครงการในระบบ {sel.get('rows', 0):,}",
        "ที่มา: govspending (e-GP) · ค้นด้วยรหัสโครงการได้ที่ระบบ e-GP",
    ]
    lines += _section("สัญญาใหม่สัปดาห์นี้", sel["new"], "ยังไม่มีสัญญาใหม่ในสัปดาห์นี้")
    lines += _section(
        f"สัญญามูลค่าสูงสุด {RECENT_DAYS} วันล่าสุดของข้อมูล", sel["recent"], "ไม่มีข้อมูล"
    )
    parts: list[str] = []
    current = ""
    for line in lines:
        piece = line if len(line) <= MAX_MESSAGE else line[: MAX_MESSAGE - 1] + "…"
        if current and len(current) + 1 + len(piece) > MAX_MESSAGE:
            parts.append(current)
            current = piece
        else:
            current = f"{current}\n{piece}" if current else piece
    if current:
        parts.append(current)
    return parts


# ------------------------------------------------------------------------------------------ send


def telegram_send(token: str, chat_id: str, text: str) -> None:
    body = json.dumps(
        {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
    ).encode("utf-8")
    request = urllib.request.Request(  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
            answer = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise DigestError(f"HTTP {exc.code}") from None
    except (urllib.error.URLError, TimeoutError, ValueError) as exc:
        raise DigestError(type(exc).__name__) from None
    if not isinstance(answer, dict) or answer.get("ok") is not True:
        raise DigestError("API error unknown")


# ------------------------------------------------------------------------------------------- cli


def week_label(now: dt.datetime) -> str:
    year, week, _ = now.astimezone(BANGKOK).date().isocalendar()
    return f"{year}-W{week:02d}"


def _error(exc: Exception) -> int:
    body: dict[str, Any] = {"status": "error", "error": type(exc).__name__}
    detail = str(exc) if isinstance(exc, DigestError) else ""
    if detail and SAFE_DETAIL_RE.match(detail):
        body["detail"] = detail
    print(json.dumps(body))
    return 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--data-lake-uri", default=os.environ.get("SOLO_EMPIRE_DATA_LAKE_URI", "")
    )
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--state-file", default=str(DEFAULT_STATE))
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the messages instead of sending them",
    )
    parser.add_argument(
        "--force", action="store_true", help="send even if this week was already sent"
    )
    return parser


def main(
    argv: list[str] | None = None,
    *,
    now: dt.datetime | None = None,
    send: Send | None = None,
) -> int:
    args = build_parser().parse_args(argv)
    now = now or dt.datetime.now(dt.timezone.utc)
    token = (os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip()
    chat_id = (os.environ.get("TELEGRAM_CHAT_ID") or "").strip()
    if not args.dry_run and not (token and chat_id):
        print(json.dumps({"status": "error", "error": "TelegramNotConfigured"}))
        return 2
    if not args.data_lake_uri.strip():
        print(json.dumps({"status": "error", "error": "LakeUriNotConfigured"}))
        return 2
    week = week_label(now)
    state = Path(args.state_file).expanduser()
    if (
        not args.dry_run
        and not args.force
        and state.is_file()
        and state.read_text().strip() == week
    ):
        print(json.dumps({"status": "skipped", "week": week}))
        return 0
    try:
        sel = select(load_rows(args.data_lake_uri.strip()), now=now, days=args.days)
        parts = render(sel, now=now)
        summary = {
            "week": week,
            "as_of": sel["as_of"],
            "projects": sel["rows"],
            "new": len(sel["new"]),
            "recent": len(sel["recent"]),
            "messages": len(parts),
        }
        if args.dry_run:
            print(json.dumps({"status": "dry-run", **summary}, ensure_ascii=False))
            for part in parts:
                print("\n" + part)
            return 0
        for part in parts:
            (send or telegram_send)(token, chat_id, part)
    except Exception as exc:  # noqa: BLE001 — the exception type and our own safe detail only
        return _error(exc)
    state.parent.mkdir(parents=True, exist_ok=True)
    state.write_text(week + "\n")
    print(json.dumps({"status": "sent", **summary}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
