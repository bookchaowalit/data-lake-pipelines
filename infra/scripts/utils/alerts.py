#!/usr/bin/env python3
"""
Telegram delivery helper for the collection monitor (data_lake/run_collection_monitor.py).

The alert checks that used to live here (check_alerts and its CLI) ran on the old Solo Empire
workstation; nothing in this repository, its workflows or its timers runs them, so they were
removed. ``send_telegram_message`` and ``AlertDeliveryError`` are the part still imported.
"""

import json
import sys
from pathlib import Path

# Add utils directory to path for imports
sys.path.insert(0, str(Path(__file__).parent))

from _env import get_env
from secret_resolver import SecretResolutionError, classify_secret_error


class AlertDeliveryError(RuntimeError):
    """A safe error code for a failed notification attempt."""


def send_telegram_message(message, *, parse_mode=None):
    """Send one bounded message through the configured Telegram bot.

    Only safe error codes leave this boundary. Credentials and provider
    response bodies never appear in logs or exception text.
    """
    import urllib.request
    import urllib.error

    try:
        token = get_env("TELEGRAM_NOTI_BOT_TOKEN") or get_env("TELEGRAM_BOT_TOKEN")
        chat_id = get_env("TELEGRAM_NOTI_CHAT_ID") or get_env("TELEGRAM_CHAT_ID")
    except SecretResolutionError as exc:
        raise AlertDeliveryError("secret_" + classify_secret_error(exc)) from None
    if not token or not chat_id:
        raise AlertDeliveryError("telegram_credentials_missing")

    payload = {
        "chat_id": chat_id,
        "text": message,
        "disable_web_page_preview": True,
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    request = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            response.read()
    except urllib.error.HTTPError as exc:
        # Telegram returns 404 for an invalid bot token on the Bot API path;
        # treat it as an authentication failure so rotation is actionable.
        if exc.code in (401, 403, 404):
            raise AlertDeliveryError("telegram_authentication_failed") from None
        if 400 <= exc.code < 500:
            raise AlertDeliveryError("telegram_request_rejected") from None
        raise AlertDeliveryError("telegram_delivery_failed") from None
    except Exception:
        raise AlertDeliveryError("telegram_delivery_failed") from None
