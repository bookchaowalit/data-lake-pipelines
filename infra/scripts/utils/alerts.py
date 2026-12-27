"""Send one Telegram message through the owner's notification bot.

The system checks that used to live here run in platform-ops-cli (`infra/scripts/utils/alerts.py`); this
repository only ever used the sender. Keeping the rest made every import need the task, habit and ledger
clients, and a missing one stopped the messages.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from _env import get_env  # noqa: E402
from secret_resolver import SecretResolutionError, classify_secret_error  # noqa: E402


class AlertDeliveryError(RuntimeError):
    """A safe error code for a failed notification attempt."""


def send_telegram_message(message, *, parse_mode=None):
    """Send one bounded message through the configured Telegram bot.

    Only safe error codes leave this boundary. Credentials and provider
    response bodies never appear in logs or exception text.
    """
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
