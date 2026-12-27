"""PDPA data minimisation at landing (SPEC-001 v2 R6, AC10)."""

from __future__ import annotations

import hashlib
import hmac
from typing import Any
from collections.abc import Iterable

# Fields treated as personal data unless a packet keeps them with a legitimate-interest
# assessment. Kept personal fields are stored only as HMAC-SHA256.
PERSONAL_FIELDS = frozenset(
    {
        "name",
        "full_name",
        "reviewer",
        "reviewer_name",
        "reviewer_id",
        "author",
        "author_name",
        "username",
        "user_name",
        "user_id",
        "nickname",
        "avatar",
        "avatar_url",
        "profile_url",
        "phone",
        "phone_number",
        "mobile",
        "email",
        "line_id",
        "address",
    }
)


def _hash(value: Any, key: bytes) -> str:
    digest = hmac.new(key, str(value).encode("utf-8"), hashlib.sha256).hexdigest()
    return f"hmac:{digest}"


def minimise_record(
    record: dict[str, Any],
    *,
    fields_allowed: Iterable[str],
    personal_fields_kept: Iterable[str],
    hmac_key: bytes,
) -> dict[str, Any]:
    """Keep only allowlisted fields; drop personal ones unless kept, and hash those that are."""
    allowed = set(fields_allowed)
    kept_personal = set(personal_fields_kept) & allowed
    out: dict[str, Any] = {}
    for field, value in record.items():
        if field not in allowed:
            continue
        if field in kept_personal:
            out[field] = None if value is None else _hash(value, hmac_key)
            continue
        if field.lower() in PERSONAL_FIELDS:
            continue
        out[field] = value
    return out
