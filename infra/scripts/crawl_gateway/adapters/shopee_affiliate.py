"""Shopee Affiliate Open API (Thailand), lane `marketplace-th-prices`, tier T1.

GraphQL endpoint and signing as described for the affiliate Open API:

    Authorization: SHA256 Credential=<AppId>, Timestamp=<unix seconds>, Signature=<hex>
    Signature = sha256(AppId + Timestamp + Payload + Secret)   (plain SHA-256, not HMAC)

Confirm both against the Open API page in the affiliate dashboard during the Phase 1 live test
(knowledge store SPEC-001 v2, AC13); the official document is behind the affiliate login.

Credentials come from the environment (`SHOPEE_AFFILIATE_APP_ID`, `SHOPEE_AFFILIATE_SECRET`),
loaded by `infisical run --path /crawl-gateway/shopee`. They are never logged or stored.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any
from collections.abc import Callable

from ..errors import AccessRefused
from ..gateway import Gateway

LANE = "marketplace-th-prices"
ENDPOINT = "https://open-api.affiliate.shopee.co.th/graphql"
PAGE_LIMIT = 50
MAX_PAGES = 5

PRODUCT_OFFER_QUERY = """
query ProductOffers($keyword: String, $shopId: Int64, $itemId: Int64, $sortType: Int, $page: Int, $limit: Int) {
  productOfferV2(keyword: $keyword, shopId: $shopId, itemId: $itemId, sortType: $sortType, page: $page, limit: $limit) {
    nodes {
      itemId
      productName
      priceMin
      priceMax
      priceDiscountRate
      sales
      ratingStar
      shopId
      productLink
    }
    pageInfo { page limit hasNextPage }
  }
}
""".strip()

# Affiliate API error codes that mean "stop and get a human" vs "slow down".
AUTH_ERROR_CODES = frozenset({10020})
RATE_LIMIT_CODES = frozenset({10030})


@dataclass(frozen=True)
class Credentials:
    app_id: str
    secret: str

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Credentials:
        source = os.environ if env is None else env
        app_id = source.get("SHOPEE_AFFILIATE_APP_ID", "").strip()
        secret = source.get("SHOPEE_AFFILIATE_SECRET", "").strip()
        if not app_id or not secret:
            raise AccessRefused("credentials_missing")
        return cls(app_id, secret)

    def __repr__(self) -> str:  # never print the secret
        return "Credentials(app_id=***, secret=***)"


def signature(app_id: str, timestamp: int, payload: bytes, secret: str) -> str:
    material = app_id.encode() + str(timestamp).encode() + payload + secret.encode()
    return hashlib.sha256(material).hexdigest()


def authorization(creds: Credentials, payload: bytes, timestamp: int) -> str:
    sig = signature(creds.app_id, timestamp, payload, creds.secret)
    return f"SHA256 Credential={creds.app_id}, Timestamp={timestamp}, Signature={sig}"


def _decimal(value: Any) -> str | None:
    if value is None or value == "":
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    return str(number.quantize(Decimal("0.01"))) if number.is_finite() else None


def to_record(node: dict[str, Any], captured_at: str) -> dict[str, Any]:
    """Map one productOfferV2 node to the lane's fields (packet fields_allowed)."""
    rate = node.get("priceDiscountRate")
    return {
        "offer_id": str(node.get("itemId", "")),
        "platform": "shopee",
        "title": node.get("productName"),
        "price": _decimal(node.get("priceMin")),
        "price_max": _decimal(node.get("priceMax")),
        "currency": "THB",
        "discount_pct": int(rate) if isinstance(rate, (int, float)) else None,
        "sold_count": node.get("sales"),
        "rating": _decimal(node.get("ratingStar")),
        "shop_id": str(node.get("shopId", "")) or None,
        "url": node.get("productLink"),
        "captured_at": captured_at,
    }


_SCALAR = (str, int, float)
_NODE_TYPES: dict[str, tuple[type, ...]] = {
    "productName": (str,),
    "productLink": (str,),
    "priceMin": _SCALAR,
    "priceMax": _SCALAR,
    "priceDiscountRate": (int, float),
    "sales": (int,),
    "ratingStar": _SCALAR,
    "shopId": (int, str),
}


def _node_ok(node: Any) -> bool:
    """A node must have a numeric itemId and only scalar values of the expected type."""
    if not isinstance(node, dict):
        return False
    item = node.get("itemId")
    if isinstance(item, bool) or not (isinstance(item, int) or (isinstance(item, str) and item.isascii() and item.isdigit())):
        return False
    for name, types in _NODE_TYPES.items():
        value = node.get(name)
        if value is not None and (isinstance(value, bool) or not isinstance(value, types)):
            return False
    return True


class ShopeeAffiliateClient:
    def __init__(
        self,
        gateway: Gateway,
        creds: Credentials,
        *,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.gateway = gateway
        self.creds = creds
        self.clock = clock or gateway.clock

    def _payload(self, variables: dict[str, Any]) -> bytes:
        return json.dumps(
            {"query": PRODUCT_OFFER_QUERY, "variables": variables},
            separators=(",", ":"),
            sort_keys=True,
            ensure_ascii=False,
        ).encode("utf-8")

    def _sign(self, payload: bytes) -> dict[str, str]:
        return {"Authorization": authorization(self.creds, payload, int(self.clock()))}

    def _validate(self, payload: Any, fetched_at: float) -> tuple[str, Any]:
        """Classify a GraphQL response; on success return only minimised records (R6, R8)."""
        if not isinstance(payload, dict):
            return "api_bad_shape", None
        errors = payload.get("errors")
        if errors not in (None, []):
            if not isinstance(errors, list):
                return "api_bad_shape", None
            codes: set[int] = set()
            for e in errors:
                ext = e.get("extensions") if isinstance(e, dict) else None
                raw = ext.get("code") if isinstance(ext, dict) else None
                if isinstance(raw, int) and not isinstance(raw, bool):
                    codes.add(raw)
                elif isinstance(raw, str) and raw.isascii() and raw.isdigit():
                    codes.add(int(raw))
            if codes & AUTH_ERROR_CODES:
                return "auth_error", None
            if codes & RATE_LIMIT_CODES:
                return "rate_limited", None
            return f"api_error:{min(codes) if codes else 0}", None
        offer = (payload.get("data") or {}).get("productOfferV2") if isinstance(payload.get("data"), dict) else None
        if not isinstance(offer, dict) or not isinstance(offer.get("nodes"), list):
            return "api_bad_shape", None
        nodes = offer["nodes"]
        if not all(_node_ok(n) for n in nodes):
            return "api_bad_shape", None
        page_info = offer.get("pageInfo")
        if not isinstance(page_info, dict) or not isinstance(page_info.get("hasNextPage"), bool):
            return "api_bad_shape", None
        captured_at = datetime.fromtimestamp(fetched_at, tz=timezone.utc).isoformat()
        records = [self.gateway.minimise(LANE, to_record(node, captured_at)) for node in nodes]
        has_next = page_info["hasNextPage"]
        return "ok", {"records": records, "has_next": has_next}

    def _page(self, variables: dict[str, Any]) -> tuple[list[dict[str, Any]], bool]:
        payload = self._payload(variables)
        scope = hashlib.sha256(b"shopee-app:" + self.creds.app_id.encode()).hexdigest()[:16]
        result = self.gateway.call_api(
            LANE, ENDPOINT, body=payload, sign=self._sign, validate=self._validate, cache_scope=scope
        )
        data = result.payload if isinstance(result.payload, dict) else {}
        return list(data.get("records") or []), bool(data.get("has_next"))

    def search(self, keyword: str, *, max_pages: int = MAX_PAGES) -> list[dict[str, Any]]:
        """Offers for a watchlist keyword, minimised; captured_at is when each page was fetched."""
        records: list[dict[str, Any]] = []
        for page in range(1, max(1, min(max_pages, MAX_PAGES)) + 1):
            page_records, has_next = self._page({"keyword": keyword, "page": page, "limit": PAGE_LIMIT})
            records.extend(page_records)
            if not has_next:
                break
        return records
