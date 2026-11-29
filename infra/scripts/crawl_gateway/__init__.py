"""In-house crawl gateway (SPEC-001 v2, ADR-0017): lawful tiers, legal packet per lane, stop on block."""

from .errors import (
    AccessRefused,
    CrawlRefusal,
    LaneSuspended,
    PacketInvalid,
    PermissionDenied,
)
from .gateway import ApiResult, FetchResult, Gateway
from .policy import USER_AGENT
from .records import minimise_record

__all__ = [
    "USER_AGENT",
    "AccessRefused",
    "ApiResult",
    "CrawlRefusal",
    "FetchResult",
    "Gateway",
    "LaneSuspended",
    "PacketInvalid",
    "PermissionDenied",
    "minimise_record",
]
