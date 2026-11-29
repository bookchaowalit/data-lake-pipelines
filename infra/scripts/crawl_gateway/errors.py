"""Refusals raised by the crawl gateway. The message is a reason code only, never a URL or body."""

from __future__ import annotations


class CrawlRefusal(Exception):
    """Base class: the gateway refused to fetch, or stopped a lane."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class PermissionDenied(CrawlRefusal):
    """The lane's coverage product is not `approved` or `bounded` (SPEC R1, AC1)."""


class PacketInvalid(CrawlRefusal):
    """The lane's legal packet is missing, unapproved, expired, failing a check or mismatched (AC2)."""


class AccessRefused(CrawlRefusal):
    """A per-request rule refused: host, scheme, robots, denylist, run cap, network (AC3, AC4, AC11)."""


class LaneSuspended(CrawlRefusal):
    """A block signal stopped the lane; a human must clear it after reviewing the packet (R4, AC6)."""
