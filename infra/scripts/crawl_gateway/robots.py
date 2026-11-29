"""robots.txt matching per RFC 9309 (the standard library parser is prefix-only and first-match).

- Group choice: the groups whose user-agent equals our product token (case-insensitive) are
  merged; otherwise the `*` groups; otherwise everything is allowed.
- Rule choice: the longest matching pattern wins; on a tie `Allow` wins.
- Patterns: `*` matches any run of characters, a trailing `$` anchors the end. An empty
  `Disallow:` allows everything.
- Encoding: rules and the request target are compared in one canonical form: `%XX` of an
  unreserved character is decoded, every other `%XX` is kept with upper-case hex, and non-ASCII
  characters are UTF-8 percent-encoded. An encoded `%2A` or `%24` therefore never becomes a
  wildcard or an anchor, and an encoded `/`, `?` or `&` never becomes a separator.
- Matching is linear in the path length (greedy glob with backtracking to the last `*`), so a
  hostile robots.txt cannot cause catastrophic backtracking. Input is capped at 500 KiB (the
  RFC 9309 minimum a crawler must parse) and 2 000 rules.
- `Crawl-delay` (not in RFC 9309, widely used) is read from the chosen group; non-finite or
  negative values are ignored.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field

MAX_ROBOTS_BYTES = 500 * 1024
MAX_RULES = 2000
_UNRESERVED = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~"
)
_PCT = re.compile(r"%([0-9A-Fa-f]{2})")


def canonical(target: str) -> str:
    """Canonical percent-encoding for comparing a robots pattern with a request target."""

    def fix(match: re.Match[str]) -> str:
        char = chr(int(match.group(1), 16))
        return char if char in _UNRESERVED else f"%{match.group(1).upper()}"

    encoded = "".join(
        ch if ord(ch) < 128 else "".join(f"%{b:02X}" for b in ch.encode("utf-8"))
        for ch in target
    )
    return _PCT.sub(fix, encoded)


def glob_match(pattern: str, text: str) -> bool:
    """RFC 9309 match: `*` any run, trailing `$` anchors the end, otherwise a prefix match."""
    anchored = pattern.endswith("$")
    if anchored:
        pattern = pattern[:-1]
    p = t = 0
    star_p = star_t = -1
    while t < len(text):
        if p < len(pattern) and pattern[p] == "*":
            star_p, star_t = p, t
            p += 1
        elif p < len(pattern) and pattern[p] == text[t]:
            p += 1
            t += 1
        elif p == len(pattern) and not anchored:
            return True
        elif star_p >= 0:
            star_t += 1
            t = star_t
            p = star_p + 1
        else:
            return False
    while p < len(pattern) and pattern[p] == "*":
        p += 1
    return p == len(pattern)


@dataclass
class _Group:
    agents: list[str] = field(default_factory=list)
    rules: list[tuple[bool, str]] = field(
        default_factory=list
    )  # (allow, canonical pattern)
    crawl_delay: float | None = None


class Robots:
    def __init__(self, text: str, agent: str) -> None:
        self.agent = agent.lower()
        groups: list[_Group] = []
        current: _Group | None = None
        last_was_agent = False
        rule_count = 0
        for raw in (
            text.encode("utf-8")[:MAX_ROBOTS_BYTES]
            .decode("utf-8", errors="ignore")
            .splitlines()
        ):
            line = raw.split("#", 1)[0].strip()
            if ":" not in line:
                continue
            key, value = (part.strip() for part in line.split(":", 1))
            key = key.lower()
            if key == "user-agent":
                if current is None or not last_was_agent:
                    current = _Group()
                    groups.append(current)
                current.agents.append(value.lower())
                last_was_agent = True
                continue
            last_was_agent = False
            if current is None:
                continue
            if key in ("allow", "disallow"):
                if key == "disallow" and value == "":
                    continue
                if rule_count >= MAX_RULES:
                    continue
                pattern = re.sub(r"\*+", "*", canonical(value))
                current.rules.append((key == "allow", pattern))
                rule_count += 1
            elif key == "crawl-delay":
                try:
                    delay = float(value)
                except ValueError:
                    continue
                if math.isfinite(delay) and delay >= 0:
                    current.crawl_delay = delay
        mine = [g for g in groups if any(a == self.agent for a in g.agents)]
        chosen = mine or [g for g in groups if "*" in g.agents]
        self.rules: list[tuple[bool, str]] = [rule for g in chosen for rule in g.rules]
        delays = [g.crawl_delay for g in chosen if g.crawl_delay is not None]
        self.crawl_delay = max(delays) if delays else 0.0

    def can_fetch(self, target: str) -> bool:
        """`target` is the request target as sent: raw path plus `?query`."""
        path = canonical(target or "/")
        if path == "/robots.txt":
            return True
        best: tuple[int, bool] | None = None
        for allow, pattern in self.rules:
            if glob_match(pattern, path):
                rank = (len(pattern), allow)
                if best is None or rank > best:
                    best = rank
        return True if best is None else best[1]
