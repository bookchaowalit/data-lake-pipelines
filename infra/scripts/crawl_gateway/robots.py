"""robots.txt matching per RFC 9309 (the standard library parser is prefix-only and first-match).

- Group choice: the groups whose user-agent equals our product token (case-insensitive); groups
  with the same token are merged; otherwise the `*` group; otherwise everything is allowed.
- Rule choice: the longest matching path pattern wins; on a tie `Allow` wins.
- Patterns: `*` matches any run of characters, a trailing `$` anchors the end. An empty
  `Disallow:` allows everything.
- `Crawl-delay` (not in RFC 9309, widely used) is read from the chosen group.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from urllib.parse import unquote, urlsplit


@dataclass
class _Group:
    agents: list[str] = field(default_factory=list)
    rules: list[tuple[bool, str]] = field(default_factory=list)  # (allow, pattern)
    crawl_delay: float | None = None


def _pattern_regex(pattern: str) -> re.Pattern[str]:
    anchored = pattern.endswith("$")
    body = pattern[:-1] if anchored else pattern
    regex = "".join(".*" if ch == "*" else re.escape(ch) for ch in body)
    return re.compile(regex + ("$" if anchored else ""), re.S)


class Robots:
    def __init__(self, text: str, agent: str) -> None:
        self.agent = agent.lower()
        groups: list[_Group] = []
        current: _Group | None = None
        last_was_agent = False
        for raw in text.splitlines():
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
                current.rules.append((key == "allow", value))
            elif key == "crawl-delay":
                try:
                    current.crawl_delay = float(value)
                except ValueError:
                    pass
        mine = [g for g in groups if any(a == self.agent for a in g.agents)]
        chosen = mine or [g for g in groups if "*" in g.agents]
        self.rules: list[tuple[bool, str, re.Pattern[str]]] = [
            (allow, pattern, _pattern_regex(unquote(pattern)))
            for g in chosen
            for allow, pattern in g.rules
        ]
        delays = [g.crawl_delay for g in chosen if g.crawl_delay is not None]
        self.crawl_delay = max(delays) if delays else 0.0

    def can_fetch(self, url: str) -> bool:
        parts = urlsplit(url)
        path = unquote(parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        if path == "/robots.txt":
            return True
        best: tuple[int, bool] | None = None
        for allow, pattern, regex in self.rules:
            if regex.match(path):
                rank = (len(pattern), allow)
                if best is None or rank > best:
                    best = rank
        return True if best is None else best[1]
