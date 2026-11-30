"""Helpers for the single supported Vary dimension: Accept-Language."""
from __future__ import annotations

import re

LANG_WILDCARD = "*"
VARY_HEADER = "accept-language"
_TAG_RE = re.compile(r"[A-Za-z]{1,8}(?:-[A-Za-z0-9]{1,8})*")


def normalize_lang_key(accept_language: str | None) -> str:
    """Reduce an Accept-Language header to the cache language key.

    Only the first (highest-q) tag matters for cache partitioning. Tags are
    folded to their primary subtag lower-cased, so ``en-US`` and ``en-gb``
    share the ``en`` partition. A missing/empty header is its own key.
    """
    if accept_language is None:
        return LANG_WILDCARD
    best: tuple[float, str] | None = None
    for part in accept_language.split(","):
        chunk = part.strip()
        if not chunk:
            continue
        bits = chunk.split(";")
        tag = bits[0].strip()
        q = 1.0
        for param in bits[1:]:
            param = param.strip()
            if param.startswith("q="):
                try:
                    q = float(param[2:])
                except ValueError:
                    q = 0.0
        if not _TAG_RE.fullmatch(tag):
            continue
        if best is None or q > best[0]:
            best = (q, tag)
    if best is None:
        return LANG_WILDCARD
    primary = best[1].split("-", 1)[0].lower()
    return primary


def vary_is_language(vary: str | None) -> bool:
    """True when Vary (if present) selects on Accept-Language."""
    if not vary:
        return False
    tokens = [t.strip().lower() for t in vary.split(",") if t.strip()]
    # The protocol only allows this one Vary field; anything else means the
    # representation cannot be keyed by our cache.
    return all(t == VARY_HEADER for t in tokens) and bool(tokens)


def parse_max_age(cache_control: str | None) -> int | None:
    if not cache_control:
        return None
    for directive in cache_control.split(","):
        directive = directive.strip().lower()
        if directive.startswith("max-age="):
            try:
                return max(0, int(directive.split("=", 1)[1]))
            except ValueError:
                return None
    return None


def expires_at(now: float, cache_control: str | None, default_ttl: int) -> float:
    max_age = parse_max_age(cache_control)
    if max_age is None:
        max_age = default_ttl
    return now + max_age
