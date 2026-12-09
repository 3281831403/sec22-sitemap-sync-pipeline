"""Fold the last request pass into a run summary."""

from __future__ import annotations

import hashlib

FIELDS = (
    "accepted", "rejected", "records", "requests", "hits",
    "cache_hits", "cache_misses", "digest",
)

COUNTERS = (
    "accepted", "rejected", "records", "requests", "hits",
    "cache_hits", "cache_misses",
)


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    return {
        "accepted": int(metrics.get("accepted", 0)),
        "rejected": 0,
        "records": int(metrics.get("records", 0)),
        "requests": len(answers),
        "hits": sum(len(answer.get("hits", [])) for answer in answers),
        "cache_hits": int(metrics.get("cache_hits", 0)),
        "cache_misses": int(metrics.get("cache_misses", 0)),
        "digest": hashlib.sha256(str(len(answers)).encode("utf-8")).hexdigest(),
    }
