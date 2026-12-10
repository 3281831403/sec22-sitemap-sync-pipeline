"""Fold one run into a deterministic operational summary.

The summary carries exactly the published fields, none of which depend on the
wall clock.  The digest is taken over the canonical, sorted answer content so
the same answers arriving in another order hash identically.
"""

from __future__ import annotations

import hashlib

FIELDS = (
    "accepted", "rejected", "records", "requests", "answered", "hits",
    "cache_hits", "cache_misses", "index_reads", "query_ops", "ingest_ops",
    "index_ops", "entries", "keys", "cache_entries", "version", "bytes",
    "accuracy", "correct", "compared", "capacity", "quality", "digest",
)

COUNTERS = (
    "accepted", "rejected", "records", "requests", "answered", "hits",
    "cache_hits", "cache_misses", "index_reads", "query_ops", "ingest_ops",
    "index_ops", "entries", "keys", "cache_entries", "version", "bytes",
    "correct", "compared",
)


def _accuracy(answers, truth):
    if not truth:
        return 1.0, 0, 0
    correct = 0
    compared = 0
    for result in answers:
        wanted = truth.get(result["qid"])
        if wanted is None:
            continue
        compared += 1
        if (int(result["count"]) == int(wanted[0])
                and [hit["id"] for hit in result["hits"]] == list(wanted[1])):
            correct += 1
    return (float(correct) / compared if compared else 0.0), correct, compared


def _digest(answers):
    rows = []
    for result in sorted(answers, key=lambda item: item["qid"]):
        ids = ",".join(hit["id"] for hit in result["hits"])
        rows.append("%s:%d:%s" % (result["qid"], result["count"], ids))
    return hashlib.sha256("|".join(rows).encode("utf-8")).hexdigest()


def build(answers, truth=None, metrics=None):
    """Build the 23-field operational summary for ``answers``."""
    metrics = metrics or {}
    accuracy, correct, compared = _accuracy(answers, truth or {})
    summary = {field: int(metrics.get(field, 0)) for field in COUNTERS}
    summary["answered"] = len(answers)
    summary["requests"] = int(metrics.get("requests", len(answers)))
    summary["hits"] = sum(len(result.get("hits", [])) for result in answers)
    summary["cache_entries"] = int(metrics.get("cache_entries", 0))
    summary["capacity"] = int(metrics.get("capacity", 0))
    summary["accuracy"] = accuracy
    summary["quality"] = round(accuracy, 6)
    summary["digest"] = _digest(answers)
    return summary
