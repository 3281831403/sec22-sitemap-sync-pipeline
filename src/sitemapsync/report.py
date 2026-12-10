"""Fold a run into its operational summary.

The summary carries exactly ``FIELDS``: the counts a batch reports about
itself, the work it spent, the accuracy it reached against an optional truth
set, and a digest that depends only on the answers - never on the clock.
"""

from __future__ import annotations

import hashlib
import json

FIELDS = (
    "accepted", "rejected", "records", "requests", "answered", "hits",
    "cache_hits", "cache_misses", "accuracy", "query_ops", "index_reads",
    "ingest_ops", "index_ops", "rows_seen", "entries", "keys", "cache_entries",
    "version", "bytes", "digest", "refused_requests", "rejected_lines",
    "cache_capacity",
)

COUNTERS = (
    "accepted", "rejected", "records", "requests", "hits",
    "cache_hits", "cache_misses",
)


def _digest(answers):
    canon = sorted([[answer.get("qid", ""), int(answer.get("count", 0)),
                     [hit.get("id", "") for hit in answer.get("hits", [])]]
                    for answer in answers])
    payload = json.dumps(canon, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    accuracy = 0.0
    if truth:
        correct = 0
        seen = 0
        for answer in answers:
            wanted = truth.get(answer.get("qid"))
            if wanted is None:
                continue
            seen += 1
            if (int(answer.get("count", 0)) == int(wanted[0])
                    and [hit.get("id") for hit in answer.get("hits", [])] == list(wanted[1])):
                correct += 1
        accuracy = float(correct) / seen if seen else 0.0

    summary = {}
    for field in FIELDS:
        if field == "accuracy":
            summary[field] = accuracy
        elif field == "digest":
            summary[field] = _digest(answers)
        else:
            summary[field] = int(metrics.get(field, 0))
    summary["answered"] = len(answers)
    summary["requests"] = int(metrics.get("requests", len(answers)))
    return summary
