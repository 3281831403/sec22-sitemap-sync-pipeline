"""Turn a canonical request into a result list.

The stored record list is the simplest thing to read: walk it in identifier
order, keep the records filed under the requested value and stop after ``limit``
entries.
"""

from __future__ import annotations

from .ingest import bump

QUERY_FAMILY = "section"


def answer(index, cache, spec, meter=None):
    """Answer one canonical request by walking the stored records."""
    hits = []
    for record in getattr(index, "_records", []):
        bump(meter, "query_ops")
        if record.get(QUERY_FAMILY) == spec.get("value"):
            hits.append({
                "id": record.get("id", -1),
                "ts": record.get("ts", 0),
                "section": record.get("section", ""),
                "change": record.get("change", ""),
                "path": record.get("path", ""),
            })
    hits.sort(key=lambda entry: entry["id"])
    limit = int(spec.get("limit", 5))
    return {"qid": spec.get("qid", ""), "count": len(hits), "hits": hits[:limit]}


def run(index, cache, specs, meter=None):
    """Answer every request in input order."""
    return [answer(index, cache, spec, meter) for spec in specs]
