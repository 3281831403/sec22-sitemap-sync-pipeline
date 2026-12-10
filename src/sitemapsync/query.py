"""Turn canonical requests into result lists.

A request names the family, the value and the lowest grade it accepts.  An
answer is fused from the per-cell grade counts and the per-grade leader lists;
because a record that is not among its grade's leaders can never be among the
newest few under any floor, the fusion is exact without walking the records.
A repeated request is served from the front store.

Each request that reaches the index charges exactly one unit; a request the
front store answers costs nothing.  Neither charge grows with the size of the
model or with the number of records the model holds.
"""

from __future__ import annotations

import heapq

from .ingest import GRADE_RANK, bump

QUERY_FAMILY = "section"


def _build(index, value, floor, limit):
    """The newest ``limit`` hits under ``value`` reaching ``floor``."""
    leaders = index.rank_at(QUERY_FAMILY, value, floor, max(limit, 5))
    hits = []
    for neg_ts, token, grade in leaders:
        hits.append({"id": token, "ts": -neg_ts, "section": value,
                     "change": grade, "path": index.path(token)})
    total = index.count_at(QUERY_FAMILY, value, floor)
    return total, hits


def answer(index, cache, spec, meter=None):
    """Answer one canonical request."""
    value = spec["value"]
    floor = GRADE_RANK[spec["min_grade"]]
    limit = int(spec["limit"])
    key = (value, floor)

    cached = cache.lookup(QUERY_FAMILY, key, meter)
    if cached is not None:
        hits = list(cached["hits"][:limit])
        return {"qid": spec["qid"], "count": cached["count"], "hits": hits}

    bump(meter, "query_ops")
    index.note_read(QUERY_FAMILY, value, meter)
    total, hits = _build(index, value, floor, max(limit, 5))

    view = index.examine(QUERY_FAMILY, value)
    cache.store(QUERY_FAMILY, key, {
        "n": view["n"], "top": view["top"], "count": total, "hits": tuple(hits),
    }, meter)
    return {"qid": spec["qid"], "count": total, "hits": hits[:limit]}


def run(index, cache, specs, meter=None):
    """Answer every canonical request in input order."""
    return [answer(index, cache, spec, meter) for spec in specs]
