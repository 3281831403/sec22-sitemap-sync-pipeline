"""Turn canonical requests into result lists.

A request names one section value and a minimum grade.  The cell for that
section is read from the front store; on a miss exactly one index read fills
it and the store keeps it, so a repeated pass of the same requests only pays
cache lookups.  Grades at or above the requested floor are merged, ordered
newest first with identifier ties, and capped at the request limit.

Bad requests are refused before any index work and never appear among the
answers, so one malformed spec cannot fail the whole batch.
"""

from __future__ import annotations

from .ingest import GRADE_RANK, bump, query_batch

QUERY_FAMILY = "section"

# Each answered request costs one unit; every distinct value that has to be
# pulled from the underlying index costs two units on top of the miss.
_REQUEST_FEE = 1
_MISS_FEE = 2


def _cell_for(index, cache, value, meter):
    cell = cache.lookup(QUERY_FAMILY, value, meter)
    if cell is None:
        bump(meter, "index_reads")
        bump(meter, "query_ops", _MISS_FEE)
        cell = index.examine(QUERY_FAMILY, value, meter)
        cache.store(QUERY_FAMILY, value, cell, meter)
    return cell


def _hits_for(cell, floor):
    hits = []
    for grade, rank in GRADE_RANK.items():
        if rank >= floor:
            hits.extend(cell["by_grade"][grade])
    hits.sort(key=lambda hit: (-hit["ts"], hit["id"]))
    return hits


def answer(index, cache, spec, meter=None, prepared=None):
    """Answer one canonical request."""
    value = spec["value"]
    floor = GRADE_RANK[spec["min_grade"]]
    limit = int(spec["limit"])
    bump(meter, "query_ops", _REQUEST_FEE)

    cache_key = (value, floor, limit)
    if prepared is not None and cache_key in prepared:
        count, hits = prepared[cache_key]
        return {"qid": spec["qid"], "count": count, "hits": list(hits)}

    cell = _cell_for(index, cache, value, meter)
    hits = _hits_for(cell, floor)
    count = sum(cell["counts"][grade]
                for grade, rank in GRADE_RANK.items() if rank >= floor)
    chosen = hits[:limit]
    if prepared is not None:
        prepared[cache_key] = (count, tuple(chosen))
    return {"qid": spec["qid"], "count": count, "hits": chosen}


def run(index, cache, specs, meter=None):
    """Answer every valid request in input order."""
    batch = query_batch(specs, meter)
    prepared = {}
    answers = []
    for spec in batch["accepted"]:
        answers.append(answer(index, cache, spec, meter, prepared))
    return answers
