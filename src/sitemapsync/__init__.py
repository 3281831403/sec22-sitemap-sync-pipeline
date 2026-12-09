"""Sitemap delta sync planner

A sync worker files every sitemap entry under the section it belongs to and
the change frequency the publisher declared.  A sync request asks which
entries of one section must be pulled again, newest first.

Stages exchange plain dicts; these shapes are the published contract:

    Record = {"id": int, "ts": int, "section": str, "change": str,
              "path": str, "digest": str, "title": str}
    Cell   = {"n": int, "counts": {grade: int}, "by_grade": {grade: [hit, ...]}}
    Hit    = {"id": int, "ts": int, "section": str, "change": str, "path": str}
    Spec   = {"qid": str, "value": str, "min_grade": str, "limit": int}
    Answer = {"qid": str, "count": int, "hits": [Hit, ...]}

The grade order is always -> hourly -> daily -> weekly -> monthly, from the mildest to the strictest.  Work is
counted in abstract units: every stage charges one unit per item it touches,
and a caller supplied meter collects those charges.
"""

__version__ = "1"
