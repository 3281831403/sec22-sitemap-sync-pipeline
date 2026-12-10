"""Intake for raw sitemap entry lines and request mappings.

Intake is strict: only a wire line with the six documented segments, a ten
digit timestamp inside the published window, a canonical section, grade, path
and digest, a non empty title of bounded length, and a digest not repeated in
the same batch reaches the model.  Everything else is refused by position with
a reason and leaves no trace behind.

A raw line costs one unit to read and one more unit when it canonicalises into
an accepted record.
"""

from __future__ import annotations

import re

GRADES = ('always', 'hourly', 'daily', 'weekly', 'monthly')
GRADE_RANK = {name: position for position, name in enumerate(GRADES)}

KEY_MAX = 16
PATH_MAX = 48
TITLE_MAX = 90
TOKEN_LEN = 16
LIMIT_MAX = 5
TS_MIN = 1_600_000_000
TS_MAX = 1_900_000_000

_TS = re.compile(r"[0-9]{10}\Z")
_KEY = re.compile(r"[a-z][a-z0-9_-]{1,15}\Z")
_PATH = re.compile(r"(?:/[a-z0-9._-]+)+\Z")
_TOKEN = re.compile(r"[0-9a-f]{%d}\Z" % TOKEN_LEN)


class Rejected(ValueError):
    """Raised when a raw line or a request cannot be canonicalised.

    A known code is refused on its own; a request that raises anything else is
    refused too, so one bad mapping never costs the rest of its batch.
    """


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _collapse(text):
    return " ".join(str(text).split())


def normalize_record(raw, meter=None):
    """Split and validate one raw line into the six documented segments."""
    bump(meter, "ingest_ops")
    if not isinstance(raw, str):
        raise Rejected("bad_fields")
    text = raw.strip()
    parts = text.split("|")
    if len(parts) != 6:
        raise Rejected("bad_fields")
    ts_text, key, grade, path, token, title = parts

    ts_text = ts_text.strip()
    if not _TS.match(ts_text):
        raise Rejected("bad_timestamp")
    stamp = int(ts_text)
    if not TS_MIN <= stamp <= TS_MAX:
        raise Rejected("bad_timestamp")

    key = key.strip().lower()
    if not key or len(key) > KEY_MAX or not _KEY.match(key):
        raise Rejected("bad_section")

    grade = grade.strip().lower()
    if grade not in GRADE_RANK:
        raise Rejected("bad_change")

    path = path.strip().lower()
    if not path or len(path) > PATH_MAX or not _PATH.match(path):
        raise Rejected("bad_path")

    token = token.strip()
    if not _TOKEN.match(token):
        raise Rejected("bad_digest")

    title = _collapse(title)
    if not title or len(title) > TITLE_MAX:
        raise Rejected("bad_title")

    return {
        "id": token,
        "ts": stamp,
        "section": key,
        "change": grade,
        "path": path,
        "digest": token,
        "title": title,
    }


def _canonical_key(record):
    """Order records that share a digest without consulting arrival order."""
    return (record["ts"], record["section"], record["change"],
            record["path"], record["title"])


def ingest_batch(lines, meter=None, filed=()):
    """Keep every valid line; refuse malformed and repeated-digest lines.

    Accepted records come out ordered by digest, and a digest repeated inside
    the batch settles on the same record whichever line arrived first, so what
    the pipeline files never depends on arrival order.  A digest in ``filed``
    - one an earlier batch already kept - is refused with ``duplicate_digest``.
    """
    filed = filed if isinstance(filed, (set, frozenset)) else set(filed)
    records = {}
    rejected = []
    reasons = {}
    for position, raw in enumerate(lines):
        try:
            record = normalize_record(raw, meter)
        except Rejected as exc:
            code = str(exc)
            reasons[code] = reasons.get(code, 0) + 1
            rejected.append({"index": position, "reason": code})
            continue
        token = record["digest"]
        if token in filed:
            reasons["duplicate_digest"] = reasons.get("duplicate_digest", 0) + 1
            rejected.append({"index": position, "reason": "duplicate_digest"})
            continue
        current = records.get(token)
        if current is not None:
            reasons["duplicate_digest"] = reasons.get("duplicate_digest", 0) + 1
            rejected.append({"index": position, "reason": "duplicate_digest"})
            if _canonical_key(record) > _canonical_key(current):
                records[token] = record
            continue
        records[token] = record
    accepted = [records[token] for token in sorted(records)]
    rejected.sort(key=lambda item: item["index"])
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}


def normalize_query(raw, meter=None):
    """Check and canonicalise one request mapping."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "value", "min_grade", "limit"):
        if name not in raw:
            raise Rejected("missing:" + name)

    qid = raw["qid"]
    if not isinstance(qid, str) or not qid.strip():
        raise Rejected("bad_qid")

    value = raw["value"]
    if not isinstance(value, str) or not value.strip():
        raise Rejected("bad_value")
    value = value.strip().lower()

    grade = raw["min_grade"]
    if not isinstance(grade, str) or grade.strip().lower() not in GRADE_RANK:
        raise Rejected("bad_min_grade")
    grade = grade.strip().lower()

    limit = raw["limit"]
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise Rejected("bad_limit")
    if limit < 1 or limit > LIMIT_MAX:
        raise Rejected("bad_limit")

    return {"qid": qid, "value": value, "min_grade": grade, "limit": limit}


def query_batch(specs, meter=None):
    """Keep every well formed request; refuse the rest individually."""
    accepted = []
    rejected = []
    reasons = {}
    for position, raw in enumerate(specs):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            code = str(exc)
            reasons[code] = reasons.get(code, 0) + 1
            rejected.append({"index": position, "reason": code})
        except (TypeError, ValueError) as exc:
            code = "bad_request"
            reasons[code] = reasons.get(code, 0) + 1
            rejected.append({"index": position, "reason": code})
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}
