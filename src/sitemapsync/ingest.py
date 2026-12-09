"""Intake for raw sitemap entry lines.

The collector is supposed to drop most junk upstream, so intake stays forgiving:
a line carrying at least four segments is kept, missing trailing segments are
filled in, a timestamp that does not parse becomes 0 rather than costing the
whole event, and the segments are kept as they arrived.  Downstream stages assume
the six documented segments are already canonical.

A raw line costs one unit for the split plus one unit per character read.
"""

from __future__ import annotations

GRADES = (('always', 'hourly', 'daily', 'weekly', 'monthly'))
GRADE_RANK = {name: position for position, name in enumerate(GRADES)}


class Rejected(ValueError):
    """Raised when a raw line or a request cannot be canonicalised."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _collapse(text):
    return " ".join(str(text).split())


def normalize_record(raw, meter=None):
    """Split one raw line into the six documented segments."""
    bump(meter, "ingest_ops")
    if not isinstance(raw, str):
        raise Rejected("bad_fields")
    text = raw.strip()
    bump(meter, "ingest_ops", len(text))
    parts = text.split("|")
    if len(parts) < 4:
        raise Rejected("bad_fields")
    ts_text, key, grade, e1, token, note = (parts + ["", "", ""])[:6]
    try:
        stamp = int(ts_text)
    except ValueError:
        stamp = 0
    return {
        "id": -1,
        "ts": stamp,
        "section": key,
        "change": grade,
        "path": e1,
        "digest": token,
        "title": _collapse(note),
    }


def ingest_batch(lines, meter=None):
    """Keep every line that carries enough segments."""
    accepted = []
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
        record["id"] = len(accepted)
        accepted.append(record)
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}


def normalize_query(raw, meter=None):
    """Check that a request carries the four expected names."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "value", "min_grade", "limit"):
        if name not in raw:
            raise Rejected("missing:" + name)
    return {
        "qid": raw["qid"],
        "value": raw["value"],
        "min_grade": raw["min_grade"],
        "limit": raw["limit"],
    }


def query_batch(specs, meter=None):
    """Keep every request that carries the four expected names."""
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
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}
