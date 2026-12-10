"""Intake for raw sitemap entry lines and query specs.

A wire line carries six pipe separated segments::

    ts|section|change|path|digest|title

Intake is strict: any line that cannot be canonicalised against the documented
shapes is refused (and therefore never reaches the model).  Section, change and
path segments are normalised (trim + lower case); a repeated digest refuses the
whole line so the stored state never carries duplicate entries.

Requests follow the same rule: a spec missing a field, carrying an empty or
wrongly typed value, an unknown grade or a limit outside 1..5 is refused
without disturbing the other requests.

Work is counted in abstract units via the supplied meter.
"""

from __future__ import annotations

import re

GRADES = ("always", "hourly", "daily", "weekly", "monthly")
GRADE_RANK = {name: position for position, name in enumerate(GRADES)}

TS_MIN = 1_600_000_000
TS_MAX = 1_900_000_000
KEY_MAX = 16
E1_MAX = 48
NOTE_MAX = 90
TOKEN_LEN = 16
MAX_LIMIT = 5

_KEY = re.compile(r"[a-z][a-z0-9_-]{1,15}\Z")
_E1 = re.compile(r"(?:/[a-z0-9._-]+)+\Z")
_TOKEN = re.compile(r"[0-9a-f]{%d}\Z" % TOKEN_LEN)
_TS = re.compile(r"[0-9]{10}\Z")

# One accepted line costs a base fee plus one unit per segment that actually
# needed normalising; a refused line costs a single unit.
_ACCEPT_FEE = 4
_NORMALISE_FEE = 1
_REJECT_FEE = 1
_EXPECTED_SEGMENTS = 6


class Rejected(ValueError):
    """Raised when a raw line or a request cannot be canonicalised."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _collapse(text):
    return " ".join(str(text).split())


def normalize_record(raw, meter=None, seen=None):
    """Split and validate one raw line into the documented record."""
    if not isinstance(raw, str):
        bump(meter, "ingest_ops", _REJECT_FEE)
        raise Rejected("bad_fields")
    text = raw.strip()
    parts = text.split("|")
    if len(parts) != _EXPECTED_SEGMENTS:
        bump(meter, "ingest_ops", _REJECT_FEE)
        raise Rejected("bad_fields")
    ts_text, key_raw, grade_raw, e1_raw, token_raw, note_raw = parts

    if not _TS.match(ts_text.strip()):
        bump(meter, "ingest_ops", _REJECT_FEE)
        raise Rejected("bad_ts")
    stamp = int(ts_text)
    if not TS_MIN <= stamp <= TS_MAX:
        bump(meter, "ingest_ops", _REJECT_FEE)
        raise Rejected("bad_ts")

    dirty = 0
    key = key_raw.strip().lower()
    if key != key_raw:
        dirty += 1
    if not key or len(key) > KEY_MAX or not _KEY.match(key):
        bump(meter, "ingest_ops", _REJECT_FEE)
        raise Rejected("bad_section")

    grade = grade_raw.strip().lower()
    if grade != grade_raw:
        dirty += 1
    if grade not in GRADE_RANK:
        bump(meter, "ingest_ops", _REJECT_FEE)
        raise Rejected("bad_change")

    e1 = e1_raw.strip().lower()
    if e1 != e1_raw:
        dirty += 1
    if not e1 or len(e1) > E1_MAX or not _E1.match(e1):
        bump(meter, "ingest_ops", _REJECT_FEE)
        raise Rejected("bad_path")

    token = token_raw.strip()
    if not _TOKEN.match(token):
        bump(meter, "ingest_ops", _REJECT_FEE)
        raise Rejected("bad_digest")

    note = _collapse(note_raw)
    if not note or len(note) > NOTE_MAX:
        bump(meter, "ingest_ops", _REJECT_FEE)
        raise Rejected("bad_title")

    if seen is not None:
        if token in seen:
            bump(meter, "ingest_ops", _REJECT_FEE)
            raise Rejected("duplicate_digest")
        seen.add(token)

    bump(meter, "ingest_ops", _ACCEPT_FEE + dirty * _NORMALISE_FEE)
    return {
        "id": token,
        "ts": stamp,
        "section": key,
        "change": grade,
        "path": e1,
        "digest": token,
        "title": note,
    }


def ingest_batch(lines, meter=None, seen=None):
    """Validate every line; refused lines never enter the accepted batch."""
    accepted = []
    rejected = []
    reasons = {}
    own_seen = seen if seen is not None else set()
    for position, raw in enumerate(lines):
        try:
            record = normalize_record(raw, meter, own_seen)
        except Rejected as exc:
            code = str(exc)
            reasons[code] = reasons.get(code, 0) + 1
            rejected.append({"index": position, "reason": code})
            continue
        accepted.append(record)
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}


def normalize_query(raw, meter=None):
    """Validate and canonicalise one request mapping."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "value", "min_grade", "limit"):
        if name not in raw:
            raise Rejected("missing:" + name)
    qid = raw["qid"]
    if not isinstance(qid, str) or not qid:
        raise Rejected("bad_qid")
    value = raw["value"]
    if not isinstance(value, str) or not value.strip():
        raise Rejected("bad_value")
    grade = raw["min_grade"]
    if not isinstance(grade, str):
        raise Rejected("bad_grade")
    grade = grade.strip().lower()
    if grade not in GRADE_RANK:
        raise Rejected("bad_grade")
    limit = raw["limit"]
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise Rejected("bad_limit")
    if not 1 <= limit <= MAX_LIMIT:
        raise Rejected("bad_limit")
    return {
        "qid": qid,
        "value": value.strip().lower(),
        "min_grade": grade,
        "limit": limit,
    }


def query_batch(specs, meter=None):
    """Refuse bad requests individually so the rest still get answered."""
    accepted = []
    rejected = []
    reasons = {}
    for position, raw in enumerate(specs):
        try:
            spec = normalize_query(raw, meter)
        except Rejected as exc:
            code = str(exc)
            reasons[code] = reasons.get(code, 0) + 1
            rejected.append({"index": position, "reason": code})
            continue
        accepted.append(spec)
    return {"accepted": accepted, "rejected": rejected, "reasons": reasons}
