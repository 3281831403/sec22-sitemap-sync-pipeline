"""Deterministic corpus builders shared by the public checks and the bench.

Nothing here is random in the sense of being unrepeatable: every batch is drawn
from a seeded generator, and the reference reading below is an independent
second pass over the same wire lines.
"""

from __future__ import annotations

import random
import re

KEYS = ('docs', 'blog', 'product', 'support', 'news', 'legal', 'media', 'shop')
GRADES = ('always', 'hourly', 'daily', 'weekly', 'monthly')
E1S = ('/docs/guide/a', '/blog/post/b', '/product/item/c', '/support/faq/d', '/news/room/e', '/legal/terms/f')
NOTES = ('fresh copy', 'hash moved', 'new url', 'title changed', 'image added', 'section split')
WEIGHTS = (0.34, 0.26, 0.18, 0.14, 0.08)
GRADE_RANK = {name: position for position, name in enumerate(GRADES)}
KEY = "section"
GRADE = "change"
E1 = "path"
E2 = "digest"
NOTE = "title"
QUERY_FIELD = "section"
TS_MIN = 1_600_000_000
TS_MAX = 1_900_000_000
KEY_MAX = 16
E1_MAX = 48
NOTE_MAX = 90
TOKEN_LEN = 16
MAX_LIMIT = 5
E1_MAX_SAMPLE = '/ppppppppppppppppppppppppppppppppppppppppppppppp'
E1_LONG_SAMPLE = '/pppppppppppppppppppppppppppppppppppppppppppppppp'

_KEY = re.compile(r"[a-z][a-z0-9_-]{1,15}\Z")
_E1 = re.compile(r"(?:/[a-z0-9._-]+)+\Z")
_TOKEN = re.compile(r"[0-9a-f]{%d}\Z" % TOKEN_LEN)
_TS = re.compile(r"[0-9]{10}\Z")

BAD_KEYS = ('9docs', 'a', '')
BAD_E1S = ('docs/guide', '/', '')
BAD_GRADES = ('unknown', '', 'DAILY2')
BAD_TOKENS = ('0123456789ABCDEF', 'xyz', '0123456789abcde')


def row(ts, key, grade, e1, token, note):
    return "%s|%s|%s|%s|%s|%s" % (ts, key, grade, e1, token, note)


def token_at(value):
    return "%0*x" % (TOKEN_LEN, int(value) % (16 ** TOKEN_LEN))


def make_lines(seed, count, dirty=0.35):
    """Deterministic batch of well formed wire lines."""
    rng = random.Random(seed)
    stamp = 1_700_000_000
    lines = []
    for _ in range(count):
        stamp += rng.randint(7, 29)
        key = rng.choice(KEYS)
        grade = rng.choices(GRADES, weights=WEIGHTS)[0]
        e1 = rng.choice(E1S)
        token = token_at(rng.getrandbits(TOKEN_LEN * 4))
        note = "%s %s" % (rng.choice(NOTES), rng.choice(NOTES))
        if rng.random() < dirty:
            shape = rng.randrange(3)
            if shape == 0:
                key = key.upper()
            elif shape == 1:
                e1 = "  " + e1.upper() + " "
            else:
                grade = grade.upper()
        lines.append(row(stamp, key, grade, e1, token, note))
    return lines


def make_specs(seed, count, limit=5, floor=None, dirty=0.25, focus=None, offset=0):
    """Deterministic batch of request mappings."""
    rng = random.Random(seed)
    pool = KEYS if QUERY_FIELD == KEY else E1S
    if focus is not None:
        pool = pool[:max(1, focus)]
    specs = []
    for position in range(count):
        value = rng.choice(pool)
        grade = floor if floor is not None else rng.choices(GRADES, weights=WEIGHTS)[0]
        if rng.random() < dirty:
            if rng.random() < 0.5:
                value = " " + value.upper() + " "
            else:
                value = value.upper()
        if rng.random() < dirty:
            grade = grade.upper()
        specs.append({
            "qid": "q%05d" % (offset + position),
            "value": value,
            "min_grade": grade,
            "limit": limit,
        })
    return specs


def malformed_lines(count=60):
    """Wire lines covering every refusal reason."""
    out = []
    for position in range(count):
        kind = position % 10
        key = KEYS[position % len(KEYS)]
        grade = GRADES[position % len(GRADES)]
        e1 = E1S[position % len(E1S)]
        token = token_at(position)
        note = "clean line"
        if kind == 0:
            out.append("not-a-line")
        elif kind == 1:
            out.append(row(1_700_000_000, key, grade, e1, token, note).rsplit("|", 1)[0])
        elif kind == 2:
            out.append(row(1_700_000_000, key, grade, e1, token, note) + "|extra")
        elif kind == 3:
            out.append(row(170_000_000, key, grade, e1, token, note))
        elif kind == 4:
            out.append(row(1_500_000_000, key, grade, e1, token, note))
        elif kind == 5:
            out.append(row(1_700_000_000, BAD_KEYS[position % 3], grade, e1, token, note))
        elif kind == 6:
            out.append(row(1_700_000_000, key, BAD_GRADES[position % 3], e1, token, note))
        elif kind == 7:
            out.append(row(1_700_000_000, key, grade, BAD_E1S[position % 3], token, note))
        elif kind == 8:
            out.append(row(1_700_000_000, key, grade, e1, BAD_TOKENS[position % 3], note))
        else:
            if position % 20 == 9:
                out.append(row(1_700_000_000, key, grade, e1, token, "x" * (NOTE_MAX + 5)))
            else:
                out.append(row(1_700_000_000, key, grade, e1, token, "   "))
    return out


def malformed_specs(count=24):
    """Request mappings covering every refusal reason."""
    base = {
        "qid": "x0001",
        "value": E1S[0] if QUERY_FIELD == E1 else KEYS[0],
        "min_grade": GRADES[0],
        "limit": 3,
    }
    out = []
    for position in range(count):
        kind = position % 13
        spec = dict(base)
        spec["qid"] = "z%04d" % position
        if kind == 0:
            del spec["qid"]
        elif kind == 1:
            del spec["value"]
        elif kind == 2:
            del spec["min_grade"]
        elif kind == 3:
            del spec["limit"]
        elif kind == 4:
            spec["value"] = 7
        elif kind == 5:
            spec["value"] = ""
        elif kind == 6:
            spec["min_grade"] = "unknown"
        elif kind == 7:
            spec["limit"] = 0
        elif kind == 8:
            spec["limit"] = MAX_LIMIT + 1
        elif kind == 9:
            spec["limit"] = "3"
        elif kind == 10:
            spec["qid"] = ""
        elif kind == 11:
            out.append(None)
            continue
        else:
            out.append([])
            continue
        out.append(spec)
    return out


def parse_reference(lines):
    """Independent strict reading of a batch, used as ground truth."""
    records = []
    seen = set()
    for line in lines:
        if not isinstance(line, str):
            continue
        parts = line.strip().split("|")
        if len(parts) != 6:
            continue
        ts_text, key, grade, e1, token, note = parts
        if not _TS.match(ts_text.strip()):
            continue
        stamp = int(ts_text)
        if not TS_MIN <= stamp <= TS_MAX:
            continue
        key = key.strip().lower()
        if not key or len(key) > KEY_MAX or not _KEY.match(key):
            continue
        grade = grade.strip().lower()
        if grade not in GRADE_RANK:
            continue
        e1 = e1.strip().lower()
        if not e1 or len(e1) > E1_MAX or not _E1.match(e1):
            continue
        token = token.strip()
        if not _TOKEN.match(token):
            continue
        note = " ".join(note.split())
        if not note or len(note) > NOTE_MAX:
            continue
        if token in seen:
            continue
        seen.add(token)
        records.append({
            "id": token,
            "ts": stamp,
            KEY: key,
            GRADE: grade,
            E1: e1,
            E2: token,
            NOTE: note,
        })
    return records


def reference_answers(records, specs):
    """Exact answer per request from a record list."""
    out = {}
    for spec in specs:
        value = str(spec["value"]).strip().lower()
        floor = GRADE_RANK[str(spec["min_grade"]).strip().lower()]
        limit = int(spec["limit"])
        pool = [record for record in records
                if record[QUERY_FIELD] == value and GRADE_RANK[record[GRADE]] >= floor]
        pool.sort(key=lambda record: (-record["ts"], record["id"]))
        out[spec["qid"]] = (len(pool), tuple(record["id"] for record in pool[:limit]))
    return out


def bucket_answers(lines, specs):
    """Same answer as reference_answers, prepared once per value and floor."""
    records = parse_reference(lines)
    prepared = {}
    for field in (KEY, GRADE, E1):
        table = {}
        for record in records:
            table.setdefault(record[field], {}).setdefault(record[GRADE], []).append(
                (record["ts"], record["id"]))
        for value, per_grade in table.items():
            for floor in range(len(GRADES)):
                pool = []
                for grade, items in per_grade.items():
                    if GRADE_RANK[grade] >= floor:
                        pool.extend(items)
                pool.sort(key=lambda pair: (-pair[0], pair[1]))
                prepared[(field, value, floor)] = [pair[1] for pair in pool]
    out = {}
    for spec in specs:
        value = str(spec["value"]).strip().lower()
        floor = GRADE_RANK[str(spec["min_grade"]).strip().lower()]
        ids = prepared.get((QUERY_FIELD, value, floor), [])
        out[spec["qid"]] = (len(ids), tuple(ids[:int(spec["limit"])]))
    return out


def quality(answers, truth):
    """Number of exact answers and their share."""
    correct = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer["qid"])
        if wanted is None:
            continue
        seen += 1
        if (int(answer["count"]) == int(wanted[0])
                and [hit["id"] for hit in answer["hits"]] == list(wanted[1])):
            correct += 1
    return correct, (float(correct) / seen if seen else 0.0)


def answer_map(answers):
    return {answer["qid"]: (int(answer["count"]), tuple(hit["id"] for hit in answer["hits"]))
            for answer in answers}


def skewed_lines(seed, count):
    """Batch whose query family is heavily skewed towards a hot pool."""
    rng = random.Random(seed)
    stamp = 1_700_000_000
    lines = []
    for _ in range(count):
        stamp += rng.randint(7, 29)
        draw = rng.random()
        key = rng.choice(KEYS)
        e1 = rng.choice(E1S)
        if QUERY_FIELD == KEY:
            pool = KEYS[:3] if draw < 0.60 else (KEYS[3:6] if draw < 0.85 else KEYS)
            key = rng.choice(pool)
        else:
            pool = E1S[:2] if draw < 0.60 else (E1S[2:4] if draw < 0.85 else E1S)
            e1 = rng.choice(pool)
        grade = rng.choices(GRADES, weights=WEIGHTS)[0]
        token = token_at(rng.getrandbits(TOKEN_LEN * 4))
        note = "%s %s" % (rng.choice(NOTES), rng.choice(NOTES))
        if rng.random() < 0.30:
            shape = rng.randrange(3)
            if shape == 0:
                key = key.upper()
            elif shape == 1:
                e1 = "  " + e1.upper() + " "
            else:
                grade = grade.upper()
        lines.append(row(stamp, key, grade, e1, token, note))
    return lines


def skewed_specs(seed, count):
    rng = random.Random(seed)
    specs = []
    for position in range(count):
        draw = rng.random()
        if QUERY_FIELD == KEY:
            pool = KEYS[:3] if draw < 0.60 else (KEYS[3:6] if draw < 0.85 else KEYS)
        else:
            pool = E1S[:2] if draw < 0.60 else (E1S[2:4] if draw < 0.85 else E1S)
        value = rng.choice(pool)
        grade = rng.choices(GRADES, weights=WEIGHTS)[0]
        if rng.random() < 0.25:
            value = value.upper()
        if rng.random() < 0.25:
            grade = grade.upper()
        specs.append({
            "qid": "q%05d" % position,
            "value": value,
            "min_grade": grade,
            "limit": 5,
        })
    return specs
