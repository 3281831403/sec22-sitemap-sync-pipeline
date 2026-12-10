"""Per-key counters and the leading identifiers.

Every accepted record is filed under the families the planners scan.  A cell
keeps the number of records under a ``(family, value)`` pair and, for every
grade, the leading identifiers under that pair sorted by recency, newest
first.  A request with a grade floor is answered by fusing those per-grade
leaders, so an answer never has to walk the raw batch: the model holds a
bounded number of leaders and a little metadata for exactly those leaders.

``dump`` writes the cells and that leader metadata - a description that is
bounded no matter how many records were filed - and ``load`` reads it back.

A record costs three units to file; opening a fresh cell costs one more.
"""

from __future__ import annotations

import heapq
import json
import zlib
from bisect import insort

from .ingest import GRADES, GRADE_RANK, bump

FAMILIES = ("section", "change", "path")
TOP = 8
HEADER = b"SSP1I1"


class Index:
    """Grade aware counters keyed by ``(family, value)``."""

    def __init__(self):
        self._cells = {}
        self._read_keys = set()
        self._meta = {}
        self._paths = {}
        self._filed = set()
        self._refs = {}

    @property
    def version(self):
        return sum(cell["n"] for (family, _value), cell in self._cells.items()
                   if family == "section")

    def note_read(self, family, value, meter=None):
        """Charge one index read when a cell is opened for the first time."""
        key = (family, value)
        if key in self._read_keys:
            return
        self._read_keys.add(key)
        bump(meter, "index_reads")

    def _retain(self, token, ts, path):
        self._refs[token] = self._refs.get(token, 0) + 1
        self._meta[token] = ts
        self._paths[token] = path

    def _release(self, token):
        left = self._refs.get(token, 0) - 1
        if left <= 0:
            self._refs.pop(token, None)
            self._meta.pop(token, None)
            self._paths.pop(token, None)
        else:
            self._refs[token] = left

    def add(self, record, meter=None):
        """File one record; a digest already filed is left untouched."""
        token = record["digest"]
        if token in self._filed:
            bump(meter, "index_ops")
            return False
        self._filed.add(token)
        bump(meter, "index_ops", 3)
        for family in FAMILIES:
            value = record[family]
            grade = record["change"]
            cell = self._cells.get((family, value))
            if cell is None:
                cell = {"n": 0,
                        "counts": {name: 0 for name in GRADES},
                        "ranks": {name: [] for name in GRADES}}
                self._cells[(family, value)] = cell
                bump(meter, "index_ops")
            cell["n"] += 1
            cell["counts"][grade] += 1
            rank = cell["ranks"][grade]
            self._retain(token, record["ts"], record["path"])
            insort(rank, (-record["ts"], token))
            if len(rank) > TOP:
                self._release(rank.pop()[1])
        return True

    def examine(self, family, value, meter=None):
        """The public counter view of one cell, in the documented shape."""
        cell = self._cells.get((family, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell["n"], "top": [token for _ts, token, _grade in self._leaders(cell, 0)]}

    def _leaders(self, cell, floor, width=TOP):
        pool = []
        for name in GRADES:
            if GRADE_RANK[name] >= floor:
                pool.extend((neg_ts, token, name) for neg_ts, token in cell["ranks"][name])
        return heapq.nsmallest(width, pool, key=lambda item: (item[0], item[1]))

    def rank_at(self, family, value, floor, width=TOP):
        """Leading ``(-ts, token, grade)`` triples reaching ``floor``."""
        cell = self._cells.get((family, value))
        if cell is None:
            return []
        return self._leaders(cell, floor, width)

    def count_at(self, family, value, floor):
        """Records under a value whose grade reaches ``floor``."""
        cell = self._cells.get((family, value))
        if cell is None:
            return 0
        return sum(n for name, n in cell["counts"].items()
                   if GRADE_RANK[name] >= floor)

    def record(self, token):
        """The timestamp behind a retained leader, or ``None``."""
        return self._meta.get(token)

    def path(self, token):
        return self._paths.get(token, "")

    def filed(self):
        return self._filed

    def entries(self):
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    def dump(self, meter=None):
        cells = [[family, value, cell["n"],
                  [cell["counts"][name] for name in GRADES],
                  [[[ts, token] for ts, token in cell["ranks"][name]] for name in GRADES]]
                 for (family, value), cell in sorted(self._cells.items())]
        meta = [[token, ts, self._paths.get(token, "")]
                for token, ts in sorted(self._meta.items())]
        payload = {"cells": cells, "meta": meta}
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return HEADER + zlib.compress(body, 9)

    @classmethod
    def load(cls, data):
        if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(zlib.decompress(bytes(data)[len(HEADER):]).decode("utf-8"))
        instance = cls()
        for token, ts, path in payload.get("meta", []):
            instance._meta[token] = int(ts)
            instance._paths[token] = path
            instance._refs[token] = 1
        for family, value, n, counts, ranks in payload.get("cells", []):
            instance._cells[(family, value)] = {
                "n": int(n),
                "counts": {name: int(count) for name, count in zip(GRADES, counts)},
                "ranks": {name: [(int(ts), token) for ts, token in rank]
                          for name, rank in zip(GRADES, ranks)}}
        return instance
