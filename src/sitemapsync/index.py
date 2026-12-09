"""Per-key counters and the leading identifiers.

Every accepted record is filed under the families the planners scan.  A cell
keeps the number of records and the leading identifiers, sorted ascending.  The
whole record list is kept beside the cells so a planner can still walk the raw
batch when a family it wants was not filed.

``dump`` writes the record list and the cells together so a colleague can replay
a run from one byte string.
"""

from __future__ import annotations

import json

from .ingest import bump

FAMILIES = ("section", "change")
TOP = 3
HEADER = b"SSP1I1"


class Index:
    """Counters keyed by ``(family, value)`` plus the raw record list."""

    def __init__(self):
        self._cells = {}
        self._records = []

    @property
    def version(self):
        return len(self._records)

    def add(self, record, meter=None):
        self._records.append(record)
        bump(meter, "index_ops", 8)
        for family in FAMILIES:
            bump(meter, "index_ops", 2)
            value = record[family]
            cell = self._cells.get((family, value))
            if cell is None:
                cell = {"n": 0, "top": []}
                self._cells[(family, value)] = cell
            cell["n"] += 1
            if record["id"] not in cell["top"]:
                cell["top"].append(record["id"])
                cell["top"].sort()
                del cell["top"][TOP:]

    def examine(self, family, value, meter=None):
        cell = self._cells.get((family, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell["n"], "top": cell["top"]}

    def entries(self):
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    def dump(self, meter=None):
        cells = [[family, value, cell["n"], cell["top"]]
                 for (family, value), cell in self._cells.items()]
        payload = {"records": self._records, "cells": cells}
        return HEADER + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(bytes(data)[len(HEADER):].decode("utf-8"))
        instance = cls()
        instance._records = list(payload.get("records", []))
        for family, value, n, top in payload.get("cells", []):
            instance._cells[(family, value)] = {"n": int(n), "top": list(top)}
        return instance
