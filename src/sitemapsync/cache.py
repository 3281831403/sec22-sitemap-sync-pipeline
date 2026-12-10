"""Bounded read-through front store in front of the index.

The store is keyed by a request key - the value the request names and the
lowest grade it accepts.  Its public counters are exactly the index's own
``examine`` view of that value, and it remembers the answer it built alongside
them, so a repeated request short-circuits without touching the index.

It keeps at most ``capacity`` entries and evicts the least recently used one; a
capacity of zero still keeps the single most recent entry.  ``entries`` and
``dump`` walk the mapping from the least recently used entry to the most
recently used one, so what the store writes never depends on the order
requests happened to arrive in.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 48
HIT_FIELDS = ("id", "ts", "section", "change", "path")
HEADER = b"SSP1C1"


def _slot(n, top, count, hits):
    return {
        "n": int(n),
        "top": list(top),
        "count": int(count),
        "hits": tuple({field: hit[field] for field in HIT_FIELDS} for hit in hits),
    }


class Cache:
    """Bounded front store of per-value counters and answers."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = int(capacity)
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def _bound(self):
        return self._capacity if self._capacity > 0 else 1

    def lookup(self, family, key, meter=None):
        slot = self._items.get((family, key))
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        self._items.move_to_end((family, key))
        return slot

    def store(self, family, key, cell, meter=None):
        slot = _slot(cell["n"], cell["top"], cell["count"], cell["hits"])
        self._items[(family, key)] = slot
        self._items.move_to_end((family, key))
        while len(self._items) > self._bound():
            self._items.popitem(last=False)

    def peek(self, family, key):
        return self._items.get((family, key))

    def clear(self):
        self._items.clear()

    def entries(self):
        """The public counter view of every stored cell, sorted by key."""
        rows = []
        for (family, key), cell in sorted(self._items.items()):
            value = key[0] if isinstance(key, tuple) and key else key
            rows.append((family, value, {"n": cell["n"], "top": list(cell["top"])}))
        return rows

    def dump(self, meter=None):
        rows = []
        for (family, key), cell in sorted(self._items.items()):
            rows.append([family, list(key), cell["n"], cell["top"], cell["count"],
                         [[hit[field] for field in HIT_FIELDS] for hit in cell["hits"]]])
        return HEADER + json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    @classmethod
    def load(cls, data, index=None, capacity=DEFAULT_CAPACITY):
        if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
            raise ValueError("bad cache header")
        payload = json.loads(bytes(data)[len(HEADER):].decode("utf-8"))
        instance = cls(index, capacity)
        for family, key, n, top, count, hits in payload:
            instance._items[(family, tuple(key))] = _slot(
                n, top, count,
                [{field: (int(value) if field == "ts" else value)
                  for field, value in zip(HIT_FIELDS, hit)} for hit in hits])
        return instance
