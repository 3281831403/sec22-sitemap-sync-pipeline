"""Read-through front store in front of the index.

The store is keyed by the value a request names, keeps whatever was stored last
and hands it straight back.  ``entries`` and ``dump`` walk the mapping as it is,
which is the order requests happened to arrive in.
"""

from __future__ import annotations

import json

from .ingest import bump

DEFAULT_CAPACITY = 8
HEADER = b"SSP1C1"


class Cache:
    """Front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = int(capacity)
        self._items = {}

    def lookup(self, family, value, meter=None):
        bump(meter, "query_ops", 2)
        slot = self._items.get(value)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        return slot["cell"]

    def store(self, family, value, cell, meter=None):
        self._items[value] = {"family": family, "cell": cell}

    def peek(self, family, value):
        slot = self._items.get(value)
        return None if slot is None else slot["cell"]

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["family"], value, slot["cell"]) for value, slot in self._items.items()]

    def dump(self, meter=None):
        rows = [[slot["family"], value, slot["cell"]]
                for value, slot in self._items.items()]
        return HEADER + json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
