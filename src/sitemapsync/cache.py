"""Bounded read-through front store in front of the index.

The store is keyed by the ``(family, value)`` a request names and keeps the
cell the index handed back.  Eviction is least-recently-used: a lookup or a
store touches the slot.  Capacity ``0`` still keeps the single freshest slot,
capacity ``1`` keeps exactly the last used key, and any larger capacity holds
at most that many slots.

Cells handed out are immutable views of the index at store time; the pipeline
invalidates the whole store whenever new records enter the index, so a cached
counter can never disagree with the underlying structure.
"""

from __future__ import annotations

import struct
from collections import OrderedDict

from .ingest import GRADES, GRADE_RANK, bump
from .index import FAMILIES, FAMILY_CODE

HEADER = b"SSP2C1"

_U8 = struct.Struct(">B")
_U16 = struct.Struct(">H")
_U32 = struct.Struct(">I")


class Cache:
    """Front store of per-key cells with LRU eviction."""

    def __init__(self, index, capacity=48):
        self._index = index
        capacity = int(capacity)
        # Capacity 0 still holds the single freshest slot.
        self._capacity = max(1, capacity)
        self._items = OrderedDict()
        self._version = -1

    def lookup(self, family, value, meter=None):
        """Return a cached cell, or ``None`` on a miss."""
        slot = self._items.get((family, value))
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end((family, value))
        bump(meter, "cache_hits")
        return slot["cell"]

    def store(self, family, value, cell, meter=None):
        """Insert a cell, evicting the least recently used slot."""
        key = (family, value)
        if key in self._items:
            self._items.move_to_end(key)
        self._items[key] = {"family": family, "cell": cell}
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, family, value):
        slot = self._items.get((family, value))
        return None if slot is None else slot["cell"]

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["family"], value, slot["cell"])
                for (family, value), slot in self._items.items()]

    def dump(self, meter=None):
        """Deterministic compact serialisation of the held cells."""
        parts = [HEADER, _U16.pack(len(self._items))]
        ordered = sorted(self._items.items(),
                         key=lambda item: (FAMILY_CODE[item[0][0]], item[0][1]))

        strings = set()
        for (family, value), slot in ordered:
            strings.add(value)
            cell = slot["cell"]
            for grade in GRADES:
                for hit in cell["by_grade"][grade]:
                    strings.add(hit["section"])
                    strings.add(hit["path"])
                    strings.add(hit["id"])
        strings = sorted(strings)
        refs = {value: position for position, value in enumerate(strings)}
        parts.append(_U16.pack(len(strings)))
        for value in strings:
            encoded = value.encode("utf-8")
            parts.append(_U8.pack(len(encoded)))
            parts.append(encoded)

        for (family, value), slot in ordered:
            cell = slot["cell"]
            parts.append(_U8.pack(FAMILY_CODE[family]))
            parts.append(_U16.pack(refs[value]))
            parts.append(_U32.pack(cell["n"]))
            present = [grade for grade in GRADES if cell["counts"].get(grade)]
            parts.append(_U8.pack(len(present)))
            for grade in present:
                hits = cell["by_grade"][grade]
                parts.append(_U8.pack(GRADE_RANK[grade]))
                parts.append(_U32.pack(cell["counts"][grade]))
                parts.append(_U8.pack(len(hits)))
                for hit in hits:
                    parts.append(_U32.pack(hit["ts"]))
                    parts.append(_U16.pack(refs[hit["id"]]))
                    parts.append(_U16.pack(refs[hit["section"]]))
                    parts.append(_U16.pack(refs[hit["path"]]))
        return b"".join(parts)

    @classmethod
    def load(cls, data, index, capacity=48):
        if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
            raise ValueError("bad cache header")
        data = bytes(data)
        pos = len(HEADER)

        def read(fmt):
            nonlocal pos
            (value,) = fmt.unpack(data[pos:pos + fmt.size])
            pos += fmt.size
            return value

        def read_string():
            nonlocal pos
            length = read(_U8)
            value = data[pos:pos + length].decode("utf-8")
            pos += length
            return value

        instance = cls(index, capacity)
        slot_count = read(_U16)
        strings = [read_string() for _ in range(read(_U16))]
        for _ in range(slot_count):
            family = FAMILIES[read(_U8)]
            value = strings[read(_U16)]
            total = read(_U32)
            cell = {"n": total,
                    "counts": {grade: 0 for grade in GRADES},
                    "by_grade": {grade: [] for grade in GRADES}}
            for _grade_slot in range(read(_U8)):
                grade = GRADES[read(_U8)]
                cell["counts"][grade] = read(_U32)
                hits = []
                for _hit_slot in range(read(_U8)):
                    ts = read(_U32)
                    token = strings[read(_U16)]
                    section = strings[read(_U16)]
                    path = strings[read(_U16)]
                    hits.append({"id": token, "ts": ts, "section": section,
                                 "change": grade, "path": path})
                cell["by_grade"][grade] = hits
            instance._items[(family, value)] = {"family": family, "cell": cell}
        return instance
