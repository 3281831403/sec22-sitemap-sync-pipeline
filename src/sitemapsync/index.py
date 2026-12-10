"""Per-key counters and the leading identifiers.

Every accepted record is filed under three families: ``section``, ``change``
and ``path``.  A cell keeps the total number of records, the per-grade counts
and, for every grade, the leading five hits ordered by descending timestamp
and ascending identifier.  Only this aggregate view is retained, so the size
of the stored structure is independent of the batch length.

``dump`` serialises the cells into a compact, order independent byte string:
cells, string tables and hit lists are all sorted, so two batches that differ
only in ingestion order produce identical bytes.
"""

from __future__ import annotations

import struct

from .ingest import GRADES, GRADE_RANK, bump

FAMILIES = ("section", "change", "path")
FAMILY_CODE = {name: position for position, name in enumerate(FAMILIES)}
TOP = 5
HEADER = b"SSP2I1"

# One filed record touches one cell in every family.
_RECORD_FEE = 3
_U8 = struct.Struct(">B")
_U16 = struct.Struct(">H")
_U32 = struct.Struct(">I")


def _hit_key(hit):
    # Newest first; ties break on the identifier ascending.
    return (-hit[0], hit[1])


class Index:
    """Counters keyed by ``(family, value)`` with per-grade leading hits."""

    def __init__(self):
        self._cells = {}
        self._seen = set()
        self._version = 0

    @property
    def version(self):
        return self._version

    def has_digest(self, token):
        return token in self._seen

    def add(self, record, meter=None):
        """File one accepted record under every family."""
        bump(meter, "index_ops", _RECORD_FEE)
        self._version += 1
        self._seen.add(record["digest"])
        hit = (record["ts"], record["digest"], record["path"], record["section"])
        for family in FAMILIES:
            value = record[family]
            cell = self._cells.get((family, value))
            if cell is None:
                cell = {"n": 0, "counts": {grade: 0 for grade in GRADES},
                        "by_grade": {grade: [] for grade in GRADES}}
                self._cells[(family, value)] = cell
            grade = record["change"]
            cell["n"] += 1
            cell["counts"][grade] += 1
            bucket = cell["by_grade"][grade]
            bucket.append(hit)
            bucket.sort(key=_hit_key)
            del bucket[TOP:]

    def examine(self, family, value, meter=None):
        """Return a snapshot of one cell, or an empty cell when unknown."""
        cell = self._cells.get((family, value))
        if cell is None:
            return {"n": 0,
                    "counts": {grade: 0 for grade in GRADES},
                    "by_grade": {grade: [] for grade in GRADES}}
        return self._public_cell(family, value, cell)

    def entries(self):
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    @staticmethod
    def _hit_dict(hit, grade):
        return {"id": hit[1], "ts": hit[0], "section": hit[3],
                "change": grade, "path": hit[2]}

    def _public_cell(self, family, value, cell):
        by_grade = {}
        for grade in GRADES:
            bucket = cell["by_grade"][grade]
            if family == "section":
                by_grade[grade] = [
                    {"id": token, "ts": ts, "section": value,
                     "change": grade, "path": path}
                    for ts, token, path, _section in bucket]
            elif family == "change":
                by_grade[grade] = [
                    {"id": token, "ts": ts, "section": section_name,
                     "change": value, "path": path}
                    for ts, token, path, section_name in bucket]
            else:
                by_grade[grade] = [
                    {"id": token, "ts": ts, "section": section_name,
                     "change": grade, "path": value}
                    for ts, token, _path, section_name in bucket]
        return {"n": cell["n"],
                "counts": dict(cell["counts"]),
                "by_grade": by_grade}

    # ------------------------------------------------------------------ dump
    def dump(self, meter=None):
        """Serialise every cell deterministically."""
        parts = [HEADER, _U32.pack(self._version)]

        paths = sorted({value for (family, value) in self._cells
                        if family == "path"})
        path_ref = {value: position for position, value in enumerate(paths)}
        sections = sorted({value for (family, value) in self._cells
                           if family == "section"})
        section_ref = {value: position for position, value in enumerate(sections)}

        tokens = set()
        for cell in self._cells.values():
            for bucket in cell["by_grade"].values():
                for _ts, token, _path, _section in bucket:
                    tokens.add(token)
        tokens = sorted(tokens)
        token_ref = {value: position for position, value in enumerate(tokens)}

        parts.append(_U16.pack(len(paths)))
        for value in paths:
            encoded = value.encode("utf-8")
            parts.append(_U8.pack(len(encoded)))
            parts.append(encoded)
        parts.append(_U16.pack(len(sections)))
        for value in sections:
            encoded = value.encode("utf-8")
            parts.append(_U8.pack(len(encoded)))
            parts.append(encoded)
        parts.append(_U16.pack(len(tokens)))
        for value in tokens:
            parts.append(value.encode("ascii"))

        ordered = sorted(self._cells.items(),
                         key=lambda item: (FAMILY_CODE[item[0][0]], item[0][1]))
        parts.append(_U16.pack(len(ordered)))
        for (family, value), cell in ordered:
            encoded_value = value.encode("utf-8")
            parts.append(_U8.pack(FAMILY_CODE[family]))
            parts.append(_U8.pack(len(encoded_value)))
            parts.append(encoded_value)
            parts.append(_U32.pack(cell["n"]))
            present = [grade for grade in GRADES if cell["counts"][grade]]
            parts.append(_U8.pack(len(present)))
            for grade in present:
                bucket = cell["by_grade"][grade]
                parts.append(_U8.pack(GRADE_RANK[grade]))
                parts.append(_U32.pack(cell["counts"][grade]))
                parts.append(_U8.pack(len(bucket)))
                for ts, token, path, section in bucket:
                    parts.append(_U32.pack(ts))
                    parts.append(_U16.pack(token_ref[token]))
                    parts.append(_U8.pack(path_ref[path]))
                    parts.append(_U8.pack(section_ref[section]))
        return b"".join(parts)

    @classmethod
    def load(cls, data):
        """Rebuild an index from a byte string produced by :meth:`dump`."""
        if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
            raise ValueError("bad index header")
        data = bytes(data)
        pos = len(HEADER)

        def read(fmt):
            nonlocal pos
            size = fmt.size
            (value,) = fmt.unpack(data[pos:pos + size])
            pos += size
            return value

        def read_string(length_fmt):
            nonlocal pos
            length = read(length_fmt)
            value = data[pos:pos + length].decode("utf-8")
            pos += length
            return value

        instance = cls()
        instance._version = read(_U32)
        paths = [read_string(_U8) for _ in range(read(_U16))]
        sections = [read_string(_U8) for _ in range(read(_U16))]
        token_count = read(_U16)
        tokens = []
        for _ in range(token_count):
            tokens.append(data[pos:pos + 16].decode("ascii"))
            pos += 16
        for _ in range(read(_U16)):
            family = FAMILIES[read(_U8)]
            value = read_string(_U8)
            total = read(_U32)
            cell = {"n": total,
                    "counts": {grade: 0 for grade in GRADES},
                    "by_grade": {grade: [] for grade in GRADES}}
            for _grade_slot in range(read(_U8)):
                grade = GRADES[read(_U8)]
                count = read(_U32)
                cell["counts"][grade] = count
                for _hit_slot in range(read(_U8)):
                    ts = read(_U32)
                    token = tokens[read(_U16)]
                    path = paths[read(_U8)]
                    section = sections[read(_U8)]
                    cell["by_grade"][grade].append((ts, token, path, section))
                    instance._seen.add(token)
            instance._cells[(family, value)] = cell
        return instance
