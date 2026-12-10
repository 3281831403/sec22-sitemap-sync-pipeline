"""End to end wiring of the crawl shard."""

from __future__ import annotations

import struct
import zlib

from . import cache as cache_module
from . import index as index_module
from . import ingest as ingest_module
from . import query as query_module
from . import report as report_module
from .ingest import bump

HEADER = b"SSP1P1"
DEFAULT_CAPACITY = cache_module.DEFAULT_CAPACITY


class Pipeline:
    """Model state for one crawl shard."""

    def __init__(self, capacity=DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity)
        self._meter = {}
        self._answers = []
        self._truth = None
        self._reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, lines):
        """Canonicalise and file a batch; refused lines change nothing."""
        lines = list(lines)
        self._truth = None
        batch = ingest_module.ingest_batch(lines, meter=self._meter, filed=self._index.filed())
        accepted = 0
        for record in batch["accepted"]:
            if self._index.add(record, self._meter):
                accepted += 1
            else:
                batch["rejected"].append({"index": -1, "reason": "duplicate_digest"})
                batch["reasons"]["duplicate_digest"] = batch["reasons"].get("duplicate_digest", 0) + 1
        if accepted:
            self._cache.clear()
        bump(self._meter, "rows_seen", len(lines))
        bump(self._meter, "accepted", accepted)
        bump(self._meter, "rejected", len(batch["rejected"]))
        bump(self._meter, "records", accepted)
        for reason, count in batch["reasons"].items():
            self._reasons[reason] = self._reasons.get(reason, 0) + count
        return {"accepted": accepted, "rejected": len(batch["rejected"]),
                "reasons": dict(batch["reasons"])}

    def query(self, specs, truth=None):
        """Answer every well formed request; refused ones leave no answer."""
        specs = list(specs)
        if truth is not None:
            self._truth = truth
        batch = ingest_module.query_batch(specs, self._meter)
        answers = query_module.run(self._index, self._cache, batch["accepted"], self._meter)
        self._answers = answers
        bump(self._meter, "requests", len(specs))
        bump(self._meter, "answered", len(answers))
        bump(self._meter, "refused_requests", len(batch["rejected"]))
        for reason, count in batch["reasons"].items():
            key = "query:" + reason
            self._reasons[key] = self._reasons.get(key, 0) + count
        return answers

    def snapshot(self):
        """A self contained, compressed description of the model.

        Both halves are canonical - built from sorted state, never from the
        order records or requests happened to arrive in - so the same model
        always writes the same bytes.
        """
        index_blob = self._index.dump()
        body = struct.pack(">I", len(index_blob)) + index_blob + self._cache.dump()
        return HEADER + zlib.compress(body, 9)

    def restore(self, data):
        """Load a model back from ``snapshot`` bytes."""
        if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
            raise ValueError("bad pipeline header")
        body = zlib.decompress(bytes(data)[len(HEADER):])
        width = struct.unpack(">I", body[:4])[0]
        index_blob = body[4:4 + width]
        self._index = index_module.Index.load(index_blob)
        self._cache = cache_module.Cache.load(body[4 + width:], self._index, self._cache.capacity)
        return self

    def metrics(self):
        out = dict(self._meter)
        out["entries"] = self._index.entries()
        out["keys"] = len(self._index.keys())
        out["version"] = self._index.version
        out["cache_entries"] = len(self._cache.entries())
        out["cache_capacity"] = self._cache.capacity
        out["rejected_reasons"] = dict(self._reasons)
        return out

    def report(self, truth=None):
        metrics = self.metrics()
        metrics["bytes"] = len(self.snapshot())
        return report_module.build(self._answers, truth or self._truth, metrics)


def run(lines, specs, truth=None, capacity=DEFAULT_CAPACITY):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline(capacity)
    pipe.ingest(lines)
    answers = pipe.query(specs, truth)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {
        "answers": answers,
        "report": summary,
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
