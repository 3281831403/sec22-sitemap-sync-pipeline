"""End to end wiring of the crawl shard."""

from __future__ import annotations

import json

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

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, lines):
        lines = list(lines)
        for line in lines:
            try:
                ingest_module.normalize_record(line, self._meter)
            except ingest_module.Rejected:
                pass
        batch = ingest_module.ingest_batch(lines, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        bump(self._meter, "rows_seen", len(lines))
        bump(self._meter, "accepted", len(lines))
        bump(self._meter, "records", len(batch["accepted"]))
        return {"accepted": len(lines), "rejected": 0}

    def query(self, specs):
        specs = list(specs)
        answers = query_module.run(self._index, self._cache, specs, self._meter)
        self._answers = answers
        bump(self._meter, "requests", len(specs))
        bump(self._meter, "answered", len(answers))
        return answers

    def snapshot(self):
        payload = {
            "records": getattr(self._index, "_records", []),
            "cache": self._cache.entries(),
            "index": self._index.dump().decode("latin-1"),
        }
        return HEADER + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    def metrics(self):
        out = dict(self._meter)
        out["entries"] = self._index.entries()
        out["keys"] = self._index.entries()
        out["cache_entries"] = len(self._cache.entries())
        out["version"] = self._index.version
        return out

    def report(self, truth=None):
        metrics = self.metrics()
        metrics["bytes"] = len(self.snapshot())
        return report_module.build(self._answers, truth, metrics)


def run(lines, specs, truth=None, capacity=DEFAULT_CAPACITY):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline(capacity)
    pipe.ingest(lines)
    answers = pipe.query(specs)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {
        "answers": answers,
        "report": summary,
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
