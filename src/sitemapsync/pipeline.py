"""End to end wiring of the crawl shard."""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest as ingest_module
from . import query as query_module
from . import report as report_module
from .ingest import bump

HEADER = b"SSP2P1"
DEFAULT_CAPACITY = 48


class Pipeline:
    """Model state for one crawl shard."""

    def __init__(self, capacity=DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity)
        self._capacity = capacity
        self._meter = {}
        self._answers = []
        self._last_rejected = 0

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, lines):
        lines = list(lines)
        bump(self._meter, "rows_seen", len(lines))
        batch = ingest_module.ingest_batch(lines, self._meter, self._index._seen)
        accepted = batch["accepted"]
        for record in accepted:
            self._index.add(record, self._meter)
        # New data invalidates every cached counter.
        if accepted:
            self._cache.clear()
        bump(self._meter, "accepted", len(accepted))
        bump(self._meter, "rejected", len(batch["rejected"]))
        bump(self._meter, "records", len(accepted))
        self._last_rejected = len(batch["rejected"])
        return {"accepted": len(accepted), "rejected": len(batch["rejected"]),
                "reasons": dict(batch["reasons"])}

    def query(self, specs):
        specs = list(specs)
        answers = query_module.run(self._index, self._cache, specs, self._meter)
        self._answers = answers
        bump(self._meter, "requests", len(specs))
        bump(self._meter, "answered", len(answers))
        return answers

    def snapshot(self):
        """Deterministic byte string: order independent and append stable."""
        return HEADER + self._index.dump() + self._cache.dump()

    def metrics(self):
        out = dict(self._meter)
        out["entries"] = self._index.entries()
        out["keys"] = self._index.entries()
        out["cache_entries"] = len(self._cache.entries())
        out["version"] = self._index.version
        out["capacity"] = self._capacity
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
