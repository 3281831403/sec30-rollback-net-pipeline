"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

The pipeline folds a batch into the counters, answers the probes it is given
and writes one byte string for the whole state.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"RBP1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(rows))
        return {"accepted": len(rows), "rejected": 0}

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        self._answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(requests))
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        return HEADER + self._index.dump() + self._cache.dump()

    def report(self, truth=None):
        summary = report_module.build(self._answers, truth, self.metrics())
        summary[report_module.BYTES] = len(self.snapshot())
        return summary


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(answers, truth, pipe.metrics())
    summary[report_module.BYTES] = len(snapshot)
    return {"answers": answers, "report": summary, "snapshot": snapshot, "bytes": len(snapshot)}