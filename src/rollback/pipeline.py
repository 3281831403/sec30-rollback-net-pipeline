"""Pipeline: entry point wiring intake, counters, ledger, answering, summary.

A :class:`Pipeline` keeps one mutable model across batches::

    pipe = Pipeline()
    pipe.ingest(rows)          # strict validation + fold into the index
    answers = pipe.query(probes)  # canonicalize, dedupe rids, answer
    pipe.report(truth)         # the fixed 18-column summary
    pipe.snapshot()            # order-independent archive bytes

``run(rows, requests, truth=None)`` is the one-shot entry point used by the
acceptance checks and the benchmark.
"""

from __future__ import annotations

import hashlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module
from .ingest import Rejected, bump

SNAPSHOT_VERSION = b'RBS1'


class Pipeline:
    """Model state for one or more ingestion/query rounds."""

    def __init__(self, cache_capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity=cache_capacity)
        self._meter = {}
        self._answers = []
        self._snapshot = None
        self._reasons = {}
        self._request_reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    @property
    def meter(self):
        return self._meter

    # ------------------------------------------------------------------
    # Ingestion
    # ------------------------------------------------------------------

    def ingest(self, rows):
        """Validate and fold one record batch.

        Returns ``{"accepted": n, "rejected": m}``.  Refused records never
        touch the index, the key count or the archive bytes.  Any accepted
        record changes the counters, so the ledger shelf is invalidated and
        the cached archive is dropped.
        """
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)

        accepted = 0
        for record in batch['accepted']:
            self._index.add(record, self._meter)
            accepted += 1

        rejected = len(batch['rejected'])
        for item in batch['rejected']:
            reason = item['reason']
            self._reasons[reason] = self._reasons.get(reason, 0) + 1

        bump(self._meter, 'rows_seen', len(rows))
        bump(self._meter, 'rows_accepted', accepted)
        bump(self._meter, 'rows_refused', rejected)

        # Old ledger copies would otherwise answer with pre-ingest counts.
        self._cache.clear()
        self._snapshot = None
        return {'accepted': accepted, 'rejected': rejected}

    # ------------------------------------------------------------------
    # Querying
    # ------------------------------------------------------------------

    def query(self, requests):
        """Answer a probe batch in input order.

        Every structurally valid probe with a rid not already seen *within
        this batch* is answered.  Dirty probes and duplicate rids are
        refused (counted and reasons kept) and do not affect the other
        answers; the returned list contains exactly the answered probes.
        Re-asking the same batch on the same pipeline works and is served
        from the ledger with a lower grid cost.
        """
        requests = list(requests)
        bump(self._meter, 'requests_seen', len(requests))

        answers = []
        seen_rids = set()
        refused = 0
        for raw in requests:
            try:
                request = ingest.normalize_request(raw, self._meter)
            except Rejected as exc:
                refused += 1
                reason = str(exc)
                self._request_reasons[reason] = \
                    self._request_reasons.get(reason, 0) + 1
                continue

            rid = request['rid']
            if rid in seen_rids:
                refused += 1
                self._request_reasons['duplicate:rid'] = \
                    self._request_reasons.get('duplicate:rid', 0) + 1
                continue
            seen_rids.add(rid)

            answers.append(query_module.answer(
                self._index, self._cache, request, self._meter))

        bump(self._meter, 'requests_answered', len(answers))
        bump(self._meter, 'requests_refused', refused)
        self._answers = answers
        return answers

    # ------------------------------------------------------------------
    # Observability / persistence
    # ------------------------------------------------------------------

    def metrics(self):
        return dict(self._meter)

    def request_reasons(self):
        return dict(self._request_reasons)

    def refusal_reasons(self):
        return dict(self._reasons)

    def snapshot(self):
        """Order-independent byte encoding of the whole counted state."""
        if self._snapshot is None:
            data = self._index.snapshot()
            self._snapshot = data
            self._meter['bytes'] = len(data)
            self._meter['digest'] = hashlib.sha256(data).hexdigest()
        return self._snapshot

    def report(self, truth=None):
        """Build the 18-column summary, refreshing byte/digest fields."""
        self.snapshot()
        metrics = dict(self._meter)
        for name in ('rows_seen', 'rows_accepted', 'rows_refused',
                     'requests_seen', 'requests_answered', 'requests_refused'):
            metrics.setdefault(name, 0)
        metrics['refused_by_reason'] = dict(self._reasons)
        metrics['cells'] = self._index.entries()
        return report_module.build(self._answers, truth, metrics)


def run(rows, requests, truth=None, cache_capacity=cache_module.DEFAULT_CAPACITY):
    """Ingest, answer and summarise one batch in a fresh pipeline."""
    pipe = Pipeline(cache_capacity=cache_capacity)
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {
        'answers': answers,
        'report': summary,
        'snapshot': snapshot,
        'bytes': len(snapshot),
    }
