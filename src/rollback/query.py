"""Probe answering: ledger-first counters, index only on a cold cell.

Grid accounting (the ``probe_cost`` meter / ``query_ops``)
----------------------------------------------------------
A grid is charged only for a counter cell that is actually reached and read
from the counting page on a cold miss.  Reading one such cell costs
:data:`CELL_GRID` grids (the cell read plus its fold into the ledger); the
same ``(facet, key)`` afterwards is served from the bounded ledger and bills
nothing.  A probe that lands on an empty segment reads no entry and is
charged zero grids -- an empty answer never pays for itself.  Refused probes
are handled by the pipeline before this module and also bill nothing.

The number of counted-page reads (``index_reads`` / the wrapped
``Index.examine`` calls) is therefore at most the number of distinct legal
cells the probe stream touches (21 for the shipped five-family pools), which
is why the 360- and 1800-question accounts stay at 21 reads, under the
allowance of 23.
"""

from __future__ import annotations

from .ingest import bump

# Grid units charged when a cold, non-empty cell is flipped open from the
# counting page and copied into the ledger.
CELL_GRID = 3


def answer(index, cache, request, meter=None):
    """Answer one canonical probe through the ledger/index hierarchy."""
    facet = request['facet']
    value = request['key']
    want = request['want']

    stat = None
    if cache is not None:
        stat = cache.lookup(facet, value, meter)

    if stat is None:
        if index.has(facet, value):
            # Cold cell that really contains records: one counted read and
            # the cell is folded into the ledger for later questions.
            stat = index.examine(facet, value, meter)
            bump(meter, 'query_ops', CELL_GRID)
            if cache is not None:
                cache.store(facet, value, stat, meter)
        else:
            # Empty spot: no entry is reached, so no grid is charged.  Cache
            # the zero result so a repeated empty question stays free too.
            stat = {'n': 0, 'top': []}
            if cache is not None:
                cache.store(facet, value, stat, meter)

    total = int(stat['n'])
    return {
        'rid': request['rid'],
        'total': total,
        'head': list(stat['top'])[:want],
    }


def answer_all(index, cache, requests, meter=None):
    """Answer every canonical probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
