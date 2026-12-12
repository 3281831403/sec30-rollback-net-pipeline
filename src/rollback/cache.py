"""Bounded ledger (临时台账) in front of the counted index.

The store is keyed by the full ``(family, value)`` pair, so two categories
that happen to share a spelling never overwrite each other.  It is an LRU
shelf with a hard cap of :data:`DEFAULT_CAPACITY` (32):

* ``capacity=0`` switches the ledger off entirely (every read misses and
  nothing is stored);
* ``capacity=1`` keeps only the most recently used key;
* storing past the cap evicts the least recently used entry.

Cached counters are defensive copies: callers may mutate the lists they get
without poisoning the shelf, and the shelf always agrees with the index
while the index is unchanged (a new ingest clears the shelf).
"""

from __future__ import annotations

from collections import OrderedDict

from .index import encode_stats
from .ingest import bump

DEFAULT_CAPACITY = 32
HEADER = b'RLC1'


class Cache:
    """Front store of per-``(kind, value)`` counters with LRU eviction."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def lookup(self, kind, value, meter=None):
        """Return a copied stat for ``(kind, value)`` or ``None`` on miss."""
        if self._capacity == 0:
            bump(meter, 'cache_misses')
            return None
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, 'cache_misses')
            return None
        self._items.move_to_end(key)
        bump(meter, 'cache_hits')
        return {'n': int(slot['n']), 'top': list(slot['top'])}

    def store(self, kind, value, stat, meter=None):
        """Store ``stat`` under ``(kind, value)``, evicting past the cap."""
        if self._capacity == 0:
            return
        key = (kind, value)
        if key in self._items:
            self._items.move_to_end(key)
        self._items[key] = {
            'kind': kind,
            'n': int(stat['n']),
            'top': list(stat['top']),
        }
        while len(self._items) > self._capacity:
            oldest = next(iter(self._items))
            del self._items[oldest]

    def peek(self, kind, value):
        """Read without touching LRU order or metrics."""
        slot = self._items.get((kind, value))
        if slot is None:
            return None
        return {'kind': slot['kind'], 'n': int(slot['n']),
                'top': list(slot['top'])}

    def clear(self):
        self._items.clear()

    def __len__(self):
        return len(self._items)

    def entries(self):
        """Live entries as ``(kind, value, n, top)`` in LRU order."""
        return [(slot['kind'], key[1], int(slot['n']), list(slot['top']))
                for key, slot in self._items.items()]

    def dump(self, meter=None):
        """Order-independent compact encoding of the ledger page."""
        stats = {(kind, value): [n, list(top)]
                 for kind, value, n, top in self.entries()}
        return encode_stats(stats, HEADER)
