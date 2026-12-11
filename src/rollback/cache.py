"""Bounded store in front of the counters.

The store keeps per-key counters and returns them on the next read of the same
value.  Fresh counts are not kept apart from the ones already sitting there.
"""

from __future__ import annotations

import json

from .ingest import bump

DEFAULT_CAPACITY = 32
HEADER = b"XCRBP1"


class Cache:
    """Value-keyed store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = capacity
        self._items = {}

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        item = self._items.get(value)
        if item is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        return item[1]

    def store(self, kind, value, stat, meter=None):
        self._items[value] = (kind, stat)

    def peek(self, kind, value):
        item = self._items.get(value)
        if item is None:
            return None
        return item[1]

    def clear(self):
        self._items.clear()

    def entries(self):
        rows = []
        for value, (kind, stat) in self._items.items():
            rows.append((kind, value, int(stat["n"]), list(stat["top"])))
        return rows

    def dump(self, meter=None):
        rows = [[kind, value, n, list(top)] for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(rows, ensure_ascii=False).encode("utf-8")