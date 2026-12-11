"""Counted cells, one per family and value.

Every record lands in one cell per family.  The cell keeps the first
identifiers it saw and the count of everything that arrived.
"""

from __future__ import annotations

import json

from .ingest import ID_FIELD, bump

KINDS = (('lane', 'phase', 'frameb', 'rollb', 'workb'))
TOP = 6
HEADER = b"RBP1"


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    return str(record.get(kind))


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            if len(cell[1]) < TOP:
                cell[1].append(record[ID_FIELD])

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": cell[1]}

    def dump(self, meter=None):
        rows = [[kind, value, stat[0], list(stat[1])]
                for (kind, value), stat in self._stats.items()]
        return HEADER + json.dumps(rows, ensure_ascii=False).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        instance = cls()
        for kind, value, n, top in json.loads(data[len(HEADER):].decode("utf-8")):
            instance._stats[(kind, value)] = [int(n), list(top)]
        return instance