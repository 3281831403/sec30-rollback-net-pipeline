"""Counted cells, one per ``(family, value)``.

Every accepted record contributes to exactly five cells (lane, phase and the
three banded segment families).  A cell keeps its total count and the six
smallest identifiers seen, so the answer head is the independent ground
truth's sorted prefix regardless of ingestion order or batching.

The whole table has a compact, fully order-independent binary encoding
(:func:`encode_stats`) with a varint prefix table for the zero-padded ids;
``dump`` uses the ``RBI1`` framing and ``snapshot`` the pipeline framing
``RBS1``.  Both round-trip bit-for-bit.

Cost model
----------
Folding one record into one family costs one ``index_ops`` unit; opening a
previously unseen cell costs one extra unit.  An :meth:`examine` read costs
one ``index_reads`` unit.
"""

from __future__ import annotations

import re

from .ingest import FACETS, ID_FIELD, bump, key_of

KINDS = FACETS
TOP = 6
HEADER = b'RBI1'
SNAPSHOT_HEADER = b'RBS1'
_LEDGER_HEADER = b'RLG1'

_ID_SPLIT = re.compile(r'^([^0-9]*)([0-9]+)$')


# --------------------------------------------------------------------------
# Minimal varint codec
# --------------------------------------------------------------------------

def _varint(n):
    pieces = bytearray()
    while n >= 0x80:
        pieces.append((n & 0x7F) | 0x80)
        n >>= 7
    pieces.append(n)
    return bytes(pieces)


def _unvarint(data, pos):
    shift = 0
    total = 0
    while True:
        byte = data[pos]
        pos += 1
        total |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return total, pos
        shift += 7


def _prefix_table(stats):
    """``(prefix, numeric width)`` for prefixes whose id width is consistent.

    A prefix whose numeric suffix width differs across the stored ids is not
    tabulated; those ids use the explicit length-prefixed text form.
    """
    widths = {}
    for _key, cell in stats.items():
        for ident in cell[1]:
            match = _ID_SPLIT.match(ident)
            if match is None:
                continue
            prefix, digits = match.group(1), match.group(2)
            width = len(digits)
            if prefix in widths and widths[prefix] != width:
                widths[prefix] = 0
            else:
                widths.setdefault(prefix, width)
    prefixes = sorted((prefix, width)
                     for prefix, width in widths.items() if width)
    return prefixes, {prefix: position
                      for position, (prefix, _width) in enumerate(prefixes)}


def _encode_ident(ident, prefixes, prefix_index):
    match = _ID_SPLIT.match(ident)
    if match is not None and match.group(1) in prefix_index:
        position = prefix_index[match.group(1)]
        return _varint(1 + position + int(match.group(2)) * len(prefixes))
    raw = ident.encode('utf-8')
    return b'\x00' + _varint(len(raw)) + raw


def _decode_ident(data, pos, prefixes):
    code, pos = _unvarint(data, pos)
    if code == 0:
        length, pos = _unvarint(data, pos)
        return data[pos:pos + length].decode('utf-8'), pos + length
    code -= 1
    position = code % len(prefixes)
    number = code // len(prefixes)
    prefix, width = prefixes[position]
    return prefix + str(number).zfill(width), pos


def encode_stats(stats, header):
    """Order-independent encoding of ``{(kind, value): [count, top]}``."""
    cells = sorted(stats.items(), key=lambda item: (item[0][0], item[0][1]))
    prefixes, prefix_index = _prefix_table(stats)

    out = bytearray(header)
    out += _varint(len(prefixes))
    for prefix, width in prefixes:
        raw = prefix.encode('utf-8')
        out += _varint(len(raw))
        out += raw
        out += _varint(width)

    out += _varint(len(cells))
    for (kind, value), (count, top) in cells:
        out.append(FACETS.index(kind))
        out += _varint(len(value))
        out += value.encode('utf-8')
        out += _varint(count)
        out += _varint(len(top))
        for ident in top:
            out += _encode_ident(ident, prefixes, prefix_index)
    return bytes(out)


def decode_stats(data, header):
    """Inverse of :func:`encode_stats`; raises ``ValueError`` on garbage."""
    if not isinstance(data, (bytes, bytearray)) or not data.startswith(header):
        raise ValueError('bad table header')
    data = bytes(data)
    pos = len(header)
    prefix_count, pos = _unvarint(data, pos)
    prefixes = []
    for _ in range(prefix_count):
        length, pos = _unvarint(data, pos)
        prefix = data[pos:pos + length].decode('utf-8')
        pos += length
        width, pos = _unvarint(data, pos)
        prefixes.append((prefix, width))

    cell_count, pos = _unvarint(data, pos)
    stats = {}
    for _ in range(cell_count):
        kind_index = data[pos]
        pos += 1
        if kind_index >= len(FACETS):
            raise ValueError('bad family index')
        kind = FACETS[kind_index]
        length, pos = _unvarint(data, pos)
        value = data[pos:pos + length].decode('utf-8')
        pos += length
        count, pos = _unvarint(data, pos)
        top_count, pos = _unvarint(data, pos)
        top = []
        for _ in range(top_count):
            ident, pos = _decode_ident(data, pos, prefixes)
            top.append(ident)
        stats[(kind, value)] = [int(count), list(top)]

    if pos != len(data):
        raise ValueError('trailing table bytes')
    return stats


# --------------------------------------------------------------------------
# Index
# --------------------------------------------------------------------------

class Index:
    """Counters keyed by the full ``(family, value)`` pair."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, 'index_ops')
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
                bump(meter, 'index_ops')  # opening a new cell
            cell[0] += 1
            ident = record[ID_FIELD]
            top = cell[1]
            if ident not in top:
                top.append(ident)
                top.sort()
                if len(top) > TOP:
                    del top[TOP:]

    def has(self, kind, value):
        """Whether a cell exists; performs no counted read."""
        return (kind, value) in self._stats

    def examine(self, kind, value, meter=None):
        """Return a defensive copy of one cell's count and leading ids."""
        bump(meter, 'index_reads')
        cell = self._stats.get((kind, value))
        if cell is None:
            return {'n': 0, 'top': []}
        return {'n': int(cell[0]), 'top': list(cell[1])}

    def entries(self):
        """Number of stored cells (the real key count)."""
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def snapshot(self):
        """Pipeline archive framing of the whole table."""
        return encode_stats(self._stats, SNAPSHOT_HEADER)

    def dump(self, meter=None):
        """Standalone table encoding with the ``RBI1`` framing."""
        return encode_stats(self._stats, HEADER)

    def ledger_dump(self):
        """Compact deterministic encoding of the same counter page."""
        return encode_stats(self._stats, _LEDGER_HEADER)

    @classmethod
    def load(cls, data):
        instance = cls()
        instance._stats = decode_stats(data, HEADER)
        return instance
