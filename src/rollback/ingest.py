"""Intake for the 回滚帧重演 pipeline.

Contract
--------
``SCHEMA``
    Record fields in order: ``(match, lane, phase, frame, rollback, resim)``.
``FACETS``
    The five queryable families: ``lane``, ``phase``, ``frameb``,
    ``rollb`` and ``workb``.
``normalize_record(raw, meter=None) -> dict``
    Return the canonical, validated form of one raw record.  Case and
    surrounding whitespace are folded for the identifiers and the two
    categorical fields; numeric fields must be real ints inside their
    inclusive ranges.  Every violation raises :class:`Rejected` with a
    machine-readable reason.
``normalize_request(raw, meter=None) -> dict``
    Canonical, validated probe.  A probe names one of the five facets and one
    of that facet's legal segment codes, with ``want`` in ``1..MAX_HEAD``.
``ingest_batch`` / ``request_batch``
    Split a batch into readable items and per-position refusals.

Cost accounting
---------------
Reading/validating one schema field bills one ``ingest_ops`` unit; an accepted
record bills one final fold unit.  A refusal stops at the first bad field, so
its cost is exactly the fields inspected up to and including the failing one.
"""

from __future__ import annotations

import re

SCHEMA = ('match', 'lane', 'phase', 'frame', 'rollback', 'resim')
FACETS = ('lane', 'phase', 'frameb', 'rollb', 'workb')

MAX_HEAD = 6
MAX_ID = 20
ID_FIELD = 'match'

WORDS = ('grid', 'duel', 'raid', 'race', 'sandbox')
CODES = ('confirmed', 'speculative', 'rewound', 'stalled')

# Legal segment codes per facet (the banded families expose exactly four
# codes each; lane/phase use their closed vocabulary).
FACET_VALUES = {
    'lane': WORDS,
    'phase': CODES,
    'frameb': ('f0', 'f1', 'f2', 'f3'),
    'rollb': ('r0', 'r1', 'r2', 'r3'),
    'workb': ('w0', 'w1', 'w2', 'w3'),
}

# Band rules mirror tests/corpus.py exactly: (source, edges, codes).
BANDS = {
    'frameb': ('frame', (3, 6, 8), ('f0', 'f1', 'f2', 'f3')),
    'rollb': ('rollback', (2, 4, 6), ('r0', 'r1', 'r2', 'r3')),
    'workb': ('rollback+resim', (4, 9, 14), ('w0', 'w1', 'w2', 'w3')),
}

# Inclusive legal ranges for the numeric fields.
RANGES = {
    'frame': (0, 9),
    'rollback': (0, 8),
    'resim': (0, 16),
}

# Match ids are short, non-empty, whitespace-free tokens.  The generated ids
# (``rb00000`` / ``ru00000``) and the legal demo ids all satisfy this.
_ID_RE = re.compile(r'^[A-Za-z0-9_-]+$')


class Rejected(ValueError):
    """Raised when a raw record or probe cannot be read under the contract."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter mapping is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def band(value, edges, codes):
    """Code of ``value`` in one banded family (first edge <= value check)."""
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(facet, record):
    """Value a canonical record contributes to one family."""
    rule = BANDS.get(facet)
    if rule is None:
        return record[facet]
    source, edges, codes = rule
    if '+' in source:
        left, right = source.split('+')
        value = record[left] + record[right]
    elif '|' in source:
        left, right = source.strip('|').split('-')
        value = abs(record[left] - record[right])
    else:
        value = record[source]
    return band(value, edges, codes)


def _strict_int(value, field):
    """A genuine int (``bool`` is rejected even though it subclasses int)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected('type:' + field)
    return value


def normalize_record(raw, meter=None):
    """Read one raw record into its canonical, validated form."""
    if not isinstance(raw, dict):
        bump(meter, 'ingest_ops', len(SCHEMA))
        raise Rejected('not-a-mapping')

    out = {}
    for name in SCHEMA:
        # Every inspected field costs one intake unit, including the field
        # whose validation then fails.
        bump(meter, 'ingest_ops')
        if name not in raw:
            raise Rejected('missing:' + name)
        value = raw[name]

        if name == ID_FIELD:
            if not isinstance(value, str):
                raise Rejected('type:' + name)
            text = value.strip()
            if not (1 <= len(text) <= MAX_ID) or _ID_RE.match(text) is None:
                raise Rejected('bad:' + name)
            out[name] = text

        elif name in ('lane', 'phase'):
            if not isinstance(value, str):
                raise Rejected('type:' + name)
            text = value.strip().lower()
            allowed = WORDS if name == 'lane' else CODES
            if text not in allowed:
                # Symbols / punctuation in a lane ("bad word!") and unknown
                # phase spellings land here.
                raise Rejected('bad:' + name)
            out[name] = text

        else:
            number = _strict_int(value, name)
            low, high = RANGES[name]
            if not low <= number <= high:
                raise Rejected('range:' + name)
            out[name] = number

    # The record is fully readable: one fold/accept unit.
    bump(meter, 'ingest_ops')
    return out


def normalize_request(raw, meter=None):
    """Read one raw probe into its canonical, validated form."""
    if not isinstance(raw, dict):
        raise Rejected('not-a-mapping')

    if 'rid' not in raw:
        raise Rejected('missing:rid')
    rid = raw['rid']
    if not isinstance(rid, str) or not rid.strip():
        raise Rejected('bad:rid')
    rid = rid.strip()

    if 'facet' not in raw:
        raise Rejected('missing:facet')
    facet = raw['facet']
    if not isinstance(facet, str):
        raise Rejected('type:facet')
    facet = facet.strip().lower()
    if facet not in FACET_VALUES:
        # An unknown segment family (e.g. "density") is refused.
        raise Rejected('bad:facet')

    if 'key' not in raw:
        raise Rejected('missing:key')
    key = raw['key']
    if not isinstance(key, str):
        # A numeric segment name (key=11) cannot name a code.
        raise Rejected('type:key')
    key = key.strip().lower()
    if key not in FACET_VALUES[facet]:
        # A well-formed but illegal segment code (e.g. frameb "z9") is refused
        # rather than answered as an empty cell.
        raise Rejected('bad:key')

    if 'want' not in raw:
        raise Rejected('missing:want')
    want = raw['want']
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected('type:want')
    if not 1 <= want <= MAX_HEAD:
        # Zero or beyond the six-item head cap are out of range.
        raise Rejected('range:want')

    return {'rid': rid, 'facet': facet, 'key': key, 'want': want}


def ingest_batch(rows, meter=None):
    """Read a batch of records, separating readable items from refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({'index': position, 'reason': str(exc)})
    return {'accepted': accepted, 'rejected': rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, separating readable ones from refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({'index': position, 'reason': str(exc)})
    return {'accepted': accepted, 'rejected': rejected}
