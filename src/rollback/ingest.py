"""Intake for the 回滚帧重演 pipeline.

Reads each record into a canonical-looking mapping and splits the batch into
the items that carry an identifier.  Values are copied as they arrive: a field
that is not there simply stays absent and a spelling is only folded to lower
case.
"""

from __future__ import annotations

SCHEMA = (('match', 'lane', 'phase', 'frame', 'rollback', 'resim'))
FACETS = (('lane', 'phase', 'frameb', 'rollb', 'workb'))
MAX_HEAD = 6
MAX_ID = 20
ID_FIELD = 'match'

WORDS = ('grid', 'duel', 'raid', 'race', 'sandbox')
CODES = ('confirmed', 'speculative', 'rewound', 'stalled')


class Rejected(ValueError):
    """Kept for callers that expect a refusal type."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def normalize_record(raw, meter=None):
    """Copy one record field by field into the canonical key set."""
    bump(meter, "ingest_ops")
    if not isinstance(raw, dict):
        return {}
    out = {}
    for name in SCHEMA:
        value = raw.get(name)
        if isinstance(value, str):
            value = value.strip().lower()
        out[name] = value
    return out


def normalize_request(raw, meter=None):
    """Copy one probe field by field."""
    if not isinstance(raw, dict):
        return {"rid": None, "facet": None, "key": None, "want": 1}
    return {
        "rid": raw.get("rid"),
        "facet": raw.get("facet"),
        "key": raw.get("key"),
        "want": raw.get("want"),
    }


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the position of every entry."""
    accepted = []
    for raw in rows:
        accepted.append(normalize_record(raw, meter))
    return {"accepted": accepted, "rejected": []}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the position of every entry."""
    accepted = []
    for raw in requests:
        accepted.append(normalize_request(raw, meter))
    return {"accepted": accepted, "rejected": []}