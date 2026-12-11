"""Reporting: fold answers and counters into one summary mapping.

The summary carries the counters that an operator watches during a match and
leaves the rest for a later pass.
"""

from __future__ import annotations

FIELDS = ('frames', 'confirmed', 'refused', 'refused_by_kind', 'probes', 'replies',
          'dropped', 'exact', 'exact_share', 'parse_cost', 'fold_cost',
          'probe_cost', 'reads', 'warm', 'cold', 'cells', 'fingerprint', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def build(answers, truth=None, metrics=None):
    """Build a short summary for ``answers``."""
    metrics = metrics or {}
    summary = {
        ANSWERED: len(answers),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        DIGEST: "",
        BYTES: 0,
    }
    return summary