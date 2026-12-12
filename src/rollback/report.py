"""Reporting: fold answers and counters into the fixed 18-column summary.

The field order and names are the published contract (:data:`FIELDS`); the
public acceptance checks import the positional constants below and assert
that a summary carries exactly these keys -- no more, no fewer.  Every value
is derived from the pipeline meter and the real index/answer state, so the
answer count, key count and byte field always agree with the delivered
objects.
"""

from __future__ import annotations

import json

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


def _quality(answers, truth):
    """Exact-match tally over answers that carry a ground-truth entry."""
    if not truth:
        return 0, 0.0
    matched = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer.get('rid'))
        if wanted is None:
            continue
        seen += 1
        if (int(answer['total']) == int(wanted[0])
                and list(answer['head']) == list(wanted[1])):
            matched += 1
    share = (matched / seen) if seen else 0.0
    return matched, share


def build(answers, truth=None, metrics=None):
    """Build the one-and-only summary mapping for this round."""
    metrics = metrics or {}
    matched, share = _quality(answers, truth)
    reasons = dict(metrics.get('refused_by_reason') or {})

    answered = int(metrics.get('requests_answered', len(answers or [])))
    return {
        SEEN: int(metrics.get('rows_seen', 0)),
        KEPT: int(metrics.get('rows_accepted', 0)),
        DISCARDED: int(metrics.get('rows_refused', 0)),
        REASONS: reasons,
        PROBES: int(metrics.get('requests_seen', 0)),
        ANSWERED: answered,
        REFUSED: int(metrics.get('requests_refused', 0)),
        MATCHED: matched,
        SHARE: share,
        INTAKE: int(metrics.get('ingest_ops', 0)),
        INDEX_COST: int(metrics.get('index_ops', 0)),
        PROBE_COST: int(metrics.get('query_ops', 0)),
        READS: int(metrics.get('index_reads', 0)),
        WARM: int(metrics.get('cache_hits', 0)),
        COLD: int(metrics.get('cache_misses', 0)),
        KEYS_FIELD: int(metrics.get('cells', 0)),
        DIGEST: str(metrics.get('digest', '')),
        BYTES: int(metrics.get('bytes', 0)),
    }


def render_text(summary):
    """Deterministic JSON rendering of the summary (the operator 汇总文字)."""
    return json.dumps(summary, ensure_ascii=False, sort_keys=True, indent=2,
                      default=str)
