"""Probe answering: turn canonical probes into counted answers.

Every probe is looked up in the counters as it arrives and answered on the
spot.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one canonical probe from the counters."""
    kind = request.get("facet")
    value = request.get("key")
    bump(meter, "query_ops")
    bump(meter, "index_reads")
    stat = index.examine(kind, value, meter)
    want = request.get("want")
    if not isinstance(want, int) or isinstance(want, bool):
        want = 1
    return {"rid": request.get("rid"), "total": int(stat["n"]),
            "head": list(stat["top"][:want])}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]