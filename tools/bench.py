"""Print the current value of every goal next to its allowance.

Run from the repository root::

    python tools/bench.py
    python tools/bench.py --scale large
    python tools/bench.py --scale tenfold

The batch is generated here, with the same seeds and sizes the acceptance
checks use, so a number moves only when the implementation moves.
"""

import argparse
import sys
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from corpus import (ID_FIELD, broken_requests, broken_rows, cell_count,
                    exact_answers, make_stream, quality)  # noqa: E402

import rollback  # noqa: E402
import rollback.index as index_module  # noqa: E402
from rollback import report as report_module  # noqa: E402

ACC_MIN = 0.95
CACHE_CAPACITY = 32
PROFILES = {
    "small": {"seed": 6211, "rows": 240, "probes": 120,
              "probe_cost": 193, "bytes": 803},
    "large": {"seed": 6211 + 208, "rows": 720, "probes": 360,
              "probe_cost": 445, "reads": 23,
              "intake_cost": 5381, "index_cost": 3780,
              "bytes": 805, "second_bytes": 819,
              "mixed_intake": 1525},
    "tenfold": {"seed": 6211 + 359, "rows": 7200, "probes": 1800,
                "probe_cost": 1957, "reads": 23,
                "intake_cost": 52920, "index_cost": 37800,
                "bytes": 845, "peak": 3425},
}
DEFAULT_SCALES = ("small", "large")


def count_examine():
    calls = {"n": 0}
    original = index_module.Index.examine

    def counted(self, kind, value, meter=None):
        calls["n"] += 1
        return original(self, kind, value, meter)

    index_module.Index.examine = counted
    return calls, original


def disagreements(pipe):
    gaps = 0
    for kind, value, n, top in pipe.cache.entries():
        stat = pipe.index.examine(kind, value)
        if (n, list(top)) != (stat["n"], list(stat["top"])):
            gaps += 1
    return gaps


def safe(call, default=None):
    try:
        return call()
    except Exception as error:  # noqa: BLE001 - the bench reports, it does not judge
        return "error:%s" % type(error).__name__


def mark(value, ceiling):
    if not isinstance(value, int):
        return "??"
    return "ok" if value <= ceiling else "OVER"


def lower_mark(value, floor):
    if not isinstance(value, int):
        return "??"
    return "ok" if value >= floor else "LOW"


def run(scale):
    profile = PROFILES[scale]
    feed, probes = make_stream(profile["seed"], profile["rows"], profile["probes"])
    wanted = exact_answers(feed, probes)
    calls, original = count_examine()
    tracemalloc.start()
    try:
        out = safe(lambda: rollback.run(feed, probes, wanted), {})
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        index_module.Index.examine = original
    if not out:
        out = {"answers": [], "snapshot": b"", "report": {}}
    _correct, accuracy = quality(out["answers"], wanted)
    summary = out["report"] or {}

    pipe = rollback.Pipeline()
    safe(lambda: pipe.ingest(feed))
    safe(lambda: pipe.query(probes))
    cached = safe(lambda: pipe.cache.entries(), []) or []
    gaps = safe(lambda: disagreements(pipe), "error")
    counters = safe(lambda: pipe.metrics(), {})
    if not isinstance(counters, dict):
        counters = {}

    def metric(name, counter):
        value = summary.get(name)
        if name == report_module.BYTES:
            if not isinstance(value, int) or value <= 0:
                return len(out.get("snapshot") or b"")
            return value
        if value is not None:
            return value
        return counters.get(counter)

    bad = broken_rows(60)
    before_keys = safe(lambda: pipe.index.entries(), "error")
    refused = safe(lambda: pipe.ingest(bad).get("rejected", "error"), "error")
    after_keys = safe(lambda: pipe.index.entries(), "error")
    growth = 0
    if isinstance(before_keys, int) and isinstance(after_keys, int):
        growth = after_keys - before_keys

    print("== %s ==" % scale)
    print("rows=%d probes=%d rows_seen=%s" % (
        profile["rows"], profile["probes"], metric(report_module.SEEN, "rows_seen")))
    print("accuracy         %-10s >= %.2f  %s" % (
        "%.4f" % accuracy, ACC_MIN, lower_mark(int(accuracy * 10000), int(ACC_MIN * 10000))))
    print("probe work       %-10s <= %-6s %s" % (
        metric(report_module.PROBE_COST, "query_ops"), profile["probe_cost"],
        mark(metric(report_module.PROBE_COST, "query_ops"), profile["probe_cost"])))
    if "reads" in profile:
        print("counter reads    %-10s <= %-6d %s (examine calls %d)" % (
            metric(report_module.READS, "index_reads"), profile["reads"],
            mark(metric(report_module.READS, "index_reads"), profile["reads"]),
            calls["n"]))
    print("stored bytes     %-10s <= %-6s %s" % (
        metric(report_module.BYTES, "bytes"), profile["bytes"],
        mark(metric(report_module.BYTES, "bytes"), profile["bytes"])))
    print("cells            %-10s == %-6d %s" % (
        metric(report_module.KEYS_FIELD, "keys"), cell_count(feed),
        "ok" if metric(report_module.KEYS_FIELD, "keys") == cell_count(feed) else "MISMATCH"))
    if "intake_cost" in profile:
        print("intake work      %-10s <= %-6s %s" % (
            metric(report_module.INTAKE, "ingest_ops"), profile["intake_cost"],
            mark(metric(report_module.INTAKE, "ingest_ops"), profile["intake_cost"])))
        print("fold work        %-10s <= %-6s %s" % (
            metric(report_module.INDEX_COST, "index_ops"), profile["index_cost"],
            mark(metric(report_module.INDEX_COST, "index_ops"), profile["index_cost"])))
        print("stored warm/cold %-10s / %s" % (
            metric(report_module.WARM, "cache_hits"),
            metric(report_module.COLD, "cache_misses")))
        print("cached entries   %-10s <= %-6d %s" % (
            len(cached), CACHE_CAPACITY, mark(len(cached), CACHE_CAPACITY)))
        print("cache/index gaps %-10s == 0      %s" % (
            gaps, "ok" if gaps == 0 else "DRIFT"))
        print("refused junk     %-10s == 60     %s (cells grew %+d)" % (
            refused, "ok" if refused == 60 else "ACCEPTED", growth))
        print("summary fields   %-10s == %d      %s" % (
            len(summary), len(report_module.FIELDS),
            "ok" if len(summary) == len(report_module.FIELDS) else "SHORT"))
        print("fingerprint      %s" % str(summary.get(report_module.DIGEST))[:16])
        malformed = broken_requests(16)
        answered_before = len(safe(lambda: pipe.query(probes), []) or [])
        after = safe(lambda: pipe.query(malformed), []) or []
        print("bad probes       answered %-3s of %-2d %s (before %d)" % (
            len(after), len(malformed), "ok" if len(after) == 0 else "ACCEPTED",
            answered_before))
    if "peak" in profile:
        print("peak memory      %-10s KiB <= %-6s %s" % (
            peak // 1024, profile["peak"], mark(peak // 1024, profile["peak"])))
    print("")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", choices=sorted(PROFILES) + ["all"], default="all")
    args = parser.parse_args()
    scales = DEFAULT_SCALES if args.scale == "all" else (args.scale,)
    for scale in scales:
        run(scale)


if __name__ == "__main__":
    main()