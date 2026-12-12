"""Count every goal of the 回滚帧重演 pipeline next to its allowance.

Run from the repository root::

    python3 tools/bench.py                 # every scale + the four accounts
    python3 tools/bench.py --scale small
    python3 tools/bench.py --scale large
    python3 tools/bench.py --scale tenfold
    python3 tools/bench.py --scale accounts

The batches use the same deterministic seeds/sizes as the acceptance checks
and the task statement, so a number moves only when the implementation
moves.  Every checked line ends with ``ok=True``; the process exits non-zero
if any allowance is missed.  This module is a diagnostic and does not judge
the package by itself; ``tools/verify_clauses.py`` exercises the prose
clauses independently.
"""

from __future__ import annotations

import argparse
import random
import sys
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from corpus import (  # noqa: E402
    ID_FIELD, _cells, broken_requests, broken_rows, cell_count,
    exact_answers, make_stream, probe_form, quality,
)

import rollback  # noqa: E402
import rollback.index as index_module  # noqa: E402
from rollback import report as report_module  # noqa: E402

ACC_MIN = 0.95
CACHE_CAPACITY = 32
LEDGER_BYTES_MAX = 394

# The published table from the task statement / shipped bench.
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

# The four question accounts, each with its own independent meter.  The
# allowances are the statement's 193 / 445 / 319 / 697 格 caps.
ACCOUNTS = (
    ("240局-120问", 6211, 240, 120, 193),
    ("720局-360问", 6211 + 208, 720, 360, 445),
    ("集中-240问", 6211, 240, 240, 319),
    ("长串-600问", 6211, 240, 600, 697),
)

FAILURES = []


def check(label, value, limit, op="<=", detail=""):
    """Record one target and print the canonical ok=True/False line."""
    if op == "<=":
        ok = isinstance(value, int) and value <= limit
        target = "ceil %-6s" % limit
        shown = str(value)
    elif op == ">=":
        ok = isinstance(value, (int, float)) and value >= limit
        target = "floor %-6s" % limit
        shown = ("%.4f" % value) if isinstance(value, float) else str(value)
    elif op == "==":
        ok = value == limit
        target = "need %-6s" % limit
        shown = str(value)
    else:
        ok = bool(value)
        target = "need yes"
        shown = str(value)
    suffix = "" if ok else "  | %s" % detail
    print("  %-22s current %-10s %s ok=%s%s"
          % (label, shown, target, ok, suffix))
    if not ok:
        FAILURES.append((label, value, limit, detail))
    return ok


def count_examine():
    calls = {"n": 0}
    original = index_module.Index.examine

    def counted(self, kind, value, meter=None):
        calls["n"] += 1
        return original(self, kind, value, meter)

    index_module.Index.examine = counted
    return calls, original


def answer_map(answers):
    return {hit["rid"]: (int(hit["total"]), tuple(hit["head"]))
            for hit in answers}


def repeat_account(feed, probes):
    """Run the same probe batch twice on one pipeline; return cost deltas."""
    pipe = rollback.Pipeline()
    pipe.ingest(feed)
    first_answers = pipe.query(probes)
    first_cost = pipe.metrics().get("query_ops", 0)
    second_answers = pipe.query(probes)
    second_cost = pipe.metrics().get("query_ops", 0) - first_cost
    return first_cost, second_cost, answer_map(first_answers), answer_map(second_answers)


def run_scale(scale):
    profile = PROFILES[scale]
    seed, rows_n, probes_n = profile["seed"], profile["rows"], profile["probes"]
    feed, probes = make_stream(seed, rows_n, probes_n)
    wanted = exact_answers(feed, probes)

    calls, original = count_examine()
    tracemalloc.start()
    try:
        out = rollback.run(feed, probes, wanted)
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        index_module.Index.examine = original

    summary = out["report"]
    accuracy = summary[report_module.SHARE]
    print("== %s ==" % scale)
    print("rows=%d probes=%d seed=%d" % (rows_n, probes_n, seed))

    check("accuracy", accuracy, ACC_MIN, op=">=")
    check("probe_cost", summary[report_module.PROBE_COST],
          profile["probe_cost"])
    check("bytes", summary[report_module.BYTES], profile["bytes"])
    check("bytes-field", summary[report_module.BYTES], len(out["snapshot"]),
          op="==")
    check("cells", summary[report_module.KEYS_FIELD], cell_count(feed), op="==")
    check("summary_fields", len(summary), len(report_module.FIELDS), op="==")
    check("field-set", set(summary) == set(report_module.FIELDS), True)
    check("answered", summary[report_module.ANSWERED], probes_n, op="==")

    if "reads" in profile:
        check("counter_reads", summary[report_module.READS], profile["reads"])
        check("examine_calls", calls["n"], profile["reads"])
    if "intake_cost" in profile:
        check("intake_work", summary[report_module.INTAKE],
              profile["intake_cost"])
        check("fold_work", summary[report_module.INDEX_COST],
              profile["index_cost"])
        print("  %-22s warm=%s cold=%s" % (
            "warm/cold", summary[report_module.WARM],
            summary[report_module.COLD]))

    # Repeat on a dedicated pipeline: the second pass must cost less and the
    # answers must be byte-for-byte the same.
    first_cost, second_cost, m1, m2 = repeat_account(feed, probes)
    check("repeat_cost_down", second_cost < first_cost, True,
          detail="first=%s second=%s" % (first_cost, second_cost))
    check("repeat_answers_same", m1 == m2 == {
        rid: (int(v[0]), tuple(v[1])) for rid, v in wanted.items()}, True)

    # Ingestion order / shuffle must not move the archive bytes.
    shuffled = list(feed)
    random.Random(4242).shuffle(shuffled)
    shuffled_run = rollback.run(shuffled, probes, wanted)
    reversed_run = rollback.run(list(reversed(feed)), probes, wanted)
    check("order_free_bytes_shuffle",
          shuffled_run["snapshot"] == out["snapshot"], True)
    check("order_free_bytes_reverse",
          reversed_run["snapshot"] == out["snapshot"], True)

    # Ledger (台账) self-encoding: compact, bounded line and order invariant.
    ledger_pipe = rollback.Pipeline()
    ledger_pipe.ingest(feed)
    ledger_pipe.query(probes)
    ledger_bytes = ledger_pipe.cache.dump()
    check("ledger_encoding", len(ledger_bytes), LEDGER_BYTES_MAX)
    rev_ledger = rollback.Pipeline()
    rev_ledger.ingest(list(reversed(feed)))
    rev_ledger.query(probes)
    check("ledger_order_free", rev_ledger.cache.dump() == ledger_bytes, True)
    cached = ledger_pipe.cache.entries()
    check("cached_entries", len(cached), CACHE_CAPACITY)
    check("cached_nonempty", len(cached) > 0, True)
    gaps = 0
    for kind, value, n, top in cached:
        stat = ledger_pipe.index.examine(kind, value)
        if (n, list(top)) != (stat["n"], list(stat["top"])):
            gaps += 1
    check("cache_index_gaps", gaps, 0, op="==")

    # Sixty dirty rows are all refused, with reasons summing to the count and
    # without growing the key page or changing the archive bytes.
    bad = broken_rows(60)
    before_keys = ledger_pipe.index.entries()
    before_bytes = len(ledger_pipe.snapshot())
    junk_result = ledger_pipe.ingest(bad)
    after_keys = ledger_pipe.index.entries()
    after_bytes = len(ledger_pipe.snapshot())
    check("refused_rows", junk_result["rejected"], len(bad), op="==")
    check("accepted_junk", junk_result["accepted"], 0, op="==")
    reasons_sum = sum(ledger_pipe.report()[report_module.REASONS].values())
    check("reason_sum", reasons_sum, len(bad), op="==")
    check("junk_no_cell_growth", after_keys - before_keys, 0, op="==")
    check("junk_no_byte_growth", after_bytes == before_bytes, True)

    # Dirty probes are skipped in a mixed batch and refused alone; duplicate
    # rids are refused inside one batch.
    bad_probes = broken_requests(24)
    mixed_answers = ledger_pipe.query(probes[:40] + bad_probes + probes[40:])
    check("mixed_good_answers", len(mixed_answers), len(probes), op="==")
    only_bad = ledger_pipe.query(bad_probes)
    check("bad_probes_refused", len(only_bad), 0, op="==")
    dup = [
        {"rid": "dup1", "facet": "lane", "key": "grid", "want": 1},
        {"rid": "dup1", "facet": "lane", "key": "duel", "want": 1},
    ]
    dup_answers = rollback.Pipeline().query(dup)
    check("duplicate_rid_refused", len(dup_answers), 1, op="==")

    if "second_bytes" in profile:
        second_rows, _ = make_stream(profile["seed"] + 7, rows_n // 2, 0)
        second_rows = [
            dict(row, **{ID_FIELD: "b" + str(row[ID_FIELD])})
            for row in second_rows
        ]
        growth = rollback.Pipeline()
        growth.ingest(feed)
        growth.query(probes)
        growth.ingest(second_rows)
        growth.query(probes)
        check("append_bytes", len(growth.snapshot()),
              profile["second_bytes"])

        mixed_rows = make_stream(profile["seed"] + 11, 180, 0)[0]
        mixed_pipe = rollback.Pipeline()
        mixed_result = mixed_pipe.ingest(mixed_rows + broken_rows(60))
        check("mixed_intake", mixed_pipe.metrics().get("ingest_ops", 0),
              profile["mixed_intake"])
        check("mixed_accepted", mixed_result["accepted"], 180, op="==")
        check("mixed_rejected", mixed_result["rejected"], 60, op="==")

    if "peak" in profile:
        check("peak_memory_KiB", peak // 1024, profile["peak"])

    print("  fingerprint %s" % summary[report_module.DIGEST][:16])
    print()


def run_accounts():
    print("== accounts: four question budgets, separate ledgers ==")
    for label, seed, rows_n, probes_n, cap in ACCOUNTS:
        feed, probes = make_stream(seed, rows_n, probes_n)
        wanted = exact_answers(feed, probes)
        out = rollback.run(feed, probes, wanted)
        cost = out["report"][report_module.PROBE_COST]
        acc = out["report"][report_module.SHARE]
        check("%s accuracy" % label, acc, ACC_MIN, op=">=")
        check("%s probe_cost" % label, cost, cap)
        check("%s bytes" % label, out["report"][report_module.BYTES],
              PROFILES["small"]["bytes"] if rows_n == 240 else 805)
        f1, f2, m1, m2 = repeat_account(feed, probes)
        check("%s repeat_down" % label, f2 < f1, True,
              detail="first=%s second=%s" % (f1, f2))
        check("%s repeat_exact" % label, m1 == m2, True)
        # The calibrated reference formula for a full five-family stream is
        # N + 3*D; our accounting must never exceed that work.
        canonical = [probe_form(p) for p in probes]
        cells = _cells(feed)
        existing = {(f, k) for f in cells for k in cells[f]}
        distinct = len({(p["facet"], p["key"]) for p in canonical} & existing)
        calibrated = probes_n + 3 * distinct
        check("%s <= calibrated(N+3D=%s)" % (label, calibrated), cost,
              calibrated)
    print()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=sorted(PROFILES) + ["accounts", "all"],
                        default="all")
    args = parser.parse_args(argv)

    scales = (["small", "large", "tenfold", "accounts"]
              if args.scale == "all" else
              ["accounts"] if args.scale == "accounts" else [args.scale])
    for scale in scales:
        if scale == "accounts":
            run_accounts()
        else:
            run_scale(scale)

    if FAILURES:
        print("BENCH FAILED: %d target(s) missed:" % len(FAILURES))
        for item in FAILURES:
            print("  -", item)
        return 1
    print("ALL BENCH TARGETS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
