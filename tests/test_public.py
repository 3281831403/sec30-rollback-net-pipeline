"""Public acceptance checks for sec30-rollback-net-pipeline.

Each check builds a deterministic batch for this scene from one seed and
compares the delivered answers with independently computed ones and with the
published allowances.  The check names stay close to the goals: exactness,
work, size, agreement and the summary.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from corpus import (broken_rows, cell_count, exact_answers, make_stream,
                    quality)  # noqa: E402

import rollback  # noqa: E402
from rollback import report as report_module  # noqa: E402

ACC_MIN = 0.95
PROBE_OPS_MAX = 193
BYTES_MAX = 803
CACHE_CAPACITY = 32
SEED = 6211
ROWS = 240
PROBES = 120


def test_batch_accepts_and_refuses():
    feed, probes = make_stream(SEED, ROWS, PROBES)
    broken = broken_rows(16)
    pipe = rollback.Pipeline()
    result = pipe.ingest(feed[:120] + broken + feed[120:])
    assert result["accepted"] == len(feed), "accepted %s of %d" % (
        result["accepted"], len(feed))
    assert result["rejected"] == len(broken), "refused %s of %d" % (
        result["rejected"], len(broken))
    summary = pipe.report()
    assert summary[report_module.DISCARDED] == len(broken)
    assert sum(summary[report_module.REASONS].values()) == len(broken)
    assert summary[report_module.KEYS_FIELD] == cell_count(feed)
    answers = pipe.query(probes)
    assert len(answers) == len(probes), "answered %d of %d" % (len(answers), len(probes))


def test_answers_exact_and_affordable():
    feed, probes = make_stream(SEED + 13, ROWS, PROBES)
    wanted = exact_answers(feed, probes)
    out = rollback.run(feed, probes, wanted)
    _correct, accuracy = quality(out["answers"], wanted)
    summary = out["report"]
    assert accuracy >= ACC_MIN, "accuracy %.4f below %.2f" % (accuracy, ACC_MIN)
    assert summary[report_module.PROBE_COST] <= PROBE_OPS_MAX, "probe work %s above %d" % (
        summary[report_module.PROBE_COST], PROBE_OPS_MAX)


def test_snapshot_bounded_and_repeatable():
    feed, probes = make_stream(SEED + 26, ROWS, PROBES)
    wanted = exact_answers(feed, probes)
    first = rollback.run(feed, probes, wanted)
    second = rollback.run(list(reversed(feed)), probes, wanted)
    assert first["snapshot"] == second["snapshot"], "the stored state depends on row order"
    assert first["report"][report_module.BYTES] <= BYTES_MAX, "stored state %d bytes above %d" % (
        first["report"][report_module.BYTES], BYTES_MAX)
    assert first["report"][report_module.BYTES] == len(first["snapshot"])
    assert second["report"][report_module.BYTES] == len(second["snapshot"])


def test_cache_bounded_and_consistent():
    pipe = rollback.Pipeline()
    feed, probes = make_stream(SEED + 39, ROWS, PROBES)
    pipe.ingest(feed)
    pipe.query(probes)
    cached = pipe.cache.entries()
    assert cached, "the probe pass cached nothing"
    assert len(cached) <= CACHE_CAPACITY, "cache holds %d entries above %d" % (
        len(cached), CACHE_CAPACITY)
    for kind, value, n, top in cached:
        stat = pipe.index.examine(kind, value)
        assert (n, list(top)) == (stat["n"], list(stat["top"])), (
            "cached counters for %s=%s disagree with the counters" % (kind, value))
    for position in range(200):
        pipe.cache.store('lane', "x%03d" % position, {"n": position, "top": []})
    assert len(pipe.cache.entries()) <= CACHE_CAPACITY, "cache grew past its capacity"


def test_summary_complete_and_order_free():
    feed, probes = make_stream(SEED + 52, ROWS, PROBES)
    wanted = exact_answers(feed, probes)
    forward = rollback.run(feed, probes, wanted)
    backward = rollback.run(feed, list(reversed(probes)), wanted)
    summary = forward["report"]
    for field in report_module.FIELDS:
        assert field in summary, "summary is missing %s" % field
    assert set(summary) == set(report_module.FIELDS), "summary carries extra names"
    assert summary[report_module.ANSWERED] == len(probes)
    assert summary[report_module.BYTES] == len(forward["snapshot"])
    first = {hit["rid"]: (int(hit["total"]), tuple(hit["head"])) for hit in forward["answers"]}
    second = {hit["rid"]: (int(hit["total"]), tuple(hit["head"])) for hit in backward["answers"]}
    assert first == second, "probe order changed the answers"