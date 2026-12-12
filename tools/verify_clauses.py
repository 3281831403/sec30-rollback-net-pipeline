"""Independent clause verification for sec30-rollback-net-pipeline.

This script reuses the deterministic generator and the independent ground
truth in ``tests/corpus.py`` (which never imports the package under test) and
exercises every clause of the task statement that the public pytest and the
reported bench only cover partially.  Run from the repository root::

    python3 tools/verify_clauses.py

It prints PASS/FAIL lines and exits non-zero if any clause fails.
"""

from __future__ import annotations

import json
import random
import subprocess
import sys
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

import corpus  # noqa: E402
from corpus import (  # noqa: E402
    FACETS, FACET_POOLS, broken_requests, broken_rows, cell_count,
    exact_answers, make_stream, probe_form, quality,
)

import rollback  # noqa: E402
from rollback import report as R  # noqa: E402
from rollback.cache import Cache  # noqa: E402
from rollback.index import Index, decode_stats, encode_stats  # noqa: E402

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(("PASS " if cond else "FAIL ") + name
          + ("" if cond or not detail else "  | " + str(detail)[:400]))


def amap(answers):
    return {h["rid"]: (int(h["total"]), tuple(h["head"])) for h in answers}


# ---------------------------------------------------------------- 1. exactness
fuzz_bad = []
for seed in list(range(1, 41)) + [6211, 6224, 6237, 6250, 6263, 6419, 6570]:
    for rows_n, probes_n in ((1, 1), (5, 3), (60, 24), (240, 120), (720, 360)):
        feed, probes = make_stream(seed, rows_n, probes_n)
        wanted = exact_answers(feed, probes)
        out = rollback.run(feed, probes, wanted)
        if amap(out["answers"]) != {k: v for k, v in wanted.items()}:
            fuzz_bad.append((seed, rows_n, probes_n))
        _c, acc = quality(out["answers"], wanted)
        if acc < 0.95:
            fuzz_bad.append(("acc", seed, acc))
check("exact answers across 45 seeds x 5 sizes (all identical to oracle)",
      not fuzz_bad, fuzz_bad[:3])

# Public seeds specifically (the ones tests/test_public.py uses).
for seed in (6211, 6211 + 13, 6211 + 26, 6211 + 39, 6211 + 52):
    feed, probes = make_stream(seed, 240, 120)
    wanted = exact_answers(feed, probes)
    out = rollback.run(feed, probes, wanted)
    check("public seed %d accuracy 1.0" % seed,
          R.SHARE in out["report"] and out["report"][R.SHARE] == 1.0,
          out["report"][R.SHARE])

# Probe order freedom of answers and full summary.
feed, probes = make_stream(6211 + 52, 240, 120)
wanted = exact_answers(feed, probes)
fwd = rollback.run(feed, probes, wanted)
bwd = rollback.run(feed, list(reversed(probes)), wanted)
check("probe order: answer maps identical",
      amap(fwd["answers"]) == amap(bwd["answers"]))
check("probe order: full summary identical",
      fwd["report"] == bwd["report"],
      {k: (fwd["report"].get(k), bwd["report"].get(k))
       for k in fwd["report"] if fwd["report"].get(k) != bwd["report"].get(k)})

# ------------------------------------------------- 2. four accounts / budgets
ACCOUNTS = ((6211, 240, 120, 193), (6419, 720, 360, 445),
            (6211, 240, 240, 319), (6211, 240, 600, 697))
for seed, rows_n, npr, cap in ACCOUNTS:
    feed, pr = make_stream(seed, rows_n, npr)
    want = exact_answers(feed, pr)
    out = rollback.run(feed, pr, want)
    cost = out["report"][R.PROBE_COST]
    check("account seed=%d N=%d cost=%d <= %d" % (seed, npr, cost, cap),
          cost <= cap and out["report"][R.SHARE] == 1.0)
    # Separate account => its own pipeline/meter; repeat must drop.
    pipe = rollback.Pipeline()
    pipe.ingest(feed)
    a1 = pipe.query(pr)
    c1 = pipe.metrics()["query_ops"]
    a2 = pipe.query(pr)
    c2 = pipe.metrics()["query_ops"] - c1
    check("account N=%d repeat %d -> %d and answers stable" % (npr, c1, c2),
          c2 < c1 and amap(a1) == amap(a2) == {k: v for k, v in want.items()})

# Caps hold under arbitrary extra seeds too (M2 cost is bounded by cells).
for seed in range(9000, 9060):
    feed, pr = make_stream(seed, 240, 600)
    out = rollback.run(feed, pr, exact_answers(feed, pr))
    if out["report"][R.PROBE_COST] > 697 or out["report"][R.SHARE] != 1.0:
        check("extra seed %d budget/exact" % seed, False)
        break
else:
    check("60 extra long-string seeds stay exact and under cap", True)

# Reads <= 23 at 360 and 1800, both via meter and wrapped examine calls.
for seed, rows_n, npr in ((6419, 720, 360), (6570, 7200, 1800)):
    feed, pr = make_stream(seed, rows_n, npr)
    calls = {"n": 0}
    orig = Index.examine

    def counted(self, kind, value, meter=None):
        calls["n"] += 1
        return orig(self, kind, value, meter)

    Index.examine = counted
    try:
        out = rollback.run(feed, pr, exact_answers(feed, pr))
    finally:
        Index.examine = orig
    check("reads at %d probes: meter=%d calls=%d <= 23"
          % (npr, out["report"][R.READS], calls["n"]),
          out["report"][R.READS] <= 23 and calls["n"] <= 23,
          (out["report"][R.READS], calls["n"]))

# --------------------------------------------- 3. empty spots / cost semantics
tiny = [
    {"match": "rb00001", "lane": "grid", "phase": "confirmed",
     "frame": 0, "rollback": 0, "resim": 1},
    {"match": "rb00002", "lane": "grid", "phase": "stalled",
     "frame": 9, "rollback": 8, "resim": 16},
    {"match": "rb00003", "lane": "duel", "phase": "rewound",
     "frame": 3, "rollback": 2, "resim": 3},
]
pipe = rollback.Pipeline()
check("tiny ingest accepted 3", pipe.ingest(tiny) == {"accepted": 3, "rejected": 0})
p_grid = {"rid": "e1", "facet": "lane", "key": "grid", "want": 2}
ans = pipe.query([p_grid])
m = pipe.metrics()
check("cold existing cell: exact head + cost 3",
      ans[0]["total"] == 2 and ans[0]["head"] == ["rb00001", "rb00002"]
      and m["query_ops"] == 3 and m["index_reads"] == 1, (ans, m))
ans2 = pipe.query([p_grid])
d2 = pipe.metrics()["query_ops"] - m["query_ops"]
check("warm repeat costs 0 and same answer", d2 == 0 and ans2 == ans)

p_empty = {"rid": "e2", "facet": "lane", "key": "sandbox", "want": 3}
before = pipe.metrics()["query_ops"]
ans_e = pipe.query([p_empty])
after = pipe.metrics()["query_ops"]
check("empty valid cell answers (0,[]) and bills no grid",
      ans_e == [{"rid": "e2", "total": 0, "head": []}] and after == before,
      (ans_e, before, after))
ans_e2 = pipe.query([p_empty])
check("empty repeat stays free and identical", ans_e2 == ans_e)

bad_zero = {"rid": "b0", "facet": "lane", "key": "grid", "want": 0}
b_before = pipe.metrics()["query_ops"]
check("want=0 probe refused, returns [] and bills nothing",
      pipe.query([bad_zero]) == [] and pipe.metrics()["query_ops"] == b_before)

# ------------------------------------------------- 4. bytes / determinism etc
for seed, cap in ((6211, 803), (6224, 803), (6237, 803), (6250, 803), (6263, 803)):
    feed, pr = make_stream(seed, 240, 120)
    a = rollback.run(feed, pr, exact_answers(feed, pr))
    b = rollback.run(list(reversed(feed)), pr, exact_answers(feed, pr))
    check("seed %d snapshot order-free and <= %d" % (seed, cap),
          a["snapshot"] == b["snapshot"]
          and a["report"][R.BYTES] <= cap
          and a["report"][R.BYTES] == len(a["snapshot"])
          and b["report"][R.BYTES] == len(b["snapshot"]),
          len(a["snapshot"]))

feedL, prL = make_stream(6419, 720, 360)
outL = rollback.run(feedL, prL, exact_answers(feedL, prL))
check("large bytes <= 805 and field length",
      outL["report"][R.BYTES] <= 805
      and outL["report"][R.BYTES] == len(outL["snapshot"]),
      len(outL["snapshot"]))

# Appended stack bytes <= 819.
second_rows, _ = make_stream(6419 + 7, 360, 0)
second_rows = [dict(r, **{"match": "b" + r["match"]}) for r in second_rows]
gp = rollback.Pipeline()
gp.ingest(feedL)
gp.query(prL)
gp.ingest(second_rows)
gp.query(prL)
check("append stack bytes <= 819", len(gp.snapshot()) <= 819, len(gp.snapshot()))

feedT, prT = make_stream(6570, 7200, 1800)
tracemalloc.start()
try:
    outT = rollback.run(feedT, prT, exact_answers(feedT, prT))
    _cur, peak = tracemalloc.get_traced_memory()
finally:
    tracemalloc.stop()
check("tenfold bytes <= 845", outT["report"][R.BYTES] <= 845,
      len(outT["snapshot"]))
check("tenfold peak <= 3425 KiB", peak // 1024 <= 3425, peak // 1024)

# Batching / chunking / shuffling all yield the identical archive.
feed_s, _ = make_stream(6211 + 26, 240, 120)
whole = rollback.Pipeline()
whole.ingest(feed_s)
snap_whole = whole.snapshot()
chunks = rollback.Pipeline()
for i in range(0, len(feed_s), 7):
    chunks.ingest(feed_s[i:i + 7])
check("chunked ingestion byte-identical to whole", chunks.snapshot() == snap_whole)
shuf = list(feed_s)
random.Random(20261212).shuffle(shuf)
shp = rollback.Pipeline()
shp.ingest(shuf)
check("shuffled ingestion byte-identical", shp.snapshot() == snap_whole)

# Codec round-trip and garbage rejection.
idx = whole.index
data = idx.dump()
restored = Index.load(data)
check("dump/load/dump bit-identical", restored.dump() == data)
for garbage in (b"", b"{", b"not-a-table", b"RBI1", b"RBI1\x00\xff",
                b"RBI1" + b"\xff" * 8):
    try:
        Index.load(garbage)
        check("garbage rejected: %r" % garbage[:12], False)
    except (ValueError, IndexError):
        pass
check("garbage payloads all rejected", True)
probe_s = make_stream(6211 + 26, 240, 120)[1]
rt_pipe = rollback.Pipeline()
rt_pipe.index._stats = restored._stats
rt_answers = rt_pipe.query(probe_s)
ref_answers = rollback.run(feed_s, probe_s, exact_answers(feed_s, probe_s))["answers"]
check("answers after byte rebuild exact", amap(rt_answers) == amap(ref_answers))

# ------------------------------------------------- 5. ledger capacity semantics
cp = rollback.Pipeline()
cf, cpr = make_stream(6211 + 39, 240, 120)
cp.ingest(cf)
cp.query(cpr)
cached = cp.cache.entries()
check("ledger caches something and <= 32", 0 < len(cached) <= 32, len(cached))
gap = 0
for kind, value, n, top in cached:
    st = cp.index.examine(kind, value)
    if (n, list(top)) != (st["n"], list(st["top"])):
        gap += 1
check("cached counters agree with index (zero divergence)", gap == 0, gap)

for position in range(200):
    cp.cache.store("lane", "x%03d" % position,
                    {"n": position, "top": []})
check("200 synthetic keys keep ledger at <= 32 (LRU)",
      len(cp.cache.entries()) == 32, len(cp.cache.entries()))
keys_after = {v for _k, v, _n, _t in cp.cache.entries()
              if str(v).startswith("x")}
check("LRU keeps the newest 32 synthetic keys",
      keys_after == {"x%03d" % i for i in range(168, 200)}, sorted(keys_after)[:3])

c0 = Cache(Index(), capacity=0)
check("capacity 0 lookup misses and stores nothing",
      c0.lookup("lane", "grid") is None and c0.store("lane", "grid", {"n": 1, "top": []}) is None
      and c0.entries() == [])
c1 = Cache(Index(), capacity=1)
c1.store("lane", "grid", {"n": 1, "top": ["a"]})
c1.store("phase", "ok", {"n": 2, "top": ["b"]})
check("capacity 1 keeps only the latest key",
      len(c1.entries()) == 1 and c1.entries()[0][:2] == ("phase", "ok")
      and c1.lookup("lane", "grid") is None
      and c1.lookup("phase", "ok") == {"n": 2, "top": ["b"]})

# Same value in two categories must not overwrite.
cx = Cache(Index(), capacity=32)
cx.store("lane", "shared", {"n": 1, "top": ["a"]})
cx.store("phase", "shared", {"n": 2, "top": ["b"]})
check("full (kind,value) key separates categories",
      len(cx.entries()) == 2
      and cx.peek("lane", "shared")["n"] == 1
      and cx.peek("phase", "shared")["n"] == 2)

# Caller mutation isolation.
mp = rollback.Pipeline()
mf, mpr = make_stream(6211, 240, 120)
mp.ingest(mf)
a = mp.query(mpr[:3])
snapshot_ans = json.dumps(amap(mp.query(mpr[:3])), sort_keys=True)
for hit in a:
    hit["head"].clear()
    hit["total"] = -999
again = mp.query(mpr[:3])
check("mutating returned answers cannot poison later answers",
      json.dumps(amap(again), sort_keys=True) == snapshot_ans)
ent = mp.cache.entries()
ent[0][3].clear()
check("mutating entries() lists cannot poison the shelf",
      all(len(t) > 0 for _k, _v, _n, t in mp.cache.entries()
          if mp.index.examine(_k, _v)["n"] > 0))

# New ingest invalidates stale ledger counts.
sp = rollback.Pipeline()
sp.ingest([tiny[0]])
sp.query([p_grid])
old_total = sp.query([p_grid])[0]["total"]
sp.ingest([dict(tiny[0], match="rb00099")])  # another grid row
new_total = sp.query([p_grid])[0]["total"]
check("new ingestion refreshes stale ledger counts",
      old_total == 1 and new_total == 2, (old_total, new_total))

# ------------------------------------------------- 6. dirty records/refusals
bad60 = broken_rows(60)
bp = rollback.Pipeline()
res = bp.ingest(bad60)
summ = bp.report()
check("60 broken rows alone: accepted 0 rejected 60",
      res == {"accepted": 0, "rejected": 60}, res)
check("reasons sum == 60 and every refusal has a code",
      sum(summ[R.REASONS].values()) == 60
      and all(isinstance(k, str) and k for k in summ[R.REASONS]))
check("broken-only index stays empty and snapshot is tiny",
      bp.index.entries() == 0 and len(bp.snapshot()) <= 8)

# Map each of the ten fixture shapes (cycled 6 times) to its reason family.
expected_prefix = (
    "missing:lane", "bad:lane", "bad:phase", "range:frame", "range:frame",
    "type:frame", "bad:match", "range:rollback", "range:resim", "bad:match",
)
reason_by_position = [item["reason"]
                      for item in rollback.ingest.ingest_batch(bad60)["rejected"]]
mapping_ok = all(
    reason_by_position[pos].startswith(expected_prefix[pos % 10])
    for pos in range(60))
check("each of the 10 dirty shapes maps to the intended reason family x6",
      mapping_ok,
      [(i, reason_by_position[i], expected_prefix[i % 10])
       for i in range(10) if not reason_by_position[i].startswith(expected_prefix[i % 10])])

clean180 = make_stream(6211 + 11, 180, 0)[0]
mp2 = rollback.Pipeline()
mr = mp2.ingest(clean180 + broken_rows(60))
ms = mp2.report()
check("180 clean + 60 dirty: 180/60 and reason sum 60",
      mr == {"accepted": 180, "rejected": 60}
      and sum(ms[R.REASONS].values()) == 60, (mr, sum(ms[R.REASONS].values())))
check("dirty rows do not enter the key count",
      ms[R.KEYS_FIELD] == cell_count(clean180) == mp2.index.entries())
clean_only = rollback.Pipeline()
clean_only.ingest(clean180)
check("mixed batch archive equals clean-only archive",
      mp2.snapshot() == clean_only.snapshot())

mixed_pub_feed, _ = make_stream(6211, 240, 120)
pub_bad = broken_rows(16)
pp = rollback.Pipeline()
pr_res = pp.ingest(mixed_pub_feed[:120] + pub_bad + mixed_pub_feed[120:])
check("public mixed intake 240 accepted / 16 refused",
      pr_res == {"accepted": 240, "rejected": 16}, pr_res)
check("public mixed summary discarded/reasons/keys",
      pp.report()[R.DISCARDED] == 16
      and sum(pp.report()[R.REASONS].values()) == 16
      and pp.report()[R.KEYS_FIELD] == cell_count(mixed_pub_feed))

# ------------------------------------------------- 7. dirty probes / dup
for count in (16, 24):
    bad_req = broken_requests(count)
    qp = rollback.Pipeline()
    qp.ingest(cf)
    out_bad = qp.query(bad_req)
    check("broken_requests(%d) all refused -> []" % count, out_bad == [],
          out_bad[:2])

good_pr = cpr
batch = good_pr[:60] + broken_requests(24) + good_pr[60:]
qp2 = rollback.Pipeline()
qp2.ingest(cf)
mixed_ans = qp2.query(batch)
want_good = exact_answers(cf, good_pr)
check("mixed good+bad probes: exactly the good answers, exact",
      len(mixed_ans) == len(good_pr)
      and amap(mixed_ans) == {k: v for k, v in want_good.items()})

dup_batch = [
    {"rid": "d", "facet": "lane", "key": "grid", "want": 1},
    {"rid": "d", "facet": "phase", "key": "ok", "want": 1},
    {"rid": "d2", "facet": "frameb", "key": "f0", "want": 1},
]
dp = rollback.Pipeline()
dp.ingest(cf)
da = dp.query(dup_batch)
check("duplicate rid: first kept, duplicate refused, other kept",
      [h["rid"] for h in da] == ["d", "d2"]
      and dp.report()[R.REFUSED] == 1,
      ([h["rid"] for h in da], dp.report()[R.REFUSED]))

# ------------------------------------------------- 8. summary cross-consistency
sp2 = rollback.Pipeline()
sp2.ingest(cf + broken_rows(16))
sp2.query(cpr)
rep = sp2.report(exact_answers(cf, cpr))
check("summary has exactly the 18 published fields",
      set(rep) == set(R.FIELDS) and len(rep) == 18, sorted(rep))
check("summary replies == answer count", rep[R.ANSWERED] == len(cpr) == 120)
check("summary probes == request count", rep[R.PROBES] == 120)
check("summary bytes == actual snapshot length",
      rep[R.BYTES] == len(sp2.snapshot()))
check("summary keys == real index keys", rep[R.KEYS_FIELD] == sp2.index.entries())
check("summary exact share 1.0 with truth", rep[R.SHARE] == 1.0
      and rep[R.MATCHED] == 120, (rep[R.SHARE], rep[R.MATCHED]))
check("fingerprint is a stable 64-hex digest",
      isinstance(rep[R.DIGEST], str) and len(rep[R.DIGEST]) == 64
      and rep[R.DIGEST] == sp2._meter["digest"])

# ------------------------------------------------- 9. CLI / harness-shaped runs
for cmd in (["python3", str(ROOT / "tools" / "bench.py")],
            ["python3", str(ROOT / "tools" / "bench.py"), "--scale", "tenfold"],
            ["python3", "-m", "pytest", str(ROOT / "tests" / "test_public.py"), "-q"]):
    proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                          timeout=180)
    out = proc.stdout + proc.stderr
    check("CLI %s exits 0" % " ".join(cmd[1:]), proc.returncode == 0,
          out[-800:])
    check("CLI %s no traceback" % cmd[-1], "Traceback" not in out, out[-400:])
bench_out = subprocess.run(
    ["python3", str(ROOT / "tools" / "bench.py")], cwd=str(ROOT),
    capture_output=True, text=True, timeout=180).stdout
check("bench default reports ALL BENCH TARGETS PASSED",
      "ALL BENCH TARGETS PASSED" in bench_out and "ok=False" not in bench_out)

# Minimal caller demo shaped like the harness-generated one (generic fields).
demo = r'''
import sys
sys.path.insert(0, "src")
import rollback
rows = [
  {"match":"rb00001","lane":"grid","phase":"confirmed","frame":2,"rollback":1,"resim":3},
  {"match":"rb00002","lane":" Grid ","phase":" CONFIRMED ","frame":5,"rollback":4,"resim":8},
  {"match":"rb00003","lane":"bad word!","phase":"ok","frame":2,"rollback":1,"resim":3},
]
probes = [{"rid":"q1","facet":"lane","key":" grid ","want":3},
          {"rid":"q2","facet":"workb","key":"w2","want":2}]
pipe = rollback.Pipeline()
print("ingest:", pipe.ingest(rows))
print("query:", pipe.query(probes))
s = pipe.report()
print("replies:", s["replies"], "refused_rows:", s["refused"],
      "reasons:", s["refused_by_kind"], "fields:", len(s), "bytes:", s["bytes"])
'''
proc = subprocess.run([sys.executable, "-c", demo], cwd=str(ROOT),
                      capture_output=True, text=True, timeout=60)
check("harness-style demo runs and normalizes dirty spelling",
      proc.returncode == 0 and "'accepted': 2, 'rejected': 1" in proc.stdout
      and "'q1'" in proc.stdout and "rb00001" in proc.stdout
      and "fields: 18" in proc.stdout,
      proc.stdout[-800:] + proc.stderr[-800:])

failed = [r for r in RESULTS if not r[1]]
print("\n%d/%d clause checks passed" % (len(RESULTS) - len(failed), len(RESULTS)))
if failed:
    print("FAILED:", [r[0] for r in failed])
    sys.exit(1)
print("ALL CLAUSE CHECKS PASSED")
