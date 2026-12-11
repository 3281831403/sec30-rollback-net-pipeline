"""Deterministic batches and independent ground truth for sec30-rollback-net-pipeline.

Everything a check needs is built here from a seed: the feed, the probes, the
malformed records and the malformed probes.  The ground truth is worked out
from the raw rows without the package, so an answer that is fast but wrong
still fails.
"""

import random

PREFIX = 'rb'
ID_FIELD = 'match'
WORD_FIELD = 'lane'
CODE_FIELD = 'phase'
N1 = 'frame'
N2 = 'rollback'
N3 = 'resim'

WORDS = ('grid', 'duel', 'raid', 'race', 'sandbox')
CODES = ('confirmed', 'speculative', 'rewound', 'stalled')
VALUES = {
    'frame': (0, 3, 6, 9,),
    'rollback': (0, 2, 5, 8,),
    'resim': (1, 3, 8, 16,),
}
RANGES = {
    'frame': (0, 9),
    'rollback': (0, 8),
    'resim': (0, 16),
}

FACETS = (('lane', 'phase', 'frameb', 'rollb', 'workb'))
FACET_POOLS = {
    'lane': ('grid', 'duel', 'raid', 'race', 'sandbox'),
    'phase': ('confirmed', 'speculative', 'rewound', 'stalled'),
    'frameb': ('f0', 'f1', 'f2', 'f3'),
    'rollb': ('r0', 'r1', 'r2', 'r3'),
    'workb': ('w0', 'w1', 'w2', 'w3'),
}

MAX_WANT = 6
BANDS = {
    'frameb': ('frame', (3, 6, 8), ('f0', 'f1', 'f2', 'f3')),
    'rollb': ('rollback', (2, 4, 6), ('r0', 'r1', 'r2', 'r3')),
    'workb': ('rollback+resim', (4, 9, 14), ('w0', 'w1', 'w2', 'w3')),
}


def band(value, edges, codes):
    """Code of ``value`` in one banded family."""
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def canonical(row):
    """Canonical form of one record, worked out without the package."""
    record = {
        ID_FIELD: str(row[ID_FIELD]).strip(),
        WORD_FIELD: str(row[WORD_FIELD]).strip().lower(),
        CODE_FIELD: str(row[CODE_FIELD]).strip().lower(),
    }
    for name in (N1, N2, N3):
        record[name] = int(row[name])
    return record


def key_of(facet, record):
    """Value a canonical record contributes to one family."""
    rule = BANDS.get(facet)
    if rule is None:
        return record[facet]
    source, edges, codes = rule
    if source.startswith("|"):
        left, right = source.strip("|").split("-")
        value = abs(record[left] - record[right])
    elif "+" in source:
        left, right = source.split("+")
        value = record[left] + record[right]
    else:
        value = record[source]
    return band(value, edges, codes)


def cell_count(rows):
    """Distinct ``(family, value)`` cells a batch produces."""
    cells = set()
    for raw in rows:
        record = canonical(raw)
        for facet in FACETS:
            cells.add((facet, key_of(facet, record)))
    return len(cells)


def probe_form(request):
    """Canonical form of one probe."""
    return {
        "rid": request["rid"].strip(),
        "facet": request["facet"].strip().lower(),
        "key": str(request["key"]).strip().lower(),
        "want": int(request["want"]),
    }


def _cells(rows):
    cells = {facet: {} for facet in FACETS}
    for raw in rows:
        record = canonical(raw)
        for facet in FACETS:
            cells[facet].setdefault(key_of(facet, record), []).append(record[ID_FIELD])
    for facet in FACETS:
        for key in cells[facet]:
            cells[facet][key].sort()
    return cells


def exact_answers(rows, requests):
    """Exact answer for every probe: ``rid -> (total, head)``."""
    cells = _cells(rows)
    out = {}
    for raw in requests:
        request = probe_form(raw)
        ids = cells[request["facet"]].get(request["key"], ())
        out[request["rid"]] = (len(ids), tuple(ids[:request["want"]]))
    return out


def quality(answers, truth):
    """Return ``(correct, accuracy)`` over the answers that carry a truth."""
    correct = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer.get("rid"))
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            correct += 1
    return correct, (float(correct) / seen if seen else 0.0)


def make_stream(seed, rows, requests, dirty=0.35, probe_dirty=0.25, focus=None):
    """Return ``(rows, probes)`` for one seed."""
    rnd = random.Random(seed)
    words = WORDS if focus is None else WORDS[:max(1, focus)]
    feed = []
    for position in range(rows):
        row = {
            ID_FIELD: "%s%05d" % (PREFIX, position),
            WORD_FIELD: words[rnd.randrange(len(words))],
            CODE_FIELD: CODES[rnd.randrange(len(CODES))],
        }
        for name in (N1, N2, N3):
            row[name] = VALUES[name][rnd.randrange(len(VALUES[name]))]
        if rnd.random() < dirty:
            shape = rnd.randrange(3)
            if shape == 0:
                row[WORD_FIELD] = row[WORD_FIELD].upper()
            elif shape == 1:
                row[WORD_FIELD] = " " + row[WORD_FIELD].upper() + " "
            else:
                row[CODE_FIELD] = row[CODE_FIELD].upper()
        feed.append(row)
    probes = []
    for position in range(requests):
        facet = FACETS[position % len(FACETS)]
        choices = FACET_POOLS[facet]
        key = choices[rnd.randrange(len(choices))]
        if rnd.random() < probe_dirty:
            key = " " + key.upper() + " "
        probes.append({
            "rid": "q%04d" % position,
            "facet": facet,
            "key": key,
            "want": 1 + position % MAX_WANT,
        })
    return feed, probes


def broken_rows(count):
    """Records a strict reader must refuse."""
    shapes = (
        lambda row: {name: value for name, value in row.items() if name != WORD_FIELD},
        lambda row: dict(row, **{WORD_FIELD: "bad word!"}),
        lambda row: dict(row, **{CODE_FIELD: "notacode"}),
        lambda row: dict(row, **{N1: RANGES[N1][1] + 1}),
        lambda row: dict(row, **{N1: RANGES[N1][0] - 1}),
        lambda row: dict(row, **{N1: str(VALUES[N1][0])}),
        lambda row: dict(row, **{ID_FIELD: "z" * (20 + 1)}),
        lambda row: dict(row, **{N2: RANGES[N2][1] + 1}),
        lambda row: dict(row, **{N3: RANGES[N3][0] - 1}),
        lambda row: dict(row, **{ID_FIELD: "has space"}),
    )
    out = []
    for position in range(count):
        base = {
            ID_FIELD: "%su%05d" % (PREFIX, position),
            WORD_FIELD: WORDS[0],
            CODE_FIELD: CODES[0],
        }
        base[N1] = VALUES[N1][0]
        base[N2] = VALUES[N2][0]
        base[N3] = VALUES[N3][0]
        out.append(shapes[position % len(shapes)](base))
    return out


def broken_requests(count):
    """Probes a strict reader must refuse."""
    shapes = (
        lambda req: {name: value for name, value in req.items() if name != "facet"},
        lambda req: dict(req, facet="density"),
        lambda req: dict(req, want=0),
        lambda req: dict(req, want=MAX_WANT + 1),
        lambda req: dict(req, want="3"),
        lambda req: dict(req, key=11),
        lambda req: {name: value for name, value in req.items() if name != "rid"},
        lambda req: dict(req, facet=FACETS[2], key="z9"),
    )
    out = []
    for position in range(count):
        facet = FACETS[position % len(FACETS)]
        base = {"rid": "j%04d" % position, "facet": facet,
                "key": FACET_POOLS[facet][position % len(FACET_POOLS[facet])],
                "want": 3}
        out.append(shapes[position % len(shapes)](base))
    return out