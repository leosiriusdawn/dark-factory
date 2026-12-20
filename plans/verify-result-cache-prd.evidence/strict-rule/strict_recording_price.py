"""Price the rule "a recording keys a test only while every recorded input still has the value it had
when recorded" against the rule as built (a recording's input LIST is reused at any later tree).

Population: the key-width seat's sample (fn/inv.npz): 2,096 tests of nine modules x the 238 merge verifies
of seven days. inv[d][j, i] is True when test i's key under design d moved between merge verify j-1 and j.
Figure: share of (merge verify, test) pairs in which the test replays, pooled over modules by each module's
real test count (fn/tables.py::WEIGHTS). A count of tests, not test time. Every refusal is ignored, the
schedule is ignored, tests that start children are not excluded: an upper-bound model, the same one as the
key-width table's.

As built:  replay at j unless the key moved at j (a pass is assumed stored at j-1).
Strict:    a recording is taken every `period` hours. A key move voids the recording until the next one.
           While void the test runs and stores nothing. After a recording the test must really run once
           to store a pass, unless a pass under the same key is still stored.
"""
import json
import sys

import numpy as np

FN = '<scratch>/fn'
WEIGHTS = {'orchestrator': 47444, 'fused-memory': 42055, 'tests--scripts': 17396, 'shared': 13248, 'dashboard': 5075,
           'escalation': 3696, 'client-feed': 1737, 'cockpit': 542, 'sampler': 385}
LU = json.load(open(f'{FN}/landings_units.json'))
END = LU['end_ct']
LANDS = [x for x in LU['units']['mergeverify'] if x['ct'] > END - 7 * 86400]
assert len(LANDS) == 238, len(LANDS)
CT = np.array([x['ct'] for x in LANDS])
assert (np.diff(CT) >= 0).all()
Z = np.load(f'{FN}/inv.npz', allow_pickle=True)


def as_built(inv):
    return (~inv).mean()


def strict(inv, period_hours, phase_hours=0.0):
    landings, tests = inv.shape
    period = period_hours * 3600
    start = CT[0] - phase_hours * 3600
    epoch = ((CT - start) // period).astype(int)        # a recording is taken at the start of each epoch
    valid = np.ones(tests, dtype=bool)                   # recording's inputs all as recorded
    has_pass = np.ones(tests, dtype=bool)                # a pass is stored under the current key
    replays = 0
    for j in range(landings):
        if j and epoch[j] != epoch[j - 1]:
            valid[:] = True                              # a new recording; passes under an unchanged key survive
        moved = inv[j]
        valid[moved] = False
        has_pass[moved] = False
        replay = valid & has_pass
        replays += int(replay.sum())
        has_pass |= valid                                # a valid, keyed test that ran stores its pass
    return replays / (landings * tests)


def pooled(fn):
    total = sum(WEIGHTS.values())
    return sum(WEIGHTS[m] * fn(Z[f'{m}|{DESIGN}']) for m in WEIGHTS) / total


span_h = (CT[-1] - CT[0]) / 3600
print(f'landings {len(LANDS)} over {span_h:.1f} h = {len(LANDS) / span_h * 24:.1f} merge verifies a day')
out = {}
for DESIGN in ('F0', 'F2sk', 'F2c'):
    row = {'as_built': pooled(as_built)}
    for period in (24, 12, 8, 4, 2, 1):
        phases = [period * k / 4 for k in range(4)]
        vals = [pooled(lambda inv, p=period, ph=ph: strict(inv, p, ph)) for ph in phases]
        row[f'strict_every_{period}h'] = {'mean': float(np.mean(vals)), 'min': float(min(vals)), 'max': float(max(vals))}
    out[DESIGN] = row
    print(DESIGN, f"as built {100 * row['as_built']:.1f}%", *(f"| every {p}h {100 * row[f'strict_every_{p}h']['mean']:.1f}% ({100 * row[f'strict_every_{p}h']['min']:.1f}-{100 * row[f'strict_every_{p}h']['max']:.1f})" for p in (24, 12, 8, 4, 2, 1)))
json.dump(out, open('<scratch>/strict/strict_recording_price.json', 'w'), indent=1)
