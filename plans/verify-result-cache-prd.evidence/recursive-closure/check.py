"""Independent re-derivation of the headline figures from the saved matrices (inv/*.npz and fallback/flags.npz),
with the pool weights read from fn/results.json (not fn/tables.py), compared with pooled.json."""
import json
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
W = json.load(open(HERE.parent / 'fn' / 'results.json'))['summary']['pool_weights']
Z = np.load(HERE.parent / 'fallback' / 'flags.npz')
P = json.load(open(HERE / 'pooled.json'))
tot = sum(W.values())


def pooled(fn):
    return sum(W[m] * fn(m) for m in W) / tot


def stay(m, d, which=None):
    a = np.load(HERE / 'inv' / f'{m}.npz')
    moved = a[f'inv|{d}']
    if which:
        moved = moved | (Z[f'{m}|wide|{which}|ii'] & a[f'flag|{d}'][None, :])
    return 1.0 - moved.sum() / moved.size


rows = []
for d in ('F2ci', 'WIDE', 'R_s1', 'R_s1_runs', 'R_noann', 'R_noann_runs'):
    rows.append((d, pooled(lambda m: stay(m, d)), stay('orchestrator', d), P['replay'][d]['pooled']))
for d in ('F2ci', 'R_s1', 'R_s1_runs', 'R_noann_runs'):
    for which in ('worker', 'closure'):
        rows.append((f'{d}|{which}', pooled(lambda m: stay(m, d, which)), stay('orchestrator', d, which),
                     P['planning'][f'{d}|{which}']['pooled']))
for name, pv, orch, saved in rows:
    print(f'{name:22s} pooled {100 * pv:6.2f}  orchestrator {100 * orch:6.2f}  pooled.json {100 * saved:6.2f}  '
          f'{"OK" if abs(pv - saved) < 1e-9 else "DIFFERS"}')
