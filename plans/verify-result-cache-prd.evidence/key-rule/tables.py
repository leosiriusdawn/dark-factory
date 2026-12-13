"""Merge fn.py / dsim.py / decompose.py / soundness.py outputs into the
'summary' section of results.json and print the deliverable's tables."""
import json
from pathlib import Path

import numpy as np

FN = Path('<scratch>/fn')
WEIGHTS = {'orchestrator': 47444, 'fused-memory': 42055, 'tests--scripts': 17396, 'shared': 13248, 'dashboard': 5075,
           'escalation': 3696, 'client-feed': 1737, 'cockpit': 542, 'sampler': 385}
ORDER = list(WEIGHTS)


def main():
    res = json.load(open(FN / 'results.json'))
    imp = json.load(open(FN / 'results_imptime.json')) if (FN / 'results_imptime.json').exists() else {}
    ds = np.load(FN / 'dsim.npz')
    rows = {}
    for m in ORDER:
        r = res[m]
        row = {'tests': r['tests'], **{d: v for d, v in r['replay'].items()}}
        for d in ('D3n', 'D4n', 'D2n'):
            row[d] = float((~ds[f'{m}|{d}']).mean())
        if m in imp:
            row['F1i'] = imp[m]['replay']['F1']
            row['F2i'] = imp[m]['replay']['F2']
            row['F2ci'] = imp[m]['replay']['F2c']
        rows[m] = row
    cols = [c for c in rows[ORDER[0]] if c != 'tests']
    W = sum(WEIGHTS.values())
    pooled = {c: sum(WEIGHTS[m] * rows[m][c] for m in ORDER if c in rows[m]) / W for c in cols}
    res['summary'] = {'replay': rows, 'pooled_replay': pooled, 'pool_weights': WEIGHTS,
                      'pool_note': 'tests--scripts stands in for scripts (17,396 tests); scripts sample overwritten'}
    (FN / 'results.json').write_text(json.dumps(res, indent=1))
    print('module'.ljust(15), 'n'.rjust(4), *(c.rjust(7) for c in cols))
    for m in ORDER:
        print(m.ljust(15), str(rows[m]['tests']).rjust(4), *(f"{100 * rows[m].get(c, float('nan')):7.2f}" for c in cols))
    print('POOLED'.ljust(15), ''.rjust(4), *(f'{100 * pooled[c]:7.2f}' for c in cols))
    print()
    for m in ORDER:
        r = res[m]
        print(m, 'F0->F1 removed', f"{100 * r['share_F0_invalidations_removed_by_F1']:.1f}%",
              'F1->F2x removed', {d: round(100 * v, 1) for d, v in r['share_F1_invalidations_removed'].items()},
              'added', {d: round(100 * v, 1) for d, v in r['share_added_over_F1'].items()})
        print('   top01', r['top_files_F0_to_F1'])
        print('   top12', r['top_files_F1_to_F2'])
        print('   sizes', {k: (v['median'], round(v['p95'], 1)) for k, v in r['sizes'].items()}, r['stats'])


if __name__ == '__main__':
    main()
