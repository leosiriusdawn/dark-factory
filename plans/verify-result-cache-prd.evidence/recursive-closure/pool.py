"""Pool price.py's per-module results by each module's real test count (fn/tables.py::WEIGHTS) and print tables.

Run:  <main-checkout>/.venv/bin/python -B pool.py   -> pooled.json beside this script."""
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
FN = HERE.parent / 'fn'
sys.path.insert(0, str(FN))
from tables import WEIGHTS

MODS = list(WEIGHTS)
W = sum(WEIGHTS.values())
RESDIR = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / 'results'
R = {m: json.load(open(RESDIR / f'{m}.json')) for m in MODS}
fnres = json.load(open(FN / 'results.json'))


def pooled(get):
    return sum(WEIGHTS[m] * get(m) for m in MODS) / W


out = {'weights': WEIGHTS}
designs = list(R[MODS[0]]['replay'])
out['replay'] = {d: {'pooled': pooled(lambda m: R[m]['replay'][d]), **{m: R[m]['replay'][d] for m in MODS}} for d in designs}
out['replay']['D3n_quoted'] = {'pooled': fnres['summary']['pooled_replay']['D3n'],
                               **{m: fnres['summary']['replay'][m]['D3n'] for m in MODS}}
out['planning'] = {k: {'pooled': pooled(lambda m: R[m]['planning'][k]), **{m: R[m]['planning'][k] for m in MODS}}
                   for k in R[MODS[0]]['planning']}
out['fallback_share_seam_file_out'] = {d: {'pooled': pooled(lambda m: R[m]['fallback_share_seam_file_out'][d]),
                                           **{m: R[m]['fallback_share_seam_file_out'][d] for m in MODS}}
                                       for d in R[MODS[0]]['fallback_share_seam_file_out']}
out['sizes'] = {m: R[m]['sizes'] for m in MODS}
depth = {}
for d in R[MODS[0]]['depth_hist']:
    tot = Counter()
    for m in MODS:
        n = R[m]['tests']
        for k, c in R[m]['depth_hist'][d].items():
            tot[int(k)] += WEIGHTS[m] * c / n
    depth[d] = {k: tot[k] / W for k in sorted(tot)}
out['depth_pooled_share'] = depth
out['depth_by_module_R_s1'] = {m: R[m]['depth_hist']['R_s1'] for m in MODS}
out['tests_with_reason_share'] = {
    d: {r: pooled(lambda m: R[m]['tests_with_reason'][d].get(r, 0) / R[m]['tests'])
        for r in sorted({r for m in MODS for r in R[m]['tests_with_reason'][d]})}
    for d in R[MODS[0]]['tests_with_reason']}
out['reasons_total'] = {d: dict(sum((Counter(R[m]['reasons_total'][d]) for m in MODS), Counter()))
                        for d in R[MODS[0]]['reasons_total']}
# hubs
reach = defaultdict(Counter)
share = defaultdict(lambda: defaultdict(float))
changes, kinds = {}, {}
for m in MODS:
    for d in ('R_s1', 'R_noann', 'R_noann_fn', 'R_s1_runs'):
        for k, c in R[m]['reach'][d].items():
            reach[d][k] += c
            share[d][k] += WEIGHTS[m] * c / R[m]['tests'] / W
        for k, c in R[m]['reach_not_executed'][d].items():
            reach['nx|' + d][k] += c
            share['nx|' + d][k] += WEIGHTS[m] * c / R[m]['tests'] / W
    changes.update(R[m]['def_changes'])
    kinds.update(R[m]['def_kind'])
total_tests = sum(R[m]['tests'] for m in MODS)


def hub_row(k, p=''):
    s1 = reach[p + 'R_s1'][k]
    return {'def': k, 'kind': kinds.get(k), 'tests': s1, 'pooled_share': share[p + 'R_s1'][k], 'changed_at': changes.get(k, 0),
            'tests_R_noann': reach[p + 'R_noann'][k], 'tests_R_noann_fn': reach[p + 'R_noann_fn'][k],
            'tests_R_s1_runs': reach[p + 'R_s1_runs'][k],
            'annotation_only_share': (s1 - reach[p + 'R_noann'][k]) / s1 if s1 else None}


# hubs among definitions reached WITHOUT the test executing their file (what the closure adds)
nx = reach['nx|R_s1']
out['hubs_by_tests'] = [hub_row(k, 'nx|') for k, _c in nx.most_common(20)]
out['hubs_by_tests_x_changes'] = [hub_row(k, 'nx|') for k in sorted(nx, key=lambda k: -nx[k] * changes.get(k, 0))[:20]]
out['hubs_changed_by_tests'] = [hub_row(k, 'nx|') for k, _c in Counter({k: c for k, c in nx.items() if changes.get(k)}).most_common(20)]
out['hubs_by_tests_incl_executed_files'] = [hub_row(k) for k, _c in reach['R_s1'].most_common(20)]
out['distinct_definitions_reached'] = {d: len(reach[d]) for d in reach}
out['total_tests'] = total_tests
(RESDIR.parent / 'pooled.json').write_text(json.dumps(out, indent=1))

print('design'.ljust(18), 'pooled', *(m[:8].rjust(8) for m in MODS))
for d, row in out['replay'].items():
    print(d.ljust(18), f"{100 * row['pooled']:6.2f}", *(f'{100 * row[m]:8.2f}' for m in MODS))
print()
for d, row in out['planning'].items():
    print(d.ljust(22), f"{100 * row['pooled']:6.2f}", *(f'{100 * row[m]:8.2f}' for m in MODS))
print()
for d, row in out['fallback_share_seam_file_out'].items():
    print('fb', d.ljust(18), f"{100 * row['pooled']:6.2f}", f"{100 * row['orchestrator']:6.2f}")
print(json.dumps(out['depth_pooled_share'], indent=0))
print(json.dumps(out['tests_with_reason_share'], indent=0))
for h in out['hubs_by_tests']:
    print(h)
print()
for h in out['hubs_by_tests_x_changes']:
    print(h)
