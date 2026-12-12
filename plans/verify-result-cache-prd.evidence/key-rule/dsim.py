"""Simulator designs D2n / D3n / D4n per (landing, test) on the per-test samples,
reusing the copied simulator (simulate.py / simulate2.py under $S/fn, SIM -> fn).
Usage: dsim.py  -> writes dsim.npz (per module: bool [landing x test] of
'invalidated' for each design, plus node ids) and dsim_check.json (D2n on the
lane-shard population restricted to the sample's node ids)."""
import glob
import json
import sys
from pathlib import Path

import numpy as np

FN = Path('<scratch>/fn')
sys.path.insert(0, str(FN))
_argv, sys.argv = sys.argv, [sys.argv[0]]
import simulate2 as v2
sys.argv = _argv
v1 = v2.v1

MODULES = ('orchestrator', 'fused-memory', 'tests--scripts', 'shared', 'escalation', 'dashboard', 'client-feed', 'cockpit', 'sampler')
LANDS = [x for x in v2.LU['units']['mergeverify'] if x['ct'] > v2.WIN['7d']]
assert len(LANDS) == 238, len(LANDS)


def load(shard_glob, keep=None):
    shards, tests = [], []
    for f in sorted(glob.glob(shard_glob)):
        d = json.load(open(f))
        shards.append({'session_reads': frozenset(d['session_reads']), 'import_time': frozenset(d['import_time'])})
        sid = len(shards) - 1
        for t in d['tests']:
            if t['outcome'] != 'passed' or t['repo_state']:
                continue
            if keep is not None and t['nodeid'] not in keep:
                continue
            pinned = (t['test_file'], *t['conftests'])
            if any(p not in v1.TREE_BLOBS for p in (*pinned, *t['covered'])):
                continue
            tests.append({'nodeid': t['nodeid'], 'shard': sid, 'pinned': frozenset(pinned), 'covered': frozenset(t['covered']),
                          'reads': frozenset(t['reads']), 'own': frozenset({*pinned, *t['covered'], *t['reads']})})
    return shards, tests


def invalidations(shards, tests, designs=('D2n', 'D3n', 'D4n')):
    n = len(tests)
    g = v1.graph()
    Ix = v1.Index
    own_idx, d3s, d3i, d4s, d4i = (Ix(n) for _ in range(5))
    hop_cache = {}
    for i, t in enumerate(tests):
        for p in t['own']:
            own_idx.add(p, i)
        if designs == ('D2n',):
            continue
        sh = shards[t['shard']]
        bits = v1.test_closure_bits(t)
        for p in sh['session_reads']:
            if p in g.index_of and bits >> g.index_of[p] & 1:
                d3s.add(p, i)
        for p in sh['import_time']:
            if p in g.index_of and bits >> g.index_of[p] & 1:
                d3i.add(p, i)
        roots = frozenset(p for p in (*t['pinned'], *t['covered']) if p in g.files)
        if roots not in hop_cache:
            hop = set()
            for p in roots:
                hop |= g.deps(p)
            hop_cache[roots] = frozenset(hop)
        hop = hop_cache[roots]
        kept = [p for p in sh['session_reads'] if p in hop and p not in t['own']]
        for p in kept:
            d4s.add(p, i)
        for p in hop - t['own'] - set(kept):
            d4i.add(p, i)
    for ix in (own_idx, d3s, d3i, d4s, d4i):
        ix.freeze()
    out = {d: np.zeros((len(LANDS), n), dtype=bool) for d in designs}
    for j, x in enumerate(LANDS):
        on = own_idx.hit(x['Mn'])
        out['D2n'][j] = on
        if 'D3n' in out:
            out['D3n'][j] = on | d3s.hit(x['M']) | d3i.hit(x['P'])
            out['D4n'][j] = on | d4s.hit(x['M']) | d4i.hit(x['P'])
    return out


def main():
    arrays, check = {}, {}
    for m in MODULES:
        shards, tests = load(str(FN / 'rec' / m / 'shard-*.json'))
        inv = invalidations(shards, tests)
        for d, a in inv.items():
            arrays[f'{m}|{d}'] = a
        arrays[f'{m}|nodeids'] = np.array([t['nodeid'] for t in tests])
        keep = {t['nodeid'] for t in tests}
        lshards, ltests = load(str(v1.S / 'lane-shards' / 'record' / m / 'shard-*.json'), keep)
        linv = invalidations(lshards, ltests, ('D2n',))
        check[m] = {'sample_tests': len(tests), 'lane_matched': len(ltests),
                    'sample_D2n_replay': float((~inv['D2n']).mean()),
                    'lane_restricted_D2n_replay': float((~linv['D2n']).mean()) if ltests else None}
        print(m, check[m], file=sys.stderr, flush=True)
    np.savez_compressed(FN / 'dsim.npz', **arrays)
    (FN / 'dsim_check.json').write_text(json.dumps(check, indent=1))


if __name__ == '__main__':
    main()
