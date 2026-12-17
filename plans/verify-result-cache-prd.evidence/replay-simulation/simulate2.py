"""Simulation v2: landing units (commit, grouped), name-keyed listings (D*n),
pinned junit sources, and the unkeyable-split ceiling.
Usage: simulate2.py MODULE_SLUG...   (merges into results2.json)"""
import glob
import gzip
import json
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import numpy as np

_argv, sys.argv = sys.argv, [sys.argv[0]]
import simulate as v1  # helpers: graph, match_time, Index, module_dirs, prefix_of, ancestors, TREE_BLOBS
from orchestrator.verify_cache.keys import import_print
sys.argv = _argv

S, SIM = v1.S, v1.SIM
H, DAY, BLOCK, ZERO = v1.H, v1.DAY, v1.BLOCK, v1.ZERO
SPACINGS = v1.STRICT_SPACINGS
LU = json.load(open(SIM / 'landings_units.json'))
END_CT = LU['end_ct']
WIN = {'7d': END_CT - 7 * DAY, '3.5d': END_CT - int(3.5 * DAY)}
PRINTS = v1.PRINTS
DESIGNS = ('D0', 'D3', 'D4', 'D2', 'D0n', 'D3n', 'D4n', 'D2n')
STRICT_DESIGNS = ('D0', 'D3', 'D4', 'D2')
CEIL_DESIGNS = ('D0', 'D0n', 'D3n', 'D4n', 'D2n')
JUNIT_DIR = v1.JUNIT / 'deploy-memory-metadata-census-20261206T050500Z'


def ensure_prints():
    need = set()
    for lands in LU['units'].values():
        for x in lands:
            for om, nm, os_, ns, _st, p in x['changes']:
                if p.endswith('.py'):
                    for m, s in ((om, os_), (nm, ns)):
                        if s != ZERO and m != '160000' and s not in PRINTS:
                            need.add(s)
    if need:
        blobs = v1.__dict__.get('_cat') or None
        out = subprocess.run(['git', '-C', str(S / 'clone'), 'cat-file', '--batch'], input=''.join(f'{s}\n' for s in sorted(need)).encode(), capture_output=True, check=True).stdout
        pos = 0
        for s in sorted(need):
            nl = out.index(b'\n', pos)
            size = int(out[pos:nl].split()[2])
            PRINTS[s] = import_print(out[nl + 1:nl + 1 + size])
            pos = nl + 1 + size + 1


ensure_prints()


def moved_sets(changes, listing_moved):
    base = {c[5]: (c[0], c[2]) for c in changes}
    cur = {c[5]: (c[1], c[3]) for c in changes}
    M, P = v1.moved_sets_from_states(base, cur)
    files = {c[5] for c in changes}
    return M, P, files | set(listing_moved), files


for lands in LU['units'].values():
    for x in lands:
        x['M'], x['P'], x['Mn'], x['files'] = moved_sets(x['changes'], x['listing_moved'])


def strict_moved(unit, spacing):
    """Per landing (by last sha): moved sets of C_j against the tree at the latest boundary,
    composed from the per-commit stream."""
    ends = {x['sha'] for x in LU['units'][unit]}
    start = WIN['7d']
    out, period, base, cur = {}, None, {}, {}
    for c in LU['commits']:
        if c['ct'] <= start:
            continue
        k = (c['ct'] - start - 1) // spacing
        if k != period:
            period, base, cur = k, {}, {}
        for ch in c['changes']:
            base.setdefault(ch[5], (ch[0], ch[2]))
            cur[ch[5]] = (ch[1], ch[3])
        if c['sha'] in ends:
            out[c['sha']] = v1.moved_sets_from_states(base, cur)
    return out


STRICT = {u: {sp: strict_moved(u, sp) for sp in SPACINGS} for u in LU['units']}


def junit_pin(slug):
    pins_path = SIM / 'junit_pins.json'
    pins = json.load(open(pins_path)) if pins_path.exists() else {}
    if slug not in pins:
        name = slug.replace('--', '_')
        files = sorted(glob.glob(str(JUNIT_DIR / f'*.{name}.junit-*.xml.gz')))
        pins[slug] = files[-1] if files else None
        pins_path.write_text(json.dumps(pins, indent=1))
    return pins[slug]


def load_tests(slug):
    shards, tests, excluded = [], [], {'failed': 0, 'skipped': 0, 'repo_state': 0, 'absent': 0}
    for f in sorted(glob.glob(str(v1.SHARDS / slug / 'shard-*.json'))):
        d = json.load(open(f))
        shards.append({'session_reads': frozenset(d['session_reads']), 'import_time': frozenset(d['import_time'])})
        sid = len(shards) - 1
        for t in d['tests']:
            if t['outcome'] != 'passed':
                excluded[t['outcome']] += 1
                continue
            if t['repo_state']:
                excluded['repo_state'] += 1
                continue
            pinned = (t['test_file'], *t['conftests'])
            if any(p not in v1.TREE_BLOBS for p in (*pinned, *t['covered'])):
                excluded['absent'] += 1
                continue
            tests.append({'nodeid': t['nodeid'], 'test_file': t['test_file'], 'shard': sid, 'pinned': frozenset(pinned),
                          'covered': frozenset(t['covered']), 'reads': frozenset(t['reads']),
                          'own': frozenset({*pinned, *t['covered'], *t['reads']}),
                          'a': any(u.startswith(('subprocess ', 'connect ')) for u in t['unkeyable'])})
    return shards, tests, excluded


def summarize(fc, ft):
    a = np.array(fc)
    return {'landings': len(fc), 'mean': float(a.mean()), 'median': float(np.median(a)),
            'share_ge90': float((a >= 0.9).mean()), 'share_none': float((a == 0).mean()),
            'mean_time_weighted': float(np.mean(ft))}


def run_module(slug):
    shards, tests, excluded = load_tests(slug)
    n = len(tests)
    g = v1.graph()
    shard_of = np.array([t['shard'] for t in tests], dtype=np.int32)
    Ix = v1.Index
    own_idx, pin_idx, d3s, d3i, d4s, d4i = (Ix(n) for _ in range(6))
    hop_cache, clo_cache = {}, {}
    d4_print = []
    for i, t in enumerate(tests):
        for p in t['own']:
            own_idx.add(p, i)
        for p in t['pinned']:
            pin_idx.add(p, i)
        sh = shards[t['shard']]
        bits = v1.test_closure_bits(t)
        key = (t['shard'], bits)
        if key not in clo_cache:
            clo_cache[key] = ([p for p in sh['session_reads'] if p in g.index_of and bits >> g.index_of[p] & 1],
                              [p for p in sh['import_time'] if p in g.index_of and bits >> g.index_of[p] & 1])
        for p in clo_cache[key][0]:
            d3s.add(p, i)
        for p in clo_cache[key][1]:
            d3i.add(p, i)
        roots = frozenset(p for p in (*t['pinned'], *t['covered']) if p in g.files)
        if roots not in hop_cache:
            hop = set()
            for p in roots:
                hop |= g.deps(p)
            hop_cache[roots] = frozenset(hop)
        hop = hop_cache[roots]
        kept = [p for p in sh['session_reads'] if p in hop and p not in t['own']]
        prn = hop - t['own'] - set(kept)
        d4_print.append(len(prn))
        for p in kept:
            d4s.add(p, i)
        for p in prn:
            d4i.add(p, i)
    for ix in (own_idx, pin_idx, d3s, d3i, d4s, d4i):
        ix.freeze()
    sess_by, imp_by = {}, {}
    for s, sh in enumerate(shards):
        for p in sh['session_reads']:
            sess_by.setdefault(p, []).append(s)
        for p in sh['import_time']:
            imp_by.setdefault(p, []).append(s)

    def shard_hit(moved, by):
        h = np.zeros(len(shards), dtype=bool)
        for p in moved:
            for s in by.get(p, ()):
                h[s] = True
        return h[shard_of]

    def hits(M, P, Mn=None, names=True):
        own, imp = own_idx.hit(M), shard_hit(P, imp_by)
        d3x, d4x = d3s.hit(M) | d3i.hit(P), d4s.hit(M) | d4i.hit(P)
        out = {'D0': own | shard_hit(M, sess_by) | imp, 'D3': own | d3x, 'D4': own | d4x, 'D2': own}
        if names:
            on = own_idx.hit(Mn)
            out.update({'D0n': on | shard_hit(Mn, sess_by) | imp, 'D3n': on | d3x, 'D4n': on | d4x, 'D2n': on})
        return out

    jfile = junit_pin(slug)
    times = {}
    if jfile:
        for tc in ET.fromstring(gzip.open(jfile).read()).iter('testcase'):
            times[(tc.get('classname'), tc.get('name'))] = float(tc.get('time') or 0)
    raw = np.array([v1.match_time(t['nodeid'], times) if times else None for t in tests], dtype=float)
    matched = int(np.sum(~np.isnan(raw)))
    w = np.where(np.isnan(raw), np.nanmedian(raw) if matched else 1.0, raw)
    w = np.maximum(w, 1e-6)
    W = float(w.sum())
    a = np.array([t['a'] for t in tests])
    b = ~a
    wb = float(w[b].sum())

    def fr(mask, sel=None):
        if sel is None:
            return float(mask.mean()), float((mask * w).sum() / W)
        return (float(mask[sel].mean()) if sel.any() else 0.0,
                float((mask * w)[sel].sum() / w[sel].sum()) if sel.any() else 0.0)

    dirs = v1.module_dirs(slug)
    out = {'tests_modelled': n, 'excluded': excluded, 'module_dirs': dirs if dirs is not None else 'whole tree',
           'junit_source': jfile, 'junit_matched': matched, 'junit_seconds_modelled': W,
           'sizes': {'d4_one_hop_print_keyed': {'median': float(np.median(d4_print)), 'p95': float(np.percentile(d4_print, 95))}},
           'ceiling': {'share_a_count': float(a.mean()), 'share_a_time': float(w[a].sum() / W), 'n_a': int(a.sum())},
           'units': {}}
    for unit, lands in LU['units'].items():
        recs = []
        blocked_until = np.full(n, -1, dtype=np.int64)
        rate_d2n = {wn: np.zeros(n) for wn in WIN}
        for x in lands:
            pin_moved = pin_idx.hit(x['files'])
            blocked_until[pin_moved] = x['ct'] + BLOCK
            if x['ct'] <= WIN['7d']:
                continue
            blocked = blocked_until >= x['ct']
            h = hits(x['M'], x['P'], x['Mn'])
            rec = {'ct': x['ct'], 'kind': x['kind'], 'hit': v1.module_hit(dirs, x)}
            for d in DESIGNS:
                rec[(d, 'UPPER')] = fr(~h[d])
                rec[(d, 'REALISTIC')] = fr(~h[d] & ~blocked)
            for d in CEIL_DESIGNS:
                m = ~h[d]
                rec[('ceil', d)] = (*fr(m, b), 1.0 if rec['hit'] else float((m * w)[b].sum() / W))
                mr = m & ~blocked
                rec[('ceilx', d)] = tuple(1.0 if rec['hit'] else val for val in (
                    float(m[b].sum() / n), float(mr[b].sum() / n), float((mr * w)[b].sum() / W)))
            for wn, ws in WIN.items():
                if x['ct'] > ws:
                    rate_d2n[wn] += ~h['D2n']
            for sp in SPACINGS:
                M, P = STRICT[unit][sp][x['sha']]
                hs = hits(M, P, names=False)
                for d in STRICT_DESIGNS:
                    rec[(d, f'STRICT_{sp // H}h')] = fr(~hs[d])
            recs.append(rec)
        uout = {}
        for wn, ws in WIN.items():
            rs = [r for r in recs if r['ct'] > ws]
            hitv = [r['hit'] for r in rs]
            wo = {'landings': len(rs), 'kinds': {}, 'share_module_hit': float(np.mean(hitv)), 'designs': {}, 'ceiling': {}}
            for r in rs:
                wo['kinds'][r['kind']] = wo['kinds'].get(r['kind'], 0) + 1
            keys = [k for k in rs[0] if isinstance(k, tuple) and k[0] not in ('ceil', 'ceilx')]
            for d, v in keys:
                s = summarize([r[(d, v)][0] for r in rs], [r[(d, v)][1] for r in rs])
                miss = [r for r in rs if not r['hit']]
                s['mean_replay_on_module_miss'] = float(np.mean([r[(d, v)][0] for r in miss])) if miss else None
                s['avoided_count'] = float(np.mean([1.0 if r['hit'] else r[(d, v)][0] for r in rs]))
                s['avoided_time'] = float(np.mean([1.0 if r['hit'] else r[(d, v)][1] for r in rs]))
                wo['designs'].setdefault(d, {})[v] = s
            for d in CEIL_DESIGNS:
                miss = [r for r in rs if not r['hit']]
                wo['ceiling'][d] = {
                    'b_replay_count': float(np.mean([r[('ceil', d)][0] for r in rs])),
                    'b_replay_time': float(np.mean([r[('ceil', d)][1] for r in rs])),
                    'b_replay_time_on_miss': float(np.mean([r[('ceil', d)][1] for r in miss])) if miss else None,
                    'all_seconds_avoided': float(np.mean([r[('ceil', d)][2] for r in rs])),
                    'all_tests_avoided': float(np.mean([r[('ceilx', d)][0] for r in rs])),
                    'all_tests_avoided_realistic': float(np.mean([r[('ceilx', d)][1] for r in rs])),
                    'all_seconds_avoided_realistic': float(np.mean([r[('ceilx', d)][2] for r in rs])),
                }
            if wn == '7d':
                rate = rate_d2n[wn] / len(rs)
                files = {}
                for i, t in enumerate(tests):
                    files.setdefault(t['test_file'], []).append(i)
                rows = []
                for f, idx in files.items():
                    idx = np.array(idx)
                    rows.append({'file': f, 'seconds': float(w[idx].sum()), 'seconds_matched': float(np.nansum(raw[idx])),
                                 'tests': int(len(idx)), 'share_a': float(a[idx].mean()),
                                 'd2n_upper_replay_time': float((rate[idx] * w[idx]).sum() / w[idx].sum())})
                rows.sort(key=lambda r: -r['seconds'])
                wo['top_files'] = rows[:10]
            uout[wn] = wo
        out['units'][unit] = uout
    return out


def main():
    res = SIM / 'results2.json'
    results = json.load(open(res)) if res.exists() else {}
    results['_meta'] = {'end': LU['end'], 'end_ct': END_CT, 'win_start': WIN,
                        'landings': {u: {wn: sum(1 for x in L if x['ct'] > ws) for wn, ws in WIN.items()} for u, L in LU['units'].items()},
                        'junit_pins': json.load(open(SIM / 'junit_pins.json')) if (SIM / 'junit_pins.json').exists() else {}}
    for slug in sys.argv[1:]:
        results[slug] = run_module(slug)
        results['_meta']['junit_pins'] = json.load(open(SIM / 'junit_pins.json'))
        res.write_text(json.dumps(results, indent=1))
        print('done', slug, results[slug]['tests_modelled'], file=sys.stderr, flush=True)


if __name__ == '__main__':
    main()
