"""Per-test verify-cache replay simulation. Usage: simulate.py MODULE_SLUG...
Merges each module's figures into results.json."""
import glob
import gzip
import json
import re
import statistics
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import numpy as np

from closure import ImportGraph
from orchestrator.verify_cache.workspace import WorkspaceGraph

S = Path('<scratch>')
SIM = S / 'sim'
SHARDS = S / 'lane-shards' / 'record'
JUNIT = Path('<main-checkout>/data/verify-logs')
DAY = 86400
H = 3600
BLOCK = 8 * H
STRICT_SPACINGS = (8 * H, 4 * H, 2 * H)
ZERO = '0' * 40
DESIGNS = ('D0', 'D1', 'D2', 'D3', 'D0x', 'D4', 'D2r', 'D4r')
WORKSPACE_MODULES = ('client-feed', 'cockpit', 'dashboard', 'escalation', 'fused-memory', 'orchestrator', 'sampler', 'shared')


def prefix_of(slug):
    return slug.replace('--', '/')


# ---------------------------------------------------------------- git data
G = json.load(open(SIM / 'landings.json'))
END_CT = G['end_ct']
LANDINGS = list(reversed(G['landings']))  # chronological
WIN_START = {'7d': END_CT - 7 * DAY, '3.5d': END_CT - int(3.5 * DAY)}
PRINTS = json.load(open(SIM / 'prints.json'))
TREE = json.load(open(SIM / 'tree_entries.json'))
TREE_BLOBS = {p for p, e in TREE.items() if e[1] == 'blob'}


def ancestors(path):
    out, d = [], path.rpartition('/')[0]
    while d:
        out.append(d)
        d = d.rpartition('/')[0]
    return out


def moved_sets_from_states(base, cur):
    """base/cur: path -> (mode, sha) with sha ZERO for absent. Returns (oid-moved paths incl. ancestor dirs, print-moved)."""
    files = [p for p in cur if cur[p] != base[p]]
    moved = set(files)
    for p in files:
        moved.update(ancestors(p))
    pmoved = set()
    for p in files:
        if not p.endswith('.py'):
            continue
        b = PRINTS.get(base[p][1]) if base[p][1] != ZERO and base[p][0] != '160000' else None
        c = PRINTS.get(cur[p][1]) if cur[p][1] != ZERO and cur[p][0] != '160000' else None
        if b != c:
            pmoved.add(p)
    return moved, pmoved


for r in LANDINGS:
    base = {c[5]: (c[0], c[2]) for c in r['changes']}
    cur = {c[5]: (c[1], c[3]) for c in r['changes']}
    r['M'], r['P'] = moved_sets_from_states(base, cur)
    r['files'] = {c[5] for c in r['changes']}


def strict_moved(spacing):
    """For each landing in the 7d window: moved sets of C_j vs the tree at the most recent boundary."""
    start = WIN_START['7d']
    out = {}
    period, base, cur = None, {}, {}
    for r in LANDINGS:
        if r['ct'] <= start:
            continue
        k = (r['ct'] - start - 1) // spacing  # landing at t belongs to boundary start+k*spacing < t
        if k != period:
            period, base, cur = k, {}, {}
        for c in r['changes']:
            base.setdefault(c[5], (c[0], c[2]))
            cur[c[5]] = (c[1], c[3])
        out[r['sha']] = moved_sets_from_states(base, cur)
    return out


STRICT = {sp: strict_moved(sp) for sp in STRICT_SPACINGS}

# ---------------------------------------------------------------- workspace / module-level key


def workspace_graph():
    import subprocess
    def show(path):
        return subprocess.run(['git', '-C', str(S / 'clone'), 'show', f"{G['end']}:{path}"], capture_output=True, check=True, text=True).stdout
    return WorkspaceGraph.from_manifests(show('pyproject.toml'), {m: show(f'{m}/pyproject.toml') for m in WORKSPACE_MODULES})


WS = workspace_graph()


def module_dirs(slug):
    prefix = prefix_of(slug)
    if not WS.members_containing([prefix]):
        return None  # whole tree
    return sorted(WS.closure(WS.members_containing([prefix])))


def module_hit(dirs, r):
    if not r['files']:
        return True
    if dirs is None:
        return False
    for p in r['files']:
        if '/' not in p:
            return False
        if any(p.startswith(d + '/') for d in dirs):
            return False
    return True


# ---------------------------------------------------------------- shards


def load_tests(slug):
    shards, tests, excluded = [], [], {'failed': 0, 'skipped': 0, 'repo_state': 0, 'absent': 0}
    for f in sorted(glob.glob(str(SHARDS / slug / 'shard-*.json'))):
        d = json.load(open(f))
        assert d['format'] == 2
        sid = len(shards)
        shards.append({'file': Path(f).name, 'session_reads': frozenset(d['session_reads']), 'import_time': frozenset(d['import_time'])})
        for t in d['tests']:
            if t['outcome'] != 'passed':
                excluded[t['outcome']] += 1
                continue
            if t['repo_state']:
                excluded['repo_state'] += 1
                continue
            pinned = (t['test_file'], *t['conftests'])
            if any(p not in TREE_BLOBS for p in (*pinned, *t['covered'])):
                excluded['absent'] += 1
                continue
            tests.append({'nodeid': t['nodeid'], 'shard': sid, 'pinned': frozenset(pinned),
                          'covered': frozenset(t['covered']), 'reads': frozenset(t['reads']),
                          'own': frozenset({*pinned, *t['covered'], *t['reads']})})
    return shards, tests, excluded


def d0_inputs(test, shard):
    """Replicates recording.py::_recording: oid-keyed paths and print-keyed paths."""
    oid = set(test['own']) | shard['session_reads']
    return oid, set(shard['import_time']) - oid


# ---------------------------------------------------------------- closure
_GRAPH = None


def graph():
    global _GRAPH
    if _GRAPH is None:
        _GRAPH = ImportGraph(json.load(open(SIM / 'py_sources.json')))
        _GRAPH.closure_bits()
    return _GRAPH


def test_closure_bits(test):
    g = graph()
    bits = 0
    for p in (*test['pinned'], *test['covered']):
        if p in g.closure:
            bits |= g.closure[p]
    return bits


# ---------------------------------------------------------------- durations

def junit_times(slug, nodeids=()):
    """Among the 8 newest junit files for the module, the one matching the most modelled tests."""
    name = slug.replace('--', '_')
    files = sorted(glob.glob(str(JUNIT / '*' / f'*.{name}.junit-*.xml.gz')), key=lambda f: f.split('.junit-')[1])[-8:]
    best = (None, {}, -1)
    for f in reversed(files):
        times = {}
        for tc in ET.fromstring(gzip.open(f).read()).iter('testcase'):
            times[(tc.get('classname'), tc.get('name'))] = float(tc.get('time') or 0)
        matched = sum(1 for n in nodeids if match_time(n, times) is not None)
        if matched > best[2]:
            best = (f, times, matched)
    return best[0], best[1]


def match_time(nodeid, times):
    nid = re.sub(r'@[\w.\-]+$', '', nodeid)
    parts = nid.split('::')
    file_dotted = parts[0][:-3].replace('/', '.') if parts[0].endswith('.py') else parts[0]
    cls = parts[1:-1]
    name = parts[-1]
    comps = file_dotted.split('.')
    for i in range(len(comps)):
        key = ('.'.join([*comps[i:], *cls]), name)
        if key in times:
            return times[key]
    return None


# ---------------------------------------------------------------- evaluation

class Index:
    """path -> np.array of test indices."""

    def __init__(self, n):
        self.n = n
        self.map = {}

    def add(self, path, i):
        self.map.setdefault(path, []).append(i)

    def freeze(self):
        self.map = {p: np.array(v, dtype=np.int32) for p, v in self.map.items()}
        return self

    def hit(self, moved):
        out = np.zeros(self.n, dtype=bool)
        for p in moved:
            a = self.map.get(p)
            if a is not None:
                out[a] = True
        return out


def summarize(fracs, weights_fracs=None):
    if not fracs:
        return None
    arr = np.array(fracs)
    out = {'landings': len(fracs), 'mean': float(arr.mean()), 'median': float(np.median(arr)),
           'share_ge90': float((arr >= 0.9).mean()), 'share_none': float((arr == 0).mean())}
    if weights_fracs is not None:
        out['mean_time_weighted'] = float(np.mean(weights_fracs))
    return out


def run_module(slug):
    shards, tests, excluded = load_tests(slug)
    n = len(tests)
    if n == 0:
        return {'tests_modelled': 0, 'excluded': excluded}
    shard_of = np.array([t['shard'] for t in tests], dtype=np.int32)
    own_idx, pin_idx = Index(n), Index(n)
    for i, t in enumerate(tests):
        for p in t['own']:
            own_idx.add(p, i)
        for p in t['pinned']:
            pin_idx.add(p, i)
    own_idx.freeze()
    pin_idx.freeze()
    # diagnostic: own inputs without a read of the module's own root directory listing
    own_r_idx = Index(n)
    for i, t in enumerate(tests):
        for p in t['own']:
            if p != prefix_of(slug):
                own_r_idx.add(p, i)
    own_r_idx.freeze()
    sess_by_path, imp_by_path = {}, {}
    for s, sh in enumerate(shards):
        for p in sh['session_reads']:
            sess_by_path.setdefault(p, []).append(s)
        for p in sh['import_time']:
            imp_by_path.setdefault(p, []).append(s)
    sess_files_by_path = {p: v for p, v in sess_by_path.items() if TREE.get(p, ('', ''))[1] != 'tree'}
    # D3 filtered shard-wide inputs
    d3_sess, d3_imp = Index(n), Index(n)
    g = graph()
    cache = {}
    d3_kept_sess, d3_kept_imp = [], []
    for i, t in enumerate(tests):
        bits = test_closure_bits(t)
        key = (t['shard'], bits)
        if key not in cache:
            sh = shards[t['shard']]
            ss = [p for p in sh['session_reads'] if p in g.index_of and bits >> g.index_of[p] & 1]
            ii = [p for p in sh['import_time'] if p in g.index_of and bits >> g.index_of[p] & 1]
            cache[key] = (ss, ii)
        ss, ii = cache[key]
        d3_kept_sess.append(len(ss))
        d3_kept_imp.append(len(ii))
        for p in ss:
            d3_sess.add(p, i)
        for p in ii:
            d3_imp.add(p, i)
    d3_sess.freeze()
    d3_imp.freeze()
    # D4 one hop: direct first-party imports of pinned + covered files
    d4_sess, d4_imp = Index(n), Index(n)
    d4_kept_sess, d4_print = [], []
    hop_cache = {}
    for i, t in enumerate(tests):
        roots = frozenset(p for p in (*t['pinned'], *t['covered']) if p in g.files)
        if roots not in hop_cache:
            hop = set()
            for p in roots:
                hop |= g.deps(p)
            hop_cache[roots] = frozenset(hop)
        hop = hop_cache[roots]
        sh = shards[t['shard']]
        kept = [p for p in sh['session_reads'] if p in hop and p not in t['own']]
        prn = hop - t['own'] - set(kept)
        d4_kept_sess.append(len(kept))
        d4_print.append(len(prn))
        for p in kept:
            d4_sess.add(p, i)
        for p in prn:
            d4_imp.add(p, i)
    d4_sess.freeze()
    d4_imp.freeze()

    def shard_hit(moved, by_path):
        h = np.zeros(len(shards), dtype=bool)
        for p in moved:
            for s in by_path.get(p, ()):
                h[s] = True
        return h[shard_of]

    def hits(M, P):
        own = own_idx.hit(M)
        sess = shard_hit(M, sess_by_path)
        imp = shard_hit(P, imp_by_path)
        return {'D0': own | sess | imp, 'D1': own | sess, 'D2': own,
                'D3': own | d3_sess.hit(M) | d3_imp.hit(P),
                'D0x': own | shard_hit(M, sess_files_by_path) | imp,
                'D4': own | d4_sess.hit(M) | d4_imp.hit(P),
                'D2r': (own_r := own_r_idx.hit(M)),
                'D4r': own_r | d4_sess.hit(M) | d4_imp.hit(P)}

    # durations
    jfile, times = junit_times(slug, [t['nodeid'] for t in tests])
    w = np.array([match_time(t['nodeid'], times) or np.nan for t in tests], dtype=float) if times else None
    matched = int(np.sum(~np.isnan(w))) if w is not None else 0
    if w is not None and matched:
        med = float(np.nanmedian(w))
        w = np.where(np.isnan(w), med, w)
        w = np.maximum(w, 1e-6)
    else:
        w = None

    dirs = module_dirs(slug)
    per_landing = []
    blocked_until = np.full(n, -1, dtype=np.int64)
    oid_moves, print_moves = {}, {}
    variants = ('UPPER', 'REALISTIC', *(f'STRICT_{sp // H}h' for sp in STRICT_SPACINGS))
    for r in LANDINGS:
        h = hits(r['M'], r['P'])
        pin_moved = pin_idx.hit(r['files'])
        blocked_until[pin_moved] = r['ct'] + BLOCK
        blocked_after = blocked_until >= r['ct']
        if r['ct'] <= WIN_START['7d']:
            continue
        rec = {'sha': r['sha'], 'ct': r['ct'], 'module_hit': module_hit(dirs, r)}
        for d in DESIGNS:
            rec[(d, 'UPPER')] = ~h[d]
            rec[(d, 'REALISTIC')] = ~h[d] & ~blocked_after
        for sp in STRICT_SPACINGS:
            M, P = STRICT[sp][r['sha']]
            hs = hits(M, P)
            for d in DESIGNS:
                rec[(d, f'STRICT_{sp // H}h')] = ~hs[d]
        per_landing.append({k: (v if not isinstance(v, np.ndarray) else (float(v.mean()), float((v * w).sum() / w.sum()) if w is not None else None)) for k, v in rec.items()})
        for p in r['M']:
            oid_moves[p] = oid_moves.get(p, 0) + 1
        for p in r['P']:
            print_moves[p] = print_moves.get(p, 0) + 1

    out = {'tests_modelled': n, 'excluded': excluded, 'module_dirs': dirs if dirs is not None else 'whole tree',
           'junit_source': jfile, 'junit_matched': matched, 'windows': {}}
    for wname, wstart in WIN_START.items():
        recs = [x for x in per_landing if x['ct'] > wstart]
        wout = {'landings': len(recs), 'designs': {}, 'module': {}}
        mh = [x['module_hit'] for x in recs]
        wout['module']['share_module_hit'] = float(np.mean(mh))
        wout['module']['module_only_avoided_share'] = float(np.mean(mh))
        for d in DESIGNS:
            for v in variants:
                fr = [x[(d, v)][0] for x in recs]
                wf = [x[(d, v)][1] for x in recs] if w is not None else None
                wout['designs'].setdefault(d, {})[v] = summarize(fr, wf)
                miss = [x[(d, v)][0] for x in recs if not x['module_hit']]
                wout['module'].setdefault(d, {})[v] = {
                    'mean_replay_on_module_miss': float(np.mean(miss)) if miss else None,
                    'median_replay_on_module_miss': float(np.median(miss)) if miss else None,
                    'executions_avoided_share': float(np.mean([1.0 if x['module_hit'] else x[(d, v)][0] for x in recs])),
                    'executions_avoided_share_time_weighted': float(np.mean([1.0 if x['module_hit'] else x[(d, v)][1] for x in recs])) if w is not None else None,
                }
        out['windows'][wname] = wout

    # invalidation mass, D0, 7d window, UPPER per-landing moves
    cnt = {}
    for t in tests:
        sh = shards[t['shard']]
        for p in t['own']:
            cnt[(p, 'oid', 'own')] = cnt.get((p, 'oid', 'own'), 0) + 1
        for p in sh['session_reads'] - t['own']:
            cnt[(p, 'oid', 'shard')] = cnt.get((p, 'oid', 'shard'), 0) + 1
        for p in sh['import_time'] - t['own'] - sh['session_reads']:
            cnt[(p, 'print', 'shard')] = cnt.get((p, 'print', 'shard'), 0) + 1
    mass = []
    for (p, kind, scope), c in cnt.items():
        moves = (oid_moves if kind == 'oid' else print_moves).get(p, 0)
        if moves:
            mass.append({'path': p, 'key': kind, 'scope': scope, 'moves': moves, 'tests': c, 'mass': moves * c})
    mass.sort(key=lambda x: -x['mass'])
    out['top_invalidation_mass_D0_7d'] = mass[:15]

    def pct(vals):
        return {'median': float(np.median(vals)), 'p95': float(np.percentile(vals, 95))}
    out['sizes'] = {
        'own_inputs_covered_plus_reads': pct([len(t['covered'] | t['reads']) for t in tests]),
        'session_reads': pct([len(shards[t['shard']]['session_reads']) for t in tests]),
        'import_time': pct([len(shards[t['shard']]['import_time']) for t in tests]),
        'd3_kept_session_reads': pct(d3_kept_sess),
        'd3_kept_import_time': pct(d3_kept_imp),
        'd4_kept_session_reads_oid': pct(d4_kept_sess),
        'd4_one_hop_print_keyed': pct(d4_print),
        'shards': len(shards),
    }
    return out


def main():
    res_path = SIM / 'results.json'
    results = json.load(open(res_path)) if res_path.exists() else {}
    win = [r for r in LANDINGS if r['ct'] > WIN_START['7d']]
    results['_meta'] = {
        'end': G['end'], 'end_ct': END_CT, 'win_start': WIN_START,
        'landings_7d': len(win), 'landings_3_5d': sum(1 for r in win if r['ct'] > WIN_START['3.5d']),
        'empty_landings_7d': sum(1 for r in win if not r['files']),
        'uv_lock_landings_7d': [{'sha': r['sha'], 'ct': r['ct']} for r in win if 'uv.lock' in r['files']],
        'strict_boundaries': {f'{sp // H}h': [WIN_START['7d'] + k * sp for k in range(int(7 * DAY // sp) + 1)] for sp in STRICT_SPACINGS},
    }
    for slug in sys.argv[1:]:
        results[slug] = run_module(slug)
        res_path.write_text(json.dumps(results, indent=1))
        print('done', slug, results[slug]['tests_modelled'], file=sys.stderr, flush=True)


if __name__ == '__main__':
    main()
