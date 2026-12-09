"""Price the recursive-closure key (designs R-*) on fn/'s key-width sample, one module per run.

Run:  cd <scratch>/closure2 && GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 \
      nice -n 19 <main-checkout>/.venv/bin/python -B price.py <module slug>
Writes results/<slug>.json and inv/<slug>.npz beside this script. Read-only on fn/ and fallback/.

POPULATION  fn/'s sample (2,096 passed, recordable tests of nine modules, per-test line coverage at 77417b) x the
            238 merge verifies of seven days. A count of tests, not test time; a pass assumed stored at the
            previous merge verify; every refusal and the schedule ignored.
BASE        fn.py design F2c with functions that ran at import keyed by source (A7.5's 87.7% row).
WIDE        the delta critic's wide reading: base, plus, for every name in a followed file's F2c closure (followed
            files the test also covers skipped) that the file imports, the re-export chain chased to its
            defining file with every file past the first step keyed whole by object id; a name that is not a
            top-level name of the followed file keys that file whole.
R-*         see closure() below; the rule is written out in the deliverable.
"""
import ast
import json
import sys
import time
from collections import Counter, defaultdict, deque
from pathlib import Path

import numpy as np

from fnlib import NS, FALLBACK, HERE
from defgraph import FileIdx, Resolver
from srcmodel import FUNCS, free_names

rec_model, load_module, test_inputs, evaluate = NS['rec_model'], NS['load_module'], NS['test_inputs'], NS['evaluate']
exec_split, CHANGES, LANDS, ITF = NS['_exec_split'], NS['CHANGES'], NS['LANDS'], NS['IMPORT_TIME_FUNCS']
GIT, TREE, DIRTY, GRAPH = NS['GIT'], NS['TREE'], NS['DIRTY'], NS['GRAPH']
defs_of, resolve_import = NS['defs_of'], NS['resolve_import']
L = len(LANDS)
RES = Resolver(GRAPH)
SEAM_FILE = 'orchestrator/tests/_spawn_seam_guard.py'

VARIANTS = {
    'R_s1': dict(side='s1', noann=None, local=True, bareok=False, imptime=True),
    'R_s2': dict(side='s2', noann=None, local=True, bareok=False, imptime=True),
    'R_noann': dict(side='s1', noann='all', local=True, bareok=False, imptime=True),
    'R_noann_fn': dict(side='s1', noann='fn', local=True, bareok=False, imptime=True),
    'R_s1_nolocal': dict(side='s1', noann=None, local=False, bareok=False, imptime=True),
    'R_s1_bareok': dict(side='s1', noann=None, local=True, bareok=True, imptime=True),
    'R_s1_noimpbody': dict(side='s1', noann=None, local=True, bareok=False, imptime=False),
    'R_s1_runs': dict(side='s1', noann=None, local=True, bareok=False, imptime=True, pin='runs'),
    'R_noann_runs': dict(side='s1', noann='all', local=True, bareok=False, imptime=True, pin='runs'),
}

# ------------------------------------------------------------------ per-file models
_IDX = {}


def idx_of(path):
    """FileIdx of *path* as recorded, or None (not Python, not in the tree, dirty in the clone, or unparsable)."""
    if path not in _IDX:
        ix = None
        if path.endswith('.py') and path in TREE and path not in DIRTY:
            ix = FileIdx(GIT.blob(TREE[path]))
            if not ix.ok:
                ix = None
        _IDX[path] = ix
    return _IDX[path]


_FREE = {}


def free_of(path, ix, q):
    if (path, q) not in _FREE:
        _FREE[path, q] = free_names(ix.fnodes[q])[0]
    return _FREE[path, q]


_FILT = {}


def stmt_refs(path, ix, i, noann):
    """[(root, rest)] a statement refers to, roots bound in its file, filtered by the annotation rule."""
    k = (path, i, noann)
    if k not in _FILT:
        occ = ix.items[i]
        if noann == 'all':
            keep = {r for r, _rest, a in occ if a is None}
        elif noann == 'fn':
            keep = {r for r, _rest, a in occ if a != 'fn'}
        else:
            keep = {r for r, _rest, _a in occ}
        _FILT[k] = sorted({(r, rest) for r, rest, _a in occ if r in keep and r in ix.bind})
    return _FILT[k]


_ITF_TOP = {}


def itf_top(path):
    """top-level name -> quals of *path* that ran while the process loaded (the '' coverage context)."""
    if path not in _ITF_TOP:
        out = defaultdict(set)
        for q in ITF.get(path, ()):
            out[q.split('.')[0].split('#')[0]].add(q)
        _ITF_TOP[path] = out
    return _ITF_TOP[path]


# ------------------------------------------------------------------ the closure
def closure(t, v):
    """Key of test *t* under variant *v*: funcs {file: quals}, names {file: names}, side files, whole files,
    depth {file: import steps}, reasons Counter."""
    funcs, names = defaultdict(set), defaultdict(set)
    side, whole, depth = set(), set(), {}
    reasons = Counter()
    getattr_hits = set()
    seen = set()
    dq = deque()
    covered = t['covered'] - t['pinned']

    def follow_import(f, node, al, rest, d):
        r = RES.resolve(f, node, al, rest)
        if r is None:
            return
        if r[0] == 'module':
            if r[1] == f:
                return
            reasons['module_object_bare'] += 1
            if not v['bareok']:
                dq.append((r[1], None, (), d + 1))
            return
        _k, tf, tn, rest2 = r
        if tf == f:
            dq.appendleft((f, tn, rest2, d))
        else:
            dq.append((tf, tn, rest2, d + 1))

    def push_items(f, items, d):
        for r, rest in items:
            dq.appendleft((f, r, rest, d))

    def push_function(f, ix, q, d):
        free = free_of(f, ix, q)
        glob, local = ix.fn_items(q, free)
        push_items(f, [(r, rest) for r, rest in glob if r in ix.bind], d)
        if v['local']:
            for node, al, rest in local:
                reasons['local_import_follow'] += 1
                follow_import(f, node, al, rest, d)

    def enter(f, d):
        if f in depth:
            return
        depth[f] = d
        ix = idx_of(f)
        if ix is None:
            return
        for s in ix.star:
            tgt = RES.star_target(f, s)
            if tgt:
                reasons['star_import_target_whole'] += 1
                dq.append((tgt, None, (), d + 1))
        if v['side'] == 's2' or d <= 1:
            side.add(f)
            for i in ix.side_idx:
                push_items(f, stmt_refs(f, ix, i, v['noann']), d)

    def process(f, n, rest, d):
        if f in whole:
            return
        enter(f, d)
        ix = idx_of(f)
        if n is None or ix is None:
            if ix is None and n is not None:
                reasons['target_unparsed_or_not_python'] += 1
            whole.add(f)
            if ix is not None:
                runs = v.get('pin', 'all') == 'runs'
                for node, al, r2, tc in ix.whole_imports(v['local'] and not runs):
                    if tc and (v['noann'] == 'all' or runs):
                        reasons['type_checking_import_not_followed'] += 1
                        continue
                    follow_import(f, node, al, r2, d)
            return
        b = ix.bind.get(n)
        if not b:
            if ix.getattr_mod:
                reasons['name_via_module_getattr'] += 1
                getattr_hits.add(f)
            elif ix.star:
                reasons['name_via_star_import'] += 1
            else:
                reasons['unresolved_name'] += 1
            dq.appendleft((f, None, (), d))
            return
        for kind, i, node, tc in b:
            if kind == 'def':
                names[f].add(n)
                push_items(f, stmt_refs(f, ix, i, v['noann']), d)
                if v['imptime']:
                    for q in itf_top(f).get(n, ()):
                        if q not in funcs[f]:
                            funcs[f].add(q)
                            if f not in covered:
                                reasons['import_time_body_keyed'] += 1
                            push_function(f, ix, q, d)
            elif kind == 'imp':
                names[f].add(n)
                follow_import(f, node, n, rest, d)
            else:
                side.add(f)
                push_items(f, stmt_refs(f, ix, i, v['noann']), d)
                if node is not None:
                    if tc and (v['noann'] == 'all' or v.get('pin', 'all') == 'runs'):
                        reasons['type_checking_import_not_followed'] += 1
                    else:
                        follow_import(f, node, n, rest, d)

    for p in t['pinned']:
        dq.append((p, None, (), 0))
        if v.get('pin', 'all') == 'runs' and v['local']:
            m, ix = (rec_model(p), idx_of(p)) if p.endswith('.py') else (None, None)
            if m is not None and m.ok and ix is not None:
                for q in exec_split(m, t['exe'].get(p, ()))[0]:
                    for node, al, rest in ix.fn_items(q, free_of(p, ix, q))[1]:
                        reasons['local_import_follow'] += 1
                        follow_import(p, node, al, rest, 0)
    for p in covered:
        m = rec_model(p) if p.endswith('.py') else None
        ix = idx_of(p)
        if m is None or not m.ok or ix is None:
            dq.append((p, None, (), 0))
            continue
        qs, mod_stmts = exec_split(m, t['exe'].get(p, ()))
        qs = qs | ITF.get(p, set())
        funcs[p] |= qs
        enter(p, 0)
        side.add(p)
        for q in qs:
            push_function(p, ix, q, 0)
            si = m.func_stmt.get(q)
            if si is not None:
                push_items(p, [(x, ()) for x in m.stmts[si][1]], 0)
        for si in mod_stmts:
            push_items(p, [(x, ()) for x in m.stmts[si][1]], 0)
            push_items(p, stmt_refs(p, ix, si, None), 0)
    while dq:
        f, n, rest, d = dq.popleft()
        k = (f, n, rest)
        if k in seen:
            continue
        seen.add(k)
        process(f, n, rest, d)
    return {'funcs': funcs, 'names': names, 'side': side, 'whole': whole, 'depth': depth, 'reasons': reasons,
            'getattr_hits': getattr_hits}


# ------------------------------------------------------------------ evaluation
CHG = defaultdict(list)
for _j, (_ch, _mn) in enumerate(CHANGES):
    for _p, _c in _ch.items():
        CHG[_p].append((_j, _c))


def pin_moves(t):
    out = np.zeros(L, dtype=bool)
    for j, (ch, mn) in enumerate(CHANGES):
        out[j] = bool(t['pinned'] & ch.keys() or t['reads'] & mn)
    return out


def moves(key, pin):
    out = pin.copy()
    files = set(key['funcs']) | set(key['names']) | key['side'] | key['whole']
    for f in files:
        for j, c in CHG.get(f, ()):
            if out[j]:
                continue
            if f in key['whole'] or not c.get('py'):
                out[j] = True
            elif (key['funcs'].get(f, set()) & c['funcs']) or (key['names'].get(f, set()) & c['names']) or (
                    f in key['side'] and c['side']):
                out[j] = True
    return out


def wide_whole(t, sets):
    """Files the critic's wide reading adds, keyed whole by object id."""
    s = sets['F2c']
    out = set()
    for tf in set(s) - {'\0side'} - t['covered'] - t['pinned']:
        fm = rec_model(tf)
        if fm is None or not fm.ok:
            continue
        defs = defs_of(fm)
        for x in s[tf]:
            if x not in defs:
                out.add(tf)
                continue
            stack, seen = [(tf, x)], set()
            while stack:
                f, n = stack.pop()
                if (f, n) in seen:
                    continue
                seen.add((f, n))
                m = rec_model(f)
                if m is None or not m.ok:
                    continue
                dd = defs_of(m)
                if n not in dd:
                    out.add(f)
                    continue
                for i in dd[n]:
                    if m.stmts[i][0] != 'imp':
                        continue
                    r = resolve_import(f, m.stmts[i][4], n, ())
                    if r and r[0] != f:
                        out.add(r[0])
                        stack.append(r)
    return out


# ------------------------------------------------------------------ fall-back sites (copy of fallback/fb.py's rule)
ATTR = {'getattr', 'hasattr', 'setattr', 'delattr'}


def _literal(node):
    return isinstance(node, ast.Constant) and isinstance(node.value, str)


def _own_nodes(fn_node):
    stack = list(ast.iter_child_nodes(fn_node))
    while stack:
        n = stack.pop()
        yield n
        if not isinstance(n, FUNCS):
            stack.extend(ast.iter_child_nodes(n))


def _reasons(fn_node):
    out = set()
    for n in _own_nodes(fn_node):
        if isinstance(n, ast.Call):
            f = n.func
            name = f.id if isinstance(f, ast.Name) else None
            last = f.attr if isinstance(f, ast.Attribute) else name
            if name in ATTR and len(n.args) >= 2 and not _literal(n.args[1]):
                out.add('computed_attribute')
            elif name == 'vars':
                out.add('computed_attribute')
            elif name in ('globals', 'locals', 'eval', 'exec'):
                out.add('dynamic_namespace')
            elif last in ('import_module', '__import__') and not (n.args and _literal(n.args[0])):
                out.add('computed_import')
        elif isinstance(n, ast.Attribute) and n.attr == '__dict__':
            out.add('computed_attribute')
    return out


_SITES = {}


def sites_of(path):
    if path not in _SITES:
        m = rec_model(path) if path.endswith('.py') else None
        _SITES[path] = {} if m is None or not m.ok else {q: r for q, node in m.fnodes.items() if (r := _reasons(node))}
    return _SITES[path]


def _getattr_mod(path):
    m = rec_model(path) if path.endswith('.py') else None
    return bool(m and m.ok and any(k == 'def' and '__getattr__' in nm for k, nm, *_ in m.stmts))


def executed_sites(t, entered, extra_funcs=None):
    found = {}
    for p in t['covered'] | t['pinned']:
        if '/' not in p or not p.endswith('.py'):
            continue
        by_func = sites_of(p)
        if not by_func:
            continue
        quals, _ = exec_split(rec_model(p), t['exe'].get(p, ()))
        for q in quals & by_func.keys():
            found[p, q] = by_func[q]
    for p, qs in (extra_funcs or {}).items():
        if '/' in p and p.endswith('.py'):
            for q in qs & sites_of(p).keys():
                found[p, q] = sites_of(p)[q]
    for p in entered:
        if not p.startswith('\0') and '/' in p and _getattr_mod(p):
            found[p, '<module __getattr__>'] = {'computed_import'}
    return found


def seam_out(sites):
    return any(k[0] != SEAM_FILE for k in sites)


# ------------------------------------------------------------------ main
def pct(v):
    v = np.asarray(v)
    return {'median': float(np.median(v)), 'p95': float(np.percentile(v, 95)), 'max': float(v.max()), 'mean': float(v.mean())}


def main(slug):
    t0 = time.process_time()
    tests, _excluded, empty_ctx = load_module(slug)
    ITF.clear()
    for p, ls in empty_ctx.items():
        m = rec_model(p) if p.endswith('.py') else None
        if m is not None and m.ok:
            ITF[p] = exec_split(m, ls)[0]
    n = len(tests)
    Z = np.load(FALLBACK / 'flags.npz')
    inv = {d: np.zeros((L, n), dtype=bool) for d in ('F2ci', 'WIDE', *VARIANTS)}
    flags = {d: np.zeros(n, dtype=bool) for d in ('F2ci', *VARIANTS)}
    flags_p2 = {d: np.zeros(n, dtype=bool) for d in VARIANTS}
    flags_p3 = {d: np.zeros(n, dtype=bool) for d in VARIANTS}
    flag_sites = {d: Counter() for d in VARIANTS}
    sizes = {d: defaultdict(list) for d in VARIANTS}
    reasons = {d: Counter() for d in VARIANTS}
    tests_with_reason = {d: Counter() for d in VARIANTS}
    reach = {d: Counter() for d in ('R_s1', 'R_noann', 'R_noann_fn', 'R_s1_runs')}
    reach_nc = {d: Counter() for d in reach}
    depth_hist = {d: Counter() for d in VARIANTS}
    def_kind = {}
    for i, t in enumerate(tests):
        execf, sets = test_inputs(t, Counter())
        pin = pin_moves(t)
        for j, (ch, mn) in enumerate(CHANGES):
            inv['F2ci'][j, i] = evaluate(t, execf, sets, ch, mn)[0]['F2c']
        ww = wide_whole(t, sets)
        wm = inv['F2ci'][:, i].copy()
        for f in ww:
            for j, _c in CHG.get(f, ()):
                wm[j] = True
        inv['WIDE'][:, i] = wm
        flags['F2ci'][i] = seam_out(executed_sites(t, sets['F2c']))
        for d, v in VARIANTS.items():
            key = closure(t, v)
            inv[d][:, i] = moves(key, pin)
            entered = set(key['depth'])
            extra = {f: qs for f, qs in key['funcs'].items() if f not in t['covered']}
            s_exec = {k: r for k, r in executed_sites(t, ()).items() if k[0] != SEAM_FILE}
            s_ent = {k: r for k, r in executed_sites(t, entered).items() if k[0] != SEAM_FILE}
            s_hit = {k: r for k, r in executed_sites(t, key['getattr_hits']).items() if k[0] != SEAM_FILE}
            s_imp = {k: r for k, r in executed_sites(t, entered, extra).items() if k[0] != SEAM_FILE}
            flags[d][i] = bool(s_ent)
            flags_p2[d][i] = bool(s_hit)
            flags_p3[d][i] = bool(s_imp)
            for k in s_imp:
                flag_sites[d][f'{k[0]}::{k[1]}' + ('' if k in s_exec else ' [closure only]')] += 1
            ndefs = sum(len(x) for x in key['names'].values())
            sizes[d]['definitions'].append(ndefs)
            sizes[d]['files'].append(len(entered))
            sizes[d]['files_whole'].append(len(key['whole'] - t['pinned']))
            sizes[d]['funcs_by_source'].append(sum(len(x) for x in key['funcs'].values()))
            md = max(key['depth'].values()) if key['depth'] else 0
            sizes[d]['max_depth'].append(md)
            depth_hist[d][md] += 1
            reasons[d].update(key['reasons'])
            tests_with_reason[d].update(set(key['reasons']))
            if d in reach:
                for f, ns_ in key['names'].items():
                    for x in ns_:
                        reach[d][f'{f}::{x}'] += 1
                        if f not in t['covered'] and f not in t['pinned']:
                            reach_nc[d][f'{f}::{x}'] += 1
                        if d == 'R_s1' and f'{f}::{x}' not in def_kind:
                            ix = idx_of(f)
                            def_kind[f'{f}::{x}'] = sorted({b[0] for b in ix.bind.get(x, ())}) if ix else []
        if i % 25 == 0:
            print(slug, i, n, round(time.process_time() - t0, 1), file=sys.stderr, flush=True)
    assert (inv['F2ci'] == Z[f'{slug}|base|F2ci']).all(), 'test order or base differs from fallback/flags.npz'
    # changes per reached definition
    def_changes = {}
    for k in reach['R_s1']:
        f, x = k.split('::', 1)
        def_changes[k] = sum(1 for _j, c in CHG.get(f, ()) if not c.get('py') or x in c['names'])
    res = {'tests': n, 'cpu_seconds': time.process_time() - t0,
           'replay': {d: float((~a).mean()) for d, a in inv.items()},
           'fallback_share_seam_file_out': {d: float(f.mean()) for d, f in flags.items()},
           'fallback_share_P2': {d: float(f.mean()) for d, f in flags_p2.items()},
           'fallback_share_P3': {d: float(f.mean()) for d, f in flags_p3.items()},
           'flag_sites': {d: c.most_common(15) for d, c in flag_sites.items()},
           'planning': {}, 'sizes': {d: {k: pct(v) for k, v in s.items()} for d, s in sizes.items()},
           'depth_hist': {d: dict(sorted(h.items())) for d, h in depth_hist.items()},
           'reasons_total': {d: dict(r) for d, r in reasons.items()},
           'tests_with_reason': {d: dict(r) for d, r in tests_with_reason.items()},
           'reach': {d: dict(r) for d, r in reach.items()}, 'reach_not_executed': {d: dict(r) for d, r in reach_nc.items()}, 'def_changes': def_changes, 'def_kind': def_kind}
    for d in ('F2ci', *VARIANTS):
        for which in ('worker', 'closure'):
            wide = Z[f'{slug}|wide|{which}|ii']
            res['planning'][f'{d}|{which}'] = float((~(inv[d] | (wide & flags[d][None, :]))).mean())
            if d in VARIANTS:
                res['planning'][f'{d}|{which}|P2'] = float((~(inv[d] | (wide & flags_p2[d][None, :]))).mean())
                res['planning'][f'{d}|{which}|P3'] = float((~(inv[d] | (wide & flags_p3[d][None, :]))).mean())
    (HERE / 'results').mkdir(exist_ok=True)
    (HERE / 'inv').mkdir(exist_ok=True)
    (HERE / 'results' / f'{slug}.json').write_text(json.dumps(res, indent=1))
    np.savez_compressed(HERE / 'inv' / f'{slug}.npz', **{f'inv|{d}': a for d, a in inv.items()},
                        **{f'flag|{d}': a for d, a in flags.items()}, **{f'flagP2|{d}': a for d, a in flags_p2.items()},
                        **{f'flagP3|{d}': a for d, a in flags_p3.items()})
    print(slug, json.dumps(res['replay']), json.dumps(res['planning']), file=sys.stderr, flush=True)


if __name__ == '__main__':
    main(sys.argv[1])
