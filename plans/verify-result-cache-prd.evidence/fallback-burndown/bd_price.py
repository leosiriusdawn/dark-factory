"""Burn-down and tool-rule pricing of the process-wide fall-back, from bd/<slug>.json (bd_sites.py).

Run:  cd <scratch>/closure2 && GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 \
      nice -n 19 <main-checkout>/.venv/bin/python -B bd_price.py     -> bd_results.json

PRICE  share of (merge verify, test) pairs whose key does not move: moved = design's own matrix (inv/<slug>.npz)
       | (loaded-set stand-in changed its import surface (fallback/flags.npz wide|<worker|closure>|ii) & test on the
       widest key) | (under the tool rule: a file keyed whole for a covered site changed, by object id).
       Pooled by fn/tables.py::WEIGHTS; a count of tests; 238 merge verifies; seam-guard file out.
READING P3 (main): a site counts with any tag of bd_sites.py. 'P3-saved' drops itf_covered and itf_pinned (what
       closure2/results priced for R).
BURN-DOWN  sites ranked by the pooled share of tests whose site set (main reading) holds the site, per design; the
       top k removed; a test stays on the widest key while any site remains.
TOOL RULE  a site is covered when every lookup it holds is getattr/hasattr/setattr, called bare, with a computed name
       and first argument the bare name `self` or `cls`. A covered site stops putting the test on the widest key;
       instead the class enclosing the function (nearest ClassDef ancestor) and every base class the resolver
       can follow (first-party, through imports and re-exports, recursively) have their FILES keyed whole by object id.
       A covered site with no enclosing class keys its own file whole.
"""
import ast
import json
import sys
from collections import Counter, defaultdict

import numpy as np

import price
from price import CHG, FALLBACK, HERE, L, RES, idx_of, rec_model
from srcmodel import FUNCS

sys.path.insert(0, str(FALLBACK.parent / 'fn'))
from tables import WEIGHTS

MODS = list(WEIGHTS)
WT = sum(WEIGHTS.values())
ATTR = {'getattr', 'hasattr', 'setattr', 'delattr'}
Z = np.load(FALLBACK / 'flags.npz')
DESIGNS = {'R_s1_runs': 'R_s1_runs', 'base': 'F2ci', 'R_s1': 'R_s1'}
KS = (0, 1, 2, 3, 5, 10, 20)


def _literal(n):
    return isinstance(n, ast.Constant) and isinstance(n.value, str)


def _own_nodes(fn):
    stack = list(ast.iter_child_nodes(fn))
    while stack:
        n = stack.pop()
        yield n
        if not isinstance(n, FUNCS):
            stack.extend(ast.iter_child_nodes(n))


def _module_str_constants(path):
    """Top-level names of *path* bound exactly once, by a plain or annotated assignment of a str literal."""
    ix = idx_of(path)
    out = set()
    if ix is None:
        return out
    for nm, binds in ix.bind.items():
        if len(binds) == 1 and binds[0][0] == 'def':
            st = ix.full.body[binds[0][1]]
            if isinstance(st, (ast.Assign, ast.AnnAssign)) and _literal(st.value):
                out.add(nm)
    return out


def _const_name(arg, fn, path):
    """The computed name is in fact a constant: a module str constant, or a loop variable over a literal tuple or
    list of str literals in the same function."""
    if not isinstance(arg, ast.Name):
        return False
    if arg.id in _module_str_constants(path) and arg.id not in {a.arg for a in ast.walk(fn.args) if isinstance(a, ast.arg)}:
        return True
    for n in ast.walk(fn):
        tgt, it = (n.target, n.iter) if isinstance(n, (ast.For, ast.comprehension)) else (None, None)
        if isinstance(tgt, ast.Name) and tgt.id == arg.id:
            if isinstance(it, (ast.Tuple, ast.List)) and it.elts and all(_literal(e) for e in it.elts):
                return True
    return False


def lookups(path, q):
    """[(kind label, rule-A covered?, line, rule-B class)] for the fb.py lookups in function q of path, outside nested
    functions. Rule-B class: 'self' (rule A), 'const' (the name is a constant), or None."""
    if q == '<module __getattr__>':
        return [('module __getattr__', False, 0, None)]
    m = rec_model(path)
    fn = m.fnodes[q]
    par = {c: n for n in ast.walk(fn) for c in ast.iter_child_nodes(n)}
    out = []
    for n in _own_nodes(fn):
        if isinstance(n, ast.Call):
            f = n.func
            name = f.id if isinstance(f, ast.Name) else None
            last = f.attr if isinstance(f, ast.Attribute) else name
            if name in ATTR and len(n.args) >= 2 and not _literal(n.args[1]):
                a0 = n.args[0]
                obj = a0.id if isinstance(a0, ast.Name) and a0.id in ('self', 'cls') else 'obj'
                a_cov = obj != 'obj' and name != 'delattr'
                b = 'self' if a_cov else 'const' if _const_name(n.args[1], fn, path) else None
                out.append((f'{name}({obj}, <name>)', a_cov, n.lineno, b))
            elif name == 'vars':
                out.append(('vars()', False, n.lineno, None))
            elif name in ('globals', 'locals', 'eval', 'exec'):
                out.append((f'{name}()', False, n.lineno, None))
            elif last in ('import_module', '__import__') and not (n.args and _literal(n.args[0])):
                out.append((f'{last}(<name>)', False, n.lineno, None))
        elif isinstance(n, ast.Attribute) and n.attr == '__dict__':
            sub = par.get(n)
            lit = isinstance(sub, ast.Subscript) and sub.value is n and _literal(sub.slice)
            out.append(('x.__dict__' + ("['<literal>']" if lit else ''), False, n.lineno, 'const' if lit else None))
    return out


def _chain(e):
    while isinstance(e, ast.Subscript):
        e = e.value
    parts = []
    while isinstance(e, ast.Attribute):
        parts.append(e.attr)
        e = e.value
    return (e.id, tuple(reversed(parts))) if isinstance(e, ast.Name) else None


def resolve_class(f, root, rest, seen):
    """(file, ClassDef) that name root.rest of file f denotes, following first-party imports; or None."""
    k = (f, root, rest)
    if k in seen or len(seen) > 200:
        return None
    seen.add(k)
    ix = idx_of(f)
    if ix is None:
        return None
    for kind, i, node, _tc in ix.bind.get(root, ()):
        if kind == 'def' and not rest:
            s = ix.full.body[i]
            if isinstance(s, ast.ClassDef):
                return f, s
        if node is not None:
            r = RES.resolve(f, node, root, rest)
            if r and r[0] == 'name':
                got = resolve_class(r[1], r[2], r[3], seen)
                if got:
                    return got
    return None


_PARENT = {}


def class_files(path, q):
    """Files keyed whole by the tool rule for a covered site."""
    ix = idx_of(path)
    if ix is None:
        return {path}
    if path not in _PARENT:
        par = {}
        for n in ast.walk(ix.full):
            for c in ast.iter_child_nodes(n):
                par[c] = n
        _PARENT[path] = par
    par = _PARENT[path]
    n = par.get(ix.fnodes[q])
    while n is not None and not isinstance(n, ast.ClassDef):
        n = par.get(n)
    files = {path}
    if n is None:
        return files
    stack, seen = [(path, n)], set()
    while stack:
        f, c = stack.pop()
        if id(c) in seen:
            continue
        seen.add(id(c))
        files.add(f)
        for b in c.bases:
            ch = _chain(b)
            if ch:
                got = resolve_class(f, ch[0], ch[1], set())
                if got:
                    stack.append(got)
    return files


def main():
    data = {m: json.load(open(HERE / 'bd' / f'{m}.json')) for m in MODS}
    inv = {m: np.load(HERE / 'inv' / f'{m}.npz') for m in MODS}
    allsites = set()
    for m in MODS:
        for d in DESIGNS.values():
            for s in data[m]['sites'][d]:
                allsites |= s.keys()
    info = {}
    for k in sorted(allsites):
        p, q = k.split('::', 1)
        lk = lookups(p, q)
        covered = bool(lk) and all(c for _l, c, _n, _b in lk)
        b_cov = bool(lk) and all(b for *_x, b in lk)
        b_self = b_cov and any(b == 'self' for *_x, b in lk)
        info[k] = {'lookups': sorted({lab for lab, *_x in lk}), 'lines': sorted({n for _l, _c, n, _b in lk}),
                   'rule_covered': covered, 'rule_files': sorted(class_files(p, q)) if (covered or b_self) else [],
                   'ruleB_covered': b_cov, 'ruleB_keys_class': b_self}
    out = {'_rule': __doc__, 'site_info': info, 'designs': {}}

    def price_flags(m, d, flags, extra_move=None):
        moved = inv[m][f'inv|{d}']
        res = {'widest_share': float(flags.mean())}
        for which in ('worker', 'closure'):
            mv = moved | (Z[f'{m}|wide|{which}|ii'] & flags[None, :])
            if extra_move is not None:
                mv = mv | extra_move
            res[which] = float(1 - mv.mean())
        return res

    def pool(per):
        return {k: sum(WEIGHTS[m] * per[m][k] for m in MODS) / WT for k in per[MODS[0]]}

    for label, d in DESIGNS.items():
        sets = {m: [set(s) for s in data[m]['sites'][d]] for m in MODS}
        saved = {m: [{k for k, tags in s.items() if set(tags) - {'itf_covered', 'itf_pinned'}} for s in data[m]['sites'][d]]
                 for m in MODS}
        rep = {}
        # reproduce the earlier P3 (R) / extras base-P3 flags
        if d != 'F2ci':
            mism = {m: int((np.array([bool(s) for s in saved[m]]) != inv[m][f'flagP3|{d}']).sum()) for m in MODS}
            rep['saved_flag_mismatches'] = mism
            per = {m: price_flags(m, d, np.array([bool(s) for s in saved[m]])) for m in MODS}
            rep['P3_saved'] = {'pooled': pool(per), 'orchestrator': per['orchestrator'], 'fused-memory': per['fused-memory']}
        # ranking
        weight = Counter()
        tests = Counter()
        for m in MODS:
            n = len(sets[m])
            for s in sets[m]:
                for k in s:
                    weight[k] += WEIGHTS[m] / n / WT
                    tests[k] += 1
        ranked = [k for k, _w in weight.most_common()]
        curve = {}
        for kk in (*KS, 'all'):
            gone = set(ranked if kk == 'all' else ranked[:kk])
            per = {m: price_flags(m, d, np.array([bool(s - gone) for s in sets[m]])) for m in MODS}
            curve[str(kk)] = {'pooled': pool(per), 'orchestrator': per['orchestrator'], 'fused-memory': per['fused-memory']}
        rep['sites'] = len(ranked)
        rep['curve'] = curve
        rep['top20'] = [{'site': k, 'pooled_share': weight[k], 'sampled_tests': tests[k], **info[k]} for k in ranked[:20]]
        # tool rule alone
        cov = {k for k in ranked if info[k]['rule_covered']}
        per = {}
        flagged_before, flagged_cov = 0.0, 0.0
        for m in MODS:
            n = len(sets[m])
            fl = np.array([bool(s - cov) for s in sets[m]])
            em = np.zeros((L, n), dtype=bool)
            for i, s in enumerate(sets[m]):
                files = set()
                for k in s & cov:
                    files |= set(info[k]['rule_files'])
                for f in files:
                    for j, _c in CHG.get(f, ()):
                        em[j, i] = True
            per[m] = price_flags(m, d, fl, em)
            per[m]['tests_flagged_before'] = float(np.mean([bool(s) for s in sets[m]]))
            per[m]['tests_cleared_by_rule'] = float(np.mean([bool(s) and not (s - cov) for s in sets[m]]))
        rep['rule'] = {'sites_covered': len(cov), 'of_sites': len(ranked),
                       'pooled': pool(per), 'orchestrator': per['orchestrator'], 'fused-memory': per['fused-memory']}
        rep['rule_top10_not_covered'] = [{'site': k, 'pooled_share': weight[k], 'sampled_tests': tests[k], **info[k]}
                                         for k in ranked if not info[k]['rule_covered']][:10]
        rep['rule_top10_covered'] = [{'site': k, 'pooled_share': weight[k], 'sampled_tests': tests[k], **info[k]}
                                     for k in ranked if info[k]['rule_covered']][:10]
        covB = {k for k in ranked if info[k]['ruleB_covered']}
        perB = {}
        for m in MODS:
            n = len(sets[m])
            fl = np.array([bool(s - covB) for s in sets[m]])
            em = np.zeros((L, n), dtype=bool)
            for i, s in enumerate(sets[m]):
                files = set()
                for k in s & covB:
                    files |= set(info[k]['rule_files'])
                for f in files:
                    for j, _c in CHG.get(f, ()):
                        em[j, i] = True
            perB[m] = price_flags(m, d, fl, em)
            perB[m]['tests_cleared_by_rule'] = float(np.mean([bool(s) and not (s - covB) for s in sets[m]]))
        rep['ruleB'] = {'sites_covered': len(covB), 'pooled': pool(perB), 'orchestrator': perB['orchestrator'],
                        'fused-memory': perB['fused-memory'],
                        'top10_not_covered': [k for k in ranked if not info[k]['ruleB_covered']][:10]}
        out['designs'][label] = rep
        print(label, json.dumps({k: v['pooled'] for k, v in curve.items()}), json.dumps(rep['rule']['pooled']),
              file=sys.stderr, flush=True)
    (HERE / 'bd_results.json').write_text(json.dumps(out, indent=1))


if __name__ == '__main__':
    main()
