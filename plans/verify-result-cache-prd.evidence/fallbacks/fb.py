"""Count and price the "whole test" fall-backs of the A7.5 key on the key-width sample.

Read-only on ../fn (its fn.py is exec'd with its one write, the blob-model pickle dump, removed).
Run:  cd <scratch>/fallback && GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 \
      nice -n 19 <main-checkout>/.venv/bin/python -B fb.py
Writes results.json, flags.npz and sites.json beside this script.

POPULATION  fn/'s sample: 2,096 passed, recordable tests of nine modules with per-test line coverage recorded at
            77417b, x the 238 merge verifies of seven days (fn/landings_units.json). Pooled by each module's
            real test count (fn/results.json summary.pool_weights; tests/scripts stands in for scripts).
COUNT       A test is a "whole test" fall-back test when a function it executed -- lines in its own coverage
            context or in the context of a wider fixture it can see (fn.load_module's rule), in a covered file,
            its test file or a conftest of its chain -- contains, outside any nested function, a site of
              computed_attribute: getattr/hasattr/setattr/delattr called by bare name with a 2nd argument that
                                  is not a string literal; an attribute access `.__dict__`; a call of bare vars
              dynamic_namespace:  a call of bare globals, locals, eval or exec
              computed_import:    import_module(...) or __import__(...) whose 1st argument is not a string
                                  literal; or the test's F2c key follows a name into a module defining a
                                  top-level __getattr__.
            Files at the repository root (no '/') are excluded: the recorder's own plugins.
            Lower bound: sites in statements the key holds under (b)-(d) are not counted.
PRICE       Share of (merge verify, test) pairs whose key does not move; a pass assumed stored at the previous
            merge verify; every refusal and the schedule ignored; a count of tests, not test time.
            base  = fn.py design F2c (the 87.9% row), and F2c with functions run at import keyed (87.7% row).
            A fall-back test's key additionally moves when
              grain (i)  any first-party file its process loaded changed (by object id);
              grain (ii) any first-party .py file its process loaded changed its import surface
                         (keys.py::import_print: function bodies cut), or was added, removed or unparsable.
                         Its executed functions by source are already in base.
            "Files its process loaded", two stand-ins, neither is one process per test file:
              worker  = the sample shard's import_time list (every repository module the one pytest worker had
                        imported: all of the module's test files are collected) + the test's covered and pinned
                        files. Overstates the set, so understates the share.
              closure = the static first-party import closure (fn/closure.py over fn/py_sources.json) of the
                        test's pinned and covered files. Counts function-local and TYPE_CHECKING imports and
                        misses computed ones.
VARIANTS    all sites; sites outside any tests directory only; the one site
            orchestrator/tests/_spawn_seam_guard.py::_resolve taken out.
"""
import ast
import json
import os
import sys
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
FN = HERE.parent / 'fn'
src = (FN / 'fn.py').read_text()
DUMP = "pickle.dump(_BLOB_MODELS, open(_cache_path, 'wb'))"
assert src.count(DUMP) == 1
ns = {'__name__': 'fn_readonly', '__file__': str(FN / 'fn.py')}
exec(compile(src.replace(DUMP, 'pass'), str(FN / 'fn.py'), 'exec'), ns)
from closure import ImportGraph  # (fn/ is on sys.path now)
from srcmodel import FUNCS

rec_model, load_module, test_inputs, evaluate = ns['rec_model'], ns['load_module'], ns['test_inputs'], ns['evaluate']
exec_split, CHANGES, LANDS, MODULES, ITF = ns['_exec_split'], ns['CHANGES'], ns['LANDS'], ns['MODULES'], ns['IMPORT_TIME_FUNCS']
WEIGHTS = json.load(open(FN / 'results.json'))['summary']['pool_weights']
SEAM = ('orchestrator/tests/_spawn_seam_guard.py', '_resolve')
ATTR = {'getattr', 'hasattr', 'setattr', 'delattr'}


def _literal(node):
    return isinstance(node, ast.Constant) and isinstance(node.value, str)


def _own_nodes(fn_node):
    """Nodes of a function outside any nested function (those have their own qualified name)."""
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
    """qualified function name -> set of reasons, for the file as recorded."""
    if path not in _SITES:
        m = rec_model(path) if path.endswith('.py') else None
        _SITES[path] = {} if m is None or not m.ok else {q: r for q, node in m.fnodes.items() if (r := _reasons(node))}
    return _SITES[path]


_GETATTR_MODULE = {}


def defines_module_getattr(path):
    if path not in _GETATTR_MODULE:
        m = rec_model(path) if path.endswith('.py') else None
        _GETATTR_MODULE[path] = bool(m and m.ok and any(k == 'def' and '__getattr__' in nm for k, nm, *_ in m.stmts))
    return _GETATTR_MODULE[path]


def in_tests_dir(path):
    return 'tests' in path.split('/')[:-1]


def executed_sites(t, f2c_files):
    """{(path, qual): reasons} for the fall-back sites this test's executed functions hold."""
    found = {}
    for p in t['covered'] | t['pinned']:
        if '/' not in p or not p.endswith('.py'):
            continue
        by_func = sites_of(p)
        if not by_func:
            continue
        m = rec_model(p)
        quals, _ = exec_split(m, t['exe'].get(p, ()))
        for q in quals & by_func.keys():
            found[p, q] = by_func[q]
    for p in f2c_files:
        if not p.startswith('\0') and '/' in p and defines_module_getattr(p):
            found[p, '<module __getattr__>'] = {'computed_import'}
    return found


print('building static closure', file=sys.stderr, flush=True)
GRAPH = ImportGraph(json.load(open(FN / 'py_sources.json')))
GRAPH.closure_bits()


def static_closure(paths):
    bits = 0
    for p in paths:
        if p in GRAPH.closure:
            bits |= GRAPH.closure[p]
    out, i = set(), 0
    while bits:
        if bits & 1:
            out.add(GRAPH.paths[i])
        bits >>= 1
        i += 1
    return out


CH_ANY = [frozenset(ch) for ch, _mn in CHANGES]
CH_SURFACE = [frozenset(p for p, c in ch.items() if p.endswith('.py') and (not c.get('py') or c['ip'])) for ch, _mn in CHANGES]

VARIANTS = ('all', 'no_tests_dir', 'no_seam_guard', 'no_tests_dir_no_seam')


def flagged(sites, variant):
    keep = sites
    if 'no_tests_dir' in variant:
        keep = {k: v for k, v in keep.items() if not in_tests_dir(k[0])}
    if 'seam' in variant:
        keep = {k: v for k, v in keep.items() if k != SEAM}
    return bool(keep)


def main():
    out = {'_rule': __doc__, 'modules': {}}
    arrays, site_tests = {}, {}
    for slug in MODULES:
        tests, _excluded, empty_ctx = load_module(slug)
        shard = json.load(open(next((FN / 'rec' / slug).glob('shard-*.json'))))
        worker_py = frozenset(p for p in (*shard['import_time'], *shard['session_reads']) if p.endswith('.py'))
        n, L = len(tests), len(LANDS)
        res = {'tests': n, 'worker_loaded_py_files': len(worker_py)}
        flags = {v: np.zeros(n, dtype=bool) for v in VARIANTS}
        per_site = Counter()
        reasons = Counter()
        loaded = {'worker': [], 'closure': []}
        inv = {}
        for imptime in (False, True):
            ITF.clear()
            if imptime:
                for p, ls in empty_ctx.items():
                    m = rec_model(p) if p.endswith('.py') else None
                    if m is not None and m.ok:
                        ITF[p] = exec_split(m, ls)[0]
            base = np.zeros((L, n), dtype=bool)
            for i, t in enumerate(tests):
                execf, sets = test_inputs(t, Counter())
                if not imptime:
                    sites = executed_sites(t, sets['F2c'])
                    for v in VARIANTS:
                        flags[v][i] = flagged(sites, v)
                    for key, rs in sites.items():
                        per_site[key] += 1
                    for r in {r for rs in sites.values() for r in rs}:
                        reasons[r] += 1
                    own = {p for p in t['covered'] | t['pinned']}
                    loaded['worker'].append(frozenset(worker_py | own))
                    loaded['closure'].append(frozenset(static_closure(own) | own))
                for j, (ch, mn) in enumerate(CHANGES):
                    r, _why, _pin = evaluate(t, execf, sets, ch, mn)
                    base[j, i] = r['F2c']
                if i % 100 == 0:
                    print(slug, imptime, i, n, file=sys.stderr, flush=True)
            inv['F2ci' if imptime else 'F2c'] = base
        ITF.clear()
        wide = {}
        for which in ('worker', 'closure'):
            any_m = np.zeros((L, n), dtype=bool)
            surf_m = np.zeros((L, n), dtype=bool)
            for i, files in enumerate(loaded[which]):
                for j in range(L):
                    any_m[j, i] = not files.isdisjoint(CH_ANY[j])
                    surf_m[j, i] = not files.isdisjoint(CH_SURFACE[j])
            wide[which] = {'i': any_m, 'ii': surf_m}
        res['loaded_files_median'] = {w: float(np.median([len(f) for f in loaded[w]])) for w in loaded}
        res['fallback_share'] = {v: float(flags[v].mean()) for v in VARIANTS}
        res['fallback_tests'] = {v: int(flags[v].sum()) for v in VARIANTS}
        res['tests_by_reason'] = dict(reasons)
        res['top_sites'] = [[f'{p}::{q}', c] for (p, q), c in per_site.most_common(12)]
        res['unmoved'] = {}
        for b in ('F2c', 'F2ci'):
            res['unmoved'][b] = {'no_fallback': float((~inv[b]).mean())}
            for which in ('worker', 'closure'):
                for grain in ('i', 'ii'):
                    for v in VARIANTS:
                        moved = inv[b] | (wide[which][grain] & flags[v][None, :])
                        res['unmoved'][b][f'{grain}_{which}_{v}'] = float((~moved).mean())
                    res['unmoved'][b][f'{grain}_{which}_EVERY_TEST'] = float((~(inv[b] | wide[which][grain])).mean())
        out['modules'][slug] = res
        arrays.update({f'{slug}|flag|{v}': flags[v] for v in VARIANTS})
        arrays.update({f'{slug}|base|{b}': inv[b] for b in inv})
        arrays.update({f'{slug}|wide|{w}|{g}': wide[w][g] for w in wide for g in wide[w]})
        site_tests[slug] = [[f'{p}::{q}', c] for (p, q), c in per_site.most_common()]
        print(slug, json.dumps(res['fallback_share']), json.dumps(res['unmoved']['F2ci']), file=sys.stderr, flush=True)
        (HERE / 'results.json').write_text(json.dumps(out, indent=1))
    W = sum(WEIGHTS.values())
    pooled = {'fallback_share': {v: sum(WEIGHTS[m] * out['modules'][m]['fallback_share'][v] for m in MODULES) / W for v in VARIANTS},
              'unmoved': {b: {k: sum(WEIGHTS[m] * out['modules'][m]['unmoved'][b][k] for m in MODULES) / W
                              for k in out['modules'][MODULES[0]]['unmoved'][b]} for b in ('F2c', 'F2ci')}}
    out['pooled'] = pooled
    out['pool_weights'] = WEIGHTS
    (HERE / 'results.json').write_text(json.dumps(out, indent=1))
    (HERE / 'sites.json').write_text(json.dumps(site_tests, indent=1))
    np.savez_compressed(HERE / 'flags.npz', **arrays)
    print(json.dumps(pooled, indent=1))


if __name__ == '__main__':
    main()
