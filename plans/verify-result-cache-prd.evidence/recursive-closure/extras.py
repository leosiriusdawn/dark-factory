"""Two side measurements. Writes extras.json beside this script.

1. BASE_P3: the base (F2c, functions run at import keyed by source) with the process-wide fall-back also raised
   by a site in a function that ran at import in a file the test covers (the base keys those bodies too, and
   fallback/fb.py did not count their sites). Same seam-file-out rule and stand-ins as price.py's planning.
2. STATIC: over every first-party .py file of fn/py_sources.json, what the closure cannot follow or must widen
   for: first-party star imports; files defining a module __getattr__; imports under `if TYPE_CHECKING:`;
   first-party module objects used bare (not through an attribute) in a top-level statement; first-party
   imported names the target file does not bind (after following re-exports); defining statements that call
   something while the module loads (a call in an assignment's value, a decorator, a class's bases or
   keywords, a default value); and the import-time functions of the sample's recording ('' coverage context).

Run as price.py is run:  python -B extras.py"""
import ast
import json
import sys
from collections import Counter

import numpy as np

import price
from closure import ImportGraph
from defgraph import FUNCS, FileIdx, Resolver

HERE = price.HERE


def base_p3():
    Z = np.load(price.FALLBACK / 'flags.npz')
    out = {}
    for slug in price.NS['MODULES']:
        tests, _e, empty_ctx = price.load_module(slug)
        itf = {}
        for p, ls in empty_ctx.items():
            m = price.rec_model(p) if p.endswith('.py') else None
            if m is not None and m.ok:
                itf[p] = price.exec_split(m, ls)[0]
        inv = np.load(HERE / 'inv' / f'{slug}.npz')['inv|F2ci']
        base_flag = np.load(HERE / 'inv' / f'{slug}.npz')['flag|F2ci']
        f3 = base_flag.copy()
        for i, t in enumerate(tests):
            extra = {p: itf[p] for p in (t['covered'] - t['pinned']) if p in itf}
            s = {k for k in price.executed_sites(t, (), extra) if k[0] != price.SEAM_FILE}
            f3[i] |= bool(s)
        out[slug] = {'fallback_share_P1': float(base_flag.mean()), 'fallback_share_P3': float(f3.mean()),
                     'itf_functions': sum(len(v) for v in itf.values()), 'itf_files': len(itf)}
        for which in ('worker', 'closure'):
            wide = Z[f'{slug}|wide|{which}|ii']
            out[slug][f'P3|{which}'] = float((~(inv | (wide & f3[None, :]))).mean())
        print(slug, out[slug], file=sys.stderr, flush=True)
    return out


def loads_call(stmt):
    """True when a defining statement (full form) calls something while its module loads."""
    if isinstance(stmt, (*FUNCS, ast.ClassDef)):
        parts = list(stmt.decorator_list)
        if isinstance(stmt, ast.ClassDef):
            parts += stmt.bases + [k.value for k in stmt.keywords]
            parts += [s for s in stmt.body if not isinstance(s, FUNCS)]
            parts += [d for s in stmt.body if isinstance(s, FUNCS) for d in s.decorator_list]
        else:
            a = stmt.args
            parts += list(a.defaults) + [k for k in a.kw_defaults if k is not None]
        if stmt.decorator_list:
            return True
        return any(isinstance(n, ast.Call) for p in parts for n in ast.walk(p))
    if isinstance(stmt, (ast.Assign, ast.AnnAssign, ast.AugAssign)) and stmt.value is not None:
        return any(isinstance(n, ast.Call) for n in ast.walk(stmt.value))
    return False


def static():
    sources = json.load(open(price.FALLBACK.parent / 'fn' / 'py_sources.json'))
    res = Resolver(ImportGraph({p: None for p in sources}))
    idx = {p: FileIdx(s) for p, s in sources.items()}
    c = Counter()
    for f, ix in idx.items():
        if not ix.ok:
            c['unparsable_files'] += 1
            continue
        c['files'] += 1
        c['star_import_statements'] += len(ix.star)
        c['star_import_first_party'] += sum(1 for s in ix.star if res.star_target(f, s))
        c['module_getattr_files'] += ix.getattr_mod
        defining = 0
        for i, s in enumerate(ix.full.body):
            if ix.kinds[i] == 'def':
                defining += 1
                if loads_call(s):
                    c['defining_statements_calling_at_load'] += 1
                    if isinstance(s, (*FUNCS, ast.ClassDef)) and s.decorator_list:
                        c['  of_which_decorated_def_or_class'] += 1
        c['defining_statements'] += defining
        for n, binds in ix.bind.items():
            for kind, _i, node, tc in binds:
                if node is None:
                    continue
                c['import_bindings'] += 1
                c['import_bindings_under_TYPE_CHECKING'] += tc
                r = res.resolve(f, node, n, ())
                if r is None:
                    continue
                c['first_party_import_bindings'] += 1
                if r[0] == 'name':
                    tf, tn = r[1], r[2]
                    seen = set()
                    while True:
                        tix = idx.get(tf)
                        if tix is None or not tix.ok or (tf, tn) in seen:
                            c['unresolved_target_file'] += 1
                            break
                        seen.add((tf, tn))
                        b = tix.bind.get(tn)
                        if not b:
                            c['unresolved_name_in_target' + ('_with_module_getattr' if tix.getattr_mod else '')] += 1
                            break
                        imp = [x for x in b if x[2] is not None]
                        if not imp or len(imp) < len(b):
                            break
                        r2 = res.resolve(tf, imp[0][2], tn, ())
                        if r2 is None or r2[0] != 'name':
                            break
                        c['re_export_steps'] += 1
                        tf, tn = r2[1], r2[2]
        for i, s in enumerate(ix.full.body):
            if not (ix.kinds[i] in ('def', 'side')):
                continue
            for r, rest, _a in ix.items[i]:
                if rest == () and r in ix.bind:
                    for kind, _j, node, _tc in ix.bind[r]:
                        if node is not None:
                            t = res.resolve(f, node, r, ())
                            if t is not None and t[0] == 'module':
                                c['bare_first_party_module_use_in_top_level_statement'] += 1
    return dict(c)


def main():
    out = {'_rule': __doc__, 'base_p3': base_p3()}
    W = json.load(open(price.FALLBACK.parent / 'fn' / 'results.json'))['summary']['pool_weights']
    tot = sum(W.values())
    out['base_p3_pooled'] = {k: sum(W[m] * out['base_p3'][m][k] for m in W) / tot
                             for k in ('fallback_share_P1', 'fallback_share_P3', 'P3|worker', 'P3|closure')}
    (HERE / 'extras.json').write_text(json.dumps(out, indent=1))
    out['static'] = static()
    (HERE / 'extras.json').write_text(json.dumps(out, indent=1))
    print(json.dumps(out['base_p3_pooled']), json.dumps(out['static'], indent=1), file=sys.stderr)


if __name__ == '__main__':
    main()
