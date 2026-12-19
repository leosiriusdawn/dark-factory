"""Per-test fall-back sites (P3 reading) for the burn-down pricing, one module per run.

Run:  cd <scratch>/closure2 && GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 \
      nice -n 19 <main-checkout>/.venv/bin/python -B bd_sites.py <module slug>
Writes bd/<slug>.json. Read-only on fn/, fallback/ and this folder's inv/.

A SITE is a function (file::qualified name) holding, outside any nested function, a lookup of fallback/fb.py::_reasons
(computed-name getattr/hasattr/setattr/delattr called bare, x.__dict__, vars(), globals/locals/eval/exec, computed
import_module/__import__), or '<module __getattr__>' of a file defining one. The seam-guard file's sites are left out.
Per test and design, each site carries the tags of the ways it counts:
  exec         a function the test executed (own context or a visible wider fixture), in a covered or pinned file
  itf_covered  a function of a covered (non-pinned) file that ran while the process loaded; both designs key it by source
  itf_closure  (R only) a function R keys by source because it ran at load and its top-level name is in the closure
  itf_pinned   a function of the test file or a conftest that ran while the process loaded
  getattr_mod  a file the key enters defines a module __getattr__
P3 = any tag. (The pricing in closure2/results used exec, itf_closure and getattr_mod only for R: see the deliverable.)
"""
import ast
import json
import sys
from collections import Counter

import price
from price import (ITF, SEAM_FILE, VARIANTS, closure, exec_split, idx_of, load_module, rec_model, sites_of,
                   test_inputs, _getattr_mod)

HERE = price.HERE
DESIGNS = ('R_s1_runs', 'R_s1')


def collect(t, funcs, entered):
    out = {}

    def add(p, q, tag):
        if p != SEAM_FILE:
            out.setdefault(f'{p}::{q}', set()).add(tag)

    cov = t['covered'] - t['pinned']
    for p in t['covered'] | t['pinned']:
        if '/' not in p or not p.endswith('.py'):
            continue
        by = sites_of(p)
        if not by:
            continue
        quals, _ = exec_split(rec_model(p), t['exe'].get(p, ()))
        for q in quals & by.keys():
            add(p, q, 'exec')
        for q in ITF.get(p, set()) & by.keys():
            add(p, q, 'itf_pinned' if p in t['pinned'] else 'itf_covered')
    for p, qs in funcs.items():
        if '/' in p and p.endswith('.py') and p not in cov and p not in t['pinned']:
            for q in qs & sites_of(p).keys():
                add(p, q, 'itf_closure')
    for p in entered:
        if not p.startswith('\0') and '/' in p and _getattr_mod(p):
            add(p, '<module __getattr__>', 'getattr_mod')
    return {k: sorted(v) for k, v in out.items()}


def main(slug):
    tests, _e, empty_ctx = load_module(slug)
    ITF.clear()
    for p, ls in empty_ctx.items():
        m = rec_model(p) if p.endswith('.py') else None
        if m is not None and m.ok:
            ITF[p] = exec_split(m, ls)[0]
    out = {'tests': len(tests), 'nodeids': [t['nodeid'] for t in tests], 'sites': {d: [] for d in ('F2ci', *DESIGNS)}}
    for i, t in enumerate(tests):
        _execf, sets = test_inputs(t, Counter())
        out['sites']['F2ci'].append(collect(t, {}, [p for p in sets['F2c'] if not p.startswith('\0')]))
        for d in DESIGNS:
            key = closure(t, VARIANTS[d])
            out['sites'][d].append(collect(t, key['funcs'], set(key['depth'])))
        if i % 50 == 0:
            print(slug, i, len(tests), file=sys.stderr, flush=True)
    (HERE / 'bd').mkdir(exist_ok=True)
    (HERE / 'bd' / f'{slug}.json').write_text(json.dumps(out))


if __name__ == '__main__':
    main(sys.argv[1])
