"""Second pass over fb.py's saved arrays (flags.npz): more site variants, without re-pricing.

fb.py's first run showed that orchestrator/tests/_spawn_seam_guard.py holds TWO functions with a fall-back site
that every orchestrator test executes (`_resolve` and `restore_spawn_seams`), so taking `_resolve` alone out
changes nothing. This pass recomputes each test's sites (same rule as fb.py, same test order) and prices, from
the saved base and widening matrices, these variants:
  seam_file_out            every site in orchestrator/tests/_spawn_seam_guard.py taken out
  seam_file_out_src_only   that, and only sites outside any tests directory
  top3_config_out          seam file out, and the three validators of orchestrator/src/orchestrator/config.py
Also writes, per module, how many tests each site flags ALONE (tests for which it is the only site).
Run as fb.py is run. Writes results2.json.
"""
import json
import sys
from collections import Counter
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
sys.argv = [str(HERE / 'fb.py')]
src = (HERE / 'fb.py').read_text().replace("if __name__ == '__main__':\n    main()", '')
ns = {'__name__': 'fb_lib', '__file__': str(HERE / 'fb.py')}
exec(compile(src, str(HERE / 'fb.py'), 'exec'), ns)
load_module, test_inputs, executed_sites, in_tests_dir = ns['load_module'], ns['test_inputs'], ns['executed_sites'], ns['in_tests_dir']
MODULES, WEIGHTS, ITF = ns['MODULES'], ns['WEIGHTS'], ns['ITF']
Z = np.load(HERE / 'flags.npz')
SEAM_FILE = 'orchestrator/tests/_spawn_seam_guard.py'
CONFIG3 = {('orchestrator/src/orchestrator/config.py', q) for q in (
    'OrchestratorConfig._validate_models_in_allowlist', 'OrchestratorConfig._honor_deprecated_simple_task_scalars',
    'MergeDeepConfig._validate_depth_table')}
VARIANTS = {
    'all': lambda k: True,
    'seam_file_out': lambda k: k[0] != SEAM_FILE,
    'seam_file_out_src_only': lambda k: k[0] != SEAM_FILE and not in_tests_dir(k[0]),
    'top3_config_out': lambda k: k[0] != SEAM_FILE and k not in CONFIG3,
}
out = {'_rule': __doc__, 'modules': {}}
for slug in MODULES:
    tests, _e, _c = load_module(slug)
    ITF.clear()
    flags = {v: np.zeros(len(tests), dtype=bool) for v in VARIANTS}
    alone, files_alone = Counter(), Counter()
    for i, t in enumerate(tests):
        _execf, sets = test_inputs(t, Counter())
        sites = executed_sites(t, sets['F2c'])
        for v, keep in VARIANTS.items():
            flags[v][i] = any(keep(k) for k in sites)
        if len(sites) == 1:
            alone[next(iter(sites))] += 1
        if len({k[0] for k in sites}) == 1:
            files_alone[next(iter(sites))[0]] += 1
    assert (flags['all'] == Z[f'{slug}|flag|all']).all(), slug
    res = {'tests': len(tests), 'fallback_share': {v: float(f.mean()) for v, f in flags.items()},
           'only_site': [[f'{p}::{q}', c] for (p, q), c in alone.most_common(8)],
           'only_file': files_alone.most_common(8), 'unmoved': {}}
    for b in ('F2c', 'F2ci'):
        base = Z[f'{slug}|base|{b}']
        res['unmoved'][b] = {'no_fallback': float((~base).mean())}
        for which in ('worker', 'closure'):
            for g in ('i', 'ii'):
                wide = Z[f'{slug}|wide|{which}|{g}']
                for v, f in flags.items():
                    res['unmoved'][b][f'{g}_{which}_{v}'] = float((~(base | (wide & f[None, :]))).mean())
    out['modules'][slug] = res
    print(slug, res['fallback_share'], file=sys.stderr, flush=True)
W = sum(WEIGHTS.values())
out['pooled'] = {
    'fallback_share': {v: sum(WEIGHTS[m] * out['modules'][m]['fallback_share'][v] for m in MODULES) / W for v in VARIANTS},
    'unmoved': {b: {k: sum(WEIGHTS[m] * out['modules'][m]['unmoved'][b][k] for m in MODULES) / W
                    for k in out['modules'][MODULES[0]]['unmoved'][b]} for b in ('F2c', 'F2ci')},
}
(HERE / 'results2.json').write_text(json.dumps(out, indent=1))
print(json.dumps(out['pooled'], indent=1))
