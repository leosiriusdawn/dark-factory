"""Function-level (F1) and name-level (F2, F2c) verify-cache keys against the
file-level baseline (F0 = simulator D2n) on the per-test coverage samples
recorded at 77417b, over the simulator's 238 merge-verify landings.

Usage: fn.py  -> results.json, cases.json, inv.npz under $S/fn."""
import json
import pickle
import sqlite3
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
from coverage.numbits import numbits_to_nums

FN = Path('<scratch>/fn')
sys.path.insert(0, str(FN))
from closure import ImportGraph
from srcmodel import build, free_names

S = FN.parent
REPO = S / 'clone'
REC_SHA = '77417b4b7999d87692e235d0af82f8a5fddd2a14'
ZERO = '0' * 40
DAY = 86400
import os
IMPTIME = os.environ.get('FN_IMPTIME') == '1'
SUFFIX = '_imptime' if IMPTIME else ''
IMPORT_TIME_FUNCS = {}
MODULES = ('orchestrator', 'fused-memory', 'tests--scripts', 'shared', 'escalation', 'dashboard', 'client-feed', 'cockpit', 'sampler')


class Git:
    def __init__(self):
        self.p = subprocess.Popen(['git', '-C', str(REPO), 'cat-file', '--batch'], stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def blob(self, ref):
        self.p.stdin.write(f'{ref}\n'.encode())
        self.p.stdin.flush()
        header = self.p.stdout.readline().split()
        if header[1] == b'missing':
            return None
        data = self.p.stdout.read(int(header[2]))
        self.p.stdout.read(1)
        return data


GIT = Git()


def rec_tree():
    out = subprocess.run(['git', '-C', str(REPO), 'ls-tree', '-r', '-z', REC_SHA], capture_output=True, check=True).stdout.decode()
    tree = {}
    for rec in filter(None, out.split('\0')):
        meta, _, path = rec.partition('\t')
        mode, kind, oid = meta.split(' ')
        if kind == 'blob':
            tree[path] = oid
    return tree


TREE = rec_tree()
DIRTY = set(subprocess.run(['git', '-C', str(REPO), 'diff', '--name-only', REC_SHA], capture_output=True, check=True, text=True).stdout.split())
GRAPH = ImportGraph({p: None for p in TREE if p.endswith('.py')})
_REC_MODELS = {}


def rec_model(path):
    """Model of *path* as the recording ran it (77417b). A file the clone has
    modified since is keyed by whole content: the copy the recording ran is
    not recoverable (df_verify_cache_plugin.py was rewritten after the run)."""
    if path not in _REC_MODELS:
        if path in DIRTY:
            _REC_MODELS[path] = None
            return None
        else:
            src = GIT.blob(TREE[path]) if path in TREE else None
        _REC_MODELS[path] = build(src, detail=True) if src is not None else None
    return _REC_MODELS[path]


# ------------------------------------------------------------------ landings
LU = json.load(open(FN / 'landings_units.json'))
LANDS = [x for x in LU['units']['mergeverify'] if x['ct'] > LU['end_ct'] - 7 * DAY]
assert len(LANDS) == 238


def ancestors(p):
    out, d = [], p.rpartition('/')[0]
    while d:
        out.append(d)
        d = d.rpartition('/')[0]
    return out


_BLOB_MODELS = {}
_cache_path = FN / 'blob_models.pkl'
if _cache_path.exists():
    _BLOB_MODELS = pickle.load(open(_cache_path, 'rb'))


def blob_model(oid):
    if oid not in _BLOB_MODELS:
        _BLOB_MODELS[oid] = build(GIT.blob(oid))
    return _BLOB_MODELS[oid]


def landing_changes(x):
    """path -> change record for one landing (net, previous landing's tree -> this one)."""
    ch = {}
    for om, nm, os_, ns, _st, p in x['changes']:
        rec = {'old': os_, 'new': ns}
        if p.endswith('.py') and os_ != ZERO and ns != ZERO and om != '160000' and nm != '160000':
            a, b = blob_model(os_), blob_model(ns)
            if a.ok and b.ok:
                rec['py'] = True
                rec['funcs'] = {q for q in a.funcs.keys() | b.funcs.keys() if a.funcs.get(q) != b.funcs.get(q)}
                rec['ip'] = a.ip != b.ip
                rec['names'] = {n for n in a.names.keys() | b.names.keys() if a.names.get(n) != b.names.get(n)}
                rec['side'] = a.side != b.side
        ch[p] = rec
    mn = set(ch) | set(x['listing_moved'])
    return ch, mn


CHANGES = [landing_changes(x) for x in LANDS]
pickle.dump(_BLOB_MODELS, open(_cache_path, 'wb'))


# ------------------------------------------------------------------ name following
def module_file(base, dotted):
    found = GRAPH._module_files(base, dotted)
    return found[0] if found else None


def resolve_import(path, stmt, alias_bound, rest):
    """(file, name) that a reference `alias_bound.rest...` reaches through import
    statement *stmt* of *path*, one step; None when not first-party or not a name."""
    import ast
    if isinstance(stmt, ast.Import):
        for a in stmt.names:
            if (a.asname or a.name.split('.')[0]) != alias_bound:
                continue
            dotted = a.name if a.asname else a.name.split('.')[0]
            parts = list(rest)
            for base in GRAPH._bases(path):
                f = module_file(base, dotted)
                if not f:
                    continue
                d = dotted
                while parts and module_file(base, f'{d}.{parts[0]}'):
                    d = f'{d}.{parts.pop(0)}'
                    f = module_file(base, d)
                return (f, parts[0]) if parts else None
            return None
        return None
    for a in stmt.names:
        if (a.asname or a.name) != alias_bound:
            continue
        if stmt.level:
            import posixpath
            base = posixpath.dirname(path)
            for _ in range(stmt.level - 1):
                base = posixpath.dirname(base)
            bases = [base]
            mod = stmt.module or ''
        else:
            bases = GRAPH._bases(path)
            mod = stmt.module
        for base in bases:
            target = (module_file(base, mod) if mod else (f'{base}/__init__.py' if f'{base}/__init__.py' in GRAPH.files else None))
            if not target:
                continue
            sub = f'{mod}.{a.name}' if mod else a.name
            if module_file(base, sub):
                d, parts = sub, list(rest)
                while parts and module_file(base, f'{d}.{parts[0]}'):
                    d = f'{d}.{parts.pop(0)}'
                return (module_file(base, d), parts[0]) if parts else None
            return target, a.name
        return None
    return None


_DEFS = {}
_FREE = {}


def free_of(path, model, q):
    if (path, q) not in _FREE:
        _FREE[path, q] = free_names(model.fnodes[q])
    return _FREE[path, q]


def defs_of(model):
    key = id(model)
    if key not in _DEFS:
        defs = defaultdict(list)
        for i, (kind, nm, _h, _refs, _node) in enumerate(model.stmts):
            for x in nm:
                defs[x].append(i)
        _DEFS[key] = defs
    return _DEFS[key]


def closure_in(model, start):
    """Top-level names of *model* reachable from *start* through definitions' references."""
    defs = defs_of(model)
    seen, stack = set(), [n for n in start if n in defs]
    while stack:
        n = stack.pop()
        if n in seen:
            continue
        seen.add(n)
        for i in defs[n]:
            for r in model.stmts[i][3]:
                if r in defs and r not in seen:
                    stack.append(r)
    return seen, defs


def follow(path, model, names_defs, refs, chains, only=None):
    """One-step first-party following of imported names: {file: names}."""
    out = defaultdict(set)
    for n in refs:
        if only is not None and n not in only:
            continue
        for i in names_defs.get(n, ()):
            kind, _nm, _h, _r, node = model.stmts[i]
            if kind != 'imp':
                continue
            targets = [resolve_import(path, node, n, ())]
            targets += [resolve_import(path, node, n, c[1:]) for c in chains if c[0] == n]
            for t in targets:
                if t and t[0] != path:
                    out[t[0]].add(t[1])
    return out


# ------------------------------------------------------------------ tests
def load_module(slug):
    rec = FN / 'rec' / slug
    shard = next(rec.glob('shard-*.json'))
    pid = shard.stem.rsplit('-', 1)[1]
    cov = next(rec.glob(f'.coverage.*pid{pid}.*'))
    doc = json.load(open(shard))
    con = sqlite3.connect(f'file:{cov}?mode=ro', uri=True)
    files = {fid: path for fid, path in con.execute('select id, path from file')}
    ctxs = {cid: c for cid, c in con.execute('select id, context from context')}
    lines = defaultdict(lambda: defaultdict(set))   # context -> rel path -> lines
    prefix = str(REPO) + '/'
    for fid, cid, nb in con.execute('select file_id, context_id, numbits from line_bits'):
        p = files[fid]
        if not p.startswith(prefix):
            continue
        lines[ctxs[cid]][p[len(prefix):]].update(numbits_to_nums(nb))
    tree_blobs = {p for p, e in json.load(open(FN / 'tree_entries.json')).items() if e[1] == 'blob'}
    fixtures = {c: set(v) for c, v in lines.items() if c.startswith('fixture ')}
    tests, excluded = [], Counter()
    for t in doc['tests']:
        if t['outcome'] != 'passed':
            excluded[t['outcome']] += 1
            continue
        if t['repo_state']:
            excluded['repo_state'] += 1
            continue
        pinned = frozenset((t['test_file'], *t['conftests']))
        covered = frozenset(t['covered'])
        if any(p not in tree_blobs for p in (*pinned, *covered)):
            excluded['absent_at_306f'] += 1
            continue
        own = lines.get(t['nodeid'], {})
        vis = [c for c, fs in fixtures.items() if fs and fs <= covered]
        exe = defaultdict(set)
        for c in (t['nodeid'], *vis):
            for p, ls in lines.get(c, {}).items():
                exe[p] |= ls
        tests.append({'nodeid': t['nodeid'], 'pinned': pinned, 'covered': covered, 'reads': frozenset(t['reads']),
                      'exe': exe, 'own_files': set(own), 'n_fixtures': len(vis)})
    return tests, excluded, lines.get('', {})


def _exec_split(m, lines):
    qs, mod_stmts = set(), set()
    for ln in lines:
        q = m.line_func[ln] if ln < len(m.line_func) else None
        if q is not None:
            qs.add(q)
        elif ln < len(m.line_stmt) and m.line_stmt[ln] is not None:
            mod_stmts.add(m.line_stmt[ln])
    return qs, mod_stmts


def _add_followed(target, src_path, m, defs, refs, chains, stats, with_side=False):
    for tf, tn in follow(src_path, m, defs, refs, chains).items():
        fm = rec_model(tf)
        if fm is None or not fm.ok:
            target.setdefault(tf, set())
            stats['followed_into_unparsed'] += 1
            continue
        fdefs = defs_of(fm)
        for x in tn:
            if any(fm.stmts[i][0] == 'imp' for i in fdefs.get(x, ())):
                stats['followed_name_is_reexport'] += 1
            elif x not in fdefs:
                stats['followed_name_not_top_level'] += 1
        extra = {x for kind, _nm, _h, r, _n in fm.stmts if kind == 'side' for x in r} if with_side else set()
        target.setdefault(tf, set()).update(closure_in(fm, tn | extra)[0] | tn)
        if with_side:
            target.setdefault('\0side', set()).add(tf)


def test_inputs(t, stats):
    """execf: covered (non-pinned) file -> executed function quals (None: whole content).
    names: design -> {file: top-level names keyed}; '\0side' lists followed files
    whose side statements a design also keys."""
    execf = {}
    sets = {'F2': {}, 'F2s': {}, 'F2sk': {}, 'F2c': {}}
    f2 = sets['F2']
    for p in t['covered'] - t['pinned']:
        m = rec_model(p) if p.endswith('.py') else None
        if m is None or not m.ok:
            stats['covered_whole_content(nonpy_unparsed_or_dirty)'] += 1
            execf[p] = None
            continue
        if t['exe'].get(p) is None:
            stats['covered_file_without_lines'] += 1
        qs, mod_stmts = _exec_split(m, t['exe'].get(p, ()))
        qs |= IMPORT_TIME_FUNCS.get(p, set())
        execf[p] = qs
        refs, chains = set(), set()
        for q in qs:
            r, c = free_of(p, m, q)
            refs |= r
            chains |= c
        names, defs = closure_in(m, refs)
        f2.setdefault(p, set()).update(names)
        _add_followed(f2, p, m, defs, refs, chains, stats)
        side_refs = {x for kind, _nm, _h, srefs, _node in m.stmts if kind == 'side' for x in srefs}
        enclosing = set()
        for q in qs:
            si = m.func_stmt.get(q)
            if si is not None:
                enclosing |= m.stmts[si][1]
        modl = set()
        for si in mod_stmts:
            modl |= m.stmts[si][1] | m.stmts[si][3]
        if mod_stmts:
            stats['test_file_pairs_with_module_level_lines_in_test_context'] += 1
        for d, start, side_follow in (('F2s', refs | side_refs, False), ('F2sk', refs | side_refs | enclosing, False),
                                      ('F2c', refs | side_refs | enclosing | modl, True)):
            nm_d, defs_d = closure_in(m, start)
            sets[d].setdefault(p, set()).update(nm_d)
            _add_followed(sets[d], p, m, defs_d, nm_d, chains, Counter(), with_side=side_follow)
    for p in t['pinned']:
        m = rec_model(p) if p.endswith('.py') else None
        if m is None or not m.ok:
            continue
        qs, _ = _exec_split(m, t['exe'].get(p, ()))
        refs, chains = set(), set()
        for q in qs:
            r, c = free_of(p, m, q)
            refs |= r
            chains |= c
        for kind, _nm, _h, srefs, _node in m.stmts:
            refs |= srefs
        for d in ('F2', 'F2s', 'F2sk'):
            _add_followed(sets[d], p, m, defs_of(m), refs, chains, stats if d == 'F2' else Counter())
        imported = {x for kind, nm, *_ in m.stmts if kind == 'imp' for x in nm}
        allchains = set()
        for q in m.fnodes:
            allchains |= free_of(p, m, q)[1]
        _add_followed(sets['F2c'], p, m, defs_of(m), imported | refs, allchains | chains, Counter(), with_side=True)
    return execf, sets


def f2_statement_count(t, f2):
    n = 0
    files = set(f2) | {p for p in t['covered'] - t['pinned']}
    for p in files:
        if p.startswith('\0'):
            continue
        m = rec_model(p) if p.endswith('.py') else None
        if m is None or not m.ok:
            continue
        names = f2.get(p, set())
        idx = {i for i, s in enumerate(m.stmts) if s[1] & names}
        if p in t['covered']:
            idx |= {i for i, s in enumerate(m.stmts) if s[0] == 'side'}
        n += len(idx)
    return n


NAME_DESIGNS = {'F2': ('F2', True), 'F2cov': ('F2', False), 'F2s': ('F2s', True), 'F2sk': ('F2sk', True), 'F2c': ('F2c', True)}
DESIGNS = ('F0', 'F1', *NAME_DESIGNS)


def evaluate(t, execf, sets, ch, mn):
    """Which designs this landing invalidates for test *t*, and the files that did it."""
    why = {d: set() for d in DESIGNS}
    why['F1_ip'] = set()
    if t['pinned'] & ch.keys() or t['reads'] & mn:
        return dict.fromkeys(DESIGNS, True), why, True
    inv = dict.fromkeys(DESIGNS, False)
    for p in (t['covered'] - t['pinned']) & ch.keys():
        inv['F0'] = True
        why['F0'].add(p)
        c = ch[p]
        if not c.get('py') or execf.get(p) is None:
            for d in DESIGNS:
                inv[d] = True
                why[d].add(p)
            continue
        fhit = bool(execf[p] & c['funcs'])
        if fhit or c['ip']:
            inv['F1'] = True
            why['F1'].add(p)
            if not fhit:
                why['F1_ip'].add(p)
        for d, (src, _follow_out) in NAME_DESIGNS.items():
            if fhit or c['side'] or (sets[src].get(p, set()) & c['names']):
                inv[d] = True
                why[d].add(p)
    for d, (src, follow_out) in NAME_DESIGNS.items():
        if not follow_out:
            continue
        side_files = sets[src].get('\0side', set())
        for p in (sets[src].keys() - t['covered']) & ch.keys():
            c = ch[p]
            if not c.get('py') or (sets[src][p] & c['names']) or (p in side_files and c['side']):
                inv[d] = True
                why[d].add(p)
    return inv, why, False


def main():
    results, cases = {'_meta': {'recording_tree': REC_SHA, 'landings': len(LANDS), 'dirty_in_clone': sorted(DIRTY)}}, {}
    arrays = {}
    for slug in MODULES:
        tests, excluded, empty_ctx = load_module(slug)
        IMPORT_TIME_FUNCS.clear()
        if IMPTIME:
            for p, ls in empty_ctx.items():
                m = rec_model(p) if p.endswith('.py') else None
                if m is not None and m.ok:
                    IMPORT_TIME_FUNCS[p] = _exec_split(m, ls)[0]
        stats = Counter()
        n, L = len(tests), len(LANDS)
        inv = {d: np.zeros((L, n), dtype=bool) for d in DESIGNS}
        removed01, removed12, added12 = Counter(), Counter(), Counter()
        pairs = Counter()
        sizes = {'covered': [], 'exec_funcs': [], 'f2_statements': [], 'fixtures_included': []}
        ex01, ex12 = [], []
        for i, t in enumerate(tests):
            execf, sets = test_inputs(t, stats)
            sizes['covered'].append(len(t['covered']))
            sizes['exec_funcs'].append(sum(len(v) for v in execf.values() if v))
            sizes['f2_statements'].append(f2_statement_count(t, sets['F2']))
            sizes['fixtures_included'].append(t['n_fixtures'])
            for j, (ch, mn) in enumerate(CHANGES):
                r, why, pin = evaluate(t, execf, sets, ch, mn)
                for d in DESIGNS:
                    inv[d][j, i] = r[d]
                if r['F0'] and not r['F1']:
                    pairs['f0_not_f1'] += 1
                    for p in why['F0']:
                        removed01[p] += 1
                    if len(ex01) < 400:
                        ex01.append({'test': t['nodeid'], 'landing': LANDS[j]['sha'], 'files': sorted(why['F0']),
                                     'exec': {p: sorted(execf[p]) for p in why['F0']},
                                     'changed_funcs': {p: sorted(ch[p]['funcs']) for p in why['F0']}})
                if r['F1'] and not r['F2']:
                    pairs['f1_not_f2'] += 1
                    for p in why['F1_ip']:
                        removed12[p] += 1
                    if len(ex12) < 400:
                        ex12.append({'test': t['nodeid'], 'landing': LANDS[j]['sha'], 'files': sorted(why['F1_ip']),
                                     'changed_names': {p: sorted(ch[p]['names']) for p in why['F1_ip']},
                                     'side_changed': {p: ch[p]['side'] for p in why['F1_ip']},
                                     'f2_names': {p: sorted(sets['F2'].get(p, ())) for p in why['F1_ip']}})
                if r['F2'] and not r['F1']:
                    pairs['f2_not_f1'] += 1
                    for p in why['F2'] - t['covered']:
                        added12[p] += 1
                for d in NAME_DESIGNS:
                    pairs[f'F1_not_{d}'] += r['F1'] and not r[d]
                    pairs[f'{d}_not_F1'] += r[d] and not r['F1']
                for d in DESIGNS:
                    pairs[f'inv_{d}'] += r[d]
            if i % 50 == 0:
                print(slug, i, n, file=sys.stderr, flush=True)
        for d in DESIGNS:
            arrays[f'{slug}|{d}'] = inv[d]
        arrays[f'{slug}|nodeids'] = np.array([t['nodeid'] for t in tests])
        pct = lambda v: {'median': float(np.median(v)), 'p95': float(np.percentile(v, 95))}
        results[slug] = {
            'tests': n, 'excluded': dict(excluded), 'stats': dict(stats),
            'replay': {d: float((~inv[d]).mean()) for d in DESIGNS},
            'pairs': dict(pairs),
            'share_F0_invalidations_removed_by_F1': pairs['f0_not_f1'] / pairs['inv_F0'] if pairs['inv_F0'] else None,
            'share_F1_invalidations_removed_by_F2': pairs['f1_not_f2'] / pairs['inv_F1'] if pairs['inv_F1'] else None,
            'share_F1_invalidations_removed': {d: pairs[f'F1_not_{d}'] / pairs['inv_F1'] if pairs['inv_F1'] else None for d in NAME_DESIGNS},
            'share_added_over_F1': {d: pairs[f'{d}_not_F1'] / pairs['inv_F1'] if pairs['inv_F1'] else None for d in NAME_DESIGNS},
            'top_files_F0_to_F1': removed01.most_common(10),
            'top_files_F1_to_F2': removed12.most_common(10),
            'top_files_F2_adds_over_F1': added12.most_common(10),
            'sizes': {k: pct(v) for k, v in sizes.items()},
        }
        cases[slug] = {'f0_not_f1': ex01, 'f1_not_f2': ex12}
        print(slug, json.dumps(results[slug]['replay']), file=sys.stderr, flush=True)
        (FN / f'results{SUFFIX}.json').write_text(json.dumps(results, indent=1))
        (FN / f'cases{SUFFIX}.json').write_text(json.dumps(cases, indent=1))
    np.savez_compressed(FN / f'inv{SUFFIX}.npz', **arrays)


if __name__ == '__main__':
    main()
