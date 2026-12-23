"""Stage 2: per (red verify, failing test) pair, decide for each key design
whether the test's key moved between baseline B and verified tree T.

Inputs: population.json (stage 1), the recorded shards, the sim copy's
tree/source snapshots of the recording commit, and read-only git plumbing
against the production object store. Writes pairs.json.
Run with the main checkout's venv python and -B (no bytecode under the repo).
"""
import collections
import glob
import gzip
import json
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

LEAK = Path('<scratch>/leak')
sys.path.insert(0, str(LEAK))
from closure import ImportGraph
from orchestrator.verify_cache.keys import import_print

REPO = '<main-checkout>'
SHARDS = Path('<scratch>/lane-shards/record')
ZERO = '0' * 40
TREE = json.load(open(LEAK / 'tree_entries.json'))
TREE_BLOBS = {p for p, e in TREE.items() if e[1] == 'blob'}
DESIGNS = ('D0', 'D0x', 'D3', 'D4', 'D2')
INFRA = re.compile(r'Failed: Timeout|\bTimeout >|timed out after|TimeoutExpired|worker .{0,40}crashed|node down|replacing crashed worker|'
                   r'MemoryError|Cannot allocate memory|\bOOM\b|out of memory|Too many open files|No space left on device|'
                   r'Resource temporarily unavailable|BlockingIOError|INTERNALERROR', re.I)


def git(*args, input_bytes=None, check=True):
    return subprocess.run(['nice', '-n', '19', 'git', '-C', REPO, *args], input=input_bytes, capture_output=True, check=check).stdout


def strip_group(name):
    return re.sub(r'@[\w.\-]+$', '', name)


# ------------------------------------------------------------- shards
def load_module(slug):
    shards, tests, nonjudged = [], {}, {}
    for f in sorted(glob.glob(str(SHARDS / slug / 'shard-*.json'))):
        d = json.load(open(f))
        sid = len(shards)
        shards.append({'session_reads': frozenset(d['session_reads']), 'import_time': frozenset(d['import_time'])})
        for t in d['tests']:
            nid = t['nodeid']
            rel = nid[len(slug) + 1:] if nid.startswith(slug + '/') else nid
            parts = rel.split('::')
            key = ('.'.join([parts[0][:-3].replace('/', '.'), *parts[1:-1]]), strip_group(parts[-1]))
            if t['outcome'] != 'passed' or t['repo_state']:
                nonjudged[key] = f"recorded {t['outcome']}{' repo_state' if t['repo_state'] else ''}"
                continue
            pinned = (t['test_file'], *t['conftests'])
            tests[key] = {'nodeid': nid, 'shard': sid, 'pinned': frozenset(pinned), 'covered': frozenset(t['covered']),
                          'reads': frozenset(t['reads']), 'own': frozenset({*pinned, *t['covered'], *t['reads']})}
    return shards, tests, nonjudged


GRAPH = ImportGraph(json.load(open(LEAK / 'py_sources.json')))
GRAPH.closure_bits()


def design_inputs(t, sh):
    """Per design: (oid-keyed paths, print-keyed paths)."""
    g = GRAPH
    own = set(t['own'])
    sess, imp = sh['session_reads'], sh['import_time']
    d0 = (own | sess, set(imp) - own - sess)
    sess_files = {p for p in sess if TREE.get(p, ('', ''))[1] != 'tree'}
    d0x = (own | sess_files, set(imp) - own - sess_files)
    bits = 0
    for p in (*t['pinned'], *t['covered']):
        if p in g.closure:
            bits |= g.closure[p]
    d3s = {p for p in sess if p in g.index_of and bits >> g.index_of[p] & 1}
    d3i = {p for p in imp if p in g.index_of and bits >> g.index_of[p] & 1}
    d3 = (own | d3s, d3i - own - d3s)
    hop = set()
    for p in (*t['pinned'], *t['covered']):
        if p in g.files:
            hop |= g.deps(p)
    kept = {p for p in sess if p in hop and p not in own}
    d4 = (own | kept, hop - own - kept)
    return {'D0': d0, 'D0x': d0x, 'D3': d3, 'D4': d4, 'D2': (own, set())}


# ------------------------------------------------------------- git
def main_fp():
    return set(git('rev-list', '--first-parent', 'refs/heads/main', '--since=2026-10-15').decode().split())


def exists(shas):
    out = git('cat-file', '--batch-check', input_bytes=''.join(f'{s}\n' for s in shas).encode()).decode().splitlines()
    return {s: not line.endswith('missing') for s, line in zip(shas, out)}


def first_main_ancestor(sha, mainset, include_self=False):
    revs = git('rev-list', '--first-parent', '-n', '400', sha).decode().split()
    for i, r in enumerate(revs):
        if (i > 0 or include_self) and r in mainset:
            return r
    return None


def diffs(pairs):
    """pairs: [(B, T)] -> {(B,T): [(oldmode,newmode,oldsha,newsha,path)]}; headers arrive in input order (--always)."""
    stdin = ''.join(f'{t} {b}\n' for b, t in pairs).encode()
    raw = git('diff-tree', '--stdin', '--always', '-r', '--no-renames', '--raw', '-z', input_bytes=stdin).decode('utf-8', 'surrogateescape')
    tokens = raw.split('\0')
    out, cur, i, k = {}, None, 0, -1
    while i < len(tokens):
        tok = tokens[i]
        if not tok:
            i += 1
            continue
        if tok.startswith(':'):
            om, nm, os_, ns, _st = tok[1:].split(' ')
            out[cur].append((om, nm, os_, ns, tokens[i + 1]))
            i += 2
        else:
            k += 1
            cur = pairs[k]
            assert tok.strip().split()[0] == cur[1], (tok, cur)
            out[cur] = []
            i += 1
    assert k == len(pairs) - 1
    return out


def cat_blobs(shas):
    shas = sorted(set(shas))
    if not shas:
        return {}
    out = git('cat-file', '--batch', input_bytes=''.join(f'{s}\n' for s in shas).encode())
    blobs, pos = {}, 0
    for s in shas:
        nl = out.index(b'\n', pos)
        header = out[pos:nl].decode().split()
        if header[-1] == 'missing':
            pos = nl + 1
            continue
        size = int(header[2])
        blobs[s] = out[nl + 1:nl + 1 + size]
        pos = nl + 1 + size + 1
    return blobs


def ancestors(path):
    out, d = [], path.rpartition('/')[0]
    while d:
        out.append(d)
        d = d.rpartition('/')[0]
    return out


def moved_sets(changes, prints):
    files = [c[4] for c in changes]
    moved = set(files)
    for p in files:
        moved.update(ancestors(p))
    pmoved = set()
    for om, nm, os_, ns, p in changes:
        if not p.endswith('.py'):
            continue
        b = prints.get(os_) if os_ != ZERO and om != '160000' else None
        c = prints.get(ns) if ns != ZERO and nm != '160000' else None
        if b != c:
            pmoved.add(p)
    return moved, pmoved


def junit_outcomes(path):
    out = {}
    for tc in ET.fromstring(gzip.open(path).read()).iter('testcase'):
        key = (tc.get('classname') or '', strip_group(tc.get('name') or ''))
        bad = any(ch.tag in ('failure', 'error') for ch in tc)
        skip = any(ch.tag == 'skipped' for ch in tc)
        out[key] = 'failed' if bad else 'skipped' if skip else 'passed'
    return out


def main():
    P = json.load(open(LEAK / 'population.json'))
    junits = P['junits'] + json.load(open(LEAK / 'population_remote.json'))['junits']
    mainset = main_fp()
    modules = sorted({j['module'] for j in junits if j.get('fails')})
    mods = {m: load_module(m) for m in modules if glob.glob(str(SHARDS / m / 'shard-*.json'))}
    red = [j for j in junits if j.get('fails') and j['module'] in mods]
    # ---- every red junit (usable or not) is F1 evidence
    obs = collections.defaultdict(list)  # (module, key) -> [(ts, branchset, junit idx)]
    for i, j in enumerate(red):
        branch = frozenset(map(str, j.get('chain_task_ids') or [j['task_id']]))
        for cls, name, kind, text in j['fails']:
            obs[(j['module'], (cls, strip_group(name)))].append((j['ts'], branch, i))
    # ---- cancelled merge verifies: recover the tip from verdict_voided when its dead link is the run's speculative base
    for j in red:
        ci = j.get('cancel_info')
        if j['role'] != 'unmatched' or not ci or not ci.get('spec_base'):
            continue
        cands = [v[0] for v in ci.get('voided_items') or [] if v[1] == ci['spec_base']]
        for c in cands:
            parent = git('rev-parse', '--verify', '-q', f'{c}^1', check=False).decode().strip()
            if parent == ci['spec_base']:
                j.update(role='merge', tip=c, verify_id=f"merge-cancelled:{ci['event_id']}", recovered_tip='verdict_voided.item_commit whose first parent is the speculative base')
                break
    # ---- usable verifies
    tips = sorted({j['tip'] for j in red if j.get('tip')})
    ex = exists(tips + sorted({j['base_sha'] for j in red if j.get('base_sha')}))
    base_of = {}
    for j in red:
        j['usable'] = None
        if j['role'] not in ('task', 'merge') or not j.get('tip'):
            j['unusable'] = 'no tip sha recorded (merge verify cancelled before a verdict, in flight, or unattributed)'
            continue
        if not ex.get(j['tip']):
            j['unusable'] = 'tip sha missing from object store'
            continue
        if j['role'] == 'task':
            b = j.get('base_sha')
            if b and ex.get(b) and b in mainset:
                j['B'], j['B_rule'] = b, 'dispatch base_sha (on main first-parent)'
            else:
                key = ('task', j['tip'], b)
                if key not in base_of:
                    base_of[key] = first_main_ancestor(b, mainset, include_self=True) if b and ex.get(b) else None
                j['B'], j['B_rule'] = base_of[key], 'first main first-parent ancestor of dispatch base_sha'
        else:
            key = ('merge', j['tip'])
            if key not in base_of:
                base_of[key] = first_main_ancestor(j['tip'], mainset)
            j['B'], j['B_rule'] = base_of[key], 'first main first-parent ancestor of merge_sha (first-parent walk)'
            j['gate_base_on_main'] = j.get('gate_base_sha') in mainset if j.get('gate_base_sha') else None
            j['gate_base_equals_B'] = j.get('gate_base_sha') == j['B']
        if not j['B']:
            j['unusable'] = 'no main baseline found'
            continue
        j['usable'] = True
    use = [j for j in red if j['usable']]
    own_commits = {}
    for j in use:
        k = (j['tip'], j['B'])
        if k not in own_commits:
            own_commits[k] = frozenset(git('rev-list', j['tip'], f"^{j['B']}").decode().split())
        j['_commits'] = own_commits[k]

    def related(a, b):
        ta = set(map(str, a.get('chain_task_ids') or [a['task_id']]))
        tb = set(map(str, b.get('chain_task_ids') or [b['task_id']]))
        if ta & tb:
            return True
        return bool(a.get('_commits') and b.get('_commits') and a['_commits'] & b['_commits'])
    bt = sorted({(j['B'], j['tip']) for j in use})
    D = diffs(bt)
    pyshas = {s for ch in D.values() for om, nm, os_, ns, p in ch if p.endswith('.py') for s, m in ((os_, om), (ns, nm)) if s != ZERO and m != '160000'}
    blobs = cat_blobs(pyshas)
    prints = {s: import_print(b) for s, b in blobs.items()}
    MS = {k: moved_sets(v, prints) for k, v in D.items()}
    # ---- same-tip re-verifies (F2): junits of any role/module mapped to the same tip
    by_tip = collections.defaultdict(list)
    for j in junits:
        if j.get('tip') and j['path'].endswith('.xml.gz'):
            by_tip[(j['tip'], j['module'])].append(j)
    jo_cache = {}

    def outcomes(path):
        if path not in jo_cache:
            jo_cache[path] = junit_outcomes(path)
        return jo_cache[path]

    # dispatch cross-check evidence
    pairs = []
    dedup = set()
    for i, j in enumerate(red):
        shards, tests, nonjudged = mods[j['module']]
        seen = set()
        for cls, name, kind, text in j['fails']:
            key = (cls, strip_group(name))
            if key in seen:
                continue
            seen.add(key)
            dk = (j['role'], j.get('tip'), j['module'], key)
            if j.get('tip') and dk in dedup:
                continue
            dedup.add(dk)
            pr = {'remote': bool(j.get('remote')), 'junit': j['path'], 'verify_id': j.get('verify_id'), 'role': j['role'], 'module': j['module'], 'task_id': j['task_id'],
                  'ts': j['ts'], 'tip': j.get('tip'), 'B': j.get('B'), 'classname': cls, 'name': name, 'kind': kind, 'message': text[:1500]}
            if not j['usable']:
                pr['status'] = 'unusable'
                pr['why'] = j['unusable']
                pairs.append(pr)
                continue
            t = tests.get(key)
            if t is None:
                pr['status'] = 'not_in_shards'
                pr['why'] = nonjudged.get(key, 'no recorded test with this id (new test, renamed, or id mismatch)')
                pairs.append(pr)
                continue
            pr['nodeid'] = t['nodeid']
            M, Pm = MS[(j['B'], j['tip'])]
            changed = {c[4] for c in D[(j['B'], j['tip'])]}
            pr['diff_files'] = len(changed)
            if t['pinned'] & changed:
                pr['status'] = 'runs_anyway'
                pr['why'] = sorted(t['pinned'] & changed)
                pairs.append(pr)
                continue
            pr['status'] = 'judged'
            ins = design_inputs(t, shards[t['shard']])
            pr['moved'], pr['moved_by'] = {}, {}
            for d in DESIGNS:
                oid, prn = ins[d]
                hit = sorted(oid & M)[:8] + sorted('print:' + p for p in prn & Pm)[:8]
                pr['moved'][d] = bool(hit)
                pr['moved_by'][d] = hit
                pr.setdefault('moved_nodir', {})[d] = bool(oid & changed or prn & Pm)
                pr.setdefault('moved_own_files', {})[d] = sorted(t['own'] & changed)[:8]
            # F1a / F1b
            branch = frozenset(map(str, j.get('chain_task_ids') or [j['task_id']]))
            from datetime import datetime, timedelta
            ts = datetime.fromisoformat(j['ts'])
            others = [o for o in obs[(j['module'], key)] if not related(j, red[o[2]])]
            pr['F1a'] = sorted({red[o[2]]['task_id'] + '@' + o[0][:16] for o in others if abs(datetime.fromisoformat(o[0]) - ts) <= timedelta(hours=24)})
            pr['_other_obs'] = [o[2] for o in others]
            pr['F1_defect_marked'] = False
            # F2: same tip re-verified, test passed
            f2 = []
            for oj in by_tip.get((j['tip'], j['module']), ()):
                if oj['path'] == j['path']:
                    continue
                if outcomes(oj['path']).get(key) == 'passed':
                    f2.append(oj['path'])
            if j.get('dispatch'):
                cc = json.load(open(j['dispatch'])).get('cross_check')
                if cc and cc.get('remote_passed') and not cc.get('local_passed'):
                    f2.append('cross_check: remote passed the same tip')
            pr['F2'] = f2
            m = INFRA.search(text)
            whole = bool(j.get('testcases')) and len(j['fails']) / j['testcases'] > 0.5 and len(j['fails']) > 20
            pr['F3'] = (m.group(0) if m else None) or ('more than half the session failed' if whole else None)
            pairs.append(pr)
    # F1b: failed in a verify of a different branch where its D0 key did not move
    judged_by_obs = {}
    for pr in pairs:
        if pr['status'] == 'judged':
            judged_by_obs.setdefault((pr['junit'], pr['classname'], strip_group(pr['name'])), pr)
    for pr in pairs:
        if pr['status'] != 'judged':
            continue
        fb = []
        for oi in pr.pop('_other_obs'):
            oj = red[oi]
            op = judged_by_obs.get((oj['path'], pr['classname'], strip_group(pr['name'])))
            if op is not None and not op['moved']['D0']:
                fb.append(oj['task_id'] + '@' + oj['ts'][:16])
        pr['F1b'] = fb
    for pr in pairs:
        pr.pop('_other_obs', None)
    meta = {'window': P['window'], 'red_junits': len(red), 'usable_red_junits': len(use),
            'unusable': collections.Counter(j.get('unusable') for j in red if not j['usable']),
            'B_rules': collections.Counter(j.get('B_rule') for j in use),
            'merge_gate_base_equals_B': collections.Counter(str(j.get('gate_base_equals_B')) for j in use if j['role'] == 'merge'),
            'task_base_is_mergebase': None, 'modules': list(mods)}
    (LEAK / 'pairs.json').write_text(json.dumps({'meta': meta, 'red_junits': [{k: v for k, v in j.items() if k not in ('fails', '_commits')} | {'n_fails': len(j['fails'])} for j in red], 'pairs': pairs}, indent=1, default=str))
    print(json.dumps(meta, indent=1, default=str), file=sys.stderr)


if __name__ == '__main__':
    main()
