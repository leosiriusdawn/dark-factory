"""Cost of building a whole-code-base definition graph, and of updating it after a landing.

Run:  cd <scratch>/closure2 && PYTHONDONTWRITEBYTECODE=1 \
      nice -n 19 <main-checkout>/.venv/bin/python -B buildcost.py
Writes buildcost.json beside this script. CPU seconds (time.process_time) of this one process.

TREE     fn/py_sources.json: every first-party .py file of the tree fn/closure.py was built over (306f607ec7).
NODES    one per (file, top-level name bound by a defining statement, an import, or inside a side statement),
         and one per file ("the file whole", content hash).
EDGES    a defining or side statement -> each top-level name of its file it refers to (import-surface form);
         an import binding -> the (file, name) it resolves to for every attribute rest used in the file,
         following first-party imports; a module object, or a name the target does not bind -> the target's
         file node; a file node -> each import binding of its file.
HASH     Tarjan SCCs; per SCC in reverse topological order, sha1 over the members' own hashes and the
         successor SCCs' hashes: one hash per definition covering everything it reaches.
UPDATE   per landing: re-parse only the changed .py files, rebuild the edges of the changed files and of every
         file with an edge into one, then recompute SCCs and hashes in full.
"""
import json
import hashlib
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
FN = HERE.parent / 'fn'
sys.path.insert(0, str(FN))
from closure import ImportGraph
from defgraph import FileIdx, Resolver, ref_items

REPO = HERE.parent / 'clone'
ZERO = '0' * 40


def sha(s):
    return hashlib.sha1(s.encode() if isinstance(s, str) else s).hexdigest()


class Graph:
    def __init__(self, sources):
        self.src = dict(sources)
        self.idx = {}
        self.edges_by_file = {}
        self.stats = defaultdict(int)

    def parse(self, paths):
        for p in paths:
            self.idx[p] = FileIdx(self.src[p])

    def file_edges(self, f, res):
        """(own hashes {node: hash}, edges [(src node, dst node, kind)]) for file f."""
        ix = self.idx[f]
        own = {(f, None): sha(self.src[f])[:16]}
        edges = []
        if not ix.ok:
            return own, edges
        occ = defaultdict(set)
        for r, rest, _a in ref_items(ix.full):
            occ[r].add(rest)
        for n, binds in ix.bind.items():
            own[(f, n)] = sha('|'.join(ix.hashes[i] for _k, i, _nd, _tc in binds))[:16]
            edges.append(((f, None), (f, n), 'file'))
            for kind, i, node, tc in binds:
                if kind in ('def', 'side'):
                    by = defaultdict(set)
                    for r, _rest, a in ix.items[i]:
                        by[r].add(a)
                    for r, anns in by.items():
                        if r in ix.bind and r != n:
                            k = 'ann_fn' if anns == {'fn'} else 'ann_var' if None not in anns else 'ref'
                            edges.append(((f, n), (f, r), k))
                if node is not None:
                    for rest in (occ.get(n) or {()}):
                        t = res.resolve(f, node, n, rest)
                        if t is None:
                            continue
                        if t[0] == 'module':
                            dst = (t[1], None)
                        else:
                            tix = self.idx.get(t[1])
                            dst = (t[1], t[2]) if tix is not None and tix.ok and t[2] in tix.bind else (t[1], None)
                        if dst[0] != f:
                            edges.append(((f, n), dst, 'imp_tc' if tc else 'imp'))
        return own, edges

    def build_edges(self, files):
        res = Resolver(ImportGraph({p: None for p in self.src}))
        for f in files:
            self.edges_by_file[f] = self.file_edges(f, res)

    def condense_and_hash(self):
        own, succ = {}, defaultdict(list)
        for o, e in self.edges_by_file.values():
            own.update(o)
            for a, b, _k in e:
                succ[a].append(b)
        index, low, onst, stack, sccs, comp_of = {}, {}, set(), [], [], {}
        counter = 0
        hashes = {}
        for root in own:
            if root in index:
                continue
            work = [(root, iter(succ.get(root, ())))]
            index[root] = low[root] = counter
            counter += 1
            stack.append(root)
            onst.add(root)
            while work:
                v, it = work[-1]
                pushed = False
                for w in it:
                    if w not in own:
                        continue
                    if w not in index:
                        index[w] = low[w] = counter
                        counter += 1
                        stack.append(w)
                        onst.add(w)
                        work.append((w, iter(succ.get(w, ()))))
                        pushed = True
                        break
                    if w in onst:
                        low[v] = min(low[v], index[w])
                if pushed:
                    continue
                work.pop()
                if work:
                    low[work[-1][0]] = min(low[work[-1][0]], low[v])
                if low[v] == index[v]:
                    comp = []
                    while True:
                        w = stack.pop()
                        onst.discard(w)
                        comp.append(w)
                        if w == v:
                            break
                    cid = len(sccs)
                    sccs.append(comp)
                    for w in comp:
                        comp_of[w] = cid
                    outs = sorted({hashes[comp_of[x]] for w in comp for x in succ.get(w, ()) if x in own and comp_of.get(x, cid) != cid})
                    hashes[cid] = sha('|'.join(sorted(own[w] for w in comp)) + '#' + '|'.join(outs))
        return {'nodes': len(own), 'definitions': sum(1 for k in own if k[1] is not None),
                'edges': sum(len(v) for v in succ.values()), 'sccs': len(sccs),
                'largest_scc': max(len(c) for c in sccs),
                'largest_scc_files': len({w[0] for w in max(sccs, key=len)}),
                'sccs_over_1': sum(1 for c in sccs if len(c) > 1)}, {w: hashes[comp_of[w]] for w in own}


def edge_kinds(g):
    out = defaultdict(int)
    for _o, e in g.edges_by_file.values():
        for _a, _b, k in e:
            out[k] += 1
    return dict(out)


def timed(fn, *a):
    t0, w0 = time.process_time(), time.perf_counter()
    r = fn(*a)
    return r, time.process_time() - t0, time.perf_counter() - w0


def main():
    sources = json.load(open(FN / 'py_sources.json'))
    g = Graph(sources)
    out = {'_rule': __doc__, 'files': len(sources), 'bytes': sum(len(s) for s in sources.values())}
    _, c1, w1 = timed(g.parse, list(sources))
    _, c2, w2 = timed(g.build_edges, list(sources))
    (shape, hashes), c3, w3 = timed(g.condense_and_hash)
    out['cold'] = {'parse_cpu': c1, 'edges_cpu': c2, 'scc_hash_cpu': c3, 'total_cpu': c1 + c2 + c3,
                   'total_wall': w1 + w2 + w3, 'unparsable_files': sum(1 for x in g.idx.values() if not x.ok)}
    out['shape'] = shape
    out['edge_kinds'] = edge_kinds(g)
    print(json.dumps(out, indent=1), file=sys.stderr, flush=True)
    (HERE / 'buildcost.json').write_text(json.dumps(out, indent=1))
    # ---- updates after three typical landings
    lu = json.load(open(FN / 'landings_units.json'))
    lands = [x for x in lu['units']['mergeverify'] if x['ct'] > lu['end_ct'] - 7 * 86400]
    assert len(lands) == 238
    pyc = [(sum(1 for c in x['changes'] if c[5].endswith('.py')), k) for k, x in enumerate(lands)]
    with_py = sorted((n, k) for n, k in pyc if n)
    med = with_py[len(with_py) // 2][0]
    picks = [k for n, k in with_py if n == med][:3]
    if len(picks) < 3:
        picks += [k for n, k in with_py if n > med][: 3 - len(picks)]
    out['py_files_changed_per_landing'] = {'landings_with_py_change': len(with_py), 'of': len(lands), 'median': med,
                                           'max': with_py[-1][0]}
    cat = subprocess.Popen(['git', '-C', str(REPO), 'cat-file', '--batch'], stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def blob(oid):
        cat.stdin.write(f'{oid}\n'.encode())
        cat.stdin.flush()
        h = cat.stdout.readline().split()
        if h[1] == b'missing':
            return None
        d = cat.stdout.read(int(h[2]))
        cat.stdout.read(1)
        return d.decode('utf-8', 'replace')

    out['updates'] = []
    for k in picks:
        x = lands[k]
        changed = [(c[2], c[3], c[5]) for c in x['changes'] if c[5].endswith('.py')]
        # untimed: put the tree in the landing's "before" state for these files
        before = {p: (None if old == ZERO else blob(old)) for old, _new, p in changed}
        for p, s in before.items():
            if s is None:
                g.src.pop(p, None)
                g.idx.pop(p, None)
                g.edges_by_file.pop(p, None)
            else:
                g.src[p] = s
        g.parse([p for p, s in before.items() if s is not None])
        g.build_edges(sorted(g.src))
        _shape0, hashes = g.condense_and_hash()
        new_src = {p: (None if new == ZERO else blob(new)) for _old, new, p in changed}
        new_src = {p: s for p, s in new_src.items() if s is not None or p in g.src}
        t0 = time.process_time()
        added_removed = False
        for p, s in new_src.items():
            if s is None:
                g.src.pop(p, None)
                g.idx.pop(p, None)
                g.edges_by_file.pop(p, None)
                added_removed = True
            else:
                added_removed |= p not in g.src
                g.src[p] = s
        parse_paths = [p for p, s in new_src.items() if s is not None]
        _, cp, _w = timed(g.parse, parse_paths)
        changed_set = set(new_src)
        dependents = {f for f, (_o, e) in g.edges_by_file.items() if any(b[0] in changed_set for _a, b, _k in e)}
        rebuild = sorted((set(parse_paths) | dependents) & set(g.src)) if not added_removed else sorted(g.src)
        _, ce, _w = timed(g.build_edges, rebuild)
        (_shape2, hashes2), ch, _w = timed(g.condense_and_hash)
        moved = sum(1 for w, h in hashes2.items() if hashes.get(w) != h)
        out['updates'].append({'landing': x['sha'], 'py_files_changed': len(changed), 'reparse_cpu': cp,
                               'edge_files_rebuilt': len(rebuild), 'edges_cpu': ce, 'scc_hash_cpu': ch,
                               'total_cpu': time.process_time() - t0, 'added_or_removed_file': added_removed,
                               'definitions_whose_hash_moved': moved})
        hashes = hashes2
        print(json.dumps(out['updates'][-1]), file=sys.stderr, flush=True)
        (HERE / 'buildcost.json').write_text(json.dumps(out, indent=1))


if __name__ == '__main__':
    main()
