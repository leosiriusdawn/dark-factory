"""buildcost.py's UPDATE timing for three landings of the median size that add or remove no .py file
(buildcost.py's three picks each added one, which rebuilds every file's edges). Writes buildcost_noadd.json.

Run as buildcost.py is run."""
import json
import sys
import time

from buildcost import FN, HERE, ZERO, Graph, REPO, timed
import subprocess


def main():
    sources = json.load(open(FN / 'py_sources.json'))
    g = Graph(sources)
    g.parse(list(sources))
    g.build_edges(list(sources))
    lu = json.load(open(FN / 'landings_units.json'))
    lands = [x for x in lu['units']['mergeverify'] if x['ct'] > lu['end_ct'] - 7 * 86400]
    py = [(sum(1 for c in x['changes'] if c[5].endswith('.py')), k) for k, x in enumerate(lands)]
    med = sorted(n for n, _k in py if n)[len([1 for n, _k in py if n]) // 2]
    clean = [k for n, k in py if n and not any(c[5].endswith('.py') and ZERO in (c[2], c[3]) for c in lands[k]['changes'])]
    picks = sorted(clean, key=lambda k: (abs(py[k][0] - med), k))[:3]
    cat = subprocess.Popen(['git', '-C', str(REPO), 'cat-file', '--batch'], stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def blob(oid):
        cat.stdin.write(f'{oid}\n'.encode())
        cat.stdin.flush()
        h = cat.stdout.readline().split()
        d = cat.stdout.read(int(h[2]))
        cat.stdout.read(1)
        return d.decode('utf-8', 'replace')

    out = {'median_py_files': med, 'landings_without_py_add_or_remove': len(clean), 'updates': []}
    for k in picks:
        changed = [(c[2], c[3], c[5]) for c in lands[k]['changes'] if c[5].endswith('.py')]
        for old, _new, p in changed:
            g.src[p] = blob(old)
        g.parse([p for *_x, p in changed])
        g.build_edges(sorted(g.src))
        _s, hashes = g.condense_and_hash()
        t0 = time.process_time()
        for _old, new, p in changed:
            g.src[p] = blob(new)
        paths = [p for *_x, p in changed]
        _, cp, _w = timed(g.parse, paths)
        cs = set(paths)
        dependents = {f for f, (_o, e) in g.edges_by_file.items() if any(b[0] in cs for _a, b, _k in e)}
        rebuild = sorted(cs | dependents)
        _, ce, _w = timed(g.build_edges, rebuild)
        (_s2, hashes2), ch, _w = timed(g.condense_and_hash)
        out['updates'].append({'landing': lands[k]['sha'], 'py_files_changed': len(changed), 'reparse_cpu': cp,
                               'edge_files_rebuilt': len(rebuild), 'edges_cpu': ce, 'scc_hash_cpu': ch,
                               'total_cpu': time.process_time() - t0,
                               'definitions_whose_hash_moved': sum(1 for w, h in hashes2.items() if hashes.get(w) != h)})
        print(json.dumps(out['updates'][-1]), file=sys.stderr, flush=True)
        (HERE / 'buildcost_noadd.json').write_text(json.dumps(out, indent=1))


if __name__ == '__main__':
    main()
