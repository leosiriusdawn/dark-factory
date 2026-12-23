"""SCRATCH (observe pilot): re-derive the three headline figures from the raw files by a second,
independent route (none of cost_table.py, agreement.py, owners.py, load_attribution.py is imported).

1. CPU ratios: user+system read straight from each runs/<module>/<arm>-r*/time.txt.
2. Agreement (joint E runs): a coverage line is explained when ANY code object whose own CPython
   line table (co_lines of the compiled source) holds that line is in the tracer's set for the test,
   keyed by (file, qualname, co_firstlineno); no AST scope mapping.
3. Load-time blocking after A7: owners re-found from the trace files, a reduced A7 rule,
   the closure by breadth-first search over ImportGraph.deps, tests counted by regex over the junit gz.
Run with the clone's interpreter (needs coverage)."""
import glob
import gzip
import json
import os
import random
import re
import sys
from collections import defaultdict, deque

OBS = '<scratch>/observe'
CLONE = '<scratch>/clone/'


def headline_cpu():
    sums = defaultdict(float)
    for path in glob.glob(f'{OBS}/runs/*/[ABCD]-r*/time.txt'):
        text = open(path).read()
        seconds = sum(float(x) for x in re.findall(r'(?:User|System) time \(seconds\): ([\d.]+)', text))
        sums[path.split('/')[-2][0]] += seconds
    print('1. CPU over every r* round of the four modules:',
          {arm: round(v, 1) for arm, v in sorted(sums.items())},
          f"B/A {sums['B'] / sums['A']:.3f} C/A {sums['C'] / sums['A']:.3f} D/A {sums['D'] / sums['A']:.3f}")


def code_objects(relpath, cache={}):
    if relpath not in cache:
        try:
            top = compile(open(CLONE + relpath, encoding='utf-8').read(), CLONE + relpath, 'exec')
        except (OSError, SyntaxError, ValueError):
            cache[relpath] = None
            return None
        by_line = defaultdict(set)
        stack = [top]
        while stack:
            code = stack.pop()
            for _start, _end, line in code.co_lines():
                if line is not None:
                    by_line[line].add((code.co_qualname, code.co_firstlineno))
            stack.extend(c for c in code.co_consts if hasattr(c, 'co_lines'))
        cache[relpath] = by_line
    return cache[relpath]


def headline_agreement(module, n=200, seed=1):
    import coverage
    run = f'{OBS}/runs/{module}/E-e1'
    tracer = {}
    for path in glob.glob(f'{run}/functions/*.json'):
        doc = json.load(open(path))
        for name, indexes in doc['tests'].items():
            if not name.startswith('<'):
                tracer[name] = {tuple(doc['functions'][i]) for i in indexes}
    chosen = random.Random(seed).sample(sorted(tracer), min(n, len(tracer)))
    prefix = f'{module}/'
    wanted = {prefix + t: t for t in chosen}
    lines = defaultdict(set)
    record = open(f'{run}/record_dir').read().strip()
    for path in glob.glob(f'{record}/coverage/.coverage.*'):
        data = coverage.CoverageData(basename=path)
        data.read()
        for filename in data.measured_files():
            if not filename.startswith(CLONE) or '/.venv/' in filename or filename.endswith('df_verify_cache_plugin.py'):
                continue
            for line, contexts in data.contexts_by_lineno(filename).items():
                for context in wanted.keys() & set(contexts):
                    lines[context].add((filename[len(CLONE):], line))
    bad = 0
    for context, test in wanted.items():
        seen = {(f, q, l) for f, q, l in tracer[test]}
        for relpath, line in lines[context]:
            owners = (code_objects(relpath) or {}).get(line, set())
            if owners and not any((relpath, q, l) in seen for q, l in owners):
                bad += 1
                break
    print(f'2. {module}: joint run, {len(wanted)} sampled tests, tests with an unexplained coverage line: {bad}')


def headline_blocking():
    sys.path.insert(0, '<scratch>/fn')
    from closure import ImportGraph
    sources = json.load(open('<scratch>/fn/py_sources.json'))
    graph = ImportGraph(sources)
    pins = json.load(open('<scratch>/sim/junit_pins.json'))
    total = blocked = total_x = blocked_x = 0
    for trace in sorted(glob.glob('<scratch>/trace/*/trace-*.json')):
        module = trace.split('/')[-2]
        if module not in pins:
            continue
        owners = set()
        for entry in json.load(open(trace))['unkeyable']:
            if entry['when'] != 'collection':
                continue
            reason = entry['reason']
            path = re.match(r'(?:read|connect|subprocess) (\S+?):? ', reason).group(1)
            stays = (reason.startswith('connect ')
                     or reason.startswith('subprocess ')
                     or (path.startswith('~/') and not (path + '/').startswith(CLONE) and os.path.exists(path)
                         and path != '~'))  # files of the user / production checkout that exist; uv kept
            if not stays:
                continue
            for filename, _line, function in entry['stack']:
                if function == '<module>' and filename.startswith(CLONE) and '/.venv/' not in filename:
                    owners.add(filename[len(CLONE):])
                    break
        prefix = '' if module in ('scripts', 'tests--scripts') else module + '/'
        counts = defaultdict(int)
        for classname in re.findall(r'<testcase [^>]*?classname="([^"]+)"', gzip.open(pins[module]).read().decode()):
            parts = classname.split('.')
            path = next((prefix + '/'.join(parts[:k]) + '.py' for k in range(len(parts), 0, -1)
                         if prefix + '/'.join(parts[:k]) + '.py' in sources), None)
            counts[path] += 1
        hit = 0
        for test_file, n in counts.items():
            starts, d = [test_file], os.path.dirname(test_file)
            while True:
                c = f'{d}/conftest.py' if d else 'conftest.py'
                if c in sources:
                    starts.append(c)
                if not d:
                    break
                d = os.path.dirname(d)
            seen, queue = set(starts), deque(starts)
            while queue:
                for dep in graph.deps(queue.popleft()):
                    if dep not in seen:
                        seen.add(dep)
                        queue.append(dep)
            if seen & owners:
                hit += n
        total += sum(counts.values())
        blocked += hit
        if module != 'fused-memory':
            total_x += sum(counts.values())
            blocked_x += hit
        print(f'   {module}: {hit}/{sum(counts.values())}')
    print(f'3. blocked at load after A7, per-owner, any-import closure: {blocked}/{total} = {100 * blocked / total:.1f}%;'
          f' without fused-memory {blocked_x}/{total_x} = {100 * blocked_x / total_x:.1f}%')


if __name__ == '__main__':
    headline_cpu()
    for module in ('sampler', 'escalation', 'shared', 'orchestrator'):
        headline_agreement(module)
    headline_blocking()
