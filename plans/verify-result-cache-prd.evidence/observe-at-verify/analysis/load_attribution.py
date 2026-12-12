"""SCRATCH (observe pilot, Part 2): share of tests blocked at load when each refused
collection-time access is charged to the first-party file whose top-level code made it
(owners.json), against today's rule (one refused access blocks every test of the process).

Population: the production junit files the replay simulation pinned (sim/junit_pins.json,
merge verify of 2026-12-06): every test case, its file and its time.
Closure: fn/closure.py ImportGraph over fn/py_sources.json (tree 306f607ec7), of the test
file plus each conftest.py from the repository root down to the test file's directory.
Writes load_attribution.json; prints the tables."""
import gzip
import json
import os
import re
import sys
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict

sys.path.insert(0, '<scratch>/fn')
from closure import ImportGraph

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCES = json.load(open('<scratch>/fn/py_sources.json'))
PINS = json.load(open('<scratch>/sim/junit_pins.json'))
OWNERS = json.load(open(os.path.join(HERE, 'owners.json')))
# test-path prefix of each module's pytest rootdir (classname 'tests.x' -> '<prefix>tests/x.py')
PREFIX = {m: f'{m}/' for m in ('client-feed', 'cockpit', 'dashboard', 'escalation', 'fused-memory',
                                'orchestrator', 'sampler', 'shared')}
PREFIX['scripts'] = ''
PREFIX['tests--scripts'] = ''

PLATFORM = ('/etc/mime.types', '/etc/os-release')
OUT_NAME = 'load_attribution.json'
TOOL_CACHES = ('__pycache__', '.pytest_cache', '.ruff_cache', '.hypothesis')


def reclassify(reason):
    """A7.3 applied to today's reason text: 'refused', 'keyed', 'ignored', 'gone', or
    'unmapped:<why>' (kept refused in the figures)."""
    m = re.match(r"read \S+: (?:listing of repository directory|read of untracked repository path) '([^']*)'", reason)
    if m:
        rel = m.group(1)
        if rel == '.':
            return 'keyed'  # the top directory, keyed by names
        if rel.split('/')[0] in ('graphiti', 'mem0'):
            return 'keyed'  # below a submodule, keyed by the pinned commit
        if any(part in TOOL_CACHES for part in rel.split('/')):
            return 'ignored'
        if rel.split('/')[0] in ('.df-verify-cache-record', '.df-verify-cache-audit'):
            return 'gone'  # the lanes' own directories move outside the tree
        return 'unmapped:untracked repository path'
    m = re.match(r'read (\S+): \S+ lies in outside', reason)
    if m:
        path = m.group(1)
        if path in PLATFORM:
            return 'ignored'
        if not os.path.lexists(path):
            return 'ignored'  # a probe that finds nothing outside the repository (existence checked 2026-12-08)
        if path.startswith('<main-checkout>/'):
            return 'refused'  # the production checkout's file
        if path == '~/.local/bin/uv':
            return 'unmapped:uv binary on PATH (toolchain or file of the user?)'
        if path == '~':
            return 'unmapped:the home directory itself (pass-through or file of the user?)'
        if path.startswith('~/'):
            return 'refused'  # a file of the user
        return 'unmapped:outside path with no A7.3 row'
    if reason.startswith('connect '):
        return 'refused'
    if reason.startswith('subprocess '):
        return 'unmapped:subprocess (decided by the child trace of A7.4, not by reason text)'
    return 'unmapped:no rule'


def junit_population(module):
    root = ET.parse(gzip.open(PINS[module])).getroot()
    tests = []
    for case in root.iter('testcase'):
        parts = case.get('classname').split('.')
        path = None
        for cut in range(len(parts), 0, -1):
            candidate = PREFIX[module] + '/'.join(parts[:cut]) + '.py'
            if candidate in SOURCES:
                path = candidate
                break
        tests.append((path, float(case.get('time') or 0.0)))
    return tests


def conftest_chain(test_file):
    chain, directory = [], os.path.dirname(test_file)
    while True:
        candidate = f'{directory}/conftest.py' if directory else 'conftest.py'
        if candidate in SOURCES:
            chain.append(candidate)
        if not directory:
            return chain
        directory = os.path.dirname(directory)


def main():
    graph = ImportGraph(SOURCES)
    graph.closure_bits()
    paths = graph.paths

    def files_of(bits):
        out, i = set(), 0
        while bits:
            if bits & 1:
                out.add(paths[i])
            bits >>= 1
            i += 1
        return out

    report = {}
    for module, rows in OWNERS.items():
        population = junit_population(module)
        unmapped_files = sum(1 for p, _ in population if p is None)
        per_file = defaultdict(lambda: [0, 0.0])
        for path, seconds in population:
            per_file[path][0] += 1
            per_file[path][1] += seconds
        closure_of = {}
        for test_file in per_file:
            if test_file is None:
                continue
            bits = 0
            for f in [test_file, *conftest_chain(test_file)]:
                bits |= graph.closure.get(f, 0)
            closure_of[test_file] = files_of(bits)
        total_files = len(per_file)
        total_tests = len(population)
        total_time = sum(s for _, s in population)
        result = {'test_files': total_files, 'tests': total_tests, 'test_seconds': round(total_time, 1),
                  'tests_with_unplaced_file': unmapped_files}
        for variant in ('today', 'a7', 'a7_subprocess_keyed'):
            def refused(reason):
                if variant == 'today':
                    return True
                verdict = reclassify(reason)
                if verdict == 'refused':
                    return True
                if verdict.startswith('unmapped:'):
                    return not (variant == 'a7_subprocess_keyed' and 'subprocess' in verdict)
                return False
            live = [r for r in rows if refused(r['reason'])]
            owners = {r['owner'] for r in live if r['owner']}
            unowned = [r for r in live if not r['owner']]
            blocked_files = {f for f, closure in closure_of.items() if closure & owners}
            blocked_tests = sum(per_file[f][0] for f in blocked_files)
            blocked_time = sum(per_file[f][1] for f in blocked_files)
            blocks_by_owner = Counter()
            for owner in owners:
                blocks_by_owner[owner] = sum(per_file[f][0] for f, c in closure_of.items() if owner in c)
            result[variant] = {
                'refused_entries': len(live), 'owning_files': len(owners), 'unowned_entries': len(unowned),
                'unowned_reasons': sorted({r['reason'][:160] for r in unowned}),
                'process_rule_blocks_all': bool(live),
                'blocked_test_files': len(blocked_files), 'blocked_tests': blocked_tests,
                'blocked_seconds': round(blocked_time, 1),
                'owners_by_tests_blocked': blocks_by_owner.most_common(),
            }
        report[module] = result
    unmapped = Counter()
    for module, rows in OWNERS.items():
        for r in rows:
            v = reclassify(r['reason'])
            if v.startswith('unmapped:'):
                unmapped[(v, re.sub(r'~/\.cache/<scratch-name>/clone', '<R>', r['reason'])[:140])] += 1
    report['_unmapped_reasons'] = [[v, reason, n] for (v, reason), n in sorted(unmapped.items())]
    json.dump(report, open(os.path.join(HERE, OUT_NAME), 'w'), indent=1)
    for module, r in report.items():
        if module.startswith('_'):
            continue
        print(f"{module:15} files {r['test_files']:5} tests {r['tests']:6} s {r['test_seconds']:8}")
        for variant in ('today', 'a7', 'a7_subprocess_keyed'):
            v = r[variant]
            print(f"   {variant:20} owners {v['owning_files']:3} unowned {v['unowned_entries']:2} "
                  f"procrule_all {v['process_rule_blocks_all']!s:5} blocked files {v['blocked_test_files']:5} "
                  f"tests {v['blocked_tests']:6} ({100*v['blocked_tests']/r['tests']:.1f}%) "
                  f"time {100*v['blocked_seconds']/max(r['test_seconds'],1e-9):.1f}%")


if __name__ == '__main__':
    main()
