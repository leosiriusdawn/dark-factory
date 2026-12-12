"""SCRATCH (observe pilot, Part 1 agreement check).

For N randomly chosen tests of a module, compare the function tracer's set (dfobserve
functions-*.json) with the functions coverage saw execute at least one line of in the
test's own per-test context. Coverage lines are mapped to the innermost code object that
holds them (function, lambda, class body, generator expression, or the module), named
by file + CPython-style qualname. A def/decorator/default-argument line belongs to the
enclosing scope, as it executes there. df_verify_cache_plugin.py is excluded on both sides
(its observer wrappers run only in the recording arm).

Usage: agreement.py <module> <cov-run-dir> <fn-run-dir> <n> <seed> <out.json>
  <cov-run-dir>: a B or E run (record_dir file names the coverage data folder)
  <fn-run-dir>:  a C, D or E run (functions/ folder)"""
import ast
import glob
import json
import os
import random
import sys
from collections import Counter

import coverage

CLONE = '<scratch>/clone/'
EXCLUDE = {'df_verify_cache_plugin.py'}
PREFIX = {'scripts': '', 'tests--scripts': ''}


class Scopes(ast.NodeVisitor):
    """line -> (qualname, kind) of the innermost code object whose body holds the line."""

    def __init__(self, nlines):
        self.owner = ['<module>'] * (nlines + 2)
        self.extra = {}  # line -> qualnames of one-line lambdas / generator expressions on it
        self.stack = []

    def _qual(self, name, is_function):
        parts = []
        for frame_name, frame_is_fn in self.stack:
            parts.append(frame_name)
            if frame_is_fn:
                parts.append('<locals>')
        return '.'.join([*parts, name])

    def _mark(self, start, end, qual):
        for line in range(start, end + 1):
            if line < len(self.owner):
                self.owner[line] = qual

    def _function(self, node, name):
        for decorator in getattr(node, 'decorator_list', []):
            self.visit(decorator)
        self.visit(node.args)
        returns = getattr(node, 'returns', None)
        if returns is not None:
            self.visit(returns)
        qual = self._qual(name, True)
        body = node.body if isinstance(node.body, list) else [node.body]
        if (len(body) == 1 and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)):
            # a docstring-only body: CPython reports its one line event at co_firstlineno
            # (the first decorator, else the def line), which the enclosing scope shares
            first = min([node.lineno, *(d.lineno for d in getattr(node, 'decorator_list', []))])
            self.extra.setdefault(first, set()).add(qual)
        self._mark(body[0].lineno, node.end_lineno, qual)
        self.stack.append((name, True))
        for statement in body:
            self.visit(statement)
        self.stack.pop()

    def visit_FunctionDef(self, node):
        self._function(node, node.name)

    visit_AsyncFunctionDef = visit_FunctionDef

    def _inline(self, node, name):
        self.extra.setdefault(node.lineno, set()).add(self._qual(name, True))

    def visit_Lambda(self, node):
        if node.lineno == node.end_lineno:
            self._inline(node, '<lambda>')  # shares its line with the enclosing scope: either explains it
            self.generic_visit(node)
            return
        self._inline(node, '<lambda>')  # its first line is shared with the enclosing scope
        self._function(node, '<lambda>')
        if node.lineno < len(self.owner):
            self.owner[node.lineno] = self._qual_enclosing()

    def _qual_enclosing(self):
        if not self.stack:
            return '<module>'
        name, _is_fn = self.stack[-1]
        self.stack.pop()
        try:
            return self._qual(name, _is_fn) if True else None
        finally:
            self.stack.append((name, _is_fn))

    def visit_GeneratorExp(self, node):
        for line in range(node.lineno, node.end_lineno + 1):
            self.extra.setdefault(line, set()).add(self._qual('<genexpr>', True))
        self.generic_visit(node)

    def visit_ClassDef(self, node):
        for decorator in node.decorator_list:
            self.visit(decorator)
        for base in node.bases:
            self.visit(base)
        qual = self._qual(node.name, False)
        self._mark(node.body[0].lineno, node.end_lineno, qual)
        self.stack.append((node.name, False))
        for statement in node.body:
            self.visit(statement)
        self.stack.pop()


_SCOPES = {}


def scopes(relpath):
    if relpath not in _SCOPES:
        try:
            source = open(CLONE + relpath, encoding='utf-8').read()
            tree = ast.parse(source)
        except (OSError, SyntaxError, ValueError):
            _SCOPES[relpath] = None
        else:
            visitor = Scopes(source.count('\n') + 1)
            visitor.visit(tree)
            _SCOPES[relpath] = (visitor.owner, visitor.extra)
    return _SCOPES[relpath]


def load_functions(run_dir):
    """Per test, its (file, qualname) set; and per (file, qualname), where else it was seen
    (test names, '<before>' or '<after>') and each worker's first and last test."""
    tests, seen_in, edges = {}, {}, set()
    for path in glob.glob(os.path.join(run_dir, 'functions', 'functions-*.json')):
        document = json.load(open(path))
        table = document['functions']
        names = [name for name in document['tests'] if not name.startswith('<')]
        if names:
            edges.update((names[0], names[-1]))
        for name, indexes in document['tests'].items():
            found = tests.setdefault(name, set()) if not name.startswith('<') else set()
            for index in indexes:
                relpath, qualname, _line = table[index]
                if relpath not in EXCLUDE:
                    found.add((relpath, qualname))
                    seen_in.setdefault((relpath, qualname), set()).add(name)
    return tests, seen_in, edges


def load_coverage(run_dir, wanted_contexts):
    record_dir = open(os.path.join(run_dir, 'record_dir')).read().strip()
    out = {context: set() for context in wanted_contexts}
    unmapped = Counter()
    for path in glob.glob(os.path.join(record_dir, 'coverage', '.coverage.*')):
        data = coverage.CoverageData(basename=path)
        data.read()
        for filename in data.measured_files():
            if not filename.startswith(CLONE) or filename.startswith(CLONE + '.venv/'):
                continue
            relpath = filename[len(CLONE):]
            if relpath in EXCLUDE:
                continue
            owner = None
            for line, contexts in data.contexts_by_lineno(filename).items():
                hit = wanted_contexts.intersection(contexts)
                if not hit:
                    continue
                if owner is None:
                    owner, extra = scopes(relpath) or ([], {})
                qual = owner[line] if line < len(owner) else None
                if qual is None:
                    unmapped[relpath] += 1
                    continue
                candidates = frozenset({qual, *extra.get(line, ())})
                for context in hit:
                    out[context].add((relpath, qual, candidates))
    return out, unmapped


def where(seen, edges):
    """Where the tracer run saw a function this test's coverage context holds."""
    if not seen:
        return 'never seen in the tracer run'
    if seen <= {'<before>', '<after>'}:
        return 'only outside every test'
    if all(name in edges or name.startswith('<') for name in seen):
        return 'only in tests first or last on their worker'
    return 'in other tests'


def main():
    module, cov_dir, fn_dir, n, seed, out_path = sys.argv[1:7]
    prefix = PREFIX.get(module, module + '/')
    functions, seen_in, edges = load_functions(fn_dir)
    rng = random.Random(int(seed))
    chosen = sorted(rng.sample(sorted(functions), min(int(n), len(functions))))
    contexts = {prefix + nodeid: nodeid for nodeid in chosen}
    covered, unmapped = load_coverage(cov_dir, set(contexts))
    rows, missing_total = [], 0
    for context, nodeid in sorted(contexts.items()):
        cov = covered[context]
        fn = functions[nodeid]
        missing = sorted({(relpath, qual) for relpath, qual, candidates in cov
                          if not any((relpath, c) in fn for c in candidates)})
        missing_total += bool(missing)
        cov_functions = {(relpath, qual) for relpath, qual, _ in cov}
        rows.append({'test': nodeid, 'coverage_functions': len(cov_functions), 'tracer_functions': len(fn),
                     'missing_from_tracer': [
                         [relpath, qual, where(seen_in.get((relpath, qual), set()), edges),
                          sorted(seen_in.get((relpath, qual), set()))[:3]] for relpath, qual in missing],
                     'test_is_first_or_last_on_its_worker_in_tracer_run': nodeid in edges,
                     'extra_in_tracer': len(fn - cov_functions),
                     'coverage_context_empty': not cov})
    summary = {'module': module, 'cov_run': cov_dir, 'fn_run': fn_dir, 'tests': len(rows),
               'tests_with_missing': missing_total,
               'tests_with_empty_coverage_context': sum(r['coverage_context_empty'] for r in rows),
               'unmapped_lines_by_file': dict(unmapped)}
    json.dump({'summary': summary, 'rows': rows}, open(out_path, 'w'), indent=1)
    print(json.dumps(summary))
    for row in rows:
        if row['missing_from_tracer']:
            print(row['test'], row['test_is_first_or_last_on_its_worker_in_tracer_run'])
            for m in row['missing_from_tracer'][:8]:
                print('    ', m)


if __name__ == '__main__':
    main()
