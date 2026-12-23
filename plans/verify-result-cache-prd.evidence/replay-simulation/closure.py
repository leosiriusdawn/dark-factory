"""Static first-party import closure over the recording tree (306f607ec7).

Resolution (documented in the deliverable):
- absolute `import a.b` / `from a.b import c`: tried against, in order,
  (for files outside any `<member>/src/`) the importing file's directory and
  each ancestor up to the repo root, then every `<member>/src`, the repo root,
  and the pyright extraPaths helper dirs. First base where the module file
  exists wins. Parent packages' `__init__.py` under that base are included;
  `from a.b import c` also adds `a/b/c(.py|/__init__.py)` when it exists.
- relative imports: resolved against the importing file's package dir, up
  level-1 dirs.
- importlib.import_module / __import__ / pytest.importorskip with a literal
  first arg (import_module's literal `package=` honoured for relative names);
  `pytest_plugins` literal str/list/tuple.
- every import node anywhere in the file counts (function-local, TYPE_CHECKING).
- unresolved and counted: import_module/__import__ with non-literal args,
  spec_from_file_location, SourceFileLoader, runpy.run_path/run_module, exec.
"""
import ast
import posixpath

MEMBERS = ('client-feed', 'cockpit', 'dashboard', 'escalation', 'fused-memory', 'orchestrator', 'sampler', 'shared')
EXTRA = ('scripts', 'scripts/local-model-serving', 'orchestrator/tests/cross_suite_helpers', 'shared/tests/cross_suite_helpers')
ROOTS = tuple(f'{m}/src' for m in MEMBERS) + ('',) + EXTRA
DYNAMIC_NAMES = {'spec_from_file_location', 'SourceFileLoader', 'run_path', 'run_module', 'exec'}


def _join(base, rel):
    return posixpath.join(base, rel) if base else rel


class ImportGraph:
    def __init__(self, sources):
        self.sources = sources
        self.files = set(sources)
        self.edges = {}
        self.dynamic_unresolved = {}
        self.unresolved_names = {}

    def _module_files(self, base, dotted):
        parts = dotted.split('.')
        path = _join(base, '/'.join(parts))
        if f'{path}.py' in self.files:
            target = f'{path}.py'
        elif f'{path}/__init__.py' in self.files:
            target = f'{path}/__init__.py'
        else:
            return None
        out = [target]
        for i in range(1, len(parts)):
            init = _join(base, '/'.join(parts[:i])) + '/__init__.py'
            if init in self.files:
                out.append(init)
        return out

    def _bases(self, path):
        if any(path.startswith(f'{m}/src/') for m in MEMBERS):
            return ROOTS
        chain, d = [], posixpath.dirname(path)
        while d:
            chain.append(d)
            d = posixpath.dirname(d)
        return tuple(chain) + ROOTS

    def _absolute(self, path, dotted, names=()):
        for base in self._bases(path):
            found = self._module_files(base, dotted)
            if found:
                for n in names:
                    sub = self._module_files(base, f'{dotted}.{n}')
                    if sub:
                        found += sub
                return found
        return None

    def _relative(self, path, level, module, names):
        base = posixpath.dirname(path)
        for _ in range(level - 1):
            base = posixpath.dirname(base)
        out = []
        init = _join(base, '__init__.py')
        if init in self.files:
            out.append(init)
        if module:
            found = self._module_files(base, module)
            if not found:
                return out or None
            out += found
            prefix = module + '.'
        else:
            prefix = ''
        for n in names:
            sub = self._module_files(base, prefix + n)
            if sub:
                out += sub
        return out

    def deps(self, path):
        if path in self.edges:
            return self.edges[path]
        out, dyn, unres = set(), 0, []
        try:
            tree = ast.parse(self.sources[path])
        except (SyntaxError, ValueError):
            self.edges[path] = out
            self.dynamic_unresolved[path] = 0
            return out

        def add_abs(name, names=()):
            r = self._absolute(path, name, names)
            if r:
                out.update(r)
            else:
                unres.append(name)

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for a in node.names:
                    add_abs(a.name)
            elif isinstance(node, ast.ImportFrom):
                names = [a.name for a in node.names if a.name != '*']
                if node.level:
                    r = self._relative(path, node.level, node.module, names)
                    if r:
                        out.update(r)
                    else:
                        unres.append('.' * node.level + (node.module or ''))
                else:
                    add_abs(node.module, names)
            elif isinstance(node, ast.Call):
                fn = node.func
                fname = fn.attr if isinstance(fn, ast.Attribute) else fn.id if isinstance(fn, ast.Name) else None
                if fname in ('import_module', '__import__', 'importorskip'):
                    arg = node.args[0] if node.args else None
                    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                        name = arg.value
                        if name.startswith('.'):
                            pkg = next((k.value.value for k in node.keywords if k.arg == 'package' and isinstance(k.value, ast.Constant)), None)
                            if pkg is None and len(node.args) > 1 and isinstance(node.args[1], ast.Constant):
                                pkg = node.args[1].value
                            if isinstance(pkg, str):
                                stripped = name.lstrip('.')
                                up = pkg.split('.')[: len(pkg.split('.')) - (len(name) - len(stripped) - 1)]
                                add_abs('.'.join([*up, stripped]) if stripped else '.'.join(up))
                            else:
                                dyn += 1
                        else:
                            add_abs(name)
                    else:
                        dyn += 1
                elif fname in DYNAMIC_NAMES:
                    dyn += 1
            elif isinstance(node, ast.Assign):
                if any(isinstance(t, ast.Name) and t.id == 'pytest_plugins' for t in node.targets):
                    vals = node.value.elts if isinstance(node.value, (ast.List, ast.Tuple)) else [node.value]
                    for v in vals:
                        if isinstance(v, ast.Constant) and isinstance(v.value, str):
                            add_abs(v.value)
                        else:
                            dyn += 1
        out.discard(path)
        self.edges[path] = out
        self.dynamic_unresolved[path] = dyn
        self.unresolved_names[path] = unres
        return out

    def closure_bits(self):
        """Per-file transitive closure as int bitsets (self included), via iterative Tarjan."""
        index_of = {p: i for i, p in enumerate(sorted(self.files))}
        self.index_of = index_of
        self.paths = sorted(self.files)
        closure = {}
        idx, low, on_stack, stack, counter = {}, {}, set(), [], [0]
        for root in self.paths:
            if root in idx:
                continue
            work = [(root, iter(sorted(self.deps(root))))]
            idx[root] = low[root] = counter[0]
            counter[0] += 1
            stack.append(root)
            on_stack.add(root)
            while work:
                v, it = work[-1]
                pushed = False
                for w in it:
                    if w not in idx:
                        idx[w] = low[w] = counter[0]
                        counter[0] += 1
                        stack.append(w)
                        on_stack.add(w)
                        work.append((w, iter(sorted(self.deps(w)))))
                        pushed = True
                        break
                    if w in on_stack:
                        low[v] = min(low[v], idx[w])
                if pushed:
                    continue
                work.pop()
                if work:
                    low[work[-1][0]] = min(low[work[-1][0]], low[v])
                if low[v] == idx[v]:
                    comp = []
                    while True:
                        w = stack.pop()
                        on_stack.discard(w)
                        comp.append(w)
                        if w == v:
                            break
                    bits = 0
                    for w in comp:
                        bits |= 1 << index_of[w]
                    for w in comp:
                        for d in self.deps(w):
                            if d not in comp:
                                bits |= closure[d]
                    for w in comp:
                        closure[w] = bits
        self.closure = closure
        return closure
