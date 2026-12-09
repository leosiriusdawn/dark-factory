"""AST / coverage counts of the patterns under which F1 or F2 under-key, over
the covered (non-pinned) .py files of every sampled test, at 77417b.
Usage: soundness.py -> soundness.json"""
import ast
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

FN = Path('<scratch>/fn')
sys.path.insert(0, str(FN))
import fn
from srcmodel import FUNCS, enumerate_functions

FIRST_PARTY_ROOTS = {'orchestrator', 'fused_memory', 'escalation', 'shared', 'dashboard', 'client_feed', 'cockpit', 'sampler', 'scripts', 'tests'}
DATACLASS_LIKE = {'dataclass', 'dataclasses', 'attrs', 'define', 'frozen'}
SPECIAL_BASES = {'Enum', 'IntEnum', 'StrEnum', 'Flag', 'NamedTuple', 'TypedDict', 'BaseModel', 'Protocol', 'BaseSettings'}


def dotted_root(e):
    while isinstance(e, (ast.Attribute, ast.Call)):
        e = e.func if isinstance(e, ast.Call) else e.value
    return e.id if isinstance(e, ast.Name) else None


def last_name(e):
    if isinstance(e, ast.Call):
        e = e.func
    if isinstance(e, ast.Attribute):
        return e.attr
    return e.id if isinstance(e, ast.Name) else None


def scan(path, src):
    c = Counter()
    try:
        tree = ast.parse(src)
    except (SyntaxError, ValueError):
        c['unparsed'] += 1
        return c, {}
    top_imported_first_party = set()
    for s in tree.body:
        if isinstance(s, ast.ImportFrom) and any(a.name == '*' for a in s.names):
            c['star_import'] += 1
        if isinstance(s, FUNCS) and s.name == '__getattr__':
            c['module___getattr__'] += 1
    gassigned = defaultdict(set)   # name -> functions assigning it via `global`
    fns = enumerate_functions(tree)
    for q, f in fns.items():
        g = {n for x in ast.walk(f) if isinstance(x, ast.Global) for n in x.names}
        stores = {x.id for x in ast.walk(f) if isinstance(x, ast.Name) and not isinstance(x.ctx, ast.Load)}
        for n in g & stores:
            gassigned[n].add(q)
        for x in ast.walk(f):
            if isinstance(x, (ast.Import, ast.ImportFrom)) and x is not f:
                c['function_local_import_stmt'] += 1
                if isinstance(x, ast.ImportFrom) and (x.level or (x.module or '').split('.')[0] in FIRST_PARTY_ROOTS):
                    c['function_local_first_party_from_import'] += 1
        if f.decorator_list:
            c['decorated_function'] += 1
            if any(last_name(d) not in ('property', 'staticmethod', 'classmethod', 'setter', 'getter', 'deleter', 'abstractmethod',
                                        'override', 'cache', 'lru_cache', 'cached_property', 'wraps', 'fixture', 'contextmanager',
                                        'asynccontextmanager', 'parametrize', 'overload') for d in f.decorator_list):
                c['decorated_function_nonstd_decorator'] += 1
    c['functions'] = len(fns)
    c['module_globals_assigned_in_functions'] = len(gassigned)
    readers = 0
    for q, f in fns.items():
        loads = {x.id for x in ast.walk(f) if isinstance(x, ast.Name) and isinstance(x.ctx, ast.Load)}
        if any(n in loads and q not in qs for n, qs in gassigned.items()):
            readers += 1
    c['functions_reading_a_global_assigned_in_another_function'] = readers
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            nm = last_name(node.func)
            if nm in ('getattr', 'setattr', 'hasattr', 'delattr') and isinstance(node.func, ast.Name) and len(node.args) >= 2:
                if not (isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, str)):
                    c[f'{nm}_nonliteral_name'] += 1
            elif nm in ('globals', 'vars', 'locals') and isinstance(node.func, ast.Name):
                c[f'{nm}_call'] += 1
            elif nm in ('import_module', '__import__', 'exec', 'eval'):
                c[f'{nm}_call'] += 1
        elif isinstance(node, ast.Attribute) and node.attr == '__dict__':
            c['__dict___access'] += 1
        elif isinstance(node, ast.ClassDef):
            c['classes'] += 1
            if node.bases:
                c['classes_with_bases'] += 1
            if node.keywords:
                c['classes_with_metaclass_or_kw'] += 1
            if any(last_name(d) in DATACLASS_LIKE for d in node.decorator_list):
                c['dataclass_like'] += 1
            if any(last_name(b) in SPECIAL_BASES for b in node.bases):
                c['enum_namedtuple_typeddict_model_protocol'] += 1
            cattrs = set()
            for s in node.body:
                if isinstance(s, ast.Assign):
                    cattrs |= {t.id for t in s.targets if isinstance(t, ast.Name)}
                elif isinstance(s, ast.AnnAssign) and isinstance(s.target, ast.Name) and s.value is not None:
                    cattrs.add(s.target.id)
            if cattrs:
                c['classes_with_class_attributes'] += 1
            for s in node.body:
                if isinstance(s, FUNCS):
                    for x in ast.walk(s):
                        if (isinstance(x, ast.Attribute) and isinstance(x.ctx, ast.Load) and isinstance(x.value, ast.Name)
                                and x.value.id in ('self', 'cls') and x.attr in cattrs):
                            c['self_or_cls_read_of_class_attribute'] += 1
            if any(isinstance(s, FUNCS) and s.name == '__init_subclass__' for s in node.body):
                c['__init_subclass__'] += 1
    return c, fns


def main():
    covered, empty_ctx = set(), defaultdict(set)
    per_test_files = []
    for slug in fn.MODULES:
        tests, _ex, empty = fn.load_module(slug)
        for p, ls in empty.items():
            empty_ctx[p] |= ls
        for t in tests:
            files = {p for p in t['covered'] - t['pinned'] if p.endswith('.py')}
            covered |= files
            per_test_files.append((slug, t, files))
    totals, files_with = Counter(), Counter()
    import_time_funcs = defaultdict(set)
    for p in sorted(covered):
        m = fn.rec_model(p)
        src = (fn.REPO / p).read_bytes() if p in fn.DIRTY else fn.GIT.blob(fn.TREE[p])
        c, _fns = scan(p, src)
        totals.update(c)
        for k, v in c.items():
            if v:
                files_with[k] += 1
        if m is not None and m.ok:
            for ln in empty_ctx.get(p, ()):
                q = m.line_func[ln] if ln < len(m.line_func) else None
                if q is not None:
                    import_time_funcs[p].add(q)
    # tests depending on an import-time-executed function their own context never ran
    hit_tests, pairs = 0, 0
    for slug, t, files in per_test_files:
        n = 0
        for p in files:
            m = fn.rec_model(p)
            if m is None or not m.ok:
                continue
            ran = {m.line_func[ln] for ln in t['exe'].get(p, ()) if ln < len(m.line_func)}
            n += len(import_time_funcs.get(p, set()) - ran)
        pairs += n
        hit_tests += n > 0
    out = {'covered_files': len(covered), 'sampled_tests': len(per_test_files), 'totals': dict(totals), 'files_with': dict(files_with),
           'import_time_executed_functions': sum(len(v) for v in import_time_funcs.values()),
           'files_with_import_time_executed_functions': len(import_time_funcs),
           'tests_with_unkeyed_import_time_function': hit_tests, 'test_function_pairs_unkeyed_import_time': pairs,
           'import_time_function_examples': {p: sorted(v)[:5] for p, v in sorted(import_time_funcs.items())[:15]}}
    (FN / 'soundness.json').write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))


if __name__ == '__main__':
    main()
