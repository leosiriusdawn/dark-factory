"""What one Python source exposes to the function- and name-level keys.

Functions are identified by qualified name (classes and enclosing functions,
dot-joined; a repeat of the same name under the same parent gets '#k') and
keyed by ast.dump without positions. Top-level statements are classified as
definitions (def/class/name assignment/type alias), imports, a docstring, or
'side' (everything else, including attribute or subscript assignment and
`from x import *`), and keyed by ast.dump of their import-surface form
(orchestrator/src/orchestrator/verify_cache/keys.py::_ImportSurface: every
function body cut to its docstring or `pass`)."""
import ast
import copy
import hashlib
from collections import Counter
from dataclasses import dataclass, field

from orchestrator.verify_cache.keys import _ImportSurface, import_print

FUNCS = (ast.FunctionDef, ast.AsyncFunctionDef)


def node_hash(node):
    return hashlib.sha1(ast.dump(node, include_attributes=False).encode()).hexdigest()[:16]


def enumerate_functions(tree):
    found = []

    def rec(node, stack):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, FUNCS):
                q = [*stack, child.name]
                found.append(('.'.join(q), child, stack))
                rec(child, q)
            elif isinstance(child, ast.ClassDef):
                rec(child, [*stack, child.name])
            else:
                rec(child, stack)

    rec(tree, [])
    seen, out = Counter(), {}
    for q, node, _stack in found:
        key = f'{q}#{seen[q]}' if seen[q] else q
        seen[q] += 1
        out[key] = node
    return out


def _target_names(t, acc):
    if isinstance(t, ast.Name):
        acc.add(t.id)
        return True
    if isinstance(t, (ast.Tuple, ast.List)):
        return all(_target_names(e, acc) for e in t.elts)
    if isinstance(t, ast.Starred):
        return _target_names(t.value, acc)
    return False


def classify(stmt):
    """(kind, names): kind in def | imp | doc | side."""
    if isinstance(stmt, (*FUNCS, ast.ClassDef)):
        return 'def', frozenset({stmt.name})
    if isinstance(stmt, ast.Import):
        return 'imp', frozenset(a.asname or a.name.split('.')[0] for a in stmt.names)
    if isinstance(stmt, ast.ImportFrom):
        if any(a.name == '*' for a in stmt.names):
            return 'side', frozenset()
        return 'imp', frozenset(a.asname or a.name for a in stmt.names)
    if isinstance(stmt, ast.Assign):
        acc = set()
        if all(_target_names(t, acc) for t in stmt.targets):
            return 'def', frozenset(acc)
        return 'side', frozenset()
    if isinstance(stmt, (ast.AnnAssign, ast.AugAssign)):
        if isinstance(stmt.target, ast.Name):
            return 'def', frozenset({stmt.target.id})
        return 'side', frozenset()
    if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, str):
        return 'doc', frozenset()
    if hasattr(ast, 'TypeAlias') and isinstance(stmt, ast.TypeAlias):
        return 'def', frozenset({stmt.name.id})
    return 'side', frozenset()


def name_loads(node):
    return {n.id for n in ast.walk(node) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}


def free_names(fn):
    """Global names a function refers to: Name loads not bound anywhere in its
    scope (nested scopes merged), plus names it declares `global`; and every
    attribute chain rooted at such a name, as a tuple (root, attr, ...)."""
    bound, loads, gdecl, chains = set(), set(), set(), set()
    for n in ast.walk(fn):
        if isinstance(n, (*FUNCS, ast.Lambda)):
            a = n.args
            for arg in (*a.posonlyargs, *a.args, *a.kwonlyargs, a.vararg, a.kwarg):
                if arg is not None:
                    bound.add(arg.arg)
            if n is not fn and isinstance(n, FUNCS):
                bound.add(n.name)
        elif isinstance(n, ast.ClassDef):
            bound.add(n.name)
        elif isinstance(n, ast.Name):
            (loads if isinstance(n.ctx, ast.Load) else bound).add(n.id)
        elif isinstance(n, (ast.Import, ast.ImportFrom)):
            for a in n.names:
                if a.name != '*':
                    bound.add(a.asname or a.name.split('.')[0])
        elif isinstance(n, (ast.Global, ast.Nonlocal)):
            if isinstance(n, ast.Global):
                gdecl.update(n.names)
        elif isinstance(n, ast.ExceptHandler) and n.name:
            bound.add(n.name)
        elif isinstance(n, (ast.MatchAs, ast.MatchStar)) and n.name:
            bound.add(n.name)
        elif isinstance(n, ast.Attribute):
            parts, v = [n.attr], n.value
            while isinstance(v, ast.Attribute):
                parts.append(v.attr)
                v = v.value
            if isinstance(v, ast.Name):
                chains.add((v.id, *reversed(parts)))
    free = {x for x in loads if x not in bound or x in gdecl} | gdecl
    return free, {c for c in chains if c[0] in free}


@dataclass
class Model:
    ok: bool
    ip: str
    funcs: dict = field(default_factory=dict)        # qual -> hash
    names: dict = field(default_factory=dict)        # top-level name -> tuple of defining statement surface hashes
    side: tuple = ()                                 # surface hashes of side statements, in order
    # recording-tree only:
    fnodes: dict = field(default_factory=dict)       # qual -> FunctionDef node
    stmts: list = field(default_factory=list)        # [(kind, names, hash, refs, node)]
    line_func: list = field(default_factory=list)    # line -> qual or None
    line_stmt: list = field(default_factory=list)    # line -> top-level statement index or None
    func_stmt: dict = field(default_factory=dict)    # qual -> index of enclosing top-level statement


def build(source: bytes, detail=False):
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return Model(ok=False, ip=import_print(source))
    fns = enumerate_functions(tree)
    m = Model(ok=True, ip='', funcs={q: node_hash(n) for q, n in fns.items()})
    if detail:
        m.fnodes = {q: copy.deepcopy(n) for q, n in fns.items()}
        line_index(m, tree, fns)
    tree = _ImportSurface().visit(tree)
    m.ip = hashlib.sha256(ast.dump(tree, annotate_fields=True, include_attributes=False).encode()).hexdigest()
    names, side, stmts = {}, [], []
    for s in tree.body:
        kind, nm = classify(s)
        h = node_hash(s)
        if kind == 'side':
            side.append(h)
        for x in nm:
            names.setdefault(x, []).append(h)
        if detail:
            stmts.append((kind, nm, h, frozenset(name_loads(s)), s))
    m.names = {k: tuple(v) for k, v in names.items()}
    m.side = tuple(side)
    m.stmts = stmts
    return m


def line_index(m, tree, fns):
    nlines = max(((getattr(n, 'end_lineno', 0) or 0) for n in ast.walk(tree)), default=0)
    lf = [None] * (nlines + 2)
    for q, n in sorted(fns.items(), key=lambda kv: kv[1].body[0].lineno):
        for ln in range(n.body[0].lineno, n.end_lineno + 1):
            lf[ln] = q
    ls = [None] * (nlines + 2)
    for i, s in enumerate(tree.body):
        start = min([s.lineno, *(d.lineno for d in getattr(s, 'decorator_list', []))])
        for ln in range(start, s.end_lineno + 1):
            ls[ln] = i
    m.line_func, m.line_stmt = lf, ls
    for q, n in fns.items():
        m.func_stmt[q] = ls[n.lineno]
