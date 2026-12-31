"""What a component holds, read from its code, checked against its INV-15 register.

A register (``orchestrator/src/orchestrator/restart_register.py``) must have
one entry for each name its component holds: attributes its classes assign on
``self`` or ``cls``, mutables bound in a class body, module-level mutables,
and the fields of the dataclasses its :class:`StateScope` names.
:func:`register_gaps` finds where the two disagree.  The guards are
``test_merge_lane_restart_state.py``, ``test_scheduler_restart_state.py`` and
``test_harness_restart_state.py``.
"""
from __future__ import annotations

import ast
import enum
import functools
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

from _tree_scan import ORCHESTRATOR_SRC_DIR, REPO_ROOT, ParsedModule, TreeAnalysis, python_files
from shared.governed_exceptions import Debt, GovernedList, Policy, TaskRef, TicketRef

from orchestrator.restart_register import (
    Dropped,
    Entries,
    Owner,
    OwnerTask,
    OwnerTicket,
    RestartTest,
    StateName,
    restart_tests,
)

MUTABLE_FACTORIES = frozenset({
    'list', 'dict', 'set', 'bytearray', 'defaultdict', 'deque', 'Counter', 'OrderedDict',
    'WeakKeyDictionary', 'WeakValueDictionary', 'WeakSet',
})
MUTABLE_DISPLAYS = (ast.Dict, ast.List, ast.Set, ast.DictComp, ast.ListComp, ast.SetComp)
FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)


def is_mutable_value(value: ast.expr) -> bool:
    return isinstance(value, MUTABLE_DISPLAYS) or callee_name(value) in MUTABLE_FACTORIES


@dataclass(frozen=True)
class StateScope:
    """Which names a register covers: every name in its *files* and under its *directories*, and of other files
    only the attributes of *classes_alone* and the annotated fields of *dataclass_fields_of*, each a (path, class).
    """

    directories: tuple[str, ...] = ()
    files: frozenset[str] = frozenset()
    classes_alone: frozenset[tuple[str, str]] = frozenset()
    dataclass_fields_of: frozenset[tuple[str, str]] = frozenset()

    def covers_whole(self, path: str) -> bool:
        return path in self.files or path.startswith(self.directories)


@dataclass(frozen=True)
class FileStateFacts:
    """What one file holds, before scoping: (owner, name) pairs and module-level binding names."""

    path: str
    class_attributes: tuple[tuple[str, str], ...] = ()
    stateful_classes: frozenset[str] = frozenset()
    module_mutables: tuple[str, ...] = ()
    module_calls: tuple[tuple[str, str], ...] = ()
    rebound_globals: tuple[str, ...] = ()
    dataclass_fields: tuple[tuple[str, str], ...] = ()


def target_leaves(target: ast.expr) -> Iterator[ast.expr]:
    if isinstance(target, ast.Tuple | ast.List):
        for element in target.elts:
            yield from target_leaves(element)
    else:
        yield target


def is_class_var(annotation: ast.expr) -> bool:
    head = annotation.value if isinstance(annotation, ast.Subscript) else annotation
    return (isinstance(head, ast.Name) and head.id == 'ClassVar') or (
        isinstance(head, ast.Attribute) and head.attr == 'ClassVar'
    )


def class_body_mutables(body: list[ast.stmt]) -> Iterator[str]:
    """Names a class body binds to a mutable display or factory call: state every instance shares."""
    for statement in body:
        if isinstance(statement, ast.Assign):
            targets, value = statement.targets, statement.value
        elif isinstance(statement, ast.AnnAssign) and statement.value is not None:
            targets, value = [statement.target], statement.value
        else:
            continue
        if is_mutable_value(value):
            yield from (leaf.id for target in targets for leaf in target_leaves(target) if isinstance(leaf, ast.Name))


class ClassStateReader(ast.NodeVisitor):
    """Assignments on ``self``/``cls`` and class-body mutables by innermost enclosing class, annotated class-body fields, and ``global`` names."""

    def __init__(self) -> None:
        self.classes: list[str] = []
        self.attributes: set[tuple[str, str]] = set()
        self.fields: list[tuple[str, str]] = []
        self.global_names: set[str] = set()

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self.classes.append(node.name)
        owner = '.'.join(self.classes)
        self.attributes.update((owner, name) for name in class_body_mutables(node.body))
        self.fields.extend(
            (owner, statement.target.id)
            for statement in node.body
            if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name)
            and not is_class_var(statement.annotation)
        )
        self.generic_visit(node)
        self.classes.pop()

    def visit_Assign(self, node: ast.Assign) -> None:
        for target in node.targets:
            self.record(target)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        self.record(node.target)
        self.generic_visit(node)

    def visit_AugAssign(self, node: ast.AugAssign) -> None:
        self.record(node.target)
        self.generic_visit(node)

    def visit_Global(self, node: ast.Global) -> None:
        self.global_names.update(node.names)

    def record(self, target: ast.expr) -> None:
        if not self.classes:
            return
        owner = '.'.join(self.classes)
        self.attributes.update(
            (owner, leaf.attr)
            for leaf in target_leaves(target)
            if isinstance(leaf, ast.Attribute) and isinstance(leaf.value, ast.Name) and leaf.value.id in ('self', 'cls')
        )


def module_statements(body: list[ast.stmt]) -> Iterator[ast.stmt]:
    """*body*'s statements, descending into top-level ``if``/``try``/``with`` blocks."""
    for statement in body:
        if isinstance(statement, ast.If):
            yield from module_statements([*statement.body, *statement.orelse])
        elif isinstance(statement, ast.Try | ast.TryStar):
            handled = [line for handler in statement.handlers for line in handler.body]
            yield from module_statements([*statement.body, *handled, *statement.orelse, *statement.finalbody])
        elif isinstance(statement, ast.With):
            yield from module_statements(statement.body)
        else:
            yield statement


def is_dunder(name: str) -> bool:
    return name.startswith('__') and name.endswith('__')


def module_bindings(tree: ast.Module) -> Iterator[tuple[str, ast.expr]]:
    for statement in module_statements(tree.body):
        if isinstance(statement, ast.Assign):
            targets, value = statement.targets, statement.value
        elif isinstance(statement, ast.AnnAssign) and statement.value is not None:
            targets, value = [statement.target], statement.value
        else:
            continue
        for leaf in (leaf for target in targets for leaf in target_leaves(target)):
            if isinstance(leaf, ast.Name) and not is_dunder(leaf.id):
                yield leaf.id, value


def callee_name(value: ast.expr) -> str | None:
    if not isinstance(value, ast.Call):
        return None
    callee = value.func
    if isinstance(callee, ast.Name):
        return callee.id
    return callee.attr if isinstance(callee, ast.Attribute) else None


def facts_of_source(path: str, source: str) -> FileStateFacts:
    """Every name *source* holds, unscoped; *path* is repo-relative."""
    return facts_of_tree(path, ast.parse(source))


def facts_of_tree(path: str, tree: ast.Module) -> FileStateFacts:
    reader = ClassStateReader()
    reader.visit(tree)
    bindings = tuple(module_bindings(tree))
    return FileStateFacts(
        path=path,
        class_attributes=tuple(sorted(reader.attributes)),
        stateful_classes=frozenset(owner.rsplit('.', 1)[-1] for owner, _ in reader.attributes),
        module_mutables=tuple(name for name, value in bindings if is_mutable_value(value)),
        module_calls=tuple((name, callee) for name, value in bindings if (callee := callee_name(value)) is not None),
        rebound_globals=tuple(sorted(name for name in reader.global_names if not is_dunder(name))),
        dataclass_fields=tuple(reader.fields),
    )


def class_names_in(facts: FileStateFacts, scope: StateScope) -> Iterator[StateName]:
    whole_file = scope.covers_whole(facts.path)
    for owner, name in facts.class_attributes:
        if whole_file or (facts.path, owner) in scope.classes_alone:
            yield StateName(facts.path, owner, name)
    for owner, name in facts.dataclass_fields:
        if (facts.path, owner) in scope.dataclass_fields_of:
            yield StateName(facts.path, owner, name)


def module_names_in(facts: FileStateFacts, scope: StateScope, stateful: frozenset[str]) -> Iterator[StateName]:
    if not scope.covers_whole(facts.path):
        return
    instances = tuple(name for name, callee in facts.module_calls if callee in stateful)
    for name in (*facts.module_mutables, *facts.rebound_globals, *instances):
        yield StateName(facts.path, None, name)


def found_state(facts: Iterable[FileStateFacts], scope: StateScope) -> frozenset[StateName]:
    """The names *scope* covers across *facts*; an instance counts when its class assigns on self anywhere in *facts*."""
    every = tuple(facts)
    stateful = frozenset(name for file_facts in every for name in file_facts.stateful_classes)
    return frozenset(
        name
        for file_facts in every
        for name in (*class_names_in(file_facts, scope), *module_names_in(file_facts, scope, stateful))
    )


class GapKind(enum.Enum):
    UNDECLARED = 'undeclared'
    STALE = 'stale'
    DUPLICATE = 'duplicate'
    MISSING_RESTART_TEST = 'missing restart test'


@dataclass(frozen=True)
class RegisterGap:
    kind: GapKind
    key: str
    detail: str

    def render(self) -> str:
        return f'{self.kind.value}: {self.key}: {self.detail}'


def undeclared_detail(register: str) -> str:
    """What to do about a name with no entry in the register at repo-relative path *register*."""
    return f'add an entry to {register} valued restored, rebuilt, dropped or not scheduling state'


def restart_test_ids_in(source: str) -> frozenset[str]:
    """``test_name`` and ``TestClass::test_name`` for every test function *source* defines at module or class level."""
    tree = ast.parse(source)
    ids = {node.name for node in tree.body if isinstance(node, FUNCTIONS) and node.name.startswith('test_')}
    ids.update(
        f'{node.name}::{method.name}'
        for node in tree.body if isinstance(node, ast.ClassDef)
        for method in node.body if isinstance(method, FUNCTIONS) and method.name.startswith('test_')
    )
    return frozenset(ids)


def restart_test_exists(test: RestartTest, repo_root: Path, seen: dict[str, frozenset[str]]) -> bool:
    if test.path not in seen:
        file = repo_root / test.path
        seen[test.path] = restart_test_ids_in(file.read_text(encoding='utf-8')) if file.is_file() else frozenset()
    return test.test in seen[test.path]


def restart_test_gaps(entries: Entries, repo_root: Path) -> Iterator[RegisterGap]:
    seen: dict[str, frozenset[str]] = {}
    for key, test in restart_tests(entries).items():
        if not restart_test_exists(test, repo_root, seen):
            yield RegisterGap(GapKind.MISSING_RESTART_TEST, key, f'its restart test {test.path}::{test.test} does not exist')


def register_gaps(
    found: frozenset[StateName], entries: Entries, *, register: str, repo_root: Path,
) -> tuple[RegisterGap, ...]:
    """Where the *entries* of the register at *register* and the *found* names disagree, and every restored or rebuilt
    entry whose restart test is absent under *repo_root*.
    """
    counts = Counter(name for name, _ in entries)
    gaps = (
        *(RegisterGap(GapKind.UNDECLARED, name.key, undeclared_detail(register)) for name in found - counts.keys()),
        *(RegisterGap(GapKind.STALE, name.key, 'the code no longer holds it; remove the entry') for name in counts.keys() - found),
        *(RegisterGap(GapKind.DUPLICATE, name.key, f'entered {n} times') for name, n in counts.items() if n > 1),
        *restart_test_gaps(entries, repo_root),
    )
    return tuple(sorted(gaps, key=lambda gap: (gap.kind.value, gap.key)))


def state_facts(module: ParsedModule) -> FileStateFacts:
    return facts_of_tree(module.path.relative_to(REPO_ROOT).as_posix(), module.tree)


STATE_FACTS = TreeAnalysis(
    name='restart_register_state',
    files=functools.partial(python_files, ORCHESTRATOR_SRC_DIR, REPO_ROOT / 'shared' / 'src' / 'shared'),
    extract=state_facts,
)
"""The facts of every orchestrator and shared source file, unscoped: each guard declares this one object, and its scope applies in :func:`found_state`."""


def of_kind(gaps: tuple[RegisterGap, ...], kind: GapKind) -> tuple[RegisterGap, ...]:
    return tuple(gap for gap in gaps if gap.kind is kind)


def by_file(gaps: Iterable[RegisterGap]) -> str:
    files: dict[str, list[str]] = {}
    for gap in gaps:
        path, symbol = gap.key.split('::', 1)
        files.setdefault(path, []).append(symbol)
    return '\n'.join(f'{path}:\n  ' + '\n  '.join(symbols) for path, symbols in sorted(files.items()))


def declared_disposition(owner: Owner) -> Debt | Policy:
    """The INV-12 disposition that states the same owner as *owner*."""
    if isinstance(owner, OwnerTask):
        return Debt(TaskRef(owner.id))
    if isinstance(owner, OwnerTicket):
        return Debt(TicketRef(owner.id))
    return Policy(owner.id)


def owner_disagreements(dropped: Mapping[str, Dropped], declared: GovernedList) -> tuple[str, ...]:
    """The dropped keys whose register owner differs from their declared disposition."""
    return tuple(sorted(
        key for key, entry in dropped.items() if declared.disposition_for(key) != declared_disposition(entry.owner)
    ))
