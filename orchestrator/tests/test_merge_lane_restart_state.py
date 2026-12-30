"""Every piece of merge-lane state has a restart disposition in the register (INV-15).

The register is ``orchestrator/src/orchestrator/merge_lane/restart_state.py``.
This guard reads the lane's code for the names it holds: attributes its
classes assign on ``self`` or ``cls``, mutables bound in a class body,
module-level mutables, the fields of
``MergeRequest`` and the attributes of ``verify_runner.py::HostAllocator``.
A name the code holds with no entry fails, and so does an entry naming
nothing, a name entered twice, and a restored or rebuilt entry whose restart
test does not exist.
"""
from __future__ import annotations

import ast
import dataclasses
import enum
import sys
import textwrap
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

import pytest
from _tree_scan import (
    ORCHESTRATOR_SRC,
    REPO_ROOT,
    TREE_PASS_XDIST_GROUP,
    ParsedModule,
    TreeAnalysis,
    TreePass,
)
from shared.governed_exceptions import (
    Debt,
    GovernedList,
    Policy,
    TaskRef,
    TicketRef,
    governed_exceptions,
)

from orchestrator.merge_lane import restart_state
from orchestrator.merge_lane.restart_state import (
    ByKind,
    Dropped,
    Entries,
    NotSchedulingState,
    Owner,
    OwnerTask,
    OwnerTicket,
    RatificationRow,
    Rebuilt,
    RestartTest,
    Restored,
    StateName,
)

sys.path.insert(0, str(REPO_ROOT / 'scripts'))

import governed_list_agreement

DROPPED_LANE_STATE = governed_exceptions(
    'orchestrator.merge_lane.restart_state.dropped',
    'Merge-lane scheduling state an orchestrator restart drops: each entry is owned by a live task or '
    'ticket that will make it survive, or is dropped by design under a ratification row.',
    sorted(restart_state.dropped()),
    default=Policy('inv12-merge-lane-restart-drops-by-design'),
    default_covers=62,
    dispositions={
        'orchestrator/src/orchestrator/merge_lane/gates.py::_QUEUE_VERIFIED_MAIN_TIPS': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/halt.py::HaltState._lane_halt (main-health hold)': Debt(TaskRef(9176)),
        'orchestrator/src/orchestrator/merge_lane/halt.py::HaltState._lane_halt_owner (main-health hold)': Debt(TaskRef(9176)),
        'orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyCounters._dead_verify_aborts': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyCounters._verify_attempts': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/intake_buffers.py::MergeIntake._redispatch': Debt(TaskRef(10217)),
        'orchestrator/src/orchestrator/merge_lane/types.py::MainHealthAutoHealRegistry._attempts': Debt(TaskRef(9176)),
        'orchestrator/src/orchestrator/merge_lane/types.py::MergeRequest.merge_first_enqueued_at': Debt(TaskRef(5623)),
        'orchestrator/src/orchestrator/merge_lane/types.py::MergeRequest.submitted_by_settle': Debt(TaskRef(5623)),
        'orchestrator/src/orchestrator/merge_lane/verify_dispatch.py::VerifyDispatcher._counters': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::MergeMetrics._landings': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::NoLandingsCircuitBreaker._free_at_trip': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::NoLandingsCircuitBreaker._landings_at_trip': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::NoLandingsCircuitBreaker._samples': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::NoLandingsCircuitBreaker._tripped': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._contended_lease_first_defer_at': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._contended_lease_last_defer_at': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._contended_lease_requeues': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.auto_heal_registry': Debt(TaskRef(9176)),
        'orchestrator/src/orchestrator/merge_lane/host_quarantine.py::HostQuarantine._unresolved_cancels': Policy('inv12-merge-lane-restart-drops-by-design'),
        'orchestrator/src/orchestrator/verify_runner.py::HostAllocator._draining': Policy('inv12-merge-lane-restart-drops-by-design'),
    },
)

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]

LANE_DIRECTORY = 'orchestrator/src/orchestrator/merge_lane/'
VERIFY_RUNNER = 'orchestrator/src/orchestrator/verify_runner.py'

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
    """Which names the register covers: everything under *directory*, plus named classes elsewhere."""

    directory: str
    classes_alone: frozenset[tuple[str, str]]
    dataclass_fields_of: frozenset[tuple[str, str]]

    def covers_file(self, path: str) -> bool:
        return path.startswith(self.directory) or any(path == owner_path for owner_path, _ in self.classes_alone)


LANE_SCOPE = StateScope(
    directory=LANE_DIRECTORY,
    classes_alone=frozenset({(VERIFY_RUNNER, 'HostAllocator')}),
    dataclass_fields_of=frozenset({(LANE_DIRECTORY + 'types.py', 'MergeRequest')}),
)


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
    whole_file = facts.path.startswith(scope.directory)
    for owner, name in facts.class_attributes:
        if whole_file or (facts.path, owner) in scope.classes_alone:
            yield StateName(facts.path, owner, name)
    for owner, name in facts.dataclass_fields:
        if (facts.path, owner) in scope.dataclass_fields_of:
            yield StateName(facts.path, owner, name)


def module_names_in(facts: FileStateFacts, scope: StateScope, stateful: frozenset[str]) -> Iterator[StateName]:
    if not facts.path.startswith(scope.directory):
        return
    instances = tuple(name for name, callee in facts.module_calls if callee in stateful)
    for name in (*facts.module_mutables, *facts.rebound_globals, *instances):
        yield StateName(facts.path, None, name)


def found_state(facts: Iterable[FileStateFacts], scope: StateScope = LANE_SCOPE) -> frozenset[StateName]:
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


UNDECLARED_DETAIL = (
    'add an entry to orchestrator/src/orchestrator/merge_lane/restart_state.py valued '
    'restored, rebuilt, dropped or not scheduling state'
)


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
    for key, test in restart_state.restart_tests(entries).items():
        if not restart_test_exists(test, repo_root, seen):
            yield RegisterGap(GapKind.MISSING_RESTART_TEST, key, f'its restart test {test.path}::{test.test} does not exist')


def register_gaps(found: frozenset[StateName], entries: Entries, repo_root: Path) -> tuple[RegisterGap, ...]:
    """Where *entries* and the *found* names disagree, and every restored or rebuilt entry whose restart test is absent."""
    counts = Counter(name for name, _ in entries)
    gaps = (
        *(RegisterGap(GapKind.UNDECLARED, name.key, UNDECLARED_DETAIL) for name in found - counts.keys()),
        *(RegisterGap(GapKind.STALE, name.key, 'the code no longer holds it; remove the entry') for name in counts.keys() - found),
        *(RegisterGap(GapKind.DUPLICATE, name.key, f'entered {n} times') for name, n in counts.items() if n > 1),
        *restart_test_gaps(entries, repo_root),
    )
    return tuple(sorted(gaps, key=lambda gap: (gap.kind.value, gap.key)))


def lane_state_facts(module: ParsedModule) -> FileStateFacts:
    """A covered file's every name; elsewhere only its stateful classes, so a lane instance of one is found."""
    path = module.path.relative_to(REPO_ROOT).as_posix()
    if LANE_SCOPE.covers_file(path):
        return facts_of_tree(path, module.tree)
    if not module.may_name('self', 'cls'):
        return FileStateFacts(path)
    return FileStateFacts(path, stateful_classes=facts_of_tree(path, module.tree).stateful_classes)


ANALYSIS = TreeAnalysis(name=Path(__file__).stem, files=ORCHESTRATOR_SRC, extract=lane_state_facts)
TREE_ANALYSES = (ANALYSIS,)


@pytest.fixture(scope='module')
def live_register_gaps(tree_pass: TreePass) -> tuple[RegisterGap, ...]:
    return register_gaps(found_state(tree_pass.facts(ANALYSIS).values()), restart_state.ENTRIES, REPO_ROOT)


def of_kind(gaps: tuple[RegisterGap, ...], kind: GapKind) -> tuple[RegisterGap, ...]:
    return tuple(gap for gap in gaps if gap.kind is kind)


def by_file(gaps: Iterable[RegisterGap]) -> str:
    files: dict[str, list[str]] = {}
    for gap in gaps:
        path, symbol = gap.key.split('::', 1)
        files.setdefault(path, []).append(symbol)
    return '\n'.join(f'{path}:\n  ' + '\n  '.join(symbols) for path, symbols in sorted(files.items()))


def test_the_pass_saw_the_lane_s_sources(tree_pass: TreePass) -> None:
    facts = {file.path: file for file in tree_pass.facts(ANALYSIS).values()}

    assert facts[LANE_DIRECTORY + 'worker.py'].class_attributes
    assert ('HostAllocator', '_slots') in facts[VERIFY_RUNNER].class_attributes


def test_every_name_the_code_holds_has_a_register_entry(live_register_gaps: tuple[RegisterGap, ...]) -> None:
    gaps = of_kind(live_register_gaps, GapKind.UNDECLARED)

    assert not gaps, f'{len(gaps)} name(s) the merge lane holds have no restart disposition; {UNDECLARED_DETAIL}:\n{by_file(gaps)}'


def test_no_register_entry_names_state_the_code_no_longer_holds(live_register_gaps: tuple[RegisterGap, ...]) -> None:
    gaps = of_kind(live_register_gaps, GapKind.STALE)

    assert not gaps, 'remove the entries naming state the code no longer holds:\n' + by_file(gaps)


def test_no_name_is_registered_twice(live_register_gaps: tuple[RegisterGap, ...]) -> None:
    gaps = of_kind(live_register_gaps, GapKind.DUPLICATE)

    assert not gaps, '\n'.join(gap.render() for gap in gaps)


def test_every_restored_or_rebuilt_entry_names_a_restart_test_that_exists(live_register_gaps: tuple[RegisterGap, ...]) -> None:
    gaps = of_kind(live_register_gaps, GapKind.MISSING_RESTART_TEST)

    assert not gaps, '\n'.join(gap.render() for gap in gaps)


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


def test_the_register_reads_every_declaration_here_as_it_evaluates() -> None:
    governed_list_agreement.assert_register_reads_as_evaluated(__file__, globals())


def test_an_owner_changed_on_one_side_is_the_one_disagreement() -> None:
    dropped = restart_state.dropped()
    changed = min(dropped)
    declared = dataclasses.replace(
        DROPPED_LANE_STATE,
        overrides=MappingProxyType({**DROPPED_LANE_STATE.overrides, changed: Debt(TaskRef(1))}),
    )

    assert owner_disagreements(dropped, declared) == (changed,)


def test_a_by_design_drop_declares_its_ratification_row() -> None:
    assert declared_disposition(RatificationRow('row-id')) == Policy('row-id')


def test_every_dropped_entry_s_owner_agrees_with_its_declaration() -> None:
    assert owner_disagreements(restart_state.dropped(), DROPPED_LANE_STATE) == ()


SEED_LANE = LANE_DIRECTORY


def seeded(path: str, source: str) -> FileStateFacts:
    return facts_of_source(path, textwrap.dedent(source))


def found_in(*files: tuple[str, str]) -> frozenset[StateName]:
    return found_state(seeded(path, source) for path, source in files)


def module_level(found: frozenset[StateName]) -> set[str]:
    return {name.name for name in found if name.owner is None}


CLASS_SOURCE = """
    from dataclasses import dataclass
    from typing import ClassVar

    class Outer:
        _seen = set()
        _table: dict[str, int] = {}
        LIMIT = 3
        NAMES = ('a',)

        def __init__(self, x):
            self._a = 1
            self.b: int = 2
            self.d, self.e = x

        def bump(self):
            self.c += 1

        @classmethod
        def make(cls):
            cls.f = 0

        class Inner:
            def __init__(self):
                self._g = 3

    @dataclass(frozen=True)
    class Frozen:
        h: int
        SHARED: ClassVar[dict[str, int]] = {}

        def __post_init__(self):
            object.__setattr__(self, 'h', 1)
"""


def test_class_state_is_every_self_or_cls_target_and_class_body_mutable_of_its_innermost_class() -> None:
    path = SEED_LANE + 'seed.py'

    found = found_in((path, CLASS_SOURCE))

    assert found == {
        StateName(path, 'Outer', '_seen'),
        StateName(path, 'Outer', '_table'),
        StateName(path, 'Frozen', 'SHARED'),
        StateName(path, 'Outer', '_a'),
        StateName(path, 'Outer', 'b'),
        StateName(path, 'Outer', 'c'),
        StateName(path, 'Outer', 'd'),
        StateName(path, 'Outer', 'e'),
        StateName(path, 'Outer', 'f'),
        StateName(path, 'Outer.Inner', '_g'),
    }


MODULE_SOURCE = """
    import collections
    import logging
    import re
    import types
    from collections import defaultdict
    from datetime import timedelta

    from seed_classes import Stateful, Stateless

    __all__ = ['A']
    A = {}
    B = []
    C = {k: 1 for k in 'ab'}
    D = [k for k in 'ab']
    E = {k for k in 'ab'}
    F = set()
    G = collections.deque()
    H = defaultdict(list)
    I: dict[str, int] = {}
    if True:
        J = {}
    try:
        K = []
    except ImportError:
        pass
    L = None
    M = Stateful()
    N = Stateless()
    S = 'text'
    T = 3
    U = (1, 2)
    V = frozenset({1})
    W = types.MappingProxyType({})
    X = re.compile('x')
    Y = logging.getLogger(__name__)
    Z = timedelta(seconds=1)

    def rebind():
        global L
        L = 1
"""

STATEFUL_CLASSES_SOURCE = """
    class Stateful:
        def __init__(self):
            self.n = 0

    class Stateless:
        def go(self):
            return 1
"""


def test_module_state_is_mutables_rebound_globals_and_instances_of_stateful_classes() -> None:
    found = found_in(
        (SEED_LANE + 'seed_module.py', MODULE_SOURCE),
        (SEED_LANE + 'seed_classes.py', STATEFUL_CLASSES_SOURCE),
    )

    assert module_level(found) == set('ABCDEFGHIJKLM')
    assert StateName(SEED_LANE + 'seed_module.py', None, 'A') in found


VERIFY_RUNNER_SOURCE = """
    REGISTRY = {}

    class HostAllocator:
        def __init__(self):
            self._slots = {}
            self._claimants = set()

    class Other:
        def __init__(self):
            self._x = 1
"""

TYPES_SOURCE = """
    import typing
    from dataclasses import dataclass, field
    from typing import ClassVar

    @dataclass
    class MergeRequest:
        task_id: str
        lane: str = field(default='normal')
        KIND: ClassVar[str] = 'merge'
        PLAIN: typing.ClassVar = 'x'

    @dataclass
    class Other:
        unscoped: int
"""


def test_verify_runner_contributes_host_allocator_alone() -> None:
    path = 'orchestrator/src/orchestrator/verify_runner.py'

    found = found_in((path, VERIFY_RUNNER_SOURCE))

    assert found == {
        StateName(path, 'HostAllocator', '_slots'),
        StateName(path, 'HostAllocator', '_claimants'),
    }


def test_merge_request_contributes_its_dataclass_fields_but_not_a_class_var() -> None:
    path = SEED_LANE + 'types.py'

    found = found_in((path, TYPES_SOURCE))

    assert found == {
        StateName(path, 'MergeRequest', 'task_id'),
        StateName(path, 'MergeRequest', 'lane'),
    }


def test_a_state_name_keys_as_a_path_symbol_citation() -> None:
    assert StateName('a/b.py', 'Owner', '_x').key == 'a/b.py::Owner._x'
    assert StateName('a/b.py', None, 'X').key == 'a/b.py::X'


RESTART_TEST_SOURCE = """
    class TestSurvives:
        async def test_it_survives(self):
            pass

        def helper(self):
            pass

    def test_module_level():
        pass

    def not_a_test():
        pass
"""

TEST_FILE = 'tests/test_seed_restart.py'
HOLDER = StateName(SEED_LANE + 'seed.py', 'Holder', '_kept')


def restart_test_repo(tmp_path: Path) -> Path:
    (tmp_path / 'tests').mkdir()
    (tmp_path / TEST_FILE).write_text(textwrap.dedent(RESTART_TEST_SOURCE), encoding='utf-8')
    return tmp_path


def gaps_of(entries: Entries, found: frozenset[StateName], repo: Path) -> set[tuple[GapKind, str]]:
    return {(gap.kind, gap.key) for gap in register_gaps(found, entries, repo)}


def restored_by(test: str, path: str = TEST_FILE) -> Restored:
    return Restored(store='seed.json', restart_test=RestartTest(path, test))


def test_a_found_name_with_no_entry_is_undeclared_and_its_message_names_it(tmp_path: Path) -> None:
    gaps = register_gaps(frozenset({HOLDER}), (), tmp_path)

    assert [(gap.kind, gap.key) for gap in gaps] == [(GapKind.UNDECLARED, HOLDER.key)]
    assert HOLDER.key in gaps[0].render()


def test_an_entry_naming_nothing_found_is_stale(tmp_path: Path) -> None:
    entries = ((HOLDER, NotSchedulingState('a seeded value')),)

    assert gaps_of(entries, frozenset(), tmp_path) == {(GapKind.STALE, HOLDER.key)}


def test_a_name_entered_twice_is_a_duplicate(tmp_path: Path) -> None:
    entries = ((HOLDER, NotSchedulingState('one')), (HOLDER, NotSchedulingState('two')))

    assert gaps_of(entries, frozenset({HOLDER}), tmp_path) == {(GapKind.DUPLICATE, HOLDER.key)}


@pytest.mark.parametrize('test', ['TestSurvives::test_it_survives', 'test_module_level'])
def test_an_existing_restart_test_leaves_no_gap(tmp_path: Path, test: str) -> None:
    repo = restart_test_repo(tmp_path)
    entries = (
        (HOLDER, restored_by(test)),
        (StateName(HOLDER.path, 'Holder', '_rows'), Rebuilt(rows='seed rows', restart_test=RestartTest(TEST_FILE, test))),
    )

    assert gaps_of(entries, frozenset(name for name, _ in entries), repo) == set()


@pytest.mark.parametrize(
    ('path', 'test'),
    [
        ('tests/test_absent.py', 'TestSurvives::test_it_survives'),
        (TEST_FILE, 'TestAbsent::test_it_survives'),
        (TEST_FILE, 'TestSurvives::test_absent'),
        (TEST_FILE, 'TestSurvives::helper'),
        (TEST_FILE, 'not_a_test'),
    ],
)
def test_a_restart_test_that_does_not_exist_is_a_gap_naming_entry_and_test(tmp_path: Path, path: str, test: str) -> None:
    repo = restart_test_repo(tmp_path)
    entries = ((HOLDER, restored_by(test, path)),)

    gaps = register_gaps(frozenset({HOLDER}), entries, repo)

    assert [(gap.kind, gap.key) for gap in gaps] == [(GapKind.MISSING_RESTART_TEST, HOLDER.key)]
    assert test in gaps[0].render()
    assert path in gaps[0].render()


def test_a_by_kind_part_s_missing_restart_test_is_keyed_by_its_label(tmp_path: Path) -> None:
    repo = restart_test_repo(tmp_path)
    by_kind = ByKind(parts=(
        ('kept kind', restored_by('TestSurvives::test_it_survives')),
        ('lost kind', restored_by('TestSurvives::test_absent')),
        ('dropped kind', Dropped(after_restart='it is gone', owner=OwnerTask(1))),
    ))

    assert gaps_of(((HOLDER, by_kind),), frozenset({HOLDER}), repo) == {
        (GapKind.MISSING_RESTART_TEST, f'{HOLDER.key} (lost kind)'),
    }


def test_a_new_attribute_on_a_fully_declared_class_is_the_one_gap(tmp_path: Path) -> None:
    path = SEED_LANE + 'seed.py'
    before = 'class Holder:\n    def __init__(self):\n        self._kept = 1\n'
    entries = ((StateName(path, 'Holder', '_kept'), NotSchedulingState('a seeded value')),)
    assert register_gaps(found_in((path, before)), entries, tmp_path) == ()

    after = before + '        self._added = 2\n'
    gaps = register_gaps(found_in((path, after)), entries, tmp_path)

    assert [(gap.kind, gap.key) for gap in gaps] == [(GapKind.UNDECLARED, f'{path}::Holder._added')]
