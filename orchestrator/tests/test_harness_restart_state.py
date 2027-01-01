"""Every piece of harness and shared state that answers the scheduler has a restart disposition (INV-15).

The register is ``orchestrator/src/orchestrator/harness_restart_state.py``.
Its names come from two readings of the code: what the component files of
:data:`HARNESS_SCOPE` hold, and which ``Harness`` attributes are read by the
methods ``Harness`` hands to its scheduler (:func:`read_for_the_scheduler`).
A name with no entry fails, and so does an entry naming nothing, a name
entered twice, and a restored or rebuilt entry whose restart test does not
exist.  The shared reader and its controls are ``_restart_register_scan.py``
and ``test_restart_register_scan.py``.
"""
from __future__ import annotations

import ast
import sys
import textwrap
from collections.abc import Iterable, Iterator
from pathlib import Path

import pytest
from _restart_register_scan import (
    FUNCTIONS,
    STATE_FACTS,
    FileStateFacts,
    GapKind,
    RegisterGap,
    StateScope,
    callee_name,
    found_state,
    of_kind,
    owner_disagreements,
    register_gaps,
    target_leaves,
)
from _tree_scan import REPO_ROOT, TREE_PASS_XDIST_GROUP, ParsedModule, TreeAnalysis, TreePass
from shared.governed_exceptions import Debt, Policy, TaskRef, governed_exceptions

from orchestrator import harness_restart_state
from orchestrator.restart_register import StateName, dropped

sys.path.insert(0, str(REPO_ROOT / 'scripts'))

import governed_list_agreement

DROPPED_HARNESS_STATE = governed_exceptions(
    'orchestrator.harness_restart_state.dropped',
    "State behind the scheduler's dispatch questions that an orchestrator restart drops: each entry is owned by a live "
    'task, or is dropped by design under a ratification row.',
    sorted(dropped(harness_restart_state.ENTRIES)),
    default=Policy('inv12-usage-gate-caps-restart-drops-by-design'),
    default_covers=4,
    dispositions={
        'orchestrator/src/orchestrator/harness.py::Harness._action_teardown_tasks': Debt(TaskRef(15817)),
        'orchestrator/src/orchestrator/api_health_policy.py::ApiHealthPolicy._deferring': Debt(TaskRef(15817)),
        'shared/src/shared/api_health.py::ApiHealthGate._samples': Debt(TaskRef(15817)),
        'shared/src/shared/api_health.py::ApiHealthGate._state': Debt(TaskRef(15817)),
    },
)

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]

ORCHESTRATOR = 'orchestrator/src/orchestrator/'
SHARED = 'shared/src/shared/'
HARNESS = ORCHESTRATOR + 'harness.py'
HARNESS_REGISTER = ORCHESTRATOR + 'harness_restart_state.py'

HARNESS_SCOPE = StateScope(
    files=frozenset({
        ORCHESTRATOR + 'agent_pool.py',
        ORCHESTRATOR + 'agent_recovery.py',
        ORCHESTRATOR + 'already_landed_abstain_memo.py',
        ORCHESTRATOR + 'api_health_policy.py',
        ORCHESTRATOR + 'auto_eval_pair.py',
        ORCHESTRATOR + 'provenance_conflict.py',
        ORCHESTRATOR + 'reserve_dispatch_hold.py',
        SHARED + 'api_health.py',
    }),
    classes_alone=frozenset({(SHARED + 'usage_gate.py', 'UsageGate')}),
    dataclass_fields_of=frozenset({(SHARED + 'account_state.py', 'AccountState')}),
)


def is_self(node: ast.expr) -> bool:
    return isinstance(node, ast.Name) and node.id == 'self'


def self_attributes(node: ast.AST) -> frozenset[str]:
    """Every ``X`` of a ``self.X`` or a ``getattr(self, 'X', ...)`` anywhere under *node*."""
    names: set[str] = set()
    for child in ast.walk(node):
        match child:
            case ast.Attribute(value=owner, attr=name) if is_self(owner):
                names.add(name)
            case ast.Call(func=ast.Name(id='getattr'), args=[owner, ast.Constant(value=str(name)), *_]) if is_self(owner):
                names.add(name)
    return frozenset(names)


def is_scheduler_port(target: ast.expr) -> bool:
    """Whether *target* is ``self.scheduler.<port>``."""
    return (
        isinstance(target, ast.Attribute)
        and isinstance(target.value, ast.Attribute) and target.value.attr == 'scheduler'
        and is_self(target.value.value)
    )


def handed_to_the_scheduler(harness: ast.ClassDef) -> Iterator[str]:
    """The ``self.X`` names in a ``Scheduler(...)`` call or assigned to a ``self.scheduler`` port."""
    for node in ast.walk(harness):
        if isinstance(node, ast.Call) and callee_name(node) == 'Scheduler':
            yield from self_attributes(node)
        elif isinstance(node, ast.Assign) and any(
            is_scheduler_port(leaf) for target in node.targets for leaf in target_leaves(target)
        ):
            yield from self_attributes(node.value)


def read_for_the_scheduler(tree: ast.Module) -> frozenset[str]:
    """The ``Harness`` names that are not its methods and that the names handed to the scheduler are, or read through its methods."""
    read: set[str] = set()
    for harness in (node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == 'Harness'):
        methods = {node.name: node for node in harness.body if isinstance(node, FUNCTIONS)}
        followed: set[str] = set()
        pending = set(handed_to_the_scheduler(harness))
        while pending:
            name = pending.pop()
            if name not in methods:
                read.add(name)
            elif name not in followed:
                followed.add(name)
                pending |= self_attributes(methods[name])
    return frozenset(read)


def harness_facts(module: ParsedModule) -> frozenset[str]:
    return read_for_the_scheduler(module.tree)


def harness_file() -> tuple[Path, ...]:
    return (REPO_ROOT / HARNESS,)


READ_FOR_THE_SCHEDULER = TreeAnalysis(name='harness_read_for_the_scheduler', files=harness_file, extract=harness_facts)

TREE_ANALYSES = (STATE_FACTS, READ_FOR_THE_SCHEDULER)


def harness_state(facts: Iterable[FileStateFacts], read: frozenset[str]) -> frozenset[StateName]:
    """The attributes ``Harness`` assigns on ``self`` that are among *read*; a class constant is not one."""
    return frozenset(
        StateName(HARNESS, owner, name)
        for file_facts in facts if file_facts.path == HARNESS
        for owner, name in file_facts.class_attributes if owner == 'Harness' and name in read
    )


@pytest.fixture(scope='module')
def answering_state(tree_pass: TreePass) -> frozenset[StateName]:
    facts = tuple(tree_pass.facts(STATE_FACTS).values())
    read = frozenset[str]().union(*tree_pass.facts(READ_FOR_THE_SCHEDULER).values())
    return found_state(facts, HARNESS_SCOPE) | harness_state(facts, read)


@pytest.fixture(scope='module')
def live_register_gaps(answering_state: frozenset[StateName]) -> tuple[RegisterGap, ...]:
    return register_gaps(
        answering_state, harness_restart_state.ENTRIES, register=HARNESS_REGISTER, repo_root=REPO_ROOT,
    )


HANDED_SOURCE = """
    class Harness:
        LIMIT = 3

        def __init__(self, config):
            self.scheduler = Scheduler(
                config,
                callbacks=SchedulerCallbacks(
                    direct=self._direct,
                    through=self._through,
                    in_a_lambda=lambda: self._read_in_a_lambda,
                ),
            )
            self.scheduler._gate = self._gate

        def _direct(self):
            return self._read_directly and self.LIMIT

        def _through(self):
            return self._helper()

        async def _helper(self):
            return self._read_by_the_helper or self._through() or getattr(self, '_named_helper', None)

        def _named_helper(self):
            return getattr(self, '_read_by_name', None) or getattr(self.config, '_another_object_s', None)

        def _gate(self):
            return self._read_by_the_gate

        def _not_handed(self):
            return self._read_by_nobody_handed

    class Other:
        def __init__(self):
            self.scheduler = Scheduler(on_x=self._another_class_s)
"""


def test_the_reader_follows_every_name_handed_to_the_scheduler_and_no_other() -> None:
    assert read_for_the_scheduler(ast.parse(textwrap.dedent(HANDED_SOURCE))) == {
        'LIMIT', '_read_directly', '_read_by_the_helper', '_read_in_a_lambda', '_read_by_the_gate',
        '_read_by_name', 'config',
    }


def test_the_pass_read_every_file_the_scope_names(tree_pass: TreePass) -> None:
    read = {file.path for file in tree_pass.facts(STATE_FACTS).values()}
    named_through_a_class = {path for path, _ in HARNESS_SCOPE.classes_alone | HARNESS_SCOPE.dataclass_fields_of}

    assert {HARNESS, *HARNESS_SCOPE.files, *named_through_a_class} <= read


COMPONENT_NOTE = (
    'an undeclared attribute that holds a component whose file HARNESS_SCOPE does not list needs that file '
    "added to the scope, so the component's own state is declared too"
)


@pytest.mark.parametrize('kind', GapKind)
def test_the_register_agrees_with_the_code(live_register_gaps: tuple[RegisterGap, ...], kind: GapKind) -> None:
    gaps = of_kind(live_register_gaps, kind)
    notes = [COMPONENT_NOTE] if kind is GapKind.UNDECLARED else []

    assert not gaps, '\n'.join([f'{len(gaps)} gap(s):', *(gap.render() for gap in gaps), *notes])


def test_the_static_register_reads_every_declaration_here_as_it_evaluates() -> None:
    governed_list_agreement.assert_register_reads_as_evaluated(__file__, globals())


def test_every_dropped_entry_s_owner_agrees_with_its_declaration() -> None:
    assert owner_disagreements(dropped(harness_restart_state.ENTRIES), DROPPED_HARNESS_STATE) == ()
