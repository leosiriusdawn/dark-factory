"""The controls of the INV-15 register guards' shared reader and gap computation, on seeded sources.

The guards that run ``_restart_register_scan.py`` over the live tree are
``test_merge_lane_restart_state.py``, ``test_scheduler_restart_state.py`` and
``test_harness_restart_state.py``.
"""
from __future__ import annotations

import textwrap
from pathlib import Path

import pytest
from _restart_register_scan import (
    STATE_FACTS,
    FileStateFacts,
    GapKind,
    StateScope,
    declared_disposition,
    facts_of_source,
    found_state,
    owner_disagreements,
    register_gaps,
)
from _tree_scan import REPO_ROOT
from shared.governed_exceptions import Debt, GovernedList, Policy, TaskRef, TicketRef

from orchestrator.restart_register import (
    ByKind,
    Dropped,
    Entries,
    NotSchedulingState,
    OwnerTask,
    OwnerTicket,
    RatificationRow,
    Rebuilt,
    RestartTest,
    Restored,
    StateName,
    dropped,
    entries_for,
)

SEED = 'pkg/src/seed/'
SEED_SCOPE = StateScope(directories=(SEED,))
SEED_REGISTER = 'pkg/src/seed_register.py'


def seeded(path: str, source: str) -> FileStateFacts:
    return facts_of_source(path, textwrap.dedent(source))


def found_in(*files: tuple[str, str], scope: StateScope = SEED_SCOPE) -> frozenset[StateName]:
    return found_state((seeded(path, source) for path, source in files), scope)


@pytest.mark.medium
def test_the_shared_analysis_reads_the_orchestrator_s_and_shared_s_sources() -> None:
    read = set(STATE_FACTS.files())

    assert {
        REPO_ROOT / 'orchestrator/src/orchestrator/harness.py',
        REPO_ROOT / 'shared/src/shared/api_health.py',
    } <= read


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
    path = SEED + 'seed.py'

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


@pytest.mark.parametrize('classes_path', [SEED + 'seed_classes.py', 'pkg/src/seed_classes.py'])
def test_module_state_is_mutables_rebound_globals_and_instances_of_stateful_classes(classes_path: str) -> None:
    module_path = SEED + 'seed_module.py'

    found = found_in((module_path, MODULE_SOURCE), (classes_path, STATEFUL_CLASSES_SOURCE))

    assert {name for name in found if name.owner is None} == {
        StateName(module_path, None, name) for name in 'ABCDEFGHIJKLM'
    }


HOLDER_AND_TABLE_SOURCE = """
    TABLE = {}

    class Holder:
        def __init__(self):
            self._kept = {}

    class Other:
        def __init__(self):
            self._x = 1
"""


def test_a_listed_file_is_covered_whole_and_its_unlisted_neighbour_not_at_all() -> None:
    listed, neighbour = 'pkg/src/listed.py', 'pkg/src/neighbour.py'

    found = found_in(
        (listed, HOLDER_AND_TABLE_SOURCE),
        (neighbour, HOLDER_AND_TABLE_SOURCE),
        scope=StateScope(files=frozenset({listed})),
    )

    assert found == {
        StateName(listed, None, 'TABLE'),
        StateName(listed, 'Holder', '_kept'),
        StateName(listed, 'Other', '_x'),
    }


def test_a_class_named_alone_is_all_its_file_contributes() -> None:
    path = 'pkg/src/mixed.py'

    found = found_in((path, HOLDER_AND_TABLE_SOURCE), scope=StateScope(classes_alone=frozenset({(path, 'Holder')})))

    assert found == {StateName(path, 'Holder', '_kept')}


DATACLASS_SOURCE = """
    import typing
    from dataclasses import dataclass, field
    from typing import ClassVar

    @dataclass
    class Request:
        task_id: str
        lane: str = field(default='normal')
        KIND: ClassVar[str] = 'merge'
        PLAIN: typing.ClassVar = 'x'

    @dataclass
    class Other:
        unscoped: int
"""


def test_a_named_dataclass_contributes_its_annotated_fields_but_no_class_var() -> None:
    path = 'pkg/src/requests.py'

    found = found_in((path, DATACLASS_SOURCE), scope=StateScope(dataclass_fields_of=frozenset({(path, 'Request')})))

    assert found == {StateName(path, 'Request', 'task_id'), StateName(path, 'Request', 'lane')}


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
HOLDER = StateName(SEED + 'seed.py', 'Holder', '_kept')
A_VALUE = NotSchedulingState('a seeded value')


def restart_test_repo(tmp_path: Path) -> Path:
    (tmp_path / 'tests').mkdir()
    (tmp_path / TEST_FILE).write_text(textwrap.dedent(RESTART_TEST_SOURCE), encoding='utf-8')
    return tmp_path


def gaps_of(entries: Entries, found: frozenset[StateName], repo: Path) -> set[tuple[GapKind, str]]:
    return {(gap.kind, gap.key) for gap in register_gaps(found, entries, register=SEED_REGISTER, repo_root=repo)}


def restored_by(test: str, path: str = TEST_FILE) -> Restored:
    return Restored(store='seed.json', restart_test=RestartTest(path, test))


def test_a_found_name_with_no_entry_is_undeclared_and_its_message_names_it_and_the_register(tmp_path: Path) -> None:
    gaps = register_gaps(frozenset({HOLDER}), (), register=SEED_REGISTER, repo_root=tmp_path)

    assert [(gap.kind, gap.key) for gap in gaps] == [(GapKind.UNDECLARED, HOLDER.key)]
    assert HOLDER.key in gaps[0].render()
    assert SEED_REGISTER in gaps[0].detail


def test_an_entry_naming_nothing_found_is_stale(tmp_path: Path) -> None:
    assert gaps_of(((HOLDER, A_VALUE),), frozenset(), tmp_path) == {(GapKind.STALE, HOLDER.key)}


def test_a_name_entered_twice_is_a_duplicate(tmp_path: Path) -> None:
    entries = ((HOLDER, A_VALUE), (HOLDER, NotSchedulingState('another reason')))

    assert gaps_of(entries, frozenset({HOLDER}), tmp_path) == {(GapKind.DUPLICATE, HOLDER.key)}


@pytest.mark.parametrize('test', ['TestSurvives::test_it_survives', 'test_module_level'])
def test_an_existing_restart_test_leaves_no_gap(tmp_path: Path, test: str) -> None:
    repo = restart_test_repo(tmp_path)
    entries = (
        *entries_for(HOLDER.path, 'Holder', ('_kept',), restored_by(test)),
        *entries_for(HOLDER.path, 'Holder', ('_rows',), Rebuilt(rows='seed rows', restart_test=RestartTest(TEST_FILE, test))),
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

    gaps = register_gaps(frozenset({HOLDER}), entries, register=SEED_REGISTER, repo_root=repo)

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
    before = 'class Holder:\n    def __init__(self):\n        self._kept = 1\n'
    entries = ((HOLDER, A_VALUE),)
    assert gaps_of(entries, found_in((HOLDER.path, before)), tmp_path) == set()

    after = before + '        self._added = 2\n'

    assert gaps_of(entries, found_in((HOLDER.path, after)), tmp_path) == {
        (GapKind.UNDECLARED, f'{HOLDER.path}::Holder._added'),
    }


@pytest.mark.parametrize(
    ('owner', 'disposition'),
    [
        (OwnerTask(1), Debt(TaskRef(1))),
        (OwnerTicket('tkt_SEED'), Debt(TicketRef('tkt_SEED'))),
        (RatificationRow('row-id'), Policy('row-id')),
    ],
)
def test_each_register_owner_declares_the_disposition_stating_the_same_owner(
    owner: OwnerTask | OwnerTicket | RatificationRow, disposition: Debt | Policy,
) -> None:
    assert declared_disposition(owner) == disposition


def seeded_declaration(entries: Entries, owned: dict[str, Debt | Policy]) -> GovernedList:
    """*entries*' dropped keys, by design but for *owned*; built directly, since ``exception_register.py`` reads a ``governed_exceptions`` call as a live list."""
    return GovernedList(
        list_id='seed.dropped', rule='A seeded list.', keys=tuple(dropped(entries)),
        default=Policy('by-design'), default_covers=None, overrides=owned,
    )


def test_an_owner_stated_differently_by_register_and_declaration_is_the_one_disagreement() -> None:
    by_design = Dropped('it starts empty', RatificationRow('by-design'))
    owned = Dropped('it is lost', OwnerTask(1))
    entries = (
        *entries_for(HOLDER.path, 'Holder', ('_counts', '_streak'), by_design),
        *entries_for(HOLDER.path, 'Holder', ('_parks',), ByKind(parts=(('pinned', restored_by('test_module_level')), ('asked', owned)))),
        *entries_for(HOLDER.path, 'Holder', ('_clock',), A_VALUE),
    )
    parks, streak = f'{HOLDER.path}::Holder._parks (asked)', f'{HOLDER.path}::Holder._streak'
    agreed: dict[str, Debt | Policy] = {parks: Debt(TaskRef(1))}

    assert owner_disagreements(dropped(entries), seeded_declaration(entries, agreed)) == ()
    assert owner_disagreements(dropped(entries), seeded_declaration(entries, {**agreed, streak: Debt(TaskRef(2))})) == (streak,)
