"""Every piece of merge-lane state has a restart disposition in the register (INV-15).

The register is ``orchestrator/src/orchestrator/merge_lane/restart_state.py``.
This guard reads the lane's code for the names it holds: attributes its
classes assign on ``self`` or ``cls``, module-level mutables, the fields of
``MergeRequest`` and the attributes of ``verify_runner.py::HostAllocator``.
A name the code holds with no entry fails, and so does an entry naming
nothing, a name entered twice, and a restored or rebuilt entry whose restart
test does not exist.
"""
from __future__ import annotations

import textwrap
from pathlib import Path

import pytest
from _tree_scan import TREE_PASS_XDIST_GROUP

from orchestrator.merge_lane.restart_state import (
    ByKind,
    Disposition,
    Dropped,
    NotSchedulingState,
    OwnerTask,
    Rebuilt,
    Restored,
    RestartTest,
    StateName,
)

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]

SEED_LANE = 'orchestrator/src/orchestrator/merge_lane/'


def seeded(path: str, source: str) -> FileStateFacts:
    return facts_of_source(path, textwrap.dedent(source))


def found_in(*files: tuple[str, str]) -> frozenset[StateName]:
    return found_state(seeded(path, source) for path, source in files)


def module_level(found: frozenset[StateName]) -> set[str]:
    return {name.name for name in found if name.owner is None}


CLASS_SOURCE = """
    from dataclasses import dataclass

    class Outer:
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

        def __post_init__(self):
            object.__setattr__(self, 'h', 1)
"""


def test_class_state_is_every_self_or_cls_target_of_its_innermost_class() -> None:
    path = SEED_LANE + 'seed.py'

    found = found_in((path, CLASS_SOURCE))

    assert found == {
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


def gaps_of(entries: tuple[tuple[StateName, Disposition], ...], found: frozenset[StateName], repo: Path) -> set[tuple[GapKind, str]]:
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
