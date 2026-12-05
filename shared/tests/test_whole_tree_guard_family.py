"""Contract of shared/src/shared/whole_tree_guard_family.py, over inline source fixtures.

Membership of the whole-tree guard family is decided by the module-level
``pytest.mark.whole_tree_guard`` enrolment marker, never by a timeout mark, so
every spelling here is a source string and nothing is imported from the tree.
"""

from __future__ import annotations

import ast

import pytest

import shared.whole_tree_guard_family as family
from shared.whole_tree_guard_family import (
    WHOLE_TREE_SCAN_TEST_TIMEOUT,
    WHOLE_TREE_SCAN_TIMEOUT_NAME,
    is_whole_tree_guard_ast,
    is_whole_tree_guard_module,
    min_leg_budget_for_family,
    module_level_timeout_arguments,
)

_HOUSE_GUARD_SOURCE = (
    'import pytest\n'
    'from shared.whole_tree_guard_family import WHOLE_TREE_SCAN_TEST_TIMEOUT\n'
    'pytestmark = pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)\n'
)

_ADMITTED_SOURCES = [
    pytest.param('import pytest\npytestmark = pytest.mark.whole_tree_guard\n', id='single-mark'),
    pytest.param(
        'import pytest\npytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]\n',
        id='list-first',
    ),
    pytest.param(
        'import pytest\npytestmark = [pytest.mark.medium, pytest.mark.whole_tree_guard]\n',
        id='list-later',
    ),
    pytest.param(
        'import pytest\npytestmark = (pytest.mark.whole_tree_guard, pytest.mark.medium)\n',
        id='tuple',
    ),
    pytest.param(
        'import pytest\npytestmark: list = [pytest.mark.whole_tree_guard]\n',
        id='annotated',
    ),
    pytest.param(
        'from pytest import mark\npytestmark = [mark.whole_tree_guard, mark.medium]\n',
        id='bare-mark-in-list',
    ),
    pytest.param('from pytest import mark\npytestmark = mark.whole_tree_guard\n', id='bare-mark-single'),
    pytest.param(
        'import pytest\n'
        'from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT\n'
        'pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]\n',
        id='enrolled-with-the-sweep-ceiling',
    ),
]

_REJECTED_SOURCES = [
    pytest.param(_HOUSE_GUARD_SOURCE, id='only-the-old-timeout-mark'),
    pytest.param(
        'import pytest\n'
        'import shared.whole_tree_guard_family as family\n'
        'pytestmark = pytest.mark.timeout(family.WHOLE_TREE_SCAN_TEST_TIMEOUT)\n',
        id='only-the-old-timeout-mark-dotted',
    ),
    pytest.param(
        'import pytest\n'
        'from shared.whole_tree_guard_family import WHOLE_TREE_SCAN_TEST_TIMEOUT\n'
        'pytestmark = [pytest.mark.medium, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]\n',
        id='only-the-old-timeout-mark-in-a-list',
    ),
    pytest.param(
        'import pytest\n'
        '@pytest.mark.whole_tree_guard\n'
        'class TestSweep:\n'
        '    def test_it(self):\n'
        '        pass\n',
        id='class-decorator',
    ),
    pytest.param(
        'import pytest\n'
        'class TestSweep:\n'
        '    pytestmark = pytest.mark.whole_tree_guard\n'
        '    def test_it(self):\n'
        '        pass\n',
        id='class-body-pytestmark',
    ),
    pytest.param(
        'import pytest\n'
        '@pytest.mark.whole_tree_guard\n'
        'def test_it():\n'
        '    pass\n',
        id='function-decorator',
    ),
    pytest.param(
        'import pytest\n'
        'def f():\n'
        '    pytestmark = pytest.mark.whole_tree_guard\n'
        '    return pytestmark\n',
        id='function-local-pytestmark',
    ),
    pytest.param(
        'import pytest\n'
        'pytestmark = pytest.mark.whole_tree_guard\n'
        'pytestmark = pytest.mark.medium\n',
        id='rebound-without-the-marker',
    ),
    pytest.param(
        '"""Mentions pytest.mark.whole_tree_guard in prose only."""\n'
        'import pytest\n'
        '# pytestmark = pytest.mark.whole_tree_guard\n'
        'pytestmark = pytest.mark.medium\n',
        id='comment-docstring-only',
    ),
    pytest.param(
        'import pytest\npytestmark = pytest.mark.whole_tree_guard_extra\n',
        id='different-marker-sharing-the-prefix',
    ),
    pytest.param(
        'import pytest\npytestmark = other.mark.whole_tree_guard\n',
        id='not-a-pytest-mark',
    ),
    pytest.param(None, id='none'),
    pytest.param('', id='empty'),
    pytest.param('def f(:\n', id='syntax-error'),
    pytest.param('pytestmark = pytest.mark.whole_tree_guard(\n', id='syntax-error-mentioning-the-marker'),
]


def test_the_enrolment_marker_is_named_whole_tree_guard() -> None:
    assert family.WHOLE_TREE_GUARD_MARKER == 'whole_tree_guard'


@pytest.mark.parametrize('source', _ADMITTED_SOURCES)
def test_a_module_level_enrolment_marker_admits_the_module(source: str) -> None:
    assert is_whole_tree_guard_module(source) is True


@pytest.mark.parametrize('source', _REJECTED_SOURCES)
def test_everything_else_is_no_member_and_nothing_raises(source: str | None) -> None:
    assert is_whole_tree_guard_module(source) is False


def _parseable(params: list) -> list:
    parseable = []
    for param in params:
        (source,) = param.values
        if source is None:
            continue
        try:
            ast.parse(source)
        except SyntaxError:
            continue
        parseable.append(param)
    return parseable


@pytest.mark.parametrize('source', _parseable(_ADMITTED_SOURCES))
def test_the_tree_level_core_admits_what_the_source_predicate_admits(source: str) -> None:
    assert is_whole_tree_guard_ast(ast.parse(source)) is True


@pytest.mark.parametrize('source', _parseable(_REJECTED_SOURCES))
def test_the_tree_level_core_rejects_what_the_source_predicate_rejects(source: str) -> None:
    assert is_whole_tree_guard_ast(ast.parse(source)) is False


def test_the_spelling_names_the_module_own_binding() -> None:
    assert getattr(family, WHOLE_TREE_SCAN_TIMEOUT_NAME) == WHOLE_TREE_SCAN_TEST_TIMEOUT


@pytest.mark.parametrize(
    ('source', 'expected'),
    [
        pytest.param('import pytest\npytestmark = pytest.mark.timeout(30)\n', ['30'], id='positional'),
        pytest.param(
            'import pytest\npytestmark = pytest.mark.timeout(timeout=30)\n', ['30'], id='keyword',
        ),
        pytest.param(
            'import pytest\n'
            'pytestmark = [pytest.mark.timeout(300), pytest.mark.timeout(30)]\n',
            ['300', '30'],
            id='two-marks-in-element-order',
        ),
        pytest.param(
            'import pytest\n'
            'pytestmark = [pytest.mark.slow, pytest.mark.timeout(_orch_helpers.X)]\n',
            ['_orch_helpers.X'],
            id='non-timeout-siblings-skipped',
        ),
        pytest.param(
            'import pytest\n'
            'pytestmark = pytest.mark.timeout(30)\n'
            'pytestmark = pytest.mark.timeout(45)\n',
            ['45'],
            id='last-binding-wins',
        ),
        pytest.param('import pytest\n', [], id='no-pytestmark'),
        pytest.param('import pytest\npytestmark = pytest.mark.asyncio\n', [], id='no-timeout'),
        pytest.param('import pytest\npytestmark = pytest.mark.timeout()\n', [], id='zero-arg'),
        pytest.param('def f(:\n', [], id='syntax-error'),
        pytest.param(None, [], id='none'),
    ],
)
def test_module_level_timeout_arguments_reads_the_seconds_expressions(
    source: str | None, expected: list[str],
) -> None:
    arguments = module_level_timeout_arguments(source)
    assert isinstance(arguments, tuple)
    assert [ast.unparse(argument) for argument in arguments] == expected


def test_module_level_timeout_arguments_returns_the_name_node_unevaluated() -> None:
    (argument,) = module_level_timeout_arguments(_HOUSE_GUARD_SOURCE)
    assert isinstance(argument, ast.Name)
    assert argument.id == 'WHOLE_TREE_SCAN_TEST_TIMEOUT'


_RECORDED_WORST_GREEN_RUNS = [0.0, 296.88, 397.47, 930.59, 1695.08, 4626.17]


@pytest.mark.parametrize('worst_green_run_secs', _RECORDED_WORST_GREEN_RUNS)
def test_min_leg_budget_is_the_next_whole_hundred_past_a_late_hang_reaching_the_ceiling(
    worst_green_run_secs: float,
) -> None:
    budget = min_leg_budget_for_family(worst_green_run_secs)
    late_hang_fires_at = worst_green_run_secs + WHOLE_TREE_SCAN_TEST_TIMEOUT
    assert isinstance(budget, int)
    assert budget % 100 == 0
    assert budget >= late_hang_fires_at
    assert budget - late_hang_fires_at < 100


def test_min_leg_budget_adds_nothing_when_the_sum_is_already_a_whole_hundred() -> None:
    worst_green_run_secs = float(100 - WHOLE_TREE_SCAN_TEST_TIMEOUT % 100)
    assert min_leg_budget_for_family(worst_green_run_secs) == (
        worst_green_run_secs + WHOLE_TREE_SCAN_TEST_TIMEOUT
    )


def test_min_leg_budget_never_shrinks_as_the_worst_green_run_grows() -> None:
    budgets = [min_leg_budget_for_family(w) for w in sorted(_RECORDED_WORST_GREEN_RUNS)]
    assert budgets == sorted(budgets)
