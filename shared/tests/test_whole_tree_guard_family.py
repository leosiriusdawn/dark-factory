"""Contract of shared/src/shared/whole_tree_guard_family.py, over inline source fixtures.

Membership of the whole-tree guard family is decided by the module-level
``pytest.mark.whole_tree_guard`` enrolment marker, never by a timeout mark, so
every spelling here is a source string and nothing is imported from the tree.
"""

from __future__ import annotations

import ast
import uuid
from typing import Any

import pytest

from shared.whole_tree_guard_family import is_whole_tree_guard_ast, is_whole_tree_guard_module

_HOUSE_GUARD_SOURCE = (
    'import pytest\n'
    'from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT\n'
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
        'import shared.testing_ceiling_anchors as family\n'
        'pytestmark = pytest.mark.timeout(family.WHOLE_TREE_SCAN_TEST_TIMEOUT)\n',
        id='only-the-old-timeout-mark-dotted',
    ),
    pytest.param(
        'import pytest\n'
        'from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT\n'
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


def _guard_source() -> str:
    """A guard module no other test, nor an earlier run in this process, has asked about."""
    return f'import pytest\npytestmark = pytest.mark.whole_tree_guard\n# {uuid.uuid4()}\n'


def _comment_only_source() -> str:
    return f'import pytest\npytestmark = pytest.mark.medium\n# whole_tree_guard {uuid.uuid4()}\n'


@pytest.mark.parametrize(('make_source', 'verdict'), [
    pytest.param(_guard_source, True, id='member'),
    pytest.param(_comment_only_source, False, id='no-member'),
])
def test_equal_content_is_parsed_once(monkeypatch: pytest.MonkeyPatch, make_source, verdict: bool) -> None:
    parsed: list[Any] = []
    real_parse = ast.parse

    def recording_parse(source: Any, *args: Any, **kwargs: Any) -> Any:
        parsed.append(source)
        return real_parse(source, *args, **kwargs)

    monkeypatch.setattr(ast, 'parse', recording_parse)
    source = make_source()
    equal_source = source.encode().decode()
    assert equal_source is not source

    assert is_whole_tree_guard_module(source) is verdict
    assert is_whole_tree_guard_module(equal_source) is verdict
    assert parsed.count(source) == 1


def test_edited_content_gets_its_own_verdict() -> None:
    guard = _guard_source()
    edited = guard.replace('pytest.mark.whole_tree_guard', 'pytest.mark.medium  # not whole_tree_guard')

    assert is_whole_tree_guard_module(guard) is True
    assert is_whole_tree_guard_module(edited) is False
    assert is_whole_tree_guard_module(guard) is True


def test_a_source_that_cannot_be_encoded_is_no_member() -> None:
    source = _guard_source() + "LONE_SURROGATE = '\ud800'\n"

    assert is_whole_tree_guard_module(source) is False
