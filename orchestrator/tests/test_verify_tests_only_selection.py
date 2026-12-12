"""Tests for ``orchestrator.verify_tests_only_selection``: task-role pytest narrowing of a tests-only diff (task 8400)."""

from __future__ import annotations

import dataclasses
import shlex
from collections.abc import Callable
from pathlib import Path
from typing import Literal

import pytest
from _tests_only_repo import init_repo

from orchestrator.config import ModuleConfig
from orchestrator.verify_plan import FALLBACK_PREFIX, PytestSlotRewrite
from orchestrator.verify_selection import SelectionReason, SelectorMode
from orchestrator.verify_tests_only_selection import apply_tests_only_selection

pytestmark = pytest.mark.medium

SCP_CMD = "uv run --extra dev pytest -m 'not slow' -n auto --dist loadgroup"

PYPROJECT = (
    '[tool.pytest.ini_options]\n'
    'testpaths = ["tests"]\n'
    'python_files = ["test_*.py"]\n'
    'markers = ["slow: a slow test"]\n'
)
PYPROJECT_WITHOUT_TESTPATHS = (
    '[tool.pytest.ini_options]\n'
    'python_files = ["test_*.py"]\n'
    'markers = ["slow: a slow test"]\n'
)
PLAIN_TEST = 'def test_plain():\n    assert True\n'
READER_TEST = "from pathlib import Path\n\n\ndef test_reads_tree():\n    assert list(Path('.').rglob('*.py'))\n"

LAYOUT = {
    'pyproject.toml': PYPROJECT,
    'tests/test_a.py': PLAIN_TEST,
    'tests/test_b.py': PLAIN_TEST,
    'tests/test_reader.py': READER_TEST,
    'src/pkg/mod.py': 'VALUE = 1\n',
}


def _reader(root: Path) -> Callable[[str], str | None]:
    def read(path: str) -> str | None:
        target = root / path
        return target.read_text() if target.is_file() else None
    return read


def _fallback(test_command: str = SCP_CMD) -> ModuleConfig:
    return ModuleConfig(
        prefix=FALLBACK_PREFIX,
        test_command=test_command,
        lint_command='ruff check tests/test_a.py',
        type_check_command='pyright tests/test_a.py',
    )


def _select(
    root: Path,
    task_files: list[str],
    *,
    mode: SelectorMode = SelectorMode.ON,
    role: Literal['merge', 'task'] = 'task',
    test_command: str = SCP_CMD,
    fallback: ModuleConfig | None = None,
) -> tuple[ModuleConfig, PytestSlotRewrite | None]:
    existing = [path for path in task_files if (root / path).is_file()]
    return apply_tests_only_selection(
        fallback if fallback is not None else _fallback(test_command),
        task_files,
        existing,
        test_command=test_command,
        role=role,
        mode=mode,
        worktree=root,
        reader=_reader(root),
    )


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return init_repo(tmp_path / 'repo', LAYOUT)


def _value_of(tokens: list[str], flag: str) -> str:
    return tokens[tokens.index(flag) + 1]


def _python_files_value(test_command: str | None) -> list[str]:
    assert test_command is not None
    tokens = shlex.split(test_command)
    assert tokens.count('-o') == 1
    value = tokens[tokens.index('-o') + 1]
    assert value.startswith('python_files=')
    return value.removeprefix('python_files=').split()


class TestGates:
    @pytest.mark.parametrize(('mode', 'role'), [(SelectorMode.OFF, 'task'), (SelectorMode.ON, 'merge')])
    def test_off_or_merge_role_leaves_the_run_alone(
        self, repo: Path, mode: SelectorMode, role: Literal['merge', 'task'],
    ):
        fallback = _fallback()

        assert _select(repo, ['tests/test_a.py'], mode=mode, role=role, fallback=fallback) == (fallback, None)

    def test_a_fallback_not_running_the_configured_suite_verbatim_is_left_alone(self, repo: Path):
        fallback = _fallback(f'{SCP_CMD} tests/test_a.py')

        assert _select(repo, ['tests/test_a.py'], fallback=fallback) == (fallback, None)

    def test_a_diff_touching_a_non_test_path_is_left_alone(self, repo: Path):
        fallback = _fallback()

        assert _select(repo, ['src/pkg/mod.py', 'tests/test_a.py'], fallback=fallback) == (fallback, None)


class TestNarrowing:
    def test_runs_the_touched_tests_and_the_repo_wide_readers(self, repo: Path):
        executed, rewrite = _select(repo, ['tests/test_a.py'])

        assert executed.test_command == f"{SCP_CMD} -o 'python_files=tests/test_a.py tests/test_reader.py'"
        tokens = shlex.split(executed.test_command)
        assert tokens[:4] == ['uv', 'run', '--extra', 'dev']
        assert _value_of(tokens, '-m') == 'not slow'
        assert _value_of(tokens, '-n') == 'auto'
        assert _value_of(tokens, '--dist') == 'loadgroup'
        assert _python_files_value(executed.test_command) == ['tests/test_a.py', 'tests/test_reader.py']
        assert executed == dataclasses.replace(_fallback(), test_command=executed.test_command)

        assert rewrite is not None
        assert rewrite.scoped_targets == ('tests/test_a.py', 'tests/test_reader.py')
        assert rewrite.kept_by == (
            ('tests/test_a.py', SelectionReason.TOUCHED_KEPT),
            ('tests/test_reader.py', SelectionReason.REPO_WIDE_KEPT),
        )
        assert rewrite.reason.startswith('pytest:')
        assert 'task 8400' in rewrite.reason
        assert '1 touched test file(s)' in rewrite.reason
        assert '1 repo-wide reader(s)' in rewrite.reason
        assert 'the merge role runs the full suite' in rewrite.reason

    def test_a_touched_reader_is_listed_once_as_touched(self, repo: Path):
        executed, rewrite = _select(repo, ['tests/test_reader.py'])

        assert _python_files_value(executed.test_command) == ['tests/test_reader.py']
        assert rewrite is not None
        assert rewrite.scoped_targets == ('tests/test_reader.py',)
        assert rewrite.kept_by == (('tests/test_reader.py', SelectionReason.TOUCHED_KEPT),)

    def test_a_deleted_declared_test_is_no_target(self, repo: Path):
        executed, rewrite = _select(repo, ['tests/test_a.py', 'tests/test_gone.py'])

        assert _python_files_value(executed.test_command) == ['tests/test_a.py', 'tests/test_reader.py']
        assert rewrite is not None
        assert rewrite.scoped_targets == ('tests/test_a.py', 'tests/test_reader.py')

    def test_the_test_root_defaults_to_tests(self, tmp_path: Path):
        root = init_repo(tmp_path / 'repo', {**LAYOUT, 'pyproject.toml': PYPROJECT_WITHOUT_TESTPATHS})

        executed, rewrite = _select(root, ['tests/test_a.py'])

        assert _python_files_value(executed.test_command) == ['tests/test_a.py', 'tests/test_reader.py']
        assert rewrite is not None
        assert rewrite.scoped_targets == ('tests/test_a.py', 'tests/test_reader.py')

    def test_a_plain_structured_command_narrows_too(self, repo: Path):
        executed, rewrite = _select(repo, ['tests/test_a.py'], test_command='uv run pytest')

        assert executed.test_command == "uv run pytest -o 'python_files=tests/test_a.py tests/test_reader.py'"
        assert rewrite is not None


class TestLogMode:
    def test_runs_the_suite_and_records_the_would_be_selection(self, repo: Path):
        executed, rewrite = _select(repo, ['tests/test_a.py'], mode=SelectorMode.LOG)

        assert executed == _fallback()
        assert rewrite is not None
        assert rewrite.scoped_targets == ()
        assert rewrite.kept_by == ()
        assert rewrite.reason.startswith('pytest:')
        assert 'log mode' in rewrite.reason
        assert '1 touched test file(s)' in rewrite.reason
        assert '1 repo-wide reader(s)' in rewrite.reason
        assert 'tests/test_a.py' in rewrite.reason
        assert 'tests/test_reader.py' in rewrite.reason
