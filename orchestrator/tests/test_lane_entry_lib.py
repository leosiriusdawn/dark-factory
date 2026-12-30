"""Contract for ``orchestrator/scripts/warm-lane/lib_lane_entry.sh``.

The lib answers two questions ``warm-lane-gc.sh`` asks about each entry of a
worktrees dir: does its name match a glob list, and is it a git worktree?  These
cases source the SHIPPED lib in a fresh bash, under the ``set -euo pipefail``
its caller runs with.  What gc does with the answers is the bash suite's
(``warm-lane/test_warm_lane_gc.sh``, Block U among others), which runs
post-merge only.

Ported from W1-W10 of reify's ``tests/infra/test_warm_lane_audit.sh``.
"""
from __future__ import annotations

import subprocess
from pathlib import Path
from typing import NamedTuple

import pytest
from shared.testing_git_checkout import git_main_repo
from shared.testing_own_time import run_on_own_time
from test_warm_lane_scripts_shipped import _BASH, WARM_LANE_SCRIPT_DIR, _sanitized_env

pytestmark = pytest.mark.medium

LIB = WARM_LANE_SCRIPT_DIR / 'lib_lane_entry.sh'

_CHILD_OWN_TIME_BUDGET_SECS = 60.0


class Answer(NamedTuple):
    """Everything one call did: a yes or a no is its status and nothing printed."""

    status: int
    stdout: str
    stderr: str


YES = Answer(0, '', '')
NO = Answer(1, '', '')


def _bash(
    script: str, *args: object, env: dict[str, str] | None = None, cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    return run_on_own_time(
        [_BASH, '-c', f'set -euo pipefail; {script}', '_', *(str(arg) for arg in args)],
        budget=_CHILD_OWN_TIME_BUDGET_SECS,
        env=_sanitized_env() if env is None else env,
        cwd=cwd,
    )


def _call(
    function: str, *args: object, env: dict[str, str] | None = None, cwd: Path | None = None,
) -> Answer:
    done = _bash('source "$1"; shift; "$@"', LIB, function, *args, env=env, cwd=cwd)
    return Answer(done.returncode, done.stdout, done.stderr)


class TestMatchesGlob:
    """``lane_entry_matches_glob <value> <comma-separated-globs>``."""

    @pytest.mark.parametrize(
        ('value', 'globs', 'answer'),
        [
            pytest.param('_lane-1', '_lane-*', YES, id='W1-one-glob'),
            pytest.param('_spec-1', '_lane-*,_spec-*', YES, id='W2-later-element'),
            pytest.param('task-1', '_lane-*,_spec-*', NO, id='W3-no-element'),
            pytest.param('task-1', '', NO, id='W4-empty-list'),
        ],
    )
    def test_answers(self, value: str, globs: str, answer: Answer) -> None:
        assert _call('lane_entry_matches_glob', value, globs) == answer

    def test_w5_a_glob_is_never_expanded_against_the_callers_cwd(self, tmp_path: Path) -> None:
        """An expanded glob is a literal decoy name, so a protect list fails OPEN."""
        (tmp_path / '_mainsweep-decoy').mkdir()
        expanded = _bash('printf "%s" _mainsweep-*', cwd=tmp_path).stdout
        assert expanded == '_mainsweep-decoy', 'fixture is vacuous: the glob does not expand'

        answer = _call(
            'lane_entry_matches_glob', '_mainsweep-abcd1234', '_merge-*,_mainsweep-*',
            cwd=tmp_path,
        )

        assert answer == YES

    def test_w6_matching_runs_no_external_command(self) -> None:
        done = _bash('source "$1"; PATH=/nonexistent; lane_entry_matches_glob a "x,a"', LIB)
        assert (done.returncode, done.stderr) == (0, '')


class TestIsGitWorktree:
    """``lane_entry_is_git_worktree <dir>``."""

    def test_w7_a_work_tree(self, tmp_path: Path) -> None:
        assert _call('lane_entry_is_git_worktree', git_main_repo(tmp_path / 'repo')) == YES

    def test_w8_a_git_dir(self, tmp_path: Path) -> None:
        repo = git_main_repo(tmp_path / 'repo')
        assert _call('lane_entry_is_git_worktree', repo / '.git') == YES

    def test_w9_a_plain_directory_answers_1_not_gits_128(self, tmp_path: Path) -> None:
        plain = tmp_path / 'plain'
        plain.mkdir()
        # The ceiling keeps the answer off whatever repository tmp_path sits under.
        env = _sanitized_env(ceiling=tmp_path)
        assert _call('lane_entry_is_git_worktree', plain, env=env) == NO

    def test_w10_a_regular_file(self, tmp_path: Path) -> None:
        regular = tmp_path / 'file'
        regular.touch()
        assert _call('lane_entry_is_git_worktree', regular) == NO

    def test_w10_a_missing_path(self, tmp_path: Path) -> None:
        assert _call('lane_entry_is_git_worktree', tmp_path / 'missing') == NO

    def test_w10_an_empty_argument(self) -> None:
        assert _call('lane_entry_is_git_worktree', '') == NO
