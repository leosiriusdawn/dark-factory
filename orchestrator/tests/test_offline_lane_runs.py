"""``offline_lane_runs.py``: where a lane command runs, and how the lane provisions its worktree.

``command_cwd`` keeps a lane command inside the offline-deep worktree;
``provision_worktree`` provisions that worktree, fail-open.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from shared.lane_probe import LANE_ROLE_VARIABLE, OFFLINE_LANE_ROLE

from orchestrator.config import LaneCommand
from orchestrator.offline_lane_runs import command_cwd, provision_worktree

pytestmark = pytest.mark.medium

_ESCAPES = 'outside the offline-deep worktree'


def test_command_cwd_refuses_a_cwd_resolving_outside_the_worktree(tmp_path: Path):
    worktree, outside = tmp_path / 'wt', tmp_path / 'outside'
    worktree.mkdir()
    outside.mkdir()
    (worktree / 'escape').symlink_to(outside)

    with pytest.raises(ValueError, match=_ESCAPES) as excinfo:
        command_cwd(worktree, LaneCommand(name='q', command='true', cwd='escape'))

    message = str(excinfo.value)
    assert 'offline-lane: q:' in message
    assert "'escape'" in message
    assert str(outside.resolve()) in message
    assert str(worktree.resolve()) in message


def test_command_cwd_refuses_an_escaping_cwd_that_skipped_load_validation(tmp_path: Path):
    worktree = tmp_path / 'wt'
    worktree.mkdir()
    unvalidated = LaneCommand(name='q', command='true').model_copy(update={'cwd': '..'})

    with pytest.raises(ValueError, match=_ESCAPES):
        command_cwd(worktree, unvalidated)


def test_command_cwd_keeps_an_in_tree_cwd(tmp_path: Path):
    worktree = tmp_path / 'wt'
    (worktree / 'sub').mkdir(parents=True)
    (worktree / 'link').symlink_to(worktree / 'sub')

    assert command_cwd(worktree, LaneCommand(name='q', command='true', cwd='sub')) == worktree / 'sub'
    assert command_cwd(worktree, LaneCommand(name='q', command='true', cwd='link')) == worktree / 'link'


def test_command_cwd_accepts_a_worktree_reached_through_a_symlink(tmp_path: Path):
    real = tmp_path / 'wt'
    (real / 'sub').mkdir(parents=True)
    worktree = tmp_path / 'wt-link'
    worktree.symlink_to(real)

    assert command_cwd(worktree, LaneCommand(name='q', command='true')) == worktree
    assert command_cwd(worktree, LaneCommand(name='q', command='true', cwd='sub')) == worktree / 'sub'


_PROVISION_LOGGER = 'orchestrator.offline_lane_runs'
# Far above the suite's 420 s pytest timeout: where the bound is not under test, a hang is the pytest
# timeout's to catch, never a cut-off by provision_worktree that would decide the verdict.
_UNREACHED_BOUND_SECS = 3600.0


def _provision_records(caplog: pytest.LogCaptureFixture, level: int) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name == _PROVISION_LOGGER and record.levelno == level]


@pytest.mark.asyncio
async def test_provision_worktree_runs_the_command_through_the_shell_in_the_worktree_under_the_lane_env(
    tmp_path: Path,
):
    command = f'echo "${LANE_ROLE_VARIABLE}" > provisioned'

    provisioned = await provision_worktree(tmp_path, command, _UNREACHED_BOUND_SECS)

    assert provisioned is True
    assert (tmp_path / 'provisioned').read_text().strip() == OFFLINE_LANE_ROLE


@pytest.mark.asyncio
async def test_provision_worktree_with_an_empty_command_runs_nothing(tmp_path: Path):
    assert await provision_worktree(tmp_path, '', _UNREACHED_BOUND_SECS) is True
    assert list(tmp_path.iterdir()) == []


@pytest.mark.asyncio
async def test_provision_worktree_reports_a_failing_command_with_its_exit_status_and_output_tail(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.INFO, logger=_PROVISION_LOGGER)
    command = 'echo jsdom-missing; exit 3'

    assert await provision_worktree(tmp_path, command, _UNREACHED_BOUND_SECS) is False

    [warning] = _provision_records(caplog, logging.WARNING)
    message = warning.getMessage()
    assert command in message
    assert 'exit 3' in message
    assert 'jsdom-missing' in message


@pytest.mark.asyncio
@pytest.mark.timeout(30)
@pytest.mark.timing(reason='provision_worktree cuts off a command that outlives its bound')
async def test_provision_worktree_cuts_off_a_command_that_outlives_its_bound(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.INFO, logger=_PROVISION_LOGGER)

    assert await provision_worktree(tmp_path, 'sleep 30', 0.5) is False

    [error] = _provision_records(caplog, logging.ERROR)
    assert 'timed out' in error.getMessage()


@pytest.mark.asyncio
async def test_provision_worktree_that_cannot_start_returns_false_rather_than_raising(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.INFO, logger=_PROVISION_LOGGER)

    assert await provision_worktree(tmp_path / 'missing', 'true', _UNREACHED_BOUND_SECS) is False

    assert _provision_records(caplog, logging.ERROR)
