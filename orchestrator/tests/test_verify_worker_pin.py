"""``verify_worker_pin.pin_ini_literal_worker_count``: one command, or each `&&` segment (task 3589).

Driven only through its signature, with a dict-backed worktree reader.
"""

from __future__ import annotations

import shlex

import pytest
from _serial_recovery_helpers import pyproject_with_addopts

from orchestrator.verify_cmd import (
    ChainSegment,
    applied_worker_count,
    parse_config_command,
    split_and_chain_segments,
    worker_count_values,
)
from orchestrator.verify_worker_pin import pin_ini_literal_worker_count

_LITERAL = pyproject_with_addopts(('-n', '8', '--dist', 'loadgroup'))
_AUTO = pyproject_with_addopts(('-n', 'auto', '--dist', 'loadgroup'))
_SERIAL = pyproject_with_addopts(('-m', 'not slow'))

_READ = {
    'a/pyproject.toml': _LITERAL,
    'b/pyproject.toml': _AUTO,
    'c/pyproject.toml': _SERIAL,
}.get

_SINGLE = 'uv run --directory a pytest tests/ --timeout=300'
_HISTORY_SHAPED = ' && '.join(
    f"uv run --directory {member} pytest tests/ -m 'reads_git_history' --timeout=300"
    for member in ('a', 'b', 'c')
)


def _segments(command: str) -> list[ChainSegment]:
    segments = split_and_chain_segments(command)
    assert segments is not None, command
    return segments


def test_a_single_command_over_an_ini_literal_runs_at_n():
    result = pin_ini_literal_worker_count(_SINGLE, '16', _READ)

    assert applied_worker_count(parse_config_command(result).base_flags) == '16', result


def test_a_chain_pins_only_its_ini_literal_segments():
    result = pin_ini_literal_worker_count(_HISTORY_SHAPED, '16', _READ)

    pinned_a, kept_b, kept_c = _segments(result)
    _, original_b, original_c = _segments(_HISTORY_SHAPED)
    assert applied_worker_count(shlex.split(pinned_a.command)) == '16', pinned_a.command
    assert kept_b.command == original_b.command
    assert kept_c.command == original_c.command


def test_each_segment_reads_the_addopts_under_its_own_cwd():
    command = 'cd a && uv run pytest tests/ && cd ../c && uv run pytest tests/'

    result = pin_ini_literal_worker_count(command, '16', _READ)

    assert result == 'cd a && uv run pytest tests/ -n 16 && cd ../c && uv run pytest tests/'


def test_a_segment_naming_its_own_worker_count_keeps_it():
    command = 'uv run --directory a pytest tests/ -n 4 && uv run --directory c pytest tests/'

    result = pin_ini_literal_worker_count(command, '16', _READ)

    named, _ = _segments(result)
    assert worker_count_values(shlex.split(named.command)) == ['4'], named.command


@pytest.mark.parametrize('command', [_SINGLE, _HISTORY_SHAPED])
@pytest.mark.parametrize('n', ['', 'auto'])
def test_no_literal_count_leaves_the_command_alone(command, n):
    assert pin_ini_literal_worker_count(command, n, _READ) == command


def test_a_chain_segmentation_refuses_is_left_alone():
    command = 'uv run --directory a pytest tests/ ; uv run --directory a pytest tests/'

    assert pin_ini_literal_worker_count(command, '16', _READ) == command
