"""Where one verify's legs stream their output: a fresh file for every run of every leg."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from orchestrator.leg_logs import LegLogs


def _written_run(logs: LegLogs, module: str, leg: str, text: str = 'output') -> Path:
    path = logs.new_run(module, leg)
    assert path is not None
    path.write_text(text)
    return path


def test_a_new_run_is_a_log_under_a_root_made_on_demand(tmp_path: Path) -> None:
    root = tmp_path / 'not' / 'yet' / 'made'

    path = LegLogs(root).new_run('alpha', 'test')

    assert path is not None
    assert path.suffix == '.log'
    assert path.is_relative_to(root)
    assert path.parent.is_dir()


def test_a_retry_gets_its_own_file_and_becomes_the_last_run(tmp_path: Path) -> None:
    logs = LegLogs(tmp_path)

    first = _written_run(logs, 'alpha', 'test', 'first')
    second = _written_run(logs, 'alpha', 'test', 'second')

    assert second != first
    assert first.read_text() == 'first'
    assert logs.last_run('alpha', 'test') == second


def test_no_two_legs_share_a_file(tmp_path: Path) -> None:
    logs = LegLogs(tmp_path)
    legs = [
        (module, leg)
        for module in ('scripts', 'tests/scripts', 'alpha')
        for leg in ('test', 'lint')
    ]

    paths = {_written_run(logs, module, leg) for module, leg in legs}

    assert len(paths) == len(legs)


def test_a_leg_that_never_ran_has_no_last_run(tmp_path: Path) -> None:
    logs = LegLogs(tmp_path)
    _written_run(logs, 'alpha', 'test')

    assert logs.last_run('alpha', 'lint') is None


def test_a_root_that_cannot_be_made_costs_the_log_and_raises_nothing(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    (tmp_path / 'file').write_text('not a directory')

    with caplog.at_level(logging.WARNING):
        path = LegLogs(tmp_path / 'file' / 'logs').new_run('alpha', 'lint')

    assert path is None
    [record] = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert 'alpha' in record.getMessage()
    assert 'lint' in record.getMessage()
