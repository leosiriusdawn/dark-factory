"""`orchestrator host-disk`: the disk bench's reprobe reads a verify host's free disk through it (task 7038)."""

import shutil
from pathlib import Path
from typing import NoReturn

import pytest
from _verify_host_fakes import nearest_existing
from click.testing import CliRunner

from orchestrator.cli import main
from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.host_disk import parse_host_disk_reply


def _host_config(tmp_path: Path) -> Path:
    config_file = tmp_path / 'host.yaml'
    config_file.write_text(f'project_root: {tmp_path}\n')
    return config_file


def test_prints_one_reading_of_the_worktree_volume_against_the_floor(tmp_path: Path) -> None:
    config_file = _host_config(tmp_path)
    worktree_base = GitOps(OrchestratorConfig(project_root=tmp_path).git, tmp_path).worktree_base

    r = CliRunner().invoke(main, ['host-disk', '--min-free-disk-bytes', '7', '--config', str(config_file)])

    assert r.exit_code == 0, r.output
    (line,) = r.stdout.splitlines()
    reading = parse_host_disk_reply(line)
    assert reading.floor_bytes == 7
    assert reading.path == str(nearest_existing(worktree_base))


def test_an_unreadable_volume_exits_1_printing_no_reading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_file = _host_config(tmp_path)

    def _unreadable(path: object) -> NoReturn:
        raise OSError(5, 'Input/output error', str(path))

    monkeypatch.setattr(shutil, 'disk_usage', _unreadable)

    r = CliRunner().invoke(main, ['host-disk', '--min-free-disk-bytes', '7', '--config', str(config_file)])

    assert r.exit_code == 1, r.output
    assert r.stdout == ''
    assert 'cannot read the worktree volume' in r.stderr
