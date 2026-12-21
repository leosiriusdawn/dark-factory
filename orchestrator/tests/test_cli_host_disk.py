"""`orchestrator host-disk`: the disk bench's reprobe reads a verify host's free disk through it (task 7038)."""

from pathlib import Path

from click.testing import CliRunner

from orchestrator.cli import main
from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.host_disk import parse_host_disk_reply


def _nearest_existing(path: Path) -> Path:
    while not path.exists():
        path = path.parent
    return path


def test_prints_one_reading_of_the_worktree_volume_against_the_floor(tmp_path: Path) -> None:
    config_file = tmp_path / 'host.yaml'
    config_file.write_text(f'project_root: {tmp_path}\n')
    worktree_base = GitOps(OrchestratorConfig(project_root=tmp_path).git, tmp_path).worktree_base

    r = CliRunner().invoke(main, ['host-disk', '--min-free-disk-bytes', '7', '--config', str(config_file)])

    assert r.exit_code == 0, r.output
    (line,) = r.stdout.splitlines()
    reading = parse_host_disk_reply(line)
    assert reading.floor_bytes == 7
    assert reading.path == str(_nearest_existing(worktree_base))
