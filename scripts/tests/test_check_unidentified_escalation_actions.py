"""Tests for scripts/check_unidentified_escalation_actions.py, ξ's read-only predicate (S2 ε).

PRD ``plans/review-all-s2-typed-escalation-record-facts-prd.md`` ε / ξ: before ο
turns an unidentified authority-bearing act into a refusal, this check lists
every escalation record whose ``resolved_via`` is ``unidentified`` and whose
file changed inside the window, per queue. It writes nothing.

The records are written through a real ``EscalationQueue``: resolve, park and
a legacy close stamp ``resolved_via`` exactly as the escalation server does.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import check_unidentified_escalation_actions as check
import pytest
from escalation.models import CallerChannel, Escalation
from escalation.queue import EscalationQueue
from escalation.scan import iter_all_escalation_paths
from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV, escalation_queue_dir
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

# The read-only snapshot walks the queues with rglob, which enrols the module in
# the whole-tree guard family with the registered sweep ceiling, as its twin
# test_check_l0_settle_outcomes.py is.
pytestmark = [
    pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]

SCRIPT = Path(check.__file__).resolve()

_WINDOW = '3600'
_TWO_DAYS = 2 * 86400


def _submit(queue: EscalationQueue, task_id: str, *, level: int = 0) -> Escalation:
    esc = Escalation(
        id=queue.make_id(task_id),
        task_id=task_id,
        agent_role='implementer',
        level=level,
        summary=f'check-script record for {task_id}',
        severity='blocking',
        category='scope_violation',
    )
    queue.submit(esc)
    return esc


def _path_of(queue_dir: Path, escalation_id: str) -> Path:
    (path,) = [p for p in iter_all_escalation_paths(queue_dir) if p.stem == escalation_id]
    return path


def _snapshot(*roots: Path) -> dict[Path, tuple[bytes, int]]:
    return {
        path: (path.read_bytes(), path.stat().st_mtime_ns)
        for root in roots for path in sorted(root.rglob('*')) if path.is_file()
    }


def _blocks(out: str) -> dict[str, list[str]]:
    """Each unindented header line, mapped to the indented lines printed under it."""
    blocks: dict[str, list[str]] = {}
    header: str | None = None
    for line in out.splitlines():
        if line and not line[0].isspace():
            header = line
            blocks[header] = []
        elif line.strip() and header is not None:
            blocks[header].append(line)
    return blocks


def _block_for(out: str, queue_dir: Path) -> tuple[str, list[str]]:
    (match,) = [
        (header, lines) for header, lines in _blocks(out).items() if str(queue_dir) in header
    ]
    return match


class _Queues:
    """A project queue listed in the env var, and a separate queue passed with --queue-dir."""

    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / 'proj'
        self.project_dir = escalation_queue_dir(self.root)
        self.project_dir.mkdir(parents=True)
        self.recon_dir = tmp_path / 'recon'
        self.recon_dir.mkdir()
        self.project = EscalationQueue(self.project_dir)
        self.recon = EscalationQueue(self.recon_dir)


@pytest.fixture
def queues(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Queues:
    q = _Queues(tmp_path)
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, str(q.root))
    return q


@pytest.fixture
def seeded(queues: _Queues) -> dict[str, Escalation]:
    """Unidentified hits in both queues, and every kind of record the check must not list."""
    records: dict[str, Escalation] = {}

    records['resolved'] = _submit(queues.project, 'task-unidentified-resolve')
    queues.project.resolve(
        records['resolved'].id, 'closed', dismiss=True, resolution_action='close_only',
        resolved_by='steward', resolved_via=CallerChannel.UNIDENTIFIED,
    )
    records['parked'] = _submit(queues.recon, 'task-unidentified-park', level=1)
    queues.recon.park(
        records['parked'].id, 'parked for a human',
        resolved_by='escalation-watcher', resolved_via=CallerChannel.UNIDENTIFIED,
    )

    records['identified'] = _submit(queues.project, 'task-identified-resolve')
    queues.project.resolve(
        records['identified'].id, 'closed', resolved_by='interactive',
        resolved_via=CallerChannel.IDENTIFIED,
    )
    records['in_process'] = _submit(queues.recon, 'task-in-process-resolve')
    queues.recon.resolve(
        records['in_process'].id, 'closed', resolved_by='steward',
        resolved_via=CallerChannel.IN_PROCESS,
    )
    records['legacy'] = _submit(queues.project, 'task-legacy-resolve')
    queues.project.resolve(records['legacy'].id, 'closed', resolved_by='steward')

    records['old'] = _submit(queues.recon, 'task-unidentified-old')
    queues.recon.resolve(
        records['old'].id, 'closed', resolved_by='steward',
        resolved_via=CallerChannel.UNIDENTIFIED,
    )
    old_path = _path_of(queues.recon_dir, records['old'].id)
    then = time.time() - _TWO_DAYS
    os.utime(old_path, (then, then))
    return records


def test_in_window_unidentified_actions_are_listed_per_queue(
    queues: _Queues, seeded: dict[str, Escalation], capsys: pytest.CaptureFixture[str],
) -> None:
    rc = check.main(['--window-secs', _WINDOW, '--queue-dir', str(queues.recon_dir)])

    out = capsys.readouterr().out
    assert rc == 1, out
    expected = {
        queues.project_dir: [(seeded['resolved'], queues.project)],
        queues.recon_dir: [(seeded['parked'], queues.recon)],
    }
    for queue_dir, hits in expected.items():
        _header, lines = _block_for(out, queue_dir)
        assert len(lines) == len(hits), (queue_dir, lines)
        for (record, queue), line in zip(hits, lines, strict=True):
            stored = queue.get(record.id)
            assert stored is not None
            assert record.id in line
            for fact in (
                str(stored.level), str(stored.status), str(stored.resolution_action),
                str(stored.resolved_by),
            ):
                assert fact in line, (fact, line)
    for name in ('identified', 'in_process', 'legacy', 'old'):
        assert seeded[name].id not in out, (name, out)


def test_no_unidentified_action_exits_zero_with_a_summary_line(
    queues: _Queues, capsys: pytest.CaptureFixture[str],
) -> None:
    esc = _submit(queues.project, 'task-only-identified')
    queues.project.resolve(
        esc.id, 'closed', resolved_by='interactive', resolved_via=CallerChannel.IDENTIFIED,
    )

    rc = check.main(['--window-secs', _WINDOW, '--queue-dir', str(queues.recon_dir)])

    out = capsys.readouterr().out
    assert rc == 0, out
    last = out.strip().splitlines()[-1]
    assert 'no unidentified authority-bearing action' in last, last
    assert '2 queues' in last, last


def test_a_known_root_without_a_queue_is_reported_absent(
    queues: _Queues, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bare_root = tmp_path / 'bare'
    bare_root.mkdir()
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, f'{queues.root},{bare_root}')

    rc = check.main(['--window-secs', _WINDOW])

    out = capsys.readouterr().out
    assert rc == 0, out
    header, lines = _block_for(out, escalation_queue_dir(bare_root))
    assert 'absent' in header, header
    assert lines == []


@pytest.mark.parametrize(
    'argv',
    [
        ['--window-secs', '0'],
        ['--window-secs', '-5'],
        ['--window-secs', _WINDOW, '--queue-dir', 'MISSING'],
    ],
    ids=['zero-window', 'negative-window', 'missing-queue-dir'],
)
def test_usage_errors_exit_2(
    queues: _Queues, tmp_path: Path, argv: list[str],
) -> None:
    argv = [str(tmp_path / 'not-a-dir') if arg == 'MISSING' else arg for arg in argv]
    with pytest.raises(SystemExit) as exc_info:
        check.main(argv)
    assert exc_info.value.code == 2


def test_the_check_writes_nothing(
    queues: _Queues, seeded: dict[str, Escalation],
) -> None:
    before = _snapshot(queues.project_dir, queues.recon_dir)

    check.main(['--window-secs', _WINDOW, '--queue-dir', str(queues.recon_dir)])

    assert _snapshot(queues.project_dir, queues.recon_dir) == before


def test_the_script_runs_as_a_file(tmp_path: Path) -> None:
    empty = tmp_path / 'empty-queue'
    empty.mkdir()
    env = {**os.environ, KNOWN_PROJECT_ROOTS_ENV: ''}

    completed = subprocess.run(
        [sys.executable, str(SCRIPT), '--window-secs', '60', '--queue-dir', str(empty)],
        capture_output=True, text=True, env=env, cwd=tmp_path, check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
