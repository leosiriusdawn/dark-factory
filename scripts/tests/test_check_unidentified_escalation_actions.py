"""Tests for scripts/check_unidentified_escalation_actions.py, ξ's read-only predicate (S2 ε).

PRD ``plans/review-all-s2-typed-escalation-record-facts-prd.md`` ε / ξ: before ο
turns an unidentified resolve, park or promote into a refusal, this check lists
every escalation record whose file changed inside the window and whose
``resolved_via`` is ``unidentified``, or which a header-less promote minted
(``filed_via`` ``unidentified`` on a level-2 record with members), per queue.
It refuses to vouch for a scan that read nothing, or that could not read a
record in the window. It writes nothing.

The records are written through a real ``EscalationQueue``: resolve, park and
a legacy close stamp ``resolved_via`` exactly as the escalation server does.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import check_unidentified_escalation_actions as check
import pytest
from escalation.models import PROMOTED_LEVEL, CallerChannel, Escalation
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
    assert 'no unidentified resolve, park or promote' in last, last
    assert 'authority-bearing' not in out, out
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


@pytest.mark.parametrize('roots', ['', 'BARE'], ids=['no-known-root', 'only-a-root-without-a-queue'])
def test_a_check_that_scanned_no_queue_exits_2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    roots: str,
) -> None:
    """A run that looked at nothing must not read as a green predicate."""
    if roots == 'BARE':
        bare_root = tmp_path / 'bare'
        bare_root.mkdir()
        roots = str(bare_root)
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, roots)

    rc = check.main(['--window-secs', _WINDOW])

    out = capsys.readouterr().out
    assert rc == 2, out
    last = out.strip().splitlines()[-1]
    assert 'no escalation queue was scanned' in last, last
    assert KNOWN_PROJECT_ROOTS_ENV in last and '--queue-dir' in last, last


def _unknown_channel(path: Path) -> None:
    record = json.loads(path.read_text())
    record['resolved_via'] = 'carrier_pigeon'
    path.write_text(json.dumps(record))


def _not_json(path: Path) -> None:
    path.write_text('{not json')


def _unreadable(path: Path) -> None:
    path.chmod(0)


_UNREAD = {
    'unknown-channel': (_unknown_channel, 'unparsable'),
    'not-json': (_not_json, 'unparsable'),
    'unreadable': (_unreadable, 'unreadable'),
}


@pytest.fixture(params=sorted(_UNREAD))
def unread_record(
    request: pytest.FixtureRequest, queues: _Queues,
) -> Iterator[tuple[Path, str]]:
    """An in-window project record the check cannot read, and the reason it must print."""
    corrupt, reason = _UNREAD[request.param]
    if reason == 'unreadable' and os.geteuid() == 0:
        pytest.skip('root reads a mode-0 file')
    esc = _submit(queues.project, f'task-unread-{request.param}')
    path = _path_of(queues.project_dir, esc.id)
    corrupt(path)
    yield path, reason
    path.chmod(0o644)


def test_a_record_the_check_cannot_read_makes_the_scan_incomplete(
    queues: _Queues, unread_record: tuple[Path, str], capsys: pytest.CaptureFixture[str],
) -> None:
    path, reason = unread_record

    rc = check.main(['--window-secs', _WINDOW, '--queue-dir', str(queues.recon_dir)])

    out = capsys.readouterr().out
    assert rc == 3, out
    _header, lines = _block_for(out, queues.project_dir)
    assert [line for line in lines if str(path) in line and reason in line], (path, reason, lines)
    assert 'incomplete' in out.strip().splitlines()[-1], out


def test_an_unread_record_beside_a_finding_still_exits_1_and_is_listed(
    queues: _Queues, unread_record: tuple[Path, str], capsys: pytest.CaptureFixture[str],
) -> None:
    path, reason = unread_record
    hit = _submit(queues.recon, 'task-unidentified-beside-unread')
    queues.recon.resolve(
        hit.id, 'closed', resolved_by='steward', resolved_via=CallerChannel.UNIDENTIFIED,
    )

    rc = check.main(['--window-secs', _WINDOW, '--queue-dir', str(queues.recon_dir)])

    out = capsys.readouterr().out
    assert rc == 1, out
    assert hit.id in out, out
    _header, lines = _block_for(out, queues.project_dir)
    assert [line for line in lines if str(path) in line and reason in line], (path, reason, lines)


def test_an_out_of_window_unread_record_is_not_read(
    queues: _Queues, capsys: pytest.CaptureFixture[str],
) -> None:
    esc = _submit(queues.project, 'task-old-corrupt')
    path = _path_of(queues.project_dir, esc.id)
    _not_json(path)
    then = time.time() - _TWO_DAYS
    os.utime(path, (then, then))

    rc = check.main(['--window-secs', _WINDOW])

    out = capsys.readouterr().out
    assert rc == 0, out
    assert str(path) not in out, out


def _mint_l2(
    queue: EscalationQueue, task_id: str, *, filed_via: CallerChannel, members: list[str],
) -> Escalation:
    """A level-2 record as a promote's create step writes it: members, filed_via and resolved_via."""
    esc = Escalation(
        id=queue.make_id(task_id),
        task_id=task_id,
        agent_role='escalation-watcher-auto',
        level=PROMOTED_LEVEL,
        summary=f'promoted cluster for {task_id}',
        severity='blocking',
        category='design_concern',
        members=members,
        root_cause=f'root cause of {task_id}',
        filed_via=filed_via,
        resolved_via=filed_via,
    )
    queue.submit(esc)
    return esc


@pytest.mark.parametrize('later', ['identified-fold', 'identified-close', 'in-process-close'])
def test_a_header_less_promote_mint_is_listed_after_a_later_write_restamps_it(
    queues: _Queues, capsys: pytest.CaptureFixture[str], later: str,
) -> None:
    """resolved_via is last-writer; the mint's filed_via is never rewritten, so the mint stays visible."""
    first = _submit(queues.project, 'task-member-first', level=1)
    l2 = _mint_l2(
        queues.project, 'task-header-less-mint', filed_via=CallerChannel.UNIDENTIFIED,
        members=[first.id],
    )
    if later == 'identified-fold':
        second = _submit(queues.project, 'task-member-second', level=1)
        queues.project.add_members_to_l2(
            l2.id, [second.id], resolved_via=CallerChannel.IDENTIFIED,
        )
    elif later == 'identified-close':
        queues.project.resolve(
            l2.id, 'decided', resolved_by='interactive', resolution_class='benign',
            resolved_via=CallerChannel.IDENTIFIED,
        )
    else:
        queues.project.resolve(l2.id, 'moot', resolved_by='moot-sweep', resolution_class='benign')
    stored = queues.project.get(l2.id)
    assert stored is not None
    assert stored.resolved_via is not CallerChannel.UNIDENTIFIED
    assert stored.filed_via is CallerChannel.UNIDENTIFIED

    rc = check.main(['--window-secs', _WINDOW])

    out = capsys.readouterr().out
    assert rc == 1, out
    _header, lines = _block_for(out, queues.project_dir)
    (line,) = lines
    assert l2.id in line and 'filed_via' in line, line


@pytest.mark.parametrize(
    ('level', 'members', 'filed_via'),
    [
        (PROMOTED_LEVEL, [], CallerChannel.UNIDENTIFIED),
        (PROMOTED_LEVEL, ['esc-member-1'], CallerChannel.IDENTIFIED),
        (PROMOTED_LEVEL, ['esc-member-1'], CallerChannel.IN_PROCESS),
        (1, ['esc-member-1'], CallerChannel.UNIDENTIFIED),
    ],
    ids=['level-2-without-members', 'identified-mint', 'in-process-mint', 'level-1'],
)
def test_a_filing_that_is_not_a_header_less_promote_mint_is_not_listed(
    queues: _Queues, capsys: pytest.CaptureFixture[str],
    level: int, members: list[str], filed_via: CallerChannel,
) -> None:
    """A header-less filing is never refused, so only a promote's mint counts by filed_via."""
    esc = Escalation(
        id=queues.project.make_id('task-filing'),
        task_id='task-filing',
        agent_role='harness-sentinel',
        level=level,
        summary='a filing, not a promote',
        severity='blocking',
        category='design_concern',
        members=members,
        filed_via=filed_via,
    )
    queues.project.submit(esc)

    rc = check.main(['--window-secs', _WINDOW])

    out = capsys.readouterr().out
    assert rc == 0, out
    assert esc.id not in out, out


def test_the_script_runs_as_a_file(tmp_path: Path) -> None:
    empty = tmp_path / 'empty-queue'
    empty.mkdir()
    env = {**os.environ, KNOWN_PROJECT_ROOTS_ENV: ''}

    completed = subprocess.run(
        [sys.executable, str(SCRIPT), '--window-secs', '60', '--queue-dir', str(empty)],
        capture_output=True, text=True, env=env, cwd=tmp_path, check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
