"""scripts/migrate_cancel_reasons.py: stamp a legacy cancel_reason on every pre-gate cancelled row.

Contract: plans/cancel-with-children-prd.md, the task-8264 amendment (task 14074: the write goes
through the stamp_legacy_cancel_reason seam, never update_task). Drives main(argv) in-process over an
injected post callable that serves get_tasks and emulates the seam, and over main's default
one-session transport against a StubMcpServer and against a port that refuses connections. What a
stamp writes is shared.legacy_cancel_reason's, pinned in shared/tests/test_legacy_cancel_reason.py.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import migrate_cancel_reasons
import pytest
from shared.cancel_dispositions import (
    CancelReason,
    CancelReasonKind,
    reason_record_to_json,
    stamp_reason,
)
from shared.legacy_cancel_reason import plan_legacy_stamp
from shared.project_layout import tasks_db
from shared.testing_mcp_stub import StubMcpServer
from shared.testing_sockets import refused_port

_VALID = reason_record_to_json(
    stamp_reason(
        CancelReason(kind=CancelReasonKind.MOOT),
        stamped_at=datetime(2026, 12, 15, tzinfo=UTC),
        stamped_by='claude-x',
    )
)
_SERVER_NOW = datetime(2026, 12, 17, tzinfo=UTC)


class FakeStore:
    """A post(url, tool, arguments, *, timeout) callable over per-root task rows."""

    def __init__(self, projects: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
        self.projects = {
            root: {str(row['id']): copy.deepcopy(dict(row)) for row in rows}
            for root, rows in projects.items()
        }
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.raising: set[str] = set()
        self.erroring: set[str] = set()

    def __call__(self, url: str, tool: str, arguments: dict[str, Any], *, timeout: float) -> Any:
        self.calls.append((tool, copy.deepcopy(arguments)))
        root = arguments['project_root']
        if root in self.raising:
            raise ConnectionError('fused-memory unreachable')
        if root in self.erroring:
            return {'error': 'store exploded', 'error_type': 'BoomError'}
        rows = self.projects[root]
        if tool == 'get_tasks':
            wanted = set(arguments['statuses'])
            return {'tasks': [copy.deepcopy(row) for row in rows.values() if row['status'] in wanted]}
        if tool == 'stamp_legacy_cancel_reason':
            return self._stamp(rows[arguments['id']], arguments)
        if tool == 'update_task':
            raise AssertionError('the migration never writes through update_task')
        raise AssertionError(f'unexpected tool {tool}')

    @staticmethod
    def _stamp(row: dict[str, Any], arguments: Mapping[str, Any]) -> dict[str, Any]:
        """The server's seam: refuse a live row, no-op on a record, else merge the planned stamp."""
        task_id = arguments['id']
        if row['status'] != 'cancelled':
            return {
                'success': False, 'error': 'legacy_cancel_reason_refused',
                'error_type': 'LegacyCancelReasonRefusedError', 'task_id': task_id,
                'reason_code': 'not_cancelled', 'status': row['status'],
            }
        metadata = row.get('metadata') or {}
        if (stamp := plan_legacy_stamp(metadata)) is None:
            return {'success': True, 'id': task_id, 'stamped': False, 'cancel_reason': metadata['cancel_reason']}
        fields = stamp.fields(stamped_at=_SERVER_NOW, stamped_by=arguments['agent_id'])
        row['metadata'] = {**metadata, **fields}
        return {'success': True, 'id': task_id, 'stamped': True, 'cancel_reason': fields['cancel_reason']}

    def stamps(self) -> list[dict[str, Any]]:
        return [arguments for tool, arguments in self.calls if tool == 'stamp_legacy_cancel_reason']


def _project(tmp_path: Path, name: str = 'proj') -> Path:
    root = tmp_path / name
    tasks_db(root).parent.mkdir(parents=True)
    tasks_db(root).touch()
    return root


def _row(task_id: int, metadata: dict[str, Any] | None, status: str = 'cancelled') -> dict[str, Any]:
    return {'id': task_id, 'status': status, 'metadata': metadata}


def _run(store: FakeStore, *argv: str) -> int:
    return migrate_cancel_reasons.main(list(argv), post=store)


@pytest.fixture
def root(tmp_path: Path) -> Path:
    return _project(tmp_path)


@pytest.fixture
def store(root: Path) -> FakeStore:
    return FakeStore({
        str(root): [
            _row(1, {'x_cancel_reason': 'old', 'superseded_by': [9]}),
            _row(2, {'cancellation_reason': 'dup'}),
            _row(3, {'files': ['a']}),
            _row(4, {'cancel_reason': _VALID}),
            _row(5, {'cancel_reason': {'kind': 'nope'}}),
            _row(6, {'x_cancel_reason': 'live'}, status='pending'),
            _row(7, {'cancel_reason': 'subsumed by #8949', 'x_subsumed_by': [8949]}),
            _row(8, {'cancel_reason': 'free text', 'x_cancel_reason': 'other text'}),
        ],
    })


def test_a_dry_run_writes_nothing_and_reports_what_it_would_stamp(
    root: Path, store: FakeStore, capsys: pytest.CaptureFixture[str],
) -> None:
    code = _run(store, '--project-root', str(root))

    out = capsys.readouterr().out
    assert code == 0
    assert store.stamps() == []
    assert str(root) in out
    assert '1, 2, 3, 5, 7, 8' in out
    assert 'x_cancel_reason: 4' in out
    assert 'x_cancel_reason_2: 1' in out
    assert 'pre-gate cancel_reason moved aside to x_cancel_reason[_<n>]: 5, 7, 8' in out
    assert 'x_subsumed_by: 1' in out
    assert 'cancellation_reason: 1' in out
    assert 'superseded_by: 1' in out


def test_apply_stamps_each_unstamped_row_through_the_seam(root: Path, store: FakeStore) -> None:
    code = _run(store, '--project-root', str(root), '--apply')

    assert code == 0
    stamps = store.stamps()
    assert sorted(arguments['id'] for arguments in stamps) == ['1', '2', '3', '5', '7', '8']
    for arguments in stamps:
        assert arguments == {
            'project_root': str(root),
            'id': arguments['id'],
            'agent_id': migrate_cancel_reasons.MIGRATION_AGENT_ID,
        }
    assert migrate_cancel_reasons.MIGRATION_AGENT_ID == 'migrate-cancel-reasons'
    assert 'update_task' not in {tool for tool, _ in store.calls}


def test_a_valid_reason_is_skipped(root: Path, store: FakeStore) -> None:
    _run(store, '--project-root', str(root), '--apply')

    assert '4' not in {arguments['id'] for arguments in store.stamps()}
    assert store.projects[str(root)]['4']['metadata']['cancel_reason'] == _VALID


def test_an_apply_reports_what_it_stamped_and_moved_aside(
    root: Path, store: FakeStore, capsys: pytest.CaptureFixture[str],
) -> None:
    _run(store, '--project-root', str(root), '--apply')

    out = capsys.readouterr().out
    assert 'stamped legacy (6): 1, 2, 3, 5, 7, 8' in out
    assert 'pre-gate cancel_reason moved aside to x_cancel_reason[_<n>]: 5, 7, 8' in out
    assert 'already stamped' not in out


def test_a_row_stamped_between_the_read_and_the_write_is_not_reported_as_stamped(
    root: Path, store: FakeStore, capsys: pytest.CaptureFixture[str],
) -> None:
    # A reopen then a reasoned re-cancel lands on row 7 after get_tasks: the seam answers
    # stamped False and writes nothing, so the report must not count it as stamped.
    def post(url: str, tool: str, arguments: dict[str, Any], *, timeout: float) -> Any:
        if tool == 'stamp_legacy_cancel_reason' and arguments['id'] == '7':
            store.projects[arguments['project_root']]['7']['metadata']['cancel_reason'] = _VALID
        return store(url, tool, arguments, timeout=timeout)

    code = migrate_cancel_reasons.main(['--project-root', str(root), '--apply'], post=post)

    out = capsys.readouterr().out
    assert code == migrate_cancel_reasons.MigrationExit.OK
    assert 'stamped legacy (5): 1, 2, 3, 5, 8' in out
    assert 'pre-gate cancel_reason moved aside to x_cancel_reason[_<n>]: 5, 8' in out
    assert 'x_subsumed_by' not in out
    assert 'already stamped at write time, not written (1): 7' in out
    assert store.projects[str(root)]['7']['metadata']['cancel_reason'] == _VALID


def test_a_write_that_fails_mid_apply_stops_the_run_and_fails_it(
    root: Path, store: FakeStore, capsys: pytest.CaptureFixture[str],
) -> None:
    landed: list[str] = []

    def post(url: str, tool: str, arguments: dict[str, Any], *, timeout: float) -> Any:
        if tool == 'stamp_legacy_cancel_reason' and landed:
            return {'error': 'disk full', 'error_type': 'BoomError'}
        reply = store(url, tool, arguments, timeout=timeout)
        if tool == 'stamp_legacy_cancel_reason':
            landed.append(arguments['id'])
        return reply

    code = migrate_cancel_reasons.main(['--project-root', str(root), '--apply'], post=post)

    out = capsys.readouterr().out
    assert code == migrate_cancel_reasons.MigrationExit.FAILED
    assert len(landed) == 1
    assert 'FAILED after 1 write(s)' in out
    assert 'BoomError' in out


def test_a_stamp_the_seam_refuses_fails_the_run(
    root: Path, store: FakeStore, capsys: pytest.CaptureFixture[str],
) -> None:
    # A row reopened between the read and the write: the seam refuses it as not cancelled.
    def post(url: str, tool: str, arguments: dict[str, Any], *, timeout: float) -> Any:
        if tool == 'stamp_legacy_cancel_reason':
            store.projects[arguments['project_root']][arguments['id']]['status'] = 'pending'
        return store(url, tool, arguments, timeout=timeout)

    code = migrate_cancel_reasons.main(['--project-root', str(root), '--apply'], post=post)

    out = capsys.readouterr().out
    assert code == migrate_cancel_reasons.MigrationExit.FAILED
    assert 'FAILED after' in out
    assert 'legacy_cancel_reason_refused' in out


def test_a_second_apply_writes_nothing(root: Path, store: FakeStore) -> None:
    _run(store, '--project-root', str(root), '--apply')
    written = len(store.stamps())

    _run(store, '--project-root', str(root), '--apply')

    assert len(store.stamps()) == written


@pytest.mark.parametrize('failure', ['raising', 'erroring'])
def test_a_store_that_does_not_answer_fails_the_run_and_never_reads_as_none(
    root: Path, store: FakeStore, capsys: pytest.CaptureFixture[str], failure: str,
) -> None:
    getattr(store, failure).add(str(root))

    code = _run(store, '--project-root', str(root), '--apply')

    out = capsys.readouterr().out
    assert code != 0
    assert 'UNREADABLE' in out
    assert ('ConnectionError' if failure == 'raising' else 'BoomError') in out
    assert 'none' not in out.lower().split()


@pytest.mark.medium
def test_mains_default_transport_carries_the_whole_run_over_one_mcp_session(root: Path, store: FakeStore) -> None:
    with StubMcpServer(stateful=False, tools=lambda name, arguments: store('', name, dict(arguments), timeout=0)) as stub:
        code = migrate_cancel_reasons.main(['--project-root', str(root), '--apply', '--fused-memory-url', stub.url])

        initializes = [
            request for request in stub.requests
            if isinstance(request.body, dict) and request.body.get('method') == 'initialize'
        ]

    assert code == 0
    assert sorted(arguments['id'] for arguments in store.stamps()) == ['1', '2', '3', '5', '7', '8']
    assert len(initializes) == 1


@pytest.mark.medium
def test_mains_default_transport_reports_an_unreachable_store_as_unreadable_and_fails_the_run(
    root: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    # The session opens on the first call, inside the store boundary, so a refused connection is one
    # project's UNREADABLE line and exit 1, never a traceback out of main.
    with refused_port() as port:
        code = migrate_cancel_reasons.main(['--project-root', str(root), '--fused-memory-url', f'http://127.0.0.1:{port}'])

    out = capsys.readouterr().out
    assert code == migrate_cancel_reasons.MigrationExit.FAILED
    assert 'UNREADABLE' in out
    assert str(root) in out
