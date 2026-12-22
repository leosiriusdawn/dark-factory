"""Tests for the get_task_escalation_history escalation MCP tool.

PRD ``plans/escalation-store-ambiguity-prd.md`` task β / boundary test B6.
``get_task_escalation_history`` is a thin, envelope-shaping wrapper over
task 3023's ``get_task_escalations`` (escalation/src/escalation/server.py:951)
— it does not re-scan the queue or re-serialize records itself; it calls the
sibling tool and reshapes the returned list into a self-describing envelope
(``{task_id, count, level_filter, escalations}``).

The archive-inclusive PRIMITIVE this tool relies on (the two-tier
queue-root + ``archive/<date>/`` scan) is already covered by
``test_server.py:426-571`` (``TestGetTaskEscalations``) and
``test_queue.py:366``. This file does not re-litigate that coverage — it
covers only what THIS tool adds on top of the sibling: the envelope shape,
the delegation, the ``level_filter`` echo, and the no-``status`` safety pin
(a caller must not be able to narrow this tool back to the pending-only
fast path — that is the exact false-absence trap this PRD exists to
remove).

Drives the tool through ``_tool_calls.py::call_tool``.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _pending_tool_fixtures import _get_pending
from _tool_calls import call_tool

from escalation import archive
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from escalation.server import create_server


async def _history(server: Any, **kwargs: Any) -> dict[str, Any]:
    return await call_tool(server, 'get_task_escalation_history', **kwargs)


@pytest.mark.asyncio
class TestGetTaskEscalationHistoryTool:
    """get_task_escalation_history(task_id, level=None) — envelope, archive-inclusive."""

    def _seed(
        self,
        queue: EscalationQueue,
        esc_id: str,
        *,
        task_id: str = '3164',
        level: int = 0,
        agent_role: str = 'implementer',
    ) -> Escalation:
        """Submit a pending escalation with an explicit id."""
        esc = Escalation(
            id=esc_id,
            task_id=task_id,
            agent_role=agent_role,
            severity='blocking',
            category='task_failure',
            summary=f'{esc_id} test escalation',
            level=level,
        )
        queue.submit(esc)
        return esc

    def _mixed_queue(self, tmp_path: Path) -> EscalationQueue:
        """One resolved+archived record and one still-pending record for task '3164'.

        ``esc-3164-1`` mirrors a human-resolved born-at-L2 deterministic
        gate: submitted at level 2 by the deterministic runner, then
        resolved (which moves the file out of the queue root into
        ``archive/<date>/``). ``esc-3164-2`` stays in the queue root.

        Reproduces (does not import — the original is a private method on a
        test class in another module) the recipe at ``test_server.py:459-471``
        (``TestGetTaskEscalations._mixed_queue``, task 3023), so this suite's
        pending/history contrast is proven on the same on-disk layout that
        ``test_queue.py:376``/``:386`` spec-lock.
        """
        queue = EscalationQueue(tmp_path / 'esc')
        self._seed(queue, 'esc-3164-1', level=2, agent_role='deterministic')
        queue.resolve('esc-3164-1', 'Human reviewed the gate', resolution_class='actionable')
        self._seed(queue, 'esc-3164-2', level=0, agent_role='implementer')
        return queue

    async def test_pending_probe_misses_archived_record_but_history_envelope_finds_it(
        self, tmp_path: Path,
    ):
        """The B6 contrast, on ONE server instance: get_pending_escalations
        misses the archived record; get_task_escalation_history's envelope
        contains it — and calling history does not perturb the pending-only
        path. Also pins the envelope shape itself (dict, not the sibling's
        bare list) and the task_id/count echo.
        """
        queue = self._mixed_queue(tmp_path)
        server = create_server(queue)

        pending = await _get_pending(server, task_id='3164')
        assert {e['id'] for e in pending} == {'esc-3164-2'}, (
            f'get_pending_escalations must stay root-only, got {pending}'
        )

        result = await _history(server, task_id='3164')

        assert isinstance(result, dict), (
            f'Expected a dict envelope (unlike the sibling get_task_escalations, '
            f'which returns a bare list), got {type(result)}'
        )
        assert {e['id'] for e in result['escalations']} == {'esc-3164-1', 'esc-3164-2'}, (
            f"Expected both the archived and the pending record, got {result['escalations']}"
        )
        archived = next(e for e in result['escalations'] if e['id'] == 'esc-3164-1')
        assert archived['status'] == 'resolved'
        assert result['task_id'] == '3164'
        assert result['count'] == len(result['escalations']) == 2

    async def test_envelope_has_no_store_identity_fields(self, tmp_path: Path):
        """γ1/γ3 own store identity (StoreIdentity, project_root/queue_dir/
        project_id) — delivered at the tool DESCRIPTION layer, not this
        envelope. β must not reach for it (PRD §5.1, design decision on
        identity)."""
        queue = self._mixed_queue(tmp_path)
        server = create_server(queue)

        result = await _history(server, task_id='3164')

        assert 'queue_dir' not in result
        assert 'project_id' not in result

    async def test_level_filter_narrows_through_the_archive_tier(self, tmp_path: Path):
        """level=2 matches the ARCHIVED record (it's the level-2 one in this
        fixture), proving the filter is applied through the archive tier,
        not merely against the queue root."""
        queue = self._mixed_queue(tmp_path)
        server = create_server(queue)

        result = await _history(server, task_id='3164', level=2)

        assert {e['id'] for e in result['escalations']} == {'esc-3164-1'}, (
            f"Expected only the archived L2 record, got {result['escalations']}"
        )
        assert result['count'] == 1
        assert result['level_filter'] == 2

    async def test_unfiltered_level_filter_echoes_none(self, tmp_path: Path):
        """Unfiltered call: level_filter echoes None and count reflects both
        records. This is the legibility guard the PRD's thesis needs — a
        reader seeing count == 0 must be able to tell a filtered miss from a
        genuine never-filed."""
        queue = self._mixed_queue(tmp_path)
        server = create_server(queue)

        result = await _history(server, task_id='3164')

        assert result['level_filter'] is None
        assert result['count'] == 2

    async def test_empty_envelope_distinguishes_unknown_task_from_filtered_miss(
        self, tmp_path: Path,
    ):
        """Two different kinds of zero, both legible at the call site: an
        unknown task id (no records exist at all) versus a real task with a
        level filter that matches nothing. Neither is an {'error': ...}
        dict — unlike the adjacent get_escalation, this is a scan, not an
        id lookup, so zero matches is a valid answer, not a failure."""
        queue = self._mixed_queue(tmp_path)
        server = create_server(queue)

        unknown = await _history(server, task_id='no-such-task')
        assert unknown == {
            'task_id': 'no-such-task',
            'count': 0,
            'level_filter': None,
            'escalations': [],
            'pruned_count': 0,
            'pruned': [],
        }
        assert 'error' not in unknown

        filtered_miss = await _history(server, task_id='3164', level=99)
        assert filtered_miss['count'] == 0
        assert filtered_miss['level_filter'] == 99

    async def test_status_parameter_is_rejected(self, tmp_path: Path):
        """No `status` parameter exists on this tool — deliberately, not an
        oversight. Accepting status='pending' would let a caller silently
        narrow a tool NAMED "history" back to the pending-only fast path,
        recreating — under the most reassuring possible name — the exact
        false-absence trap this PRD exists to remove. Callers who
        legitimately need a status filter have the sibling
        get_task_escalations. Do NOT "helpfully" add this parameter for
        symmetry with the sibling; that would defeat the whole point.
        """
        queue = self._mixed_queue(tmp_path)
        server = create_server(queue)

        with pytest.raises(TypeError):
            await _history(server, task_id='3164', status='pending')


_TOMBSTONE_KEYS = {'id', 'task_id', 'pruned_at', 'filed_at', 'level', 'category', 'severity'}


@pytest.mark.asyncio
class TestHistoryReportsPrunedRecords:
    """``count: 0`` stops meaning "never filed" once records were pruned (task 9177, row 14)."""

    def _file_and_resolve(self, queue: EscalationQueue, esc_id: str, *, level: int) -> None:
        queue.submit(Escalation(
            id=esc_id, task_id='3164', agent_role='implementer', severity='blocking',
            category='task_failure', summary=f'{esc_id} test escalation', level=level,
        ))
        queue.resolve(esc_id, 'handled', resolution_class='actionable')

    def _pruned_queue(self, tmp_path: Path) -> EscalationQueue:
        """Two records of task 3164 filed and resolved, then every dated dir pruned past retention.

        The resolves stamp the live clock, so the records may span two dated
        dirs (UTC midnight between them); the prune clears every one of them.
        """
        queue = EscalationQueue(tmp_path / 'esc')
        self._file_and_resolve(queue, 'esc-3164-1', level=2)
        self._file_and_resolve(queue, 'esc-3164-2', level=0)
        dated_dirs = sorted((queue.queue_dir / 'archive').iterdir())
        newest = datetime.strptime(dated_dirs[-1].name, '%Y-%m-%d').replace(tzinfo=UTC)
        report = archive.prune_archive(queue.queue_dir, 30, now=newest + timedelta(days=40))
        assert report.dirs_removed == len(dated_dirs)
        return queue

    async def test_a_pruned_only_task_reports_its_pruned_records(self, tmp_path: Path):
        server = create_server(self._pruned_queue(tmp_path))

        result = await _history(server, task_id='3164')

        assert result['count'] == 0 and result['escalations'] == []
        assert result['pruned_count'] == 2
        assert {t['id'] for t in result['pruned']} == {'esc-3164-1', 'esc-3164-2'}
        for tombstone in result['pruned']:
            assert set(tombstone) == _TOMBSTONE_KEYS, tombstone
            assert tombstone['task_id'] == '3164'

    async def test_level_filters_both_count_and_pruned_count(self, tmp_path: Path):
        server = create_server(self._pruned_queue(tmp_path))

        result = await _history(server, task_id='3164', level=2)

        assert result['level_filter'] == 2
        assert result['count'] == 0
        assert result['pruned_count'] == 1
        assert [t['id'] for t in result['pruned']] == ['esc-3164-1']
        assert result['pruned'][0]['level'] == 2

    async def test_a_task_with_live_and_pruned_records_reports_both(self, tmp_path: Path):
        queue = self._pruned_queue(tmp_path)
        queue.submit(Escalation(
            id='esc-3164-3', task_id='3164', agent_role='implementer', severity='blocking',
            category='task_failure', summary='still pending',
        ))
        server = create_server(queue)

        result = await _history(server, task_id='3164')

        assert [e['id'] for e in result['escalations']] == ['esc-3164-3']
        assert result['count'] == 1
        assert result['pruned_count'] == 2

    async def test_a_task_never_filed_reports_nothing_pruned(self, tmp_path: Path):
        server = create_server(self._pruned_queue(tmp_path))

        result = await _history(server, task_id='never-filed')

        assert (result['count'], result['pruned_count'], result['pruned']) == (0, 0, [])

    async def test_get_task_escalations_keeps_its_bare_list_shape(self, tmp_path: Path):
        server = create_server(self._pruned_queue(tmp_path))

        result = await call_tool(server, 'get_task_escalations', task_id='3164')

        assert result == []
