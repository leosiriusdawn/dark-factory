"""The escalation server's own filers go through the one filing door (S1 beta).

Rows 10 and 10b of ``plans/review-all-s1-one-escalation-filing-entry-point-prd.md``
for the server-hosted filers with no subject test file of their own: the
amendment-truncation and root-cause over-fold storm reports, and
promote_to_l2's create step (driven over real HTTP with the watcher's own
connection headers, the way the supervised watcher calls it).  Each filer gets a golden test (the persisted
record's fields but id and timestamp, as written before the move) and a door
test (``record_submit_callers`` lists only ``escalation.filing`` for the write).

Kept out of the 9,000-line ``test_server.py`` on purpose: these tests are
about the filing door's callers, not the tools' behaviour.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from _escalation_http import escalation_http_call
from _filing_tools import call_promote
from _pending_tool_fixtures import _file
from _submit_callers import record_submit_callers
from _tool_calls import call_tool

from escalation.amendments import MAX_AMENDMENTS
from escalation.authority import watcher_connection_headers
from escalation.dedupe import DedupeConfig
from escalation.models import Amendment, Escalation, Sentinel
from escalation.queue import EscalationQueue
from escalation.server import create_server

pytestmark = pytest.mark.asyncio

#: The thresholds are the server's private constants; spelled out here so the
#: golden pins the report text a reader sees, not whatever the constant says.
_TRUNCATION_THRESHOLD = 3
_OVERFOLD_THRESHOLD = 5

_PROMOTE: dict[str, Any] = {
    'task_id': 't-1',
    'agent_role': 'escalation-watcher-auto',
    'member_ids': [],
    'root_cause': 'Bad merge strategy',
    'evidence': 'Multiple L1s pointing to the same merge regression.',
    'options': ['A: rollback merge', 'B: fix forward'],
    'summary': 'Merge regression cluster',
}

#: Distinct spellings that all canonicalise to ONE root-cause key.
_SPELLINGS = (
    'Watcher lease stolen', 'watcher-lease-stolen', 'WATCHER LEASE STOLEN',
    'Watcher.Lease.Stolen', 'watcher:lease stolen', 'WATCHER-lease.STOLEN',
)


def _amendment(i: int) -> Amendment:
    return {
        'timestamp': f'2026-01-01T00:00:{i:02d}+00:00',
        'agent_role': 'seed',
        'root_cause': f'seeded root cause {i}',
        'summary': f'seeded summary {i}',
        'detail': f'seeded detail {i}',
        'options': [],
    }


def _server(queue: EscalationQueue):
    # Dedupe off, so "exactly one record" is the storm's own contract and not a fold.
    return create_server(
        queue, startup_sweep=False, dedupe_config=DedupeConfig(infra_dedupe_enabled=False),
    )


def _by_task(queue: EscalationQueue, task_id: str) -> list[Escalation]:
    return queue.get_by_task(task_id, status='pending')


class TestAmendmentTruncationStorm:
    @staticmethod
    async def _storm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[EscalationQueue, str, list[str]]:
        """Truncate one full L2's amendments past the threshold; return (queue, l2 id, write callers)."""
        queue = EscalationQueue(tmp_path / 'esc')
        l2 = _file(
            queue, 'task-1', level=2, severity='blocking', members=['esc-m-1'],
            summary='ORIGINAL hypothesis', root_cause='Bad merge strategy',
            amendments=[_amendment(i) for i in range(MAX_AMENDMENTS)],
        )
        server = _server(queue)
        callers = record_submit_callers(monkeypatch)
        for i in range(_TRUNCATION_THRESHOLD):
            amended = await call_tool(
                server, 'amend_escalation', escalation_id=l2.id, summary=f'ruling {i}',
                agent_role='interactive',
            )
            assert amended['amendments_truncated'] == i + 1
        return queue, l2.id, callers

    async def test_the_storm_record_is_unchanged(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        queue, l2_id, _ = await self._storm(tmp_path, monkeypatch)

        [storm] = _by_task(queue, Sentinel.L2_AMENDMENT_TRUNCATION.value)
        assert storm.agent_role == 'escalation-server'
        assert storm.severity == 'info'
        assert storm.category == 'infra_issue'
        assert storm.level == 0
        assert storm.status == 'pending'
        assert storm.filing_claimant_run_id is None
        assert storm.summary == (
            f'L2 amendment truncation storm: {_TRUNCATION_THRESHOLD} truncations '
            f'in 3600.0s (threshold {_TRUNCATION_THRESHOLD}); L2s: {l2_id}'
        )
        assert storm.detail.startswith(
            f'OBSERVED: {_TRUNCATION_THRESHOLD} amendment truncations within 3600.0s '
            f'across L2 escalation(s): {l2_id}.\n'
        )
        assert storm.suggested_action.startswith("Read the named L2s and compare each record's own framing")

    async def test_the_storm_record_is_written_by_the_filing_door(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        queue, _, callers = await self._storm(tmp_path, monkeypatch)

        assert len(_by_task(queue, Sentinel.L2_AMENDMENT_TRUNCATION.value)) == 1
        assert callers == ['escalation.filing']


class TestRootCauseOverfold:
    @staticmethod
    async def _overfold(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[EscalationQueue, str, list[str]]:
        """Fold _OVERFOLD_THRESHOLD spellings into one L2; return (queue, l2 id, callers after the create)."""
        queue = EscalationQueue(tmp_path / 'esc')
        server = _server(queue)

        async def fold(i: int) -> dict[str, Any]:
            return await call_promote(server, **{
                **_PROMOTE, 'member_ids': [f'esc-l1-{i}'], 'root_cause': _SPELLINGS[i],
                'evidence': f'evidence {i}', 'summary': f'summary {i}',
            })

        created = await fold(0)
        assert created['status'] == 'created', created
        callers = record_submit_callers(monkeypatch)
        for i in range(1, _OVERFOLD_THRESHOLD):
            folded = await fold(i)
            assert folded['status'] == 'updated', folded
        return queue, created['id'], callers

    async def test_the_report_record_is_unchanged(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        queue, l2_id, _ = await self._overfold(tmp_path, monkeypatch)

        [report] = _by_task(queue, Sentinel.L2_ROOT_CAUSE_OVERFOLD.value)
        assert report.agent_role == 'escalation-server'
        assert report.severity == 'info'
        assert report.category == 'infra_issue'
        assert report.level == 0
        assert report.status == 'pending'
        assert report.filing_claimant_run_id is None
        assert report.summary == (
            f'L2 root-cause over-fold suspected: {_OVERFOLD_THRESHOLD} distinct '
            f'root_cause spellings folded into one L2 ({l2_id})'
        )
        assert report.detail.startswith(
            f'OBSERVED: L2 escalation {l2_id} has now been addressed by '
            f'{_OVERFOLD_THRESHOLD} mutually DISTINCT pre-canonical root_cause spellings'
        )
        assert report.suggested_action.startswith(f'Read {l2_id} and compare its `root_cause_variants`')

    async def test_the_report_is_written_by_the_filing_door(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        queue, _, callers = await self._overfold(tmp_path, monkeypatch)

        assert len(_by_task(queue, Sentinel.L2_ROOT_CAUSE_OVERFOLD.value)) == 1
        assert callers == ['escalation.filing']


# ---------------------------------------------------------------------------
# Row 10b: promote_to_l2's create step, over real HTTP as the watcher.
# ---------------------------------------------------------------------------


def _members(queue: EscalationQueue, task_id: str, n: int = 2, *, severity: str = 'blocking') -> list[str]:
    return [_file(queue, task_id, level=1, severity=severity).id for _ in range(n)]


async def _promote(base_url: str, **overrides: Any) -> dict[str, Any]:
    return await escalation_http_call(
        base_url, 'promote_to_l2', headers=watcher_connection_headers(),
        **{**_PROMOTE, **overrides},
    )


def _pending_l2(queue: EscalationQueue) -> list[Escalation]:
    return [e for e in queue.get_pending() if e.level == 2]


async def _serve(serve_escalation_mcp, queue_dir: Path, **kw: Any) -> tuple[str, Any, EscalationQueue]:
    """Start a server from a worker thread: the fixture's readiness check runs its own event loop."""
    return await asyncio.to_thread(serve_escalation_mcp, queue_dir, **kw)


async def _claimant(task_id: str) -> str | None:
    return 'run-9/sess-9/pid=9'


async def _done(task_id: str) -> str | None:
    return 'done'


@pytest.mark.medium  # real localhost HTTP: the watcher's headers only resolve under an ASGI request
class TestPromoteToL2Create:
    async def test_a_watcher_cluster_is_created_at_level_2_unchanged(self, tmp_path: Path, serve_escalation_mcp):
        queue_dir = tmp_path / 'esc'
        members = _members(EscalationQueue(queue_dir), 't-1')
        base_url, _, queue = await _serve(serve_escalation_mcp, queue_dir, task_claimant_lookup=_claimant)

        response = await _promote(base_url, member_ids=members, root_cause='  Bad merge strategy  ')

        assert response['status'] == 'created', response
        assert response['members'] == members
        assert response['severity'] == 'blocking'
        record = queue.get(response['id'])
        assert record is not None
        assert record.task_id == 't-1'
        assert record.level == 2
        assert record.status == 'pending'
        assert record.severity == 'blocking'
        assert record.agent_role == 'escalation-watcher-auto'
        assert record.category == 'design_concern'
        assert record.summary == _PROMOTE['summary']
        assert '[downgraded:' not in record.summary
        assert record.detail == _PROMOTE['evidence']
        assert record.members == members
        assert record.root_cause == 'Bad merge strategy'
        assert record.options == _PROMOTE['options']
        assert record.filing_claimant_run_id is None

    async def test_an_explicit_critical_is_kept_without_a_downgrade(self, tmp_path: Path, serve_escalation_mcp):
        queue_dir = tmp_path / 'esc'
        members = _members(EscalationQueue(queue_dir), 't-1')
        base_url, _, queue = await _serve(serve_escalation_mcp, queue_dir)

        response = await _promote(base_url, member_ids=members, severity='critical')

        assert response['status'] == 'created', response
        record = queue.get(response['id'])
        assert record is not None
        assert (record.level, record.severity) == (2, 'critical')
        assert '[downgraded:' not in record.summary

    async def test_the_create_is_written_by_the_filing_door(
        self, tmp_path: Path, serve_escalation_mcp, monkeypatch: pytest.MonkeyPatch,
    ):
        queue_dir = tmp_path / 'esc'
        members = _members(EscalationQueue(queue_dir), 't-1')
        base_url, _, _ = await _serve(serve_escalation_mcp, queue_dir)
        callers = record_submit_callers(monkeypatch)

        response = await _promote(base_url, member_ids=members)

        assert response['status'] == 'created', response
        assert callers == ['escalation.filing']

    async def test_the_same_root_cause_again_folds_into_the_first_l2(self, tmp_path: Path, serve_escalation_mcp):
        queue_dir = tmp_path / 'esc'
        seed = EscalationQueue(queue_dir)
        first_members, more = _members(seed, 't-1'), _members(seed, 't-2')
        base_url, _, queue = await _serve(serve_escalation_mcp, queue_dir)

        created = await _promote(base_url, member_ids=first_members)
        updated = await _promote(base_url, task_id='t-2', member_ids=more)

        assert created['status'] == 'created', created
        assert updated['status'] == 'updated', updated
        assert updated['id'] == created['id']
        [l2] = _pending_l2(queue)
        assert l2.members == first_members + more

    async def test_a_done_subject_still_gets_a_pending_l2(self, tmp_path: Path, serve_escalation_mcp):
        queue_dir = tmp_path / 'esc'
        members = _members(EscalationQueue(queue_dir), 't-1')
        base_url, _, queue = await _serve(serve_escalation_mcp, queue_dir, task_status_lookup=_done)

        response = await _promote(base_url, member_ids=members)

        assert response['status'] == 'created', response
        record = queue.get(response['id'])
        assert record is not None
        assert (record.level, record.status) == (2, 'pending')

    async def test_two_servers_racing_one_root_cause_leave_one_l2(self, tmp_path: Path, serve_escalation_mcp):
        """Two processes' worth of servers over one queue dir: the cross-process half of row 10b."""
        queue_dir = tmp_path / 'esc'
        seed = EscalationQueue(queue_dir)
        a_members, b_members = _members(seed, 't-a'), _members(seed, 't-b')
        a_url, _, queue = await _serve(serve_escalation_mcp, queue_dir)
        b_url, _, _ = await _serve(serve_escalation_mcp, queue_dir)

        responses = await asyncio.gather(
            _promote(a_url, task_id='t-a', member_ids=a_members, root_cause='One new cause'),
            _promote(b_url, task_id='t-b', member_ids=b_members, root_cause='One new cause'),
        )

        assert sorted(r['status'] for r in responses) == ['created', 'updated'], responses
        [l2] = _pending_l2(queue)
        assert sorted(l2.members) == sorted(a_members + b_members)

    @pytest.mark.parametrize(('overrides', 'named'), [
        pytest.param({'summary': ''}, 'summary', id='empty-summary'),
        pytest.param({'task_id': '__not_a_registered_sentinel__'}, '__not_a_registered_sentinel__', id='dunder'),
    ])
    async def test_a_draft_refusal_is_an_error_and_writes_nothing(
        self, tmp_path: Path, serve_escalation_mcp, overrides: dict[str, Any], named: str,
    ):
        queue_dir = tmp_path / 'esc'
        members = _members(EscalationQueue(queue_dir), 't-1')
        base_url, _, queue = await _serve(serve_escalation_mcp, queue_dir)
        before = sorted(p.name for p in queue.queue_dir.rglob('esc-*.json'))

        response = await _promote(base_url, member_ids=members, **overrides)

        assert 'error' in response, response
        assert named in response['error']
        assert _pending_l2(queue) == []
        assert sorted(p.name for p in queue.queue_dir.rglob('esc-*.json')) == before


async def test_a_create_that_loses_two_folds_is_an_error_naming_both(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    """The door keeps finding a pending L2 that leaves the queue before the fold lands, twice."""
    queue = EscalationQueue(tmp_path / 'esc')
    server = _server(queue)
    stale = iter(['esc-lost-1', 'esc-lost-2', 'esc-lost-3'])
    monkeypatch.setattr(queue, 'find_pending_l2_by_root_cause', lambda rc: next(stale))
    monkeypatch.setattr(queue, 'add_members_to_l2', lambda esc_id, ids, **kwargs: None)

    response = await call_promote(server, **{**_PROMOTE, 'member_ids': ['esc-l1-1']})

    assert 'error' in response, response
    # The tool's own read saw esc-lost-1; the door's two locked re-checks saw the next two.
    assert 'esc-lost-2' in response['error'] and 'esc-lost-3' in response['error']
    assert queue.get_pending() == []
