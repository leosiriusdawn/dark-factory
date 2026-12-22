"""The escalation server's own filers go through the one filing door (S1 beta).

Rows 10 and 10b of ``plans/review-all-s1-one-escalation-filing-entry-point-prd.md``
for the server-hosted filers with no subject test file of their own: the
amendment-truncation and root-cause over-fold storm reports, and
promote_to_l2's create step.  Each filer gets a golden test (the persisted
record's fields but id and timestamp, as written before the move) and a door
test (``record_submit_callers`` lists only ``escalation.filing`` for the write).

Kept out of the 9,000-line ``test_server.py`` on purpose: these tests are
about the filing door's callers, not the tools' behaviour.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _filing_tools import call_promote
from _pending_tool_fixtures import _file
from _submit_callers import record_submit_callers
from _tool_calls import call_tool

from escalation.amendments import MAX_AMENDMENTS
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
