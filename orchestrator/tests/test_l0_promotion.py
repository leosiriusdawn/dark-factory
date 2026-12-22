"""Promoting a level-0 escalation to level 1 keeps its finding intact.

``orchestrator.l0_promotion.promote_l0_to_l1`` copies a pending L0 verbatim
into a new level-1 record and only then dismisses the L0, naming the L1.
These tests drive it against a real ``EscalationQueue`` on disk.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _submit_callers import record_submit_callers
from escalation.filing import FilingFailed
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.l0_promotion import promote_l0_to_l1

TASK_ID = '7533'
WHY = 'architect filed it in lieu of a plan'
SUFFIX = '\n\n[durable refs] branch=task/7533'


def _submit_l0(
    queue: EscalationQueue,
    *,
    severity: str = 'blocking',
    worktree: str | None = None,
    **facts: Any,
) -> Escalation:
    l0 = Escalation(
        id=queue.make_id(TASK_ID),
        task_id=TASK_ID,
        agent_role='architect',
        severity=severity,
        category='design_concern',
        summary='Leo decision needed: RECOMMEND KEEP max_concurrent_tasks=24',
        detail='Line one of the finding.\nLine two of the finding.',
        suggested_action='Leo decision needed: keep max_concurrent_tasks=24',
        level=0,
        evidence=[{
            'observation': 'p90 dispatch latency 41s at 24 slots',
            'measured_at': 'HEAD=5b999b3316',
            'ref': 'scheduler log 2026-10-22',
        }],
        options=['A: keep', 'B: lower'],
        root_cause='r',
        worktree=worktree,
        **facts,
    )
    queue.submit(l0)
    return l0


async def _promote(
    queue: EscalationQueue,
    l0: Escalation,
    *,
    summary_prefix: str = '',
    worktree: str | None = None,
) -> Escalation:
    return await promote_l0_to_l1(
        queue, l0,
        agent_role='orchestrator-workflow',
        why=WHY,
        detail_suffix=SUFFIX,
        filing_claimant_run_id='run-x',
        resolved_by='orchestrator-workflow',
        summary_prefix=summary_prefix,
        worktree=worktree,
    )


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'escalations')


class TestVerbatimPromotion:
    @pytest.mark.asyncio
    async def test_l1_carries_the_finding_verbatim(self, queue: EscalationQueue):
        l0 = _submit_l0(queue)

        l1 = await _promote(queue, l0)

        assert l1.id != l0.id
        assert l1.level == 1
        assert l1.status == 'pending'
        assert (l1.task_id, l1.category, l1.severity) == (
            l0.task_id, l0.category, l0.severity,
        )
        assert l1.summary == l0.summary
        assert l1.detail.startswith(l0.detail)
        assert l0.id in l1.detail
        assert WHY in l1.detail
        assert l1.detail.endswith(SUFFIX)
        assert l1.suggested_action == l0.suggested_action
        assert l1.options == l0.options
        assert l1.evidence == l0.evidence
        assert l1.root_cause == l0.root_cause
        assert l1.worktree is None
        assert l1.agent_role == 'orchestrator-workflow'
        assert l1.filing_claimant_run_id == 'run-x'

    @pytest.mark.asyncio
    async def test_l1_carries_the_filer_declared_facts(self, queue: EscalationQueue):
        """The structured facts survive promotion, as the downgrade marker once did inside the summary.

        filing_site is not carried: the L1 is filed by the promotion, not at the L0's filing site.
        """
        l0 = _submit_l0(
            queue, original_severity='critical', hypothesis='H', failure_signature='sig-9',
            filing_site='done_step_commit_orphan',
        )

        l1 = await _promote(queue, l0)

        assert l1.severity == 'blocking'
        assert (l1.original_severity, l1.hypothesis, l1.failure_signature) == ('critical', 'H', 'sig-9')
        assert l1.filing_site is None

    @pytest.mark.asyncio
    async def test_only_the_l1_stays_pending(self, queue: EscalationQueue):
        l0 = _submit_l0(queue)

        l1 = await _promote(queue, l0)

        assert [e.id for e in queue.get_by_task(TASK_ID, status='pending')] == [l1.id]

    @pytest.mark.asyncio
    async def test_l0_is_dismissed_naming_the_l1(self, queue: EscalationQueue):
        l0 = _submit_l0(queue)

        l1 = await _promote(queue, l0)

        stored = queue.get(l0.id)
        assert stored is not None
        assert stored.status == 'dismissed'
        assert stored.resolution is not None
        assert l1.id in stored.resolution
        assert WHY in stored.resolution
        assert stored.resolved_by == 'orchestrator-workflow'


class TestCallerChoices:
    @pytest.mark.asyncio
    async def test_a_summary_prefix_leads_the_verbatim_summary(self, queue: EscalationQueue):
        prefix = 'Orphan L0 (900s old, no active workflow): '
        l0 = _submit_l0(queue)

        l1 = await _promote(queue, l0, summary_prefix=prefix)

        assert l1.summary == prefix + l0.summary

    @pytest.mark.asyncio
    async def test_the_l1_worktree_is_the_callers_choice(self, queue: EscalationQueue):
        worktree = '/home/leo/src/dark-factory'
        dropped = _submit_l0(queue, worktree=worktree)
        kept = _submit_l0(queue, worktree=worktree)

        assert (await _promote(queue, dropped)).worktree is None
        assert (await _promote(queue, kept, worktree=kept.worktree)).worktree == worktree


@pytest.mark.asyncio
async def test_info_severity_is_never_inflated(queue: EscalationQueue):
    l0 = _submit_l0(queue, severity='info')

    l1 = await _promote(queue, l0)

    assert l1.severity == 'info'


class TestPrecondition:
    @pytest.mark.asyncio
    async def test_level_one_record_is_rejected(self, queue: EscalationQueue):
        l1 = Escalation(
            id=queue.make_id(TASK_ID), task_id=TASK_ID,
            agent_role='orchestrator-workflow', severity='blocking',
            category='design_concern', summary='already an L1', level=1,
        )
        queue.submit(l1)

        with pytest.raises(ValueError) as excinfo:
            await _promote(queue, l1)

        message = str(excinfo.value)
        assert l1.id in message
        assert 'level' in message and '1' in message
        assert 'pending' in message
        assert [e.id for e in queue.get_by_task(TASK_ID)] == [l1.id]

    @pytest.mark.asyncio
    async def test_dismissed_l0_is_rejected(self, queue: EscalationQueue):
        l0 = _submit_l0(queue)
        queue.resolve(l0.id, 'handled elsewhere', dismiss=True, resolved_by='test')
        dismissed = queue.get(l0.id)
        assert dismissed is not None

        with pytest.raises(ValueError) as excinfo:
            await _promote(queue, dismissed)

        message = str(excinfo.value)
        assert l0.id in message
        assert 'level' in message and '0' in message
        assert 'dismissed' in message
        assert [e.id for e in queue.get_by_task(TASK_ID)] == [l0.id]


@pytest.mark.asyncio
async def test_a_promotion_is_written_only_by_the_filing_door(
    queue: EscalationQueue, monkeypatch: pytest.MonkeyPatch,
):
    """PRD boundary row 20: the L1 is submitted by ``escalation.filing``."""
    l0 = _submit_l0(queue)
    callers = record_submit_callers(monkeypatch)

    await _promote(queue, l0)

    assert callers == ['escalation.filing']


class _L1SubmitFails(EscalationQueue):
    def submit(self, escalation: Escalation) -> str:
        if escalation.level >= 1:
            raise OSError('disk full')
        return super().submit(escalation)


@pytest.mark.asyncio
async def test_failed_l1_submit_raises_filing_failed_and_leaves_the_l0_pending(tmp_path: Path):
    queue = _L1SubmitFails(tmp_path / 'escalations')
    l0 = _submit_l0(queue)

    with pytest.raises(FilingFailed):
        await _promote(queue, l0)

    stored = queue.get(l0.id)
    assert stored is not None
    assert stored.status == 'pending'


class _L1Unconfirmed(EscalationQueue):
    """A real queue whose re-read of an accepted L1 answers ``None``.

    With ``readable_once`` the first re-read (the filing door's own) sees the
    record and every later one does not, so the door reports it Filed but the
    promotion cannot read it back.  Without it the door reports Unpersisted.
    Clear ``hidden`` to read the record back.
    """

    def __init__(self, root: Path, *, readable_once: bool = False) -> None:
        super().__init__(root)
        self.readable_once = readable_once
        self.l1_ids: list[str] = []
        self.hidden: set[str] = set()

    def submit(self, escalation: Escalation) -> str:
        result = super().submit(escalation)
        if escalation.level >= 1:
            self.l1_ids.append(escalation.id)
            if not self.readable_once:
                self.hidden.add(escalation.id)
        return result

    def get(self, escalation_id: str) -> Escalation | None:
        if escalation_id in self.hidden:
            return None
        found = super().get(escalation_id)
        if self.readable_once and escalation_id in self.l1_ids:
            self.hidden.add(escalation_id)
        return found


@pytest.mark.asyncio
@pytest.mark.parametrize('readable_once', [False, True], ids=['unpersisted', 'unreadable-back'])
async def test_an_unconfirmed_l1_is_withdrawn_and_the_l0_stays_pending(
    tmp_path: Path, readable_once: bool,
):
    queue = _L1Unconfirmed(tmp_path / 'escalations', readable_once=readable_once)
    l0 = _submit_l0(queue)

    with pytest.raises(FilingFailed):
        await _promote(queue, l0)

    stored = queue.get(l0.id)
    assert stored is not None
    assert stored.status == 'pending'
    (l1_id,) = queue.l1_ids
    queue.hidden.clear()
    withdrawn = queue.get(l1_id)
    assert withdrawn is not None
    assert (withdrawn.status, withdrawn.resolution_class, withdrawn.resolved_by) == (
        'resolved', 'benign', 'orchestrator-workflow',
    )
    assert l0.id in (withdrawn.resolution or '')


@pytest.mark.asyncio
async def test_a_critical_l0_under_a_sentinel_role_is_promoted_at_level_two_and_says_so(
    queue: EscalationQueue,
):
    """The door's born-at-L2 rule stamps the record level 2; the dismissal names that level."""
    l0 = _submit_l0(queue, severity='critical')

    promoted = await _promote(queue, l0)

    assert promoted.level == 2
    stored = queue.get(l0.id)
    assert stored is not None
    assert stored.status == 'dismissed'
    assert f'Auto-promoted to level 2 as {promoted.id}' in (stored.resolution or '')
