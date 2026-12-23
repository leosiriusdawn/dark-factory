"""Boundary rows 1-8 and 4a of ``plans/decision-stream-prd.md`` §5.5, over real HTTP.

Task 8422; task 8477 added row 4a, the executor's ``release_policy_class`` verb
(TestClaimRelease) and the identity gate's re-check under the record's lock
(TestIdentityGateHoldsUnderTheLock). Each test owns a fresh queue directory, and with it that queue's
``policy-table-state.json``, served by conftest's ``serve_escalation_mcp``.
Identities are sent through ``_escalation_http.escalation_http_call`` (the one
place the header literals live) and taken from ``escalation.authority``.
Class switches are set through ``policy_state.set_class_state``, and every
read-back goes through ``queue.get``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _close_refusal_http import STALE
from _escalation_http import escalation_http_call, escalation_http_rows
from _escalation_seed import seed_escalation

from escalation.authority import COORDINATOR_IDENTITY, EXECUTOR_IDENTITY, ClassSwitch
from escalation.classify import classify_resolver_tier
from escalation.ladder_gates import RESOLVE_GATES, Refusal, ResolveGateInput
from escalation.models import Escalation
from escalation.policy_state import policy_state_path, set_class_state
from escalation.queue import EscalationQueue
from escalation.store_identity import StoreIdentity

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_TASK = '8422'
_FOLDED_TASK = '701'
_LANDING = 'landing_provenance'
_LANDING_EVIDENCE = (
    'found_on_main at 1a2b3c4d; git merge-base --is-ancestor 1a2b3c4d main rc=0'
)
_CLAIM_FIELDS = ('policy_class', 'claimed_at', 'claimed_by')


@pytest.fixture
def served(tmp_path: Path, serve_escalation_mcp) -> tuple[str, EscalationQueue]:
    base_url, _port, queue = serve_escalation_mcp(tmp_path / 'escalations')
    return base_url, queue


def _landing_record(queue: EscalationQueue, **kw: Any) -> Escalation:
    kw.setdefault('category', 'provenance_unattributed')
    return seed_escalation(queue, level=2, task_id=_TASK, **kw)


def _executor_claim(age: timedelta, policy_class: str = _LANDING) -> dict[str, str]:
    return {
        'policy_class': policy_class,
        'claimed_by': EXECUTOR_IDENTITY,
        'claimed_at': (datetime.now(UTC) - age).isoformat(),
    }


async def _claim(
    base_url: str, escalation_id: str, policy_class: str = _LANDING, *,
    identity: str | None = EXECUTOR_IDENTITY, clean: bool = False,
) -> dict[str, Any]:
    return await escalation_http_call(
        base_url, 'claim_policy_class', identity=identity,
        escalation_id=escalation_id, policy_class=policy_class, clean=clean,
    )


async def _resolve(
    base_url: str, escalation_id: str, *, identity: str | None,
    resolution: str = _LANDING_EVIDENCE, resolution_class: str | None = 'actionable',
    action: str = 'close_only', **kw: Any,
) -> dict[str, Any]:
    return await escalation_http_call(
        base_url, 'resolve_issue', identity=identity,
        escalation_id=escalation_id, resolution=resolution, action=action,
        resolution_class=resolution_class, **kw,
    )


async def _release(
    base_url: str, escalation_id: str, *, identity: str | None = EXECUTOR_IDENTITY,
) -> dict[str, Any]:
    return await escalation_http_call(
        base_url, 'release_policy_class', identity=identity, escalation_id=escalation_id,
    )


def _claim_of(queue: EscalationQueue, escalation_id: str) -> tuple[Any, ...]:
    record = queue.get(escalation_id)
    assert record is not None
    return tuple(getattr(record, field) for field in _CLAIM_FIELDS)


def _status(queue: EscalationQueue, escalation_id: str) -> str:
    record = queue.get(escalation_id)
    assert record is not None
    return record.status


class TestRow1ExecutorClosesALiveClassRecord:
    async def test_claim_then_close_stamps_the_executor_and_the_class(self, served):
        base_url, queue = served
        record = _landing_record(queue)
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)

        claimed = await _claim(base_url, record.id)
        assert claimed.get('policy_class') == _LANDING, claimed
        assert claimed.get('claimed_by') == EXECUTOR_IDENTITY

        pending = await escalation_http_rows(base_url, 'get_pending_escalations', compact=True)
        by_task = await escalation_http_rows(base_url, 'get_task_escalations', task_id=_TASK, compact=True)
        for drain in (pending, by_task):
            (row,) = [r for r in drain if r['id'] == record.id]
            assert {field: row[field] for field in _CLAIM_FIELDS} == {
                'policy_class': _LANDING,
                'claimed_at': claimed['claimed_at'],
                'claimed_by': EXECUTOR_IDENTITY,
            }

        result = await _resolve(base_url, record.id, identity=EXECUTOR_IDENTITY)
        assert 'error' not in result, result

        closed = queue.get(record.id)
        assert closed is not None
        assert closed.status == 'dismissed'
        assert closed.resolved_by == EXECUTOR_IDENTITY
        assert closed.policy_class == _LANDING
        assert closed.resolution_class == 'actionable'

    async def test_an_executor_close_requires_a_resolution_class(self, served):
        base_url, queue = served
        record = _landing_record(queue)
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)
        await _claim(base_url, record.id)

        result = await _resolve(
            base_url, record.id, identity=EXECUTOR_IDENTITY, resolution_class=None,
        )

        assert result.get('code') == 'resolution_class_required', result
        assert _status(queue, record.id) == 'pending'


class TestRow2ShadowClassIsRefused:
    async def test_a_fresh_claim_on_a_shadow_class_is_level_forbidden(self, served):
        base_url, queue = served
        record = _landing_record(queue)
        claimed = await _claim(base_url, record.id)
        assert claimed.get('policy_class') == _LANDING, claimed

        result = await _resolve(base_url, record.id, identity=EXECUTOR_IDENTITY)

        assert result.get('code') == 'level_forbidden', result
        assert result.get('policy_refusal') == 'class_not_live'
        assert _status(queue, record.id) == 'pending'


class TestRow3DenyRoleRecord:
    async def test_no_claim_and_no_close_on_a_watchdog_record(self, served):
        base_url, queue = served
        record = _landing_record(queue, agent_role='orchestrator-watchdog')
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)

        claimed = await _claim(base_url, record.id)
        assert claimed.get('code') == 'level_forbidden', claimed
        assert _claim_of(queue, record.id) == (None, None, None)

        result = await _resolve(base_url, record.id, identity=EXECUTOR_IDENTITY)
        assert result.get('code') == 'level_forbidden', result
        assert _status(queue, record.id) == 'pending'


class TestRows4To6CoordinatorAgainstAClaim:
    async def test_row4_a_fresh_live_class_claim_refuses_the_coordinator(self, served):
        base_url, queue = served
        claim = _executor_claim(timedelta(minutes=10))
        record = _landing_record(queue, **claim)
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)

        result = await _resolve(base_url, record.id, identity=COORDINATOR_IDENTITY)

        assert result.get('code') == 'claimed_by_executor', result
        assert result.get('policy_class') == _LANDING
        assert result.get('claimed_at') == claim['claimed_at']
        assert _status(queue, record.id) == 'pending'

    async def test_row4a_a_fresh_shadow_class_claim_leaves_the_coordinator_free(self, served):
        base_url, queue = served
        record = _landing_record(queue, **_executor_claim(timedelta(minutes=10)))

        result = await _resolve(base_url, record.id, identity=COORDINATOR_IDENTITY)
        assert 'error' not in result, result

        closed = queue.get(record.id)
        assert closed is not None
        assert closed.status == 'dismissed'
        assert closed.resolved_by == COORDINATOR_IDENTITY
        assert classify_resolver_tier(closed.resolved_by) == 'human'

    async def test_row5_a_record_the_executor_closed_is_left_as_it_closed_it(self, served):
        base_url, queue = served
        record = _landing_record(queue)
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)
        await _claim(base_url, record.id)
        closed = await _resolve(base_url, record.id, identity=EXECUTOR_IDENTITY)
        assert 'error' not in closed, closed

        await _resolve(base_url, record.id, identity=COORDINATOR_IDENTITY)

        after = queue.get(record.id)
        assert after is not None
        assert after.status == 'dismissed'
        assert after.resolved_by == EXECUTOR_IDENTITY
        assert after.late_resolutions == [], 'row 5: nothing is written'

    async def test_row6_an_expired_claim_lets_the_coordinator_apply(self, served):
        base_url, queue = served
        record = _landing_record(queue, **_executor_claim(timedelta(hours=7)))
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)

        result = await _resolve(base_url, record.id, identity=COORDINATOR_IDENTITY)
        assert 'error' not in result, result

        closed = queue.get(record.id)
        assert closed is not None
        assert closed.status == 'dismissed'
        assert closed.resolved_by == COORDINATOR_IDENTITY
        assert classify_resolver_tier(closed.resolved_by) == 'human'


class TestRow7HeaderLessConnection:
    async def test_a_header_less_resolve_ignores_a_fresh_claim(self, served):
        base_url, queue = served
        record = _landing_record(queue, **_executor_claim(timedelta(minutes=10)))
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)

        result = await _resolve(
            base_url, record.id, identity=None, resolved_by='interactive',
        )
        assert 'error' not in result, result
        assert _status(queue, record.id) == 'dismissed'

    async def test_a_header_less_connection_cannot_claim(self, served):
        base_url, queue = served
        record = _landing_record(queue)

        claimed = await _claim(base_url, record.id, identity=None)

        assert claimed.get('code') == 'level_forbidden', claimed
        assert _claim_of(queue, record.id) == (None, None, None)


class TestRow8ClassBackToShadow:
    async def test_the_next_executor_close_after_a_flip_to_shadow_is_refused(self, served):
        base_url, queue = served
        record = _landing_record(queue)
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)
        await _claim(base_url, record.id)
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.SHADOW)

        result = await _resolve(base_url, record.id, identity=EXECUTOR_IDENTITY)

        assert result.get('code') == 'level_forbidden', result
        assert result.get('policy_refusal') == 'class_not_live'
        assert _status(queue, record.id) == 'pending'


class TestClaimRefusals:
    async def test_a_second_claim_names_the_first(self, served):
        base_url, queue = served
        record = _landing_record(queue)
        first = await _claim(base_url, record.id)

        second = await _claim(base_url, record.id)

        assert second.get('code') == 'claim_refused', second
        assert second.get('policy_refusal') == 'already_claimed'
        assert second.get('policy_class') == _LANDING
        assert second.get('claimed_at') == first['claimed_at']

    async def test_an_off_class_cannot_be_claimed(self, served):
        base_url, queue = served
        record = _landing_record(queue)
        policy_state_path(queue.queue_dir).write_text('{"classes": {"landing_provenance": "off"}}')

        claimed = await _claim(base_url, record.id)

        assert claimed.get('code') == 'claim_refused', claimed
        assert claimed.get('policy_refusal') == 'class_off'
        assert _claim_of(queue, record.id) == (None, None, None)

    async def test_an_unknown_class_cannot_be_claimed(self, served):
        base_url, queue = served
        record = _landing_record(queue)

        claimed = await _claim(base_url, record.id, 'no_such_class')

        assert claimed.get('code') == 'claim_refused', claimed
        assert claimed.get('policy_refusal') == 'unknown_class'

    async def test_a_file_writing_class_needs_a_clean_project_root(self, served):
        base_url, queue = served
        record = seed_escalation(queue, level=2, task_id=_TASK, category='task_failure')

        dirty = await _claim(base_url, record.id, 'b3_low_risk_unblock')
        assert dirty.get('code') == 'claim_refused', dirty
        assert dirty.get('policy_refusal') == 'project_root_dirty'

        clean = await _claim(base_url, record.id, 'b3_low_risk_unblock', clean=True)
        assert clean.get('policy_class') == 'b3_low_risk_unblock', clean

    async def test_a_non_executor_identity_cannot_claim(self, served):
        base_url, queue = served
        record = _landing_record(queue)

        claimed = await _claim(base_url, record.id, identity=COORDINATOR_IDENTITY)

        assert claimed.get('code') == 'level_forbidden', claimed
        assert _claim_of(queue, record.id) == (None, None, None)


class TestClaimRelease:
    async def test_a_released_live_claim_frees_the_coordinator(self, served):
        base_url, queue = served
        record = _landing_record(queue)
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)
        claimed = await _claim(base_url, record.id)
        assert claimed.get('policy_class') == _LANDING, claimed
        refused = await _resolve(base_url, record.id, identity=COORDINATOR_IDENTITY)
        assert refused.get('code') == 'claimed_by_executor', refused

        released = await _release(base_url, record.id)

        assert 'error' not in released, released
        assert {field: released[field] for field in _CLAIM_FIELDS} == dict.fromkeys(_CLAIM_FIELDS)
        pending = await escalation_http_rows(base_url, 'get_pending_escalations', compact=True)
        (row,) = [r for r in pending if r['id'] == record.id]
        assert {field: row[field] for field in _CLAIM_FIELDS} == dict.fromkeys(_CLAIM_FIELDS)

        result = await _resolve(base_url, record.id, identity=COORDINATOR_IDENTITY)
        assert 'error' not in result, result
        closed = queue.get(record.id)
        assert closed is not None
        assert closed.status == 'dismissed'
        assert closed.resolved_by == COORDINATOR_IDENTITY

    async def test_a_released_claim_can_be_reclaimed_as_another_class(self, served):
        base_url, queue = served
        record = _landing_record(queue)
        first = await _claim(base_url, record.id)
        assert first.get('policy_class') == _LANDING, first
        released = await _release(base_url, record.id)
        assert 'error' not in released, released

        second = await _claim(base_url, record.id, 'found_on_main')

        assert second.get('policy_class') == 'found_on_main', second

    async def test_releasing_an_unclaimed_record_is_refused(self, served):
        base_url, queue = served
        record = _landing_record(queue)

        released = await _release(base_url, record.id)

        assert released.get('code') == 'release_refused', released
        assert released.get('policy_refusal') == 'no_fresh_claim'

    @pytest.mark.parametrize('identity', [COORDINATOR_IDENTITY, None], ids=['coordinator', 'header-less'])
    async def test_only_the_executor_may_release(self, served, identity: str | None):
        base_url, queue = served
        claim = _executor_claim(timedelta(minutes=10))
        record = _landing_record(queue, **claim)

        released = await _release(base_url, record.id, identity=identity)

        assert released.get('code') == 'level_forbidden', released
        assert _claim_of(queue, record.id) == (_LANDING, claim['claimed_at'], EXECUTOR_IDENTITY)


class _Race:
    """What the trailing test gate lands, set by the test before it resolves.

    It also serves the task store: every task reads done, and ``asked`` records each
    task id the server read.
    """

    land: Callable[[EscalationQueue, Escalation], None] | None = None

    def __init__(self) -> None:
        self.asked: list[str] = []

    async def read_task(self, task_id: str) -> str | None:
        self.asked.append(task_id)
        return 'done'


@pytest.fixture
def racing(tmp_path: Path, serve_escalation_mcp) -> tuple[str, EscalationQueue, _Race]:
    """A served queue whose RESOLVE_GATES end in a gate that lands ``race.land``, then admits."""
    queue_dir = tmp_path / 'escalations'
    race = _Race()

    def trailing(ctx: ResolveGateInput) -> Refusal | None:
        if race.land is not None:
            race.land(EscalationQueue(queue_dir), ctx.rec)
        return None

    base_url, _port, queue = serve_escalation_mcp(
        queue_dir, resolve_gates=(*RESOLVE_GATES, trailing), task_status_lookup=race.read_task,
    )
    return base_url, queue, race


class TestIdentityGateHoldsUnderTheLock:
    """The identity gate is judged again inside ``queue.resolve``, under the record's lock (task 8477).

    A trailing gate, appended through ``create_server(resolve_gates=...)`` (row 17's
    injection seam), runs after the server judged its snapshot and before
    ``queue.resolve`` takes the lock. It lands a write through a second queue over
    the same directory, then admits.
    """

    async def test_a_claim_landing_after_the_snapshot_refuses_the_coordinator(
        self, racing, caplog: pytest.LogCaptureFixture,
    ):
        base_url, queue, race = racing

        def land_claim(second: EscalationQueue, rec: Escalation) -> None:
            claimed = second.claim_policy_class(
                rec.id, policy_class=_LANDING, claimed_by=EXECUTOR_IDENTITY, refuse=lambda _r: None,
            )
            assert claimed.record is not None

        race.land = land_claim
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)
        record = _landing_record(queue)

        with caplog.at_level(logging.INFO, logger='escalation.server'):
            result = await _resolve(base_url, record.id, identity=COORDINATOR_IDENTITY)

        assert result.get('code') == 'claimed_by_executor', result
        assert result.get('gate') == 'identity_policy'
        assert result.get('policy_class') == _LANDING
        assert _status(queue, record.id) == 'pending'
        # The journal tells the race from a snapshot refusal; the wire answer does not.
        refusals = [
            r.getMessage() for r in caplog.records
            if r.name == 'escalation.server' and 'refused by gate identity_policy' in r.getMessage()
        ]
        assert len(refusals) == 1, refusals
        assert f'(claimed_by_executor) for {record.id} (under lock);' in refusals[0], refusals

    async def test_a_class_leaving_live_after_the_snapshot_refuses_the_executor(self, racing):
        base_url, queue, race = racing

        def flip_to_shadow(second: EscalationQueue, _rec: Escalation) -> None:
            set_class_state(second.queue_dir, _LANDING, ClassSwitch.SHADOW)

        race.land = flip_to_shadow
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)
        record = _landing_record(queue, **_executor_claim(timedelta(minutes=10)))

        result = await _resolve(base_url, record.id, identity=EXECUTOR_IDENTITY)

        assert result.get('code') == 'level_forbidden', result
        assert result.get('policy_refusal') == 'class_not_live'
        assert _status(queue, record.id) == 'pending'

    async def test_a_release_landing_after_the_snapshot_refuses_the_executor(self, racing):
        base_url, queue, race = racing

        def land_release(second: EscalationQueue, rec: Escalation) -> None:
            released = second.release_policy_class(rec.id, refuse=lambda _r: None)
            assert released.record is not None

        race.land = land_release
        set_class_state(queue.queue_dir, _LANDING, ClassSwitch.LIVE)
        record = _landing_record(queue, **_executor_claim(timedelta(minutes=10)))

        result = await _resolve(base_url, record.id, identity=EXECUTOR_IDENTITY)

        assert result.get('code') == 'level_forbidden', result
        assert result.get('policy_refusal') == 'no_fresh_claim'
        assert _status(queue, record.id) == 'pending'

    async def test_a_member_folded_after_the_snapshot_is_judged_without_reading_the_store(
        self, racing,
    ):
        """The re-check judges the members of the re-read record, which ``queue.resolve`` cascades.

        The folded member's task was never read by the snapshot, and the re-check reads
        no task store (``task_status.py::RecordedReads.replay``), so the corroborated
        close is refused as unavailable rather than cascading over an unjudged member.
        """
        base_url, queue, race = racing
        head = seed_escalation(
            queue, level=2, task_id=_TASK, category='task_failure',
            **_executor_claim(timedelta(minutes=10), STALE),
        )
        folded = seed_escalation(queue, level=1, task_id=_FOLDED_TASK, category='task_failure')

        def fold_member(second: EscalationQueue, rec: Escalation) -> None:
            assert second.add_members_to_l2(rec.id, [folded.id]) is not None

        race.land = fold_member
        set_class_state(queue.queue_dir, STALE, ClassSwitch.LIVE)

        result = await _resolve(
            base_url, head.id, identity=EXECUTOR_IDENTITY,
            resolution=f'get_task {_TASK} -> status: done', resolution_class='benign',
        )

        assert result.get('code') == 'level_forbidden', result
        assert result.get('policy_refusal') == 'corroboration_unavailable'
        assert _status(queue, head.id) == 'pending'
        assert _status(queue, folded.id) == 'pending'
        assert race.asked == [_TASK]


class TestStateFileAndPromotion:
    async def test_an_unreadable_state_file_refuses_the_executor(self, served):
        base_url, queue = served
        record = _landing_record(queue, **_executor_claim(timedelta(minutes=10)))
        policy_state_path(queue.queue_dir).write_text('not json')

        result = await _resolve(base_url, record.id, identity=EXECUTOR_IDENTITY)

        assert result.get('code') == 'policy_state_unreadable', result
        assert _status(queue, record.id) == 'pending'

    async def test_an_unreadable_state_file_leaves_the_coordinator_free(self, served):
        base_url, queue = served
        record = _landing_record(queue, **_executor_claim(timedelta(minutes=10)))
        policy_state_path(queue.queue_dir).write_text('not json')

        result = await _resolve(base_url, record.id, identity=COORDINATOR_IDENTITY)

        assert 'error' not in result, result
        assert _status(queue, record.id) == 'dismissed'

    @pytest.mark.parametrize('identity', [EXECUTOR_IDENTITY, COORDINATOR_IDENTITY])
    async def test_promote_to_l2_admits_the_executor_and_the_coordinator(
        self, served, identity: str,
    ):
        base_url, queue = served
        member = seed_escalation(queue, level=1, task_id=_TASK)

        result = await escalation_http_call(
            base_url, 'promote_to_l2', identity=identity,
            task_id=_TASK, agent_role='escalation-executor', member_ids=[member.id],
            root_cause=f'rc-8422-{identity}', evidence='e', options=['A', 'B'],
            summary='cluster',
        )

        assert result.get('code') != 'level_forbidden', result
        assert result.get('status') in {'created', 'updated'}, result


@pytest.fixture
def served_recon(tmp_path: Path, serve_escalation_mcp) -> tuple[str, EscalationQueue]:
    recon_dir = tmp_path / 'recon-escalations'
    base_url, _port, queue = serve_escalation_mcp(
        recon_dir,
        store_identity=StoreIdentity(
            kind='reconciliation', queue_dir=recon_dir, project_id=None, project_root=None,
        ),
    )
    return base_url, queue


class TestReconQueue:
    async def test_a_recon_row_is_claimable_only_on_a_recon_queue(
        self, served, served_recon,
    ):
        project_url, project_queue = served
        recon_url, recon_queue = served_recon
        on_recon = seed_escalation(recon_queue, level=2, task_id=_TASK, category='recon_stale_run')
        on_project = seed_escalation(
            project_queue, level=2, task_id=_TASK, category='recon_stale_run',
        )

        claimed = await _claim(recon_url, on_recon.id, 'recon_run_self_cleared')
        refused = await _claim(project_url, on_project.id, 'recon_run_self_cleared')

        assert claimed.get('policy_class') == 'recon_run_self_cleared', claimed
        assert refused.get('code') == 'claim_refused', refused
        assert refused.get('policy_refusal') == 'row_mismatch'
