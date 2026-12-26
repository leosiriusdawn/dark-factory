"""Tests for the generalized escalation-revalidation sweep — task 2114.

Background: task 2074 built escalation-revalidation machinery scoped to the
blocked-deterministic subset only (Source A/B inside
``_run_deterministic_recon_sweep``).  Motivating evidence (2026-07-06): six L2
escalations were manually ``close_only``'d that a general sweep would have
auto-closed — five because their SUBJECT task became terminal (done or
cancelled), one because the cited defect landed on main (a main-tip-sweep
integrity gate whose fix commits are now ancestors of main).

This file covers the revalidation sweep that auto-closes stale open
escalations using only POSITIVE, fail-safe evidence:

  Source C — moot-subject closure (criterion a): hosted inside the EXISTING
  ``_run_deterministic_recon_sweep`` pass.  Which pending L1/L2 records are
  moot is decided by ``orchestrator/src/orchestrator/escalation_moot.py::judge``
  and applied by ``orchestrator/src/orchestrator/escalation_moot_sweep.py::MootSweep``
  (task 3587).

This file covers:
  step-1: test_config_defaults_escalation_revalidation
  task 3587: TestReconSweepClosesMootEscalations, TestReconSweepSourceCWiring
  task 3048: TestReconSweepWithdrawsStaleDepCapabilityPremise
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _abandon_rig import build_abandon_harness
from _orch_helpers import (
    _init_harness_state_for_test,
    claimant_row,
    wire_scheduler_liveness_mock,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig, diff_config
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness

# ---------------------------------------------------------------------------
# step-1: Config field presence and default
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("code_default_config")
def test_config_defaults_escalation_revalidation() -> None:
    """OrchestratorConfig exposes escalation_revalidation_enabled (True) —
    the single operator kill-switch for both new auto-closure paths."""
    config = OrchestratorConfig()
    assert config.escalation_revalidation_enabled is True


@pytest.mark.usefixtures("code_default_config")
def test_config_defaults_escalation_revalidation_allowlist() -> None:
    """OrchestratorConfig exposes escalation_revalidation_allowlist (task 2724),
    a frozenset defaulting to the categories where a terminal subject task
    truly moots the escalation: task_failure, stranded_blocked and (task 3587)
    milestone_gate, whose carrier's completion or cancellation moots its gate.
    infra_issue is deliberately excluded (its real work can outlive the task
    record)."""
    config = OrchestratorConfig()
    assert config.escalation_revalidation_allowlist == frozenset(
        {'task_failure', 'stranded_blocked', 'milestone_gate'},
    )
    assert isinstance(config.escalation_revalidation_allowlist, frozenset)


def test_escalation_revalidation_allowlist_is_green_tier_reloadable() -> None:
    """escalation_revalidation_allowlist is green-tier hot-reloadable (task 2724):
    its leaf is on RELOADABLE_FIELDS, and diff_config buckets a differing value
    into applied_candidates (green-tier), NOT restart_required."""
    # (a) the leaf is on the reload allowlist
    assert 'escalation_revalidation_allowlist' in RELOADABLE_FIELDS

    # (b) two configs differing ONLY in the allowlist -> applied_candidates
    live = OrchestratorConfig()
    fresh = live.model_copy(
        update={
            'escalation_revalidation_allowlist': frozenset(
                {'task_failure', 'stranded_blocked', 'infra_issue'}
            )
        }
    )
    diff = diff_config(live, fresh)
    assert 'escalation_revalidation_allowlist' in diff.applied_candidates, (
        f"Expected the differing allowlist leaf in applied_candidates (green-tier); "
        f"got applied={list(diff.applied_candidates)}, restart={list(diff.restart_required)}"
    )
    assert 'escalation_revalidation_allowlist' not in diff.restart_required


# ---------------------------------------------------------------------------
# Source C: Harness._close_moot_escalations, driven through the real
# _run_deterministic_recon_sweep over a real EscalationQueue (task 3587).
# The single-record judge rules live in test_escalation_moot.py and the
# sweep's evidence gathering in test_escalation_moot_sweep.py.
# ---------------------------------------------------------------------------


def _stub_recon_sources_a_and_b(h: Harness) -> None:
    h._recover_stranded_deterministic_task = AsyncMock()  # type: ignore[method-assign]
    h._revalidate_open_deterministic_escalation = AsyncMock()  # type: ignore[method-assign]


def _real_queue_harness(
    tmp_path: Path,
    *,
    statuses: dict[str, str] | None = None,
    rows: dict[str, dict] | None = None,
    marker: str | None = None,
    config: OrchestratorConfig | None = None,
) -> Harness:
    h = Harness.__new__(Harness)
    _init_harness_state_for_test(h)
    h.config = config or OrchestratorConfig(escalation_revalidation_enabled=True)
    known = statuses or {}
    task_rows = rows or {}
    h.scheduler = MagicMock()
    h.scheduler.get_tasks = AsyncMock(return_value=[])
    h.scheduler.get_statuses = AsyncMock(
        side_effect=lambda ids: ({t: s for t, s in known.items() if t in ids}, None),
    )
    h.scheduler.get_task = AsyncMock(side_effect=lambda tid: task_rows.get(tid))
    h.scheduler.is_actively_held = MagicMock(return_value=False)
    h._workflow_cancel_events = {}
    h.git_ops = MagicMock()
    h.git_ops.find_merge_marker = AsyncMock(return_value=marker)
    h._escalation_queue = EscalationQueue(tmp_path / 'esc')
    h.event_store = EventStore(tmp_path / 'runs.db', 'run-test')
    h._recon_unit_inspector = None
    _stub_recon_sources_a_and_b(h)
    return h


def _file(h: Harness, esc_id: str, task_id: str, **overrides: Any) -> Escalation:
    fields: dict[str, Any] = {
        'id': esc_id, 'task_id': task_id, 'agent_role': 'orchestrator',
        'severity': 'blocking', 'category': 'task_failure',
        'summary': f'record {esc_id}', 'level': 1, **overrides,
    }
    record = Escalation(**fields)
    assert h._escalation_queue is not None
    h._escalation_queue.submit(record)
    return record


def _async_mock(attr: object) -> AsyncMock:
    assert isinstance(attr, AsyncMock)
    return attr


def _status_of(h: Harness, esc_id: str) -> str:
    assert h._escalation_queue is not None
    record = h._escalation_queue.get(esc_id)
    assert record is not None
    return record.status


@pytest.mark.asyncio
class TestReconSweepClosesMootEscalations:
    async def test_an_l1_task_failure_on_a_done_subject_is_dismissed(self, tmp_path):
        h = _real_queue_harness(tmp_path, statuses={'100': 'done'})
        _file(h, 'esc-100-1', '100')

        await h._run_deterministic_recon_sweep()

        assert h._escalation_queue is not None
        closed = h._escalation_queue.get('esc-100-1')
        assert closed is not None
        assert closed.status == 'dismissed'
        assert closed.resolution_class == 'moot-terminal-subject'

    @pytest.mark.usefixtures('code_default_config')
    async def test_a_milestone_gate_on_a_cancelled_carrier_closes_by_default(
        self, tmp_path,
    ):
        h = _real_queue_harness(
            tmp_path, statuses={'200': 'cancelled'}, config=OrchestratorConfig(),
        )
        _file(
            h, 'esc-200-1', '200', level=2, category='milestone_gate',
            agent_role='orchestrator-deterministic',
        )

        await h._run_deterministic_recon_sweep()

        assert _status_of(h, 'esc-200-1') == 'dismissed'

    async def test_the_esc_3713_co_parent_orphan_is_closed(self, tmp_path):
        h = _real_queue_harness(tmp_path, statuses={'3713': 'in-progress'})
        _file(h, 'esc-3713-9', '3713', category='design_concern')
        for esc_id, cause in [('esc-3713-10', 'cause one'), ('esc-3713-12', 'cause two')]:
            _file(
                h, esc_id, '3713', level=2, category='design_concern',
                members=['esc-3713-9'], root_cause=cause,
            )
        assert h._escalation_queue is not None
        h._escalation_queue.resolve(
            'esc-3713-10', 'fixed', dismiss=True, resolution_class='benign',
        )

        await h._run_deterministic_recon_sweep()

        assert _status_of(h, 'esc-3713-12') == 'dismissed'

    async def test_an_l2_on_a_landed_branch_with_no_workflow_closes(self, tmp_path):
        h = _real_queue_harness(
            tmp_path, statuses={'300': 'in-progress'}, marker='abc123',
            rows={'300': {'id': '300', 'status': 'in-progress', 'metadata': {}}},
        )
        _file(h, 'esc-300-1', '300', level=2)

        await h._run_deterministic_recon_sweep()

        assert _status_of(h, 'esc-300-1') == 'dismissed'
        _async_mock(h.git_ops.find_merge_marker).assert_awaited_once_with(
            f'{h.config.git.branch_prefix}300',
        )

    async def test_a_cluster_with_a_member_on_a_live_task_keeps_every_hold(
        self, tmp_path,
    ):
        h = _real_queue_harness(tmp_path, statuses={'T1': 'done', 'T2': 'in-progress'})
        _file(h, 'esc-T1-1', 'T1')
        _file(h, 'esc-T2-1', 'T2')
        _file(
            h, 'esc-T1-2', 'T1', level=2, members=['esc-T1-1', 'esc-T2-1'],
            root_cause='one cause',
        )

        await h._run_deterministic_recon_sweep()

        assert [_status_of(h, i) for i in ('esc-T1-2', 'esc-T1-1', 'esc-T2-1')] == [
            'pending', 'pending', 'pending',
        ]
        assert h._escalation_queue is not None
        flagged = h._escalation_queue.get('esc-T1-2')
        assert flagged is not None
        assert [a['agent_role'] for a in flagged.amendments] == [
            'harness-escalation-revalidation-sweep',
        ]


@pytest.mark.asyncio
class TestReconSweepSourceCWiring:
    async def test_source_b_skips_a_closed_record_and_sees_an_open_one(self, tmp_path):
        rows = {
            'tid-done': {'id': 'tid-done', 'status': 'done', 'metadata': {}},
            'tid-live': {'id': 'tid-live', 'status': 'in-progress', 'metadata': {}},
        }
        h = _real_queue_harness(
            tmp_path, statuses={'tid-done': 'done', 'tid-live': 'in-progress'}, rows=rows,
        )
        _file(h, 'esc-tid-done-1', 'tid-done')
        _file(h, 'esc-tid-live-1', 'tid-live', category='infra_issue')

        await h._run_deterministic_recon_sweep()

        spy = _async_mock(h._revalidate_open_deterministic_escalation)
        assert [call.args[0].id for call in spy.await_args_list] == ['esc-tid-live-1']

    async def test_an_allowlist_reload_takes_effect_on_the_next_pass(self, tmp_path):
        h = _real_queue_harness(
            tmp_path, statuses={'100': 'done'},
            config=OrchestratorConfig(
                escalation_revalidation_enabled=True,
                escalation_revalidation_allowlist=frozenset({'task_failure'}),
            ),
        )
        _file(h, 'esc-100-1', '100', category='design_concern')

        await h._run_deterministic_recon_sweep()
        assert _status_of(h, 'esc-100-1') == 'pending'

        h.config = h.config.model_copy(update={
            'escalation_revalidation_allowlist': frozenset({'task_failure', 'design_concern'}),
        })
        await h._run_deterministic_recon_sweep()

        assert _status_of(h, 'esc-100-1') == 'dismissed'

    async def test_the_kill_switch_closes_nothing_and_reads_no_statuses(self, tmp_path):
        h = _real_queue_harness(
            tmp_path, statuses={'100': 'done'},
            rows={'100': {'id': '100', 'status': 'done', 'metadata': {}}},
            config=OrchestratorConfig(escalation_revalidation_enabled=False),
        )
        _file(h, 'esc-100-1', '100')

        await h._run_deterministic_recon_sweep()

        assert _status_of(h, 'esc-100-1') == 'pending'
        _async_mock(h.scheduler.get_statuses).assert_not_awaited()
        _async_mock(h._revalidate_open_deterministic_escalation).assert_awaited_once()

    async def test_a_raising_sweep_does_not_abort_the_pass(self, tmp_path):
        h = _real_queue_harness(
            tmp_path, rows={'100': {'id': '100', 'status': 'in-progress', 'metadata': {}}},
        )
        h.scheduler.get_statuses = AsyncMock(side_effect=RuntimeError('scheduler down'))
        _file(h, 'esc-100-1', '100', category='infra_issue')

        await h._run_deterministic_recon_sweep()

        assert _status_of(h, 'esc-100-1') == 'pending'
        _async_mock(h._revalidate_open_deterministic_escalation).assert_awaited_once()


# ---------------------------------------------------------------------------
# Task 3048: the recon sweep dismisses a dependency_capability L2 whose cited
# dependency premise was withdrawn, and the harness's own resolve callback
# re-pends the blocked dependent.  The judge and the sweep's evidence reads are
# covered in test_dep_capability_premise.py.
# ---------------------------------------------------------------------------

_INCIDENT_CHECK = 'bare-literal-rejected-by-nominal-overload'


def _premise_rows(*, dependent_deps: list[int]) -> dict[str, dict]:
    return {
        '5413': {**claimant_row('blocked', task_id='5413'), 'dependencies': dependent_deps},
        '5408': {
            'id': '5408', 'status': 'done',
            'metadata': {'delivered_checks': [
                {'name': _INCIDENT_CHECK, 'kind': 'command', 'command': 'true'},
            ]},
        },
        '5409': {'id': '5409', 'status': 'pending', 'metadata': {}},
        '5476': {'id': '5476', 'status': 'pending', 'metadata': {}},
    }


async def _premise_harness(
    tmp_path: Path, config: MagicMock, rows: dict[str, dict], *, enabled: bool = True,
) -> Harness:
    """A real Harness whose queue resolve callback is its own, over *rows*."""
    config.escalation_revalidation_enabled = enabled
    config.escalation_revalidation_allowlist = frozenset(
        {'task_failure', 'stranded_blocked', 'milestone_gate'},
    )
    h = build_abandon_harness(config)
    h._loop = asyncio.get_running_loop()
    scheduler = MagicMock()
    wire_scheduler_liveness_mock(scheduler)
    scheduler.get_tasks = AsyncMock(
        return_value=[row for row in rows.values() if row['status'] == 'blocked'],
    )
    scheduler.get_statuses = AsyncMock(side_effect=lambda ids=None: (
        {tid: row['status'] for tid, row in rows.items() if ids is None or tid in ids}, None,
    ))
    scheduler.get_task = AsyncMock(side_effect=lambda tid: rows.get(tid))
    scheduler.get_status = AsyncMock(return_value='blocked')
    scheduler.update_task = AsyncMock(return_value=True)
    scheduler.set_task_status = AsyncMock()
    h.scheduler = scheduler
    h.git_ops = MagicMock()
    h.git_ops.find_merge_marker = AsyncMock(return_value=None)
    queue = EscalationQueue(tmp_path / 'esc')
    queue.set_resolve_callback(h._on_escalation_resolved)
    h._escalation_queue = queue
    h.event_store = EventStore(tmp_path / 'runs.db', 'run-test')
    _stub_recon_sources_a_and_b(h)
    return h


def _file_premise_record(h: Harness) -> Escalation:
    return _file(
        h, 'esc-5413-1', '5413', agent_role='orchestrator-scheduler',
        severity='critical', category='dependency_capability', level=2,
        summary='dependency 5408 has not delivered its capability',
        delivered_check_owner={
            'task_id': '5408', 'check_name': _INCIDENT_CHECK, 'sidecar': None,
        },
    )


async def _recon_pass(h: Harness) -> None:
    await h._run_deterministic_recon_sweep()
    await asyncio.gather(*h._background_tasks)


def _repended(h: Harness, task_id: str) -> bool:
    return any(
        call.args[:2] == (task_id, 'pending')
        for call in _async_mock(h.scheduler.set_task_status).await_args_list
    )


@pytest.mark.asyncio
class TestReconSweepWithdrawsStaleDepCapabilityPremise:
    async def test_a_dep_rewired_away_is_dismissed_and_the_dependent_repended(
        self, tmp_path, mock_orch_config,
    ):
        h = await _premise_harness(
            tmp_path, mock_orch_config, _premise_rows(dependent_deps=[5409, 5476]),
        )
        _file_premise_record(h)

        await _recon_pass(h)

        assert h._escalation_queue is not None
        record = h._escalation_queue.get('esc-5413-1')
        assert record is not None
        assert (record.status, record.resolution_class, record.resolution_action) == (
            'dismissed', 'stale-premise', 'resume',
        )
        assert _repended(h, '5413')

    async def test_an_intact_premise_keeps_the_record_and_the_block(
        self, tmp_path, mock_orch_config,
    ):
        h = await _premise_harness(
            tmp_path, mock_orch_config, _premise_rows(dependent_deps=[5408, 5409]),
        )
        _file_premise_record(h)

        await _recon_pass(h)

        assert _status_of(h, 'esc-5413-1') == 'pending'
        assert not _repended(h, '5413')

    async def test_the_kill_switch_keeps_a_withdrawn_premise_open(
        self, tmp_path, mock_orch_config,
    ):
        h = await _premise_harness(
            tmp_path, mock_orch_config, _premise_rows(dependent_deps=[5409, 5476]),
            enabled=False,
        )
        _file_premise_record(h)

        await _recon_pass(h)

        assert _status_of(h, 'esc-5413-1') == 'pending'
        assert not _repended(h, '5413')

    async def test_source_b_skips_the_dismissed_record_and_sees_an_open_one(
        self, tmp_path, mock_orch_config,
    ):
        rows = _premise_rows(dependent_deps=[5409, 5476])
        rows['600'] = {'id': '600', 'status': 'in-progress', 'metadata': {}}
        h = await _premise_harness(tmp_path, mock_orch_config, rows)
        _file_premise_record(h)
        _file(h, 'esc-600-1', '600', category='infra_issue')

        await _recon_pass(h)

        spy = _async_mock(h._revalidate_open_deterministic_escalation)
        assert [call.args[0].id for call in spy.await_args_list] == ['esc-600-1']
