"""Tests for escalation/authority.py — the identity-derived escalation authority.

PRD ``plans/task-status-authority-prd.md`` contract C8 / decision D7
(findings 10.1/10.2). ``ROLE_LEVEL_ALLOWLIST`` and ``PROMOTE_ALLOWED`` are the
data tables consulted by ``escalation.server.resolve_issue`` /
``promote_to_l2`` to derive level authority from the caller's
X-Escalation-Identity, replacing the general-case default-open hole left by
2041's header-opt-in capability guard.

These tests pin the tables' contents (not yet the server wiring, which is
step-4/step-6 of this task's plan) AND the supervised watcher's connection
headers, ``watcher_connection_headers()``, which the harness sends and which
are derived from the watcher's ceiling in ``ROLE_LEVEL_ALLOWLIST``. The watcher
identity has one home, ``escalation/src/escalation/models.py::WATCHER_AUTO_IDENTITY``.
"""

from __future__ import annotations

import dataclasses
import importlib.util
import logging
import pathlib
import re
import types
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar

import pytest
from shared.cancel_dispositions import rows_to_json
from shared.testing_cancel_children import child_row

from escalation.action_effects import RESOLVE_ACTIONS
from escalation.authority import (
    AUTHORITY_BEARING,
    CLAIM_TTL,
    COORDINATOR_IDENTITY,
    EXECUTOR_DENY_ROLES,
    EXECUTOR_IDENTITY,
    HALT_CLOSE_FORBIDDEN,
    HOST_FILER_ROLES,
    HUMAN_IDENTITIES,
    IDENTITY_REQUIRED_CODE,
    L2_AUTO_CLOSE_ACTION,
    L2_AUTO_CLOSE_ALLOWLIST,
    L2_AUTO_CLOSE_DENY_CATEGORIES,
    L2_AUTO_CLOSE_DENY_ROLES,
    MERGE_HALT_CATEGORIES,
    POLICY_TABLE,
    PROMOTE_ALLOWED,
    PROMOTE_SENTINEL_BOUND_ROLES,
    RESIDUE_CLOSE_FORBIDDEN,
    REVERSIBILITY_WAIVED_ACTIONS,
    REVERSIBLE_POLICY_ACTIONS,
    ROLE_LEVEL_ALLOWLIST,
    RULED_BY_HUMAN_FORBIDDEN,
    SUBJECT_TASK_TERMINAL_FACT,
    SUPERVISOR_OUTAGE_ROLES,
    Attribution,
    ClassSwitch,
    IdentityRequired,
    IllegalClassTransition,
    PolicyAction,
    PolicyMatch,
    PolicyRefusal,
    PolicyRow,
    RefusalCode,
    audit_escape_target,
    check_class_transition,
    claim_refusal,
    coordinator_denied,
    corroboration_refusal,
    effective_levels,
    executor_policy_class,
    executor_refusal,
    halt_close_blockers,
    identity_required_refusal,
    l2_auto_close_class,
    policy_row,
    release_refusal,
    residue_close_blockers,
    resolve_attribution,
    storm_escape_target,
    subject_task_terminal,
    watcher_connection_headers,
)
from escalation.categories import EscalationCategory
from escalation.models import (
    IDENTITY_HEADER,
    LEVELS_HEADER,
    WATCHER_AUTO_IDENTITY,
    CallerChannel,
    CallerIdentity,
    Escalation,
)
from escalation.store_identity import QueueKind
from escalation.task_status import TaskStatusLookup, TaskStatusUnavailable


class TestRoleLevelAllowlistShape:
    """ROLE_LEVEL_ALLOWLIST maps the deployed auto-watcher identity to {0,1}."""

    def test_watcher_identity_maps_to_levels_0_and_1(self) -> None:
        ceiling = ROLE_LEVEL_ALLOWLIST.get(WATCHER_AUTO_IDENTITY)
        assert ceiling == frozenset({0, 1}), (
            f'Expected frozenset({{0, 1}}), got: {ceiling!r}'
        )

    def test_ceiling_values_are_frozensets(self) -> None:
        assert len(ROLE_LEVEL_ALLOWLIST) > 0, 'expected at least one mapped identity'
        for identity, ceiling in ROLE_LEVEL_ALLOWLIST.items():
            assert isinstance(ceiling, frozenset), (
                f'{identity!r} ceiling must be a frozenset, got: {type(ceiling)!r}'
            )


class TestPromoteAllowedShape:
    """PROMOTE_ALLOWED is a frozenset containing the deployed auto-watcher identity."""

    def test_contains_watcher_identity(self) -> None:
        assert WATCHER_AUTO_IDENTITY in PROMOTE_ALLOWED


class TestWatcherConnectionHeaders:
    """``watcher_connection_headers()`` — what the harness's watcher connects with.

    Its levels value is derived from the watcher's ``ROLE_LEVEL_ALLOWLIST``
    ceiling, so the levels exist once; its identity is the one
    ``WATCHER_AUTO_IDENTITY``.
    """

    def test_keys_are_the_two_capability_headers(self) -> None:
        assert set(watcher_connection_headers()) == {LEVELS_HEADER, IDENTITY_HEADER}

    def test_identity_is_the_watcher_and_may_promote(self) -> None:
        identity = watcher_connection_headers()[IDENTITY_HEADER]
        assert identity == WATCHER_AUTO_IDENTITY
        assert identity in PROMOTE_ALLOWED

    def test_levels_equal_the_watcher_ceiling(self) -> None:
        levels = watcher_connection_headers()[LEVELS_HEADER]
        tokens = {int(token) for token in levels.split(',')}
        assert tokens == ROLE_LEVEL_ALLOWLIST[WATCHER_AUTO_IDENTITY]

    def test_levels_are_derived_not_spelled(self, monkeypatch) -> None:
        """Patching the ceiling table changes the header: nothing restates it."""
        monkeypatch.setitem(
            ROLE_LEVEL_ALLOWLIST, WATCHER_AUTO_IDENTITY, frozenset({2, 0}),
        )
        assert watcher_connection_headers()[LEVELS_HEADER] == '0,2'

    def test_returned_mapping_is_read_only(self) -> None:
        def assign_item(container, key, value) -> None:
            container[key] = value

        with pytest.raises(TypeError):
            assign_item(watcher_connection_headers(), LEVELS_HEADER, '0,1,2')


class TestDeterministicRunnerCategoryLockstep:
    """The DeterministicRunner's born-at-L2 categories stay in the deny list.

    Each category lives as a bare literal in ``orchestrator.deterministic_runner``
    and again in this package's denylist, so these tests import the real
    orchestrator constants and pin them. escalation is the lower fleet-wide
    package and must not module-level import orchestrator (see authority.py's
    module docstring), so the imports are function-local.
    """

    def test_runner_curator_category_is_in_the_deny_list(self) -> None:
        """The category the DeterministicRunner ACTUALLY files stays denied.

        The string lives as a bare literal in
        ``orchestrator.deterministic_runner`` and again in this package's
        denylist, with nothing otherwise tying the two together — so a rename
        on either side would silently re-open the auto-close hole while every
        test stayed green.

        The orchestrator import is FUNCTION-LOCAL: escalation is the lower
        fleet-wide package and must not module-level import orchestrator (see
        authority.py's module docstring).
        """
        from orchestrator.deterministic_runner import (
            CURATOR_ADJUDICATION_MISSING_CATEGORY,
        )

        assert CURATOR_ADJUDICATION_MISSING_CATEGORY in L2_AUTO_CLOSE_DENY_CATEGORIES, (
            f'The category the DeterministicRunner actually files '
            f'({CURATOR_ADJUDICATION_MISSING_CATEGORY!r}) must be denied auto-close'
        )

    def test_runner_milestone_categories_are_in_the_deny_list(self) -> None:
        """The runner's OTHER two born-at-L2 categories stay denied too.

        Reviewer amendment: 'milestone_gate' and 'milestone_check_failed' sit in
        the same denylist with the same exposure as the curator category above,
        so pinning only the curator one would leave the identical silent-rename
        hole open on its siblings — and leave a reader of authority.py with an
        unexplained asymmetry between members of one frozenset.

        Asserted in a SEPARATE test from the curator pin (not appended to it) so
        a milestone rename and a curator rename identify themselves distinctly
        in the failure report.
        """
        from orchestrator.deterministic_runner import (
            MILESTONE_CHECK_FAILED_CATEGORY,
            MILESTONE_GATE_CATEGORY,
        )

        for category in (MILESTONE_GATE_CATEGORY, MILESTONE_CHECK_FAILED_CATEGORY):
            assert category in L2_AUTO_CLOSE_DENY_CATEGORIES, (
                f'The category the DeterministicRunner actually files '
                f'({category!r}) must be denied auto-close'
            )

    def test_runner_stall_category_is_in_the_deny_list(self) -> None:
        """A re-arming predicate's stall escalation stays denied (PRD C1).

        Separate from the milestone pin above so a rename of the stall
        category identifies itself distinctly in the failure report.
        """
        from orchestrator.deterministic_runner import MILESTONE_CHECK_STALLED_CATEGORY

        assert MILESTONE_CHECK_STALLED_CATEGORY in L2_AUTO_CLOSE_DENY_CATEGORIES

    def test_runner_review_due_category_is_registered_and_denied(self) -> None:
        """The trigger chain's human gate stays denied (PRD C4), and the
        literal the runner files is the registered category, not a copy."""
        from orchestrator.deterministic_runner import REVIEW_DUE_CATEGORY

        assert REVIEW_DUE_CATEGORY in L2_AUTO_CLOSE_DENY_CATEGORIES
        assert REVIEW_DUE_CATEGORY in set(EscalationCategory)


class TestPromoteSentinelBoundRoles:
    """``PROMOTE_SENTINEL_BOUND_ROLES``: member roles whose clusters must be minted under a sentinel id.

    The set ranges over the ``agent_role`` of the MEMBERS being promoted, not
    over the promoting caller's identity, so it must never be confused with
    ``PROMOTE_ALLOWED`` (task 4541 RC#3).
    """

    def test_is_non_empty_frozenset(self) -> None:
        assert isinstance(PROMOTE_SENTINEL_BOUND_ROLES, frozenset)
        assert len(PROMOTE_SENTINEL_BOUND_ROLES) > 0

    def test_recovery_veto_streak_role_is_bound_in_lockstep(self) -> None:
        """The duplicated role string stays pinned to the REAL orchestrator constant.

        ``escalation`` must not module-level import ``orchestrator`` (see
        authority.py's module docstring), so the streak alarm's role string is
        DUPLICATED in ``PROMOTE_SENTINEL_BOUND_ROLES`` rather than imported.
        This function-local import is the only thing that keeps the two sides
        pinned: a rename on either side would otherwise silently re-open the
        esc-5469-11 real-id wrapper while every test stayed green.
        """
        from orchestrator.recovery_emission import RECOVERY_VETO_STREAK_ROLE

        assert RECOVERY_VETO_STREAK_ROLE in PROMOTE_SENTINEL_BOUND_ROLES, (
            f'The role the streak alarm actually files under '
            f'({RECOVERY_VETO_STREAK_ROLE!r}) must be sentinel-bound'
        )

    def test_offline_lane_role_is_bound_in_lockstep(self) -> None:
        """The duplicated lane role string stays pinned to the REAL orchestrator constant."""
        from orchestrator.offline_lane_escalations import LANE_ESCALATION_ROLE

        assert LANE_ESCALATION_ROLE in PROMOTE_SENTINEL_BOUND_ROLES, (
            f'The role the offline lane actually files under '
            f'({LANE_ESCALATION_ROLE!r}) must be sentinel-bound'
        )

    def test_zero_progress_requeue_role_is_bound_in_lockstep(self) -> None:
        """The duplicated zero-progress alarm role stays pinned to the REAL orchestrator constant."""
        from orchestrator.zero_progress_requeue import ZERO_PROGRESS_REQUEUE_ROLE

        assert ZERO_PROGRESS_REQUEUE_ROLE in PROMOTE_SENTINEL_BOUND_ROLES, (
            f'The role the zero-progress requeue alarm actually files under '
            f'({ZERO_PROGRESS_REQUEUE_ROLE!r}) must be sentinel-bound'
        )

    def test_progress_age_role_is_bound_in_lockstep(self) -> None:
        """The duplicated progress-age alarm role stays pinned to the REAL orchestrator constant."""
        from orchestrator.progress_age import PROGRESS_AGE_ROLE

        assert PROGRESS_AGE_ROLE in PROMOTE_SENTINEL_BOUND_ROLES, (
            f'The role the progress-age detector actually files under '
            f'({PROGRESS_AGE_ROLE!r}) must be sentinel-bound'
        )

    def test_disjoint_from_caller_identities(self) -> None:
        assert WATCHER_AUTO_IDENTITY not in PROMOTE_SENTINEL_BOUND_ROLES
        assert PROMOTE_SENTINEL_BOUND_ROLES.isdisjoint(PROMOTE_ALLOWED)

    def test_disjoint_from_the_auto_close_role_denylist(self) -> None:
        assert PROMOTE_SENTINEL_BOUND_ROLES.isdisjoint(L2_AUTO_CLOSE_DENY_ROLES)


class _StatusReads:
    """A sync task-status read over *statuses* that records every task id it is asked."""

    def __init__(self, statuses: dict[str, str | None]) -> None:
        self._statuses = statuses
        self.asked: list[str] = []

    def __call__(self, task_id: str) -> str | None:
        self.asked.append(task_id)
        return self._statuses.get(task_id)


def _reads(statuses: dict[str, str | None]) -> _StatusReads:
    return _StatusReads(statuses)


def _unavailable(task_id: str) -> str | None:
    raise TaskStatusUnavailable(f'test store cannot read task {task_id!r}')


def _store_raises(task_id: str) -> str | None:
    raise RuntimeError(f'task store connection reset reading {task_id}')


_SUBJECT_TASK = '604'


def _member(esc_id: str, task_id: str) -> Escalation:
    return Escalation(
        id=esc_id, task_id=task_id, agent_role='some-agent', severity='blocking',
        category='task_failure', summary='member', level=0,
    )


def _auto_close(
    *,
    category: str,
    agent_role: str,
    resolution: str | None,
    level: int = 2,
    action: str = 'close_only',
    identity: str | None = WATCHER_AUTO_IDENTITY,
    members: tuple[Escalation, ...] = (),
    task_status: TaskStatusLookup = _unavailable,
) -> str | None:
    """``l2_auto_close_class`` on a record about task 604, judged with its pending *members*."""
    record = Escalation(
        id=f'esc-{_SUBJECT_TASK}-1', task_id=_SUBJECT_TASK, agent_role=agent_role,
        severity='blocking', category=category, summary='auto-close test record', level=level,
    )
    return l2_auto_close_class(
        identity=identity, action=action, record=record, candidates=(record, *members),
        resolution=resolution, task_status=task_status,
    )


class TestL2AutoCloseClass:
    """``l2_auto_close_class`` — the narrow above-ceiling ``close_only`` carve-out.

    Task 2630: identity ``WATCHER_AUTO_IDENTITY`` may resolve a
    level-2 record with ``action='close_only'`` ONLY when the record matches
    one of three allowlisted classes AND that class's authorising fact holds:
    the quoted evidence for superseded_main_sweep and self_cleared_infra, the
    task store's read of every subject task for stale_task_scoped (task 9765).
    Everything else at L2 stays forbidden (returns ``None`` — the caller falls
    back to ``level_forbidden``).
    """

    WATCHER = WATCHER_AUTO_IDENTITY

    # -- (1) class (a): superseded_main_sweep — BOTH evidence groups required --

    def test_superseded_main_sweep_both_evidence_groups_present(self) -> None:
        resolution = (
            'Superseded by newer main-sweep escalation esc-main-sweep-b2c3d4e5f6a7-1; '
            'main advanced and verifies clean; swept SHA of this record is-ancestor '
            'of the clean tip.'
        )
        reads = _reads({})
        result = _auto_close(
            category='infra_issue', agent_role='orchestrator-main-sweep',
            resolution=resolution, task_status=reads,
        )
        assert result == 'superseded_main_sweep', f'Expected match, got: {result!r}'
        assert reads.asked == [], 'an uncorroborable row never reads the task store'

    def test_superseded_main_sweep_missing_sweep_id_no_match(self) -> None:
        """Ancestor/green proof present but no newer-sweep-escalation id -> no match."""
        resolution = 'main advanced and verifies clean; swept SHA is-ancestor of the clean tip.'
        result = _auto_close(
            category='infra_issue', agent_role='orchestrator-main-sweep', resolution=resolution,
        )
        assert result is None, f'Expected no match (missing sweep-id evidence), got: {result!r}'

    def test_superseded_main_sweep_missing_ancestor_proof_no_match(self) -> None:
        """Newer-sweep-escalation id present but no ancestor/green proof -> no match."""
        resolution = 'Superseded by newer main-sweep escalation esc-main-sweep-b2c3d4e5f6a7-1.'
        result = _auto_close(
            category='infra_issue', agent_role='orchestrator-main-sweep', resolution=resolution,
        )
        assert result is None, (
            f'Expected no match (missing ancestor-proof evidence), got: {result!r}'
        )

    # -- (2) class (b): self_cleared_infra — one live-probe key=value token --

    def test_self_cleared_infra_with_probe_token(self) -> None:
        resolution = 'live probe: curator paused=false — transient infra self-cleared.'
        reads = _reads({})
        result = _auto_close(
            category='infra_issue', agent_role='some-agent', resolution=resolution,
            task_status=reads,
        )
        assert result == 'self_cleared_infra', f'Expected match, got: {result!r}'
        assert reads.asked == [], 'an uncorroborable row never reads the task store'

    def test_self_cleared_infra_without_probe_token_no_match(self) -> None:
        resolution = 'infra looks fine now.'
        result = _auto_close(category='infra_issue', agent_role='some-agent', resolution=resolution)
        assert result is None, f'Expected no match (no probe token), got: {result!r}'

    def test_self_cleared_infra_arbitrary_key_value_no_match(self) -> None:
        """An arbitrary 'word=word' token (not a known liveness-probe key)
        must NOT satisfy the evidence requirement — only a recognized probe
        key (paused/ActiveState/MainPID/ActiveEnterTimestamp) counts."""
        resolution = 'note=ok, config a=b was wrong but infra_issue closed anyway.'
        result = _auto_close(category='infra_issue', agent_role='some-agent', resolution=resolution)
        assert result is None, (
            f'Expected no match (arbitrary key=value is not a probe token), got: {result!r}'
        )

    def test_self_cleared_infra_with_active_state_and_mainpid_tokens(self) -> None:
        """Other allowlisted probe keys (ActiveState, MainPID) also count,
        including the '>' comparison harness.py itself emits (MainPID>0)."""
        resolution = 'Live unit healthy: MainPID>0, ActiveState=active.'
        result = _auto_close(category='infra_issue', agent_role='some-agent', resolution=resolution)
        assert result == 'self_cleared_infra', f'Expected match, got: {result!r}'

    # -- (3) class (c): stale_task_scoped — category-agnostic, the task store decides --

    @pytest.mark.parametrize('status', ('done', 'cancelled'))
    def test_stale_task_scoped_closes_when_the_store_reads_the_task_terminal(
        self, status: str,
    ) -> None:
        """The store's read is the only authorising fact: a resolution citing nothing still closes."""
        result = _auto_close(
            category='task_failure', agent_role='some-agent', resolution='closing',
            task_status=_reads({_SUBJECT_TASK: status}),
        )
        assert result == 'stale_task_scoped', f'Expected match, got: {result!r}'

    @pytest.mark.parametrize(
        'task_status',
        (
            pytest.param(_reads({_SUBJECT_TASK: 'pending'}), id='pending'),
            pytest.param(_reads({}), id='no-such-task'),
            pytest.param(_unavailable, id='unavailable'),
            pytest.param(_store_raises, id='lookup-raises'),
        ),
    )
    def test_stale_task_scoped_stays_forbidden_unless_the_store_reads_terminal(
        self, task_status: TaskStatusLookup,
    ) -> None:
        """No resolution text authorises it: the citations that once did now refuse."""
        result = _auto_close(
            category='task_failure', agent_role='some-agent',
            resolution='get_task 604 -> status: done; re-scoped to task 3821',
            task_status=task_status,
        )
        assert result is None, f'Expected no match (store did not read terminal), got: {result!r}'

    def test_stale_task_scoped_reads_the_records_own_task(self) -> None:
        reads = _reads({_SUBJECT_TASK: 'done', '3821': 'done'})
        _auto_close(
            category='task_failure', agent_role='some-agent',
            resolution='re-scoped to task 3821', task_status=reads,
        )
        assert reads.asked == [_SUBJECT_TASK]

    def test_stale_task_scoped_a_pending_members_open_task_refuses(self) -> None:
        """A cascade would dismiss the member, so its own task must read terminal too."""
        reads = _reads({_SUBJECT_TASK: 'done', '701': 'pending'})
        result = _auto_close(
            category='task_failure', agent_role='some-agent', resolution='closing',
            members=(_member('esc-701-1', '701'),), task_status=reads,
        )
        assert result is None, f'Expected no match (member task pending), got: {result!r}'

    def test_stale_task_scoped_closes_when_every_members_task_is_terminal(self) -> None:
        reads = _reads({_SUBJECT_TASK: 'done', '701': 'cancelled', '702': 'done'})
        members = (
            _member('esc-701-1', '701'), _member('esc-702-1', '702'),
            _member('esc-604-2', _SUBJECT_TASK),
        )
        result = _auto_close(
            category='task_failure', agent_role='some-agent', resolution='closing',
            members=members, task_status=reads,
        )
        assert result == 'stale_task_scoped', f'Expected match, got: {result!r}'
        assert sorted(reads.asked) == sorted([_SUBJECT_TASK, '701', '702']), (
            f'each task is read once, got: {reads.asked!r}'
        )

    # -- (4) GATING: non-watcher identity / level != 2 / action != close_only --

    def test_non_watcher_identity_no_match_even_with_a_terminal_task(self) -> None:
        result = _auto_close(
            identity='some-other-agent', category='task_failure', agent_role='some-agent',
            resolution='closing', task_status=_reads({_SUBJECT_TASK: 'done'}),
        )
        assert result is None, f'Expected no match (non-watcher identity), got: {result!r}'

    def test_level_not_2_no_match(self) -> None:
        for level in (0, 1, 3):
            result = _auto_close(
                level=level, category='task_failure', agent_role='some-agent',
                resolution='closing', task_status=_reads({_SUBJECT_TASK: 'done'}),
            )
            assert result is None, f'Expected no match at level={level}, got: {result!r}'

    def test_non_close_only_action_no_match(self) -> None:
        for action in ('resume', 'restart', 'park', 'abandon'):
            result = _auto_close(
                action=action, category='task_failure', agent_role='some-agent',
                resolution='closing', task_status=_reads({_SUBJECT_TASK: 'done'}),
            )
            assert result is None, f'Expected no match for action={action!r}, got: {result!r}'

    # -- (5) DENYLIST-first: applied BEFORE the allowlist --

    def test_design_concern_denied_even_with_a_terminal_task(self) -> None:
        result = _auto_close(
            category='design_concern', agent_role='some-agent', resolution='closing',
            task_status=_reads({_SUBJECT_TASK: 'done'}),
        )
        assert result is None, f'Expected denylist to block design_concern, got: {result!r}'

    @pytest.mark.parametrize(
        ('category', 'agent_role'),
        (
            *((category, 'some-agent') for category in sorted(L2_AUTO_CLOSE_DENY_CATEGORIES)),
            ('task_failure', 'orchestrator-deterministic'),
        ),
    )
    def test_the_denylist_refuses_before_any_task_store_read(
        self, category: str, agent_role: str,
    ) -> None:
        reads = _reads({_SUBJECT_TASK: 'done'})
        result = _auto_close(
            category=category, agent_role=agent_role, resolution='closing', task_status=reads,
        )
        assert result is None, f'Expected denylist to block {category}/{agent_role}, got: {result!r}'
        assert reads.asked == [], f'the denylist must refuse before the store is read: {reads.asked!r}'

    def test_milestone_gate_denied(self) -> None:
        result = _auto_close(
            category='milestone_gate', agent_role='some-agent', resolution='closing',
            task_status=_reads({_SUBJECT_TASK: 'done'}),
        )
        assert result is None, f'Expected denylist to block milestone_gate, got: {result!r}'

    def test_milestone_check_failed_denied_even_for_non_deterministic_role(self) -> None:
        """'milestone_check_failed' is blocked by CATEGORY (not just the
        orchestrator-deterministic role denylist) — defense-in-depth so a
        future filing under a different role stays blocked too."""
        result = _auto_close(
            category='milestone_check_failed', agent_role='some-other-role',
            resolution='closing', task_status=_reads({_SUBJECT_TASK: 'done'}),
        )
        assert result is None, (
            f'Expected denylist to block milestone_check_failed, got: {result!r}'
        )

    def test_milestone_check_stalled_denied_even_for_non_deterministic_role(self) -> None:
        """'milestone_check_stalled' is blocked by CATEGORY alone, exactly as
        'milestone_check_failed' above: the stall of a re-arming predicate
        waits for a human to choose resume or abandon."""
        result = _auto_close(
            category='milestone_check_stalled', agent_role='some-other-role',
            resolution='closing', task_status=_reads({_SUBJECT_TASK: 'done'}),
        )
        assert result is None, (
            f'Expected denylist to block milestone_check_stalled, got: {result!r}'
        )

    def test_curator_adjudication_missing_denied_even_for_non_deterministic_role(self) -> None:
        """'curator_adjudication_missing' is blocked by CATEGORY — the
        highest-stakes member of the denylist.

        It is the re-ask ``orchestrator.deterministic_runner`` files when a
        ``human_curator_gate`` task resumes with no
        ``human_curator_adjudicated_at`` stamp, so auto-closing it re-opens
        the task-3181 phantom-done hazard the category exists to stop
        (esc-3181-1 was auto-resolved by the watcher whose own resolution text
        said the curator work was "deliberately NOT executed"). Class (c)
        ``stale_task_scoped`` is both category- AND role-agnostic and closes
        whenever the task store reads the subject task done, so without this
        denylist entry a filing under any role other than
        ``orchestrator-deterministic`` sails straight through —
        defense-in-depth, exactly as for 'milestone_check_failed' above."""
        result = _auto_close(
            category='curator_adjudication_missing', agent_role='some-other-role',
            resolution='closing', task_status=_reads({_SUBJECT_TASK: 'done'}),
        )
        assert result is None, (
            f'Expected denylist to block curator_adjudication_missing, got: {result!r}'
        )

    def test_review_due_denied_even_for_non_deterministic_role(self) -> None:
        """'review_due' is the human gate of a trigger chain (PRD
        completion-driven-triggers C4): Leo decides whether to run the review,
        so the category alone blocks an auto-close under any role."""
        result = _auto_close(
            category='review_due', agent_role='some-other-role',
            resolution='closing', task_status=_reads({_SUBJECT_TASK: 'done'}),
        )
        assert result is None, (
            f'Expected denylist to block review_due, got: {result!r}'
        )

    def test_orchestrator_deterministic_role_denied_even_for_infra_issue(self) -> None:
        resolution = 'live probe: curator paused=false — transient infra self-cleared.'
        result = _auto_close(
            category='infra_issue', agent_role='orchestrator-deterministic',
            resolution=resolution,
        )
        assert result is None, (
            f'Expected denylist to block orchestrator-deterministic role, got: {result!r}'
        )

    # -- (6) DATA SHAPE --

    def test_action_constant_is_close_only(self) -> None:
        assert L2_AUTO_CLOSE_ACTION == 'close_only'

    def test_deny_categories_are_frozenset_containing_expected_members(self) -> None:
        assert isinstance(L2_AUTO_CLOSE_DENY_CATEGORIES, frozenset)
        assert 'design_concern' in L2_AUTO_CLOSE_DENY_CATEGORIES
        assert 'milestone_gate' in L2_AUTO_CLOSE_DENY_CATEGORIES
        assert 'milestone_check_failed' in L2_AUTO_CLOSE_DENY_CATEGORIES
        assert 'curator_adjudication_missing' in L2_AUTO_CLOSE_DENY_CATEGORIES
        assert 'review_due' in L2_AUTO_CLOSE_DENY_CATEGORIES

    def test_deny_roles_are_frozenset_containing_expected_members(self) -> None:
        assert isinstance(L2_AUTO_CLOSE_DENY_ROLES, frozenset)
        assert 'orchestrator-deterministic' in L2_AUTO_CLOSE_DENY_ROLES

    def test_allowlist_contains_three_classes_in_specificity_order(self) -> None:
        names = [klass.policy_class for klass in L2_AUTO_CLOSE_ALLOWLIST]
        assert names == ['superseded_main_sweep', 'self_cleared_infra', 'stale_task_scoped'], (
            f'Expected most-specific-first ordering, got: {names!r}'
        )


_VALID_ROW = PolicyRow(
    policy_class='probe_class',
    match=PolicyMatch(),
    actions=frozenset({PolicyAction.CLOSE_ONLY}),
    evidence=(re.compile(r'probe', re.IGNORECASE),),
)


def _row(**overrides: Any) -> PolicyRow:
    """A valid PolicyRow with *overrides* applied, re-running the construction invariants."""
    return dataclasses.replace(_VALID_ROW, **overrides)


class TestPolicyRowInvariants:
    """A PolicyRow refuses to exist in a shape the executor gate could misread."""

    def test_a_valid_row_constructs(self) -> None:
        assert _row().policy_class == 'probe_class'

    @pytest.mark.parametrize('slug', ('Has-Caps', 'has space', 'dash-ed', ''))
    def test_slug_must_be_lower_snake(self, slug: str) -> None:
        with pytest.raises(ValueError, match=re.escape(repr(slug))):
            _row(policy_class=slug)

    def test_empty_actions_refused_naming_slug_and_value(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            _row(policy_class='empty_actions', actions=frozenset())
        assert 'empty_actions' in str(excinfo.value)
        assert 'frozenset()' in str(excinfo.value)

    def test_actions_without_a_resolve_action_refused(self) -> None:
        actions = frozenset({PolicyAction.FILE_TASK, PolicyAction.ADD_DEPENDENCY})
        with pytest.raises(ValueError) as excinfo:
            _row(policy_class='no_resolve', actions=actions)
        message = str(excinfo.value)
        assert 'no_resolve' in message
        assert 'file_task' in message and 'add_dependency' in message

    def test_empty_evidence_refused(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            _row(policy_class='no_evidence', evidence=())
        assert 'no_evidence' in str(excinfo.value)
        assert '()' in str(excinfo.value)

    def test_a_row_with_no_evidence_but_a_corroborate_predicate_constructs(self) -> None:
        row = _row(
            policy_class='store_read', evidence=(), corroborate=subject_task_terminal,
            corroborated_fact=SUBJECT_TASK_TERMINAL_FACT,
        )
        assert row.corroborate is subject_task_terminal
        assert row.evidence == ()

    def test_a_predicate_without_a_corroborated_fact_is_refused(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            _row(policy_class='mute_read', evidence=(), corroborate=subject_task_terminal)
        message = str(excinfo.value)
        assert 'mute_read' in message and 'corroborated_fact' in message

    def test_a_corroborated_fact_without_a_predicate_is_refused(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            _row(policy_class='orphan_fact', corroborated_fact='its task to read done')
        message = str(excinfo.value)
        assert 'orphan_fact' in message and 'its task to read done' in message

    def test_a_row_with_neither_names_the_slug_and_both_requirements(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            _row(policy_class='bare_row', evidence=(), corroborate=None)
        message = str(excinfo.value)
        assert 'bare_row' in message
        assert 'evidence or a corroborate predicate' in message

    def test_string_evidence_entry_refused(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            _row(policy_class='str_evidence', evidence=(r'raw-string',))
        assert 'str_evidence' in str(excinfo.value)
        assert 'raw-string' in str(excinfo.value)

    def test_reversible_iff_every_act_is_a_reversible_action(self) -> None:
        assert _row().reversible is True
        filing = _row(actions=frozenset({PolicyAction.FILE_TASK, PolicyAction.CLOSE_ONLY}))
        assert filing.reversible is True
        for irreversible in (PolicyAction.DONE_FLIP, PolicyAction.RECOVER_MAIN, PolicyAction.B3_APPLY):
            row = _row(actions=frozenset({irreversible, PolicyAction.CLOSE_ONLY}))
            assert row.reversible is False, irreversible

    def test_no_act_is_both_reversible_and_waived(self) -> None:
        """A waiver makes an act stampable, not reversible; an act in both sets
        would make every row allowing it read reversible."""
        overlap = REVERSIBLE_POLICY_ACTIONS & REVERSIBILITY_WAIVED_ACTIONS
        assert not overlap, sorted(map(str, overlap))

    def test_audit_full_until_is_20_for_file_writing_or_recover_main(self) -> None:
        assert _row().audit_full_until == 0
        assert _row(file_writing=True).audit_full_until == 20
        recovering = _row(actions=frozenset({PolicyAction.RECOVER_MAIN, PolicyAction.CLOSE_ONLY}))
        assert recovering.audit_full_until == 20

    def test_evidence_present_needs_every_pattern(self) -> None:
        row = _row(evidence=(
            re.compile(r'alpha', re.IGNORECASE),
            re.compile(r'beta', re.IGNORECASE),
        ))
        assert row.evidence_present('ALPHA then Beta')
        assert not row.evidence_present('alpha only')
        assert not row.evidence_present('')

    def test_missing_evidence_names_each_unmatched_pattern_in_row_order(self) -> None:
        row = _row(evidence=(
            re.compile(r'alpha', re.IGNORECASE),
            re.compile(r'beta', re.IGNORECASE),
        ))
        assert row.missing_evidence('ALPHA then Beta') == ()
        assert row.missing_evidence('beta only') == ('alpha',)
        assert row.missing_evidence('') == ('alpha', 'beta')

    def test_table_evidence_is_case_insensitive(self) -> None:
        row = policy_row('landing_provenance')
        assert row is not None
        assert row.evidence_present(
            'FOUND_ON_MAIN AT 1A2B3C4D; GIT MERGE-BASE --IS-ANCESTOR 1A2B3C4D MAIN RC=0'
        )


class TestPolicyMatch:
    """PolicyMatch reads only the record's category and agent_role."""

    def test_unconstrained_match_accepts_anything(self) -> None:
        match = PolicyMatch()
        assert match.matches('infra_issue', 'some-agent')
        assert match.matches('task_failure', '')

    def test_categories_must_contain_the_record_category(self) -> None:
        match = PolicyMatch(categories=frozenset({EscalationCategory.INFRA_ISSUE}))
        assert match.matches('infra_issue', 'any-role')
        assert not match.matches('task_failure', 'any-role')

    def test_agent_role_is_a_full_match(self) -> None:
        match = PolicyMatch(agent_role=re.compile(r'orchestrator-main-sweep'))
        assert match.matches('task_failure', 'orchestrator-main-sweep')
        assert not match.matches('task_failure', 'orchestrator-main-sweep-2')
        assert not match.matches('task_failure', 'x-orchestrator-main-sweep')

    def test_category_and_role_are_anded(self) -> None:
        match = PolicyMatch(
            categories=frozenset({EscalationCategory.RISK_IDENTIFIED}),
            agent_role=re.compile(r'orchestrator-recovery-veto-streak'),
        )
        assert match.matches('risk_identified', 'orchestrator-recovery-veto-streak')
        assert not match.matches('risk_identified', 'some-agent')
        assert not match.matches('infra_issue', 'orchestrator-recovery-veto-streak')


class TestPolicyTableRows:
    """POLICY_TABLE: the one enumeration of executor classes (PRD §5.1)."""

    _FOUND_ON_MAIN = 'found_on_main at 1a2b3c4d; git merge-base --is-ancestor 1a2b3c4d main rc=0'
    _FOUND_ON_MAIN_NO_SHA = 'found_on_main; git merge-base --is-ancestor main rc=0'

    def test_table_is_a_tuple_of_rows_with_unique_slugs(self) -> None:
        assert isinstance(POLICY_TABLE, tuple)
        assert all(isinstance(row, PolicyRow) for row in POLICY_TABLE)
        slugs = [row.policy_class for row in POLICY_TABLE]
        assert len(slugs) == len(set(slugs)), f'duplicate slugs in {slugs!r}'

    def test_every_class_starts_shadow(self) -> None:
        not_shadow = {
            row.policy_class: row.initial_state
            for row in POLICY_TABLE if row.initial_state is not ClassSwitch.SHADOW
        }
        assert not not_shadow, f'every class must start shadow (decision 7): {not_shadow!r}'

    def test_no_row_allows_park_restart_or_abandon(self) -> None:
        for row in POLICY_TABLE:
            assert {'park', 'restart', 'abandon'}.isdisjoint(row.actions), row.policy_class

    def test_unknown_slug_has_no_row(self) -> None:
        assert policy_row('nope') is None

    def test_every_row_is_reachable_by_its_slug(self) -> None:
        for row in POLICY_TABLE:
            assert policy_row(row.policy_class) is row

    def test_landing_provenance_row(self) -> None:
        row = policy_row('landing_provenance')
        assert row is not None
        assert row.match.matches('provenance_unattributed', 'some-agent')
        assert not row.match.matches('provenance_conflict', 'some-agent')
        assert {PolicyAction.DONE_FLIP, PolicyAction.CLOSE_ONLY} <= row.actions
        assert row.reversible is False
        assert row.evidence_present(self._FOUND_ON_MAIN)
        assert not row.evidence_present(self._FOUND_ON_MAIN_NO_SHA)

    def test_found_on_main_matches_any_category(self) -> None:
        row = policy_row('found_on_main')
        assert row is not None
        for category in ('task_failure', 'infra_issue', 'provenance_unattributed'):
            assert row.match.matches(category, 'some-agent')
        assert row.evidence_present(self._FOUND_ON_MAIN)

    @pytest.mark.parametrize('slug', ('red_main_recovery', 'b3_low_risk_unblock'))
    def test_file_writing_rows_are_fully_audited(self, slug: str) -> None:
        row = policy_row(slug)
        assert row is not None
        assert row.file_writing is True
        assert row.audit_full_until == 20

    def test_only_the_recon_row_serves_the_reconciliation_queue(self) -> None:
        recon = policy_row('recon_run_self_cleared')
        assert recon is not None
        assert recon.queue_kind == 'reconciliation'
        others = {
            row.policy_class: row.queue_kind
            for row in POLICY_TABLE
            if row is not recon and row.queue_kind != 'project'
        }
        assert not others, f'only recon_run_self_cleared may serve the recon queue: {others!r}'

    def test_carve_out_rows_are_table_rows_in_specificity_order(self) -> None:
        assert [row.policy_class for row in L2_AUTO_CLOSE_ALLOWLIST] == [
            'superseded_main_sweep', 'self_cleared_infra', 'stale_task_scoped',
        ]
        for row in L2_AUTO_CLOSE_ALLOWLIST:
            assert any(row is table_row for table_row in POLICY_TABLE), row.policy_class

    def test_stale_task_scoped_is_authorised_by_the_task_store_alone(self) -> None:
        row = policy_row('stale_task_scoped')
        assert row is not None
        assert row.evidence == ()
        assert row.corroborate is subject_task_terminal

    @pytest.mark.parametrize('slug', ('superseded_main_sweep', 'self_cleared_infra'))
    def test_the_uncorroborable_carve_out_rows_keep_presence_only_evidence(self, slug: str) -> None:
        """D10: the server cannot read a merge-base or a live probe, so these rows stay text-gated."""
        row = policy_row(slug)
        assert row is not None
        assert row.corroborate is None
        assert row.evidence


_NOW = datetime(2026, 11, 4, 12, 0, tzinfo=UTC)
_FRESH = (_NOW - timedelta(minutes=10)).isoformat()
_STALE = (_NOW - timedelta(hours=7)).isoformat()
_FOUND_ON_MAIN_TEXT = (
    'found_on_main at 1a2b3c4d; git merge-base --is-ancestor 1a2b3c4d main rc=0'
)


def _record(
    *,
    category: str = 'provenance_unattributed',
    agent_role: str = 'implementer',
    policy_class: str | None = 'landing_provenance',
    claimed_at: str | None = _FRESH,
    claimed_by: str | None = EXECUTOR_IDENTITY,
) -> Escalation:
    return Escalation(
        id='esc-8422-1', task_id='8422', agent_role=agent_role, severity='blocking',
        category=category, summary='s', level=2, policy_class=policy_class,
        claimed_at=claimed_at, claimed_by=claimed_by,
    )


_LIVE = {'landing_provenance': ClassSwitch.LIVE}


def _executor(
    record: Escalation,
    *,
    action: str = 'close_only',
    resolution: str = _FOUND_ON_MAIN_TEXT,
    state: dict[str, ClassSwitch] | None = None,
    queue_kind: QueueKind = 'project',
    candidates: tuple[Escalation, ...] | None = None,
    task_status: TaskStatusLookup = _unavailable,
) -> PolicyRefusal | None:
    return executor_refusal(
        record, action, resolution, _LIVE if state is None else state,
        now=_NOW, queue_kind=queue_kind,
        candidates=(record,) if candidates is None else candidates, task_status=task_status,
    )


def _claim(
    record: Escalation,
    policy_class: str = 'landing_provenance',
    *,
    state: dict[str, ClassSwitch] | None = None,
    clean: bool = False,
    queue_kind: QueueKind = 'project',
) -> PolicyRefusal | None:
    return claim_refusal(
        record, policy_class, {} if state is None else state,
        now=_NOW, clean=clean, queue_kind=queue_kind,
    )


def _unclaimed(**overrides: str) -> Escalation:
    return _record(policy_class=None, claimed_at=None, claimed_by=None, **overrides)


_DASHBOARD_WATCHDOG_PATH = pathlib.Path(__file__).parents[2] / 'scripts' / 'dashboard-watchdog.py'


def _load_dashboard_watchdog() -> types.ModuleType:
    spec = importlib.util.spec_from_file_location('dashboard_watchdog', _DASHBOARD_WATCHDOG_PATH)
    assert spec is not None and spec.loader is not None, _DASHBOARD_WATCHDOG_PATH
    module = importlib.util.module_from_spec(spec)
    with pytest.MonkeyPatch.context() as mp:
        # sys.path[0] when ExecStart runs the watchdog directly, so `from _systemd import` resolves.
        mp.syspath_prepend(str(_DASHBOARD_WATCHDOG_PATH.parent))
        spec.loader.exec_module(module)
    return module


def _engine_page_severity() -> str:
    """The severity every supervision-engine page, the dashboard's restart-ceiling alarm among them, is filed under."""
    with pytest.MonkeyPatch.context() as mp:
        mp.syspath_prepend(str(_DASHBOARD_WATCHDOG_PATH.parent))
        supervision = importlib.import_module('_supervision')
    return supervision.PAGE_SEVERITY


def _assert_executor_never_claims_or_closes(alarm: Escalation) -> None:
    """The executor can neither claim ``alarm`` under any row nor close it once claimed."""
    # Task 8423's claimable_l2s launches a rotation when ANY row accepts a
    # clean claim, so every row must refuse it.
    for row in POLICY_TABLE:
        claim = _claim(alarm, row.policy_class, clean=True)
        assert claim is not None, row.policy_class
        assert claim.code is RefusalCode.DENIED_RECORD, row.policy_class

    claimed = dataclasses.replace(
        alarm, policy_class='self_cleared_infra',
        claimed_at=_FRESH, claimed_by=EXECUTOR_IDENTITY,
    )
    close = _executor(
        claimed, resolution='ActiveState=active',
        state={'self_cleared_infra': ClassSwitch.LIVE},
    )
    assert close is not None
    assert close.code is RefusalCode.DENIED_RECORD


class TestExecutorIdentity:
    def test_executor_identity_resolves_levels_0_to_2(self) -> None:
        assert EXECUTOR_IDENTITY == 'orchestrator-escalation-executor'
        assert ROLE_LEVEL_ALLOWLIST[EXECUTOR_IDENTITY] == frozenset({0, 1, 2})

    def test_coordinator_keeps_full_levels(self) -> None:
        assert COORDINATOR_IDENTITY == 'interactive:coordinator'
        assert COORDINATOR_IDENTITY not in ROLE_LEVEL_ALLOWLIST

    def test_both_identities_may_promote(self) -> None:
        assert EXECUTOR_IDENTITY in PROMOTE_ALLOWED
        assert COORDINATOR_IDENTITY in PROMOTE_ALLOWED

    def test_executor_deny_roles_extend_the_auto_close_deny_roles(self) -> None:
        watchdogs = {'orchestrator-watchdog', 'harness-dashboard-watchdog'}
        supervisors = {'orchestrator-watcher-supervisor', 'orchestrator-executor-supervisor'}
        assert L2_AUTO_CLOSE_DENY_ROLES | watchdogs | supervisors == EXECUTOR_DENY_ROLES

    def test_host_filer_roles_are_the_two_watchdogs_the_executor_denies(self) -> None:
        assert {'orchestrator-watchdog', 'harness-dashboard-watchdog'} == HOST_FILER_ROLES

    def test_supervisor_outage_roles_are_the_watcher_and_executor_supervisors(self) -> None:
        assert {
            'orchestrator-watcher-supervisor', 'orchestrator-executor-supervisor',
        } == SUPERVISOR_OUTAGE_ROLES
        # Disjoint, so the return brief's Host block (scripts/sitting/fleet_state.py,
        # built from HOST_FILER_ROLES) is unaffected.
        assert SUPERVISOR_OUTAGE_ROLES.isdisjoint(HOST_FILER_ROLES)

    def test_watcher_supervisor_outage_role_is_denied_in_lockstep(self) -> None:
        """The role string is duplicated in authority.py to keep the escalation -> orchestrator
        layer direction; the executor role's pin follows once task 8423's executor_rotation lands.
        """
        from orchestrator.harness import Harness

        assert Harness._WATCHER_OUTAGE_ALARM.role in SUPERVISOR_OUTAGE_ROLES

    def test_every_watcher_supervisor_alarm_is_denied_to_the_executor(self) -> None:
        from orchestrator.watcher_rotation_exit import (
            WATCHER_DRAINED_CLAIM_DISPUTED_ALARM,
            WATCHER_DRAINED_EXIT_STORM_ALARM,
            WATCHER_SUPERVISOR_ROLE,
        )

        assert WATCHER_SUPERVISOR_ROLE in SUPERVISOR_OUTAGE_ROLES
        for alarm in (WATCHER_DRAINED_CLAIM_DISPUTED_ALARM, WATCHER_DRAINED_EXIT_STORM_ALARM):
            assert alarm.role in SUPERVISOR_OUTAGE_ROLES, (alarm.root_cause, alarm.role)
            _assert_executor_never_claims_or_closes(Escalation(
                id=f'esc-{alarm.root_cause}', task_id=alarm.task_id, agent_role=alarm.role,
                severity='critical', category=alarm.category.value, summary=alarm.root_cause,
                level=2, policy_class=None, claimed_at=None, claimed_by=None,
            ))

    @pytest.mark.parametrize(
        ('agent_role', 'task_id'),
        (
            ('orchestrator-watcher-supervisor', '__watcher_supervisor__'),
            ('orchestrator-executor-supervisor', '__executor_supervisor__'),
        ),
    )
    def test_supervisor_outage_alarm_is_neither_claimable_nor_closable(
        self, agent_role: str, task_id: str,
    ) -> None:
        alarm = Escalation(
            id='esc-supervisor-outage-1', task_id=task_id, agent_role=agent_role,
            severity='critical', category='infra_issue', summary='supervisor down',
            level=2, policy_class=None, claimed_at=None, claimed_by=None,
        )
        _assert_executor_never_claims_or_closes(alarm)

        # Control: the role, not the infra_issue category, is what refuses the claim.
        control = dataclasses.replace(alarm, agent_role='implementer')
        assert any(
            _claim(control, row.policy_class, clean=True) is None for row in POLICY_TABLE
        )

    def test_dashboard_watchdog_role_is_denied_in_lockstep(self) -> None:
        """The deny entry names the role the dashboard watchdog REALLY files under.

        The alarm is filed by a hyphenated script, so its role string is
        duplicated here rather than imported; loading the script is the only
        thing that keeps the two pinned.
        """
        watchdog = _load_dashboard_watchdog()
        assert watchdog.ESCALATION_AGENT_ROLE in EXECUTOR_DENY_ROLES

    def test_real_dashboard_watchdog_alarm_is_neither_claimable_nor_closable(self) -> None:
        watchdog = _load_dashboard_watchdog()
        alarm = Escalation(
            id='esc-dashboard-watchdog-restart-ceiling-1',
            task_id=watchdog.ESCALATION_TASK_SENTINEL,
            agent_role=watchdog.ESCALATION_AGENT_ROLE,
            severity=_engine_page_severity(),
            category='infra_issue', summary='restart ceiling hit', level=2,
        )
        _assert_executor_never_claims_or_closes(alarm)

    def test_claim_ttl_is_the_six_hour_triage_ack_window(self) -> None:
        assert timedelta(hours=6) == CLAIM_TTL

    def test_carve_out_stays_watcher_only(self) -> None:
        assert _auto_close(
            identity=EXECUTOR_IDENTITY, category='task_failure', agent_role='some-agent',
            resolution='Subject task status=done per get_task; escalation moot.',
            task_status=_reads({_SUBJECT_TASK: 'done'}),
        ) is None


class TestExecutorRefusal:
    """executor_refusal checks in PRD §5.1 order and names what failed."""

    def test_everything_valid_is_not_refused(self) -> None:
        record = _record()
        assert _executor(record) is None
        assert executor_policy_class(
            record, 'close_only', _FOUND_ON_MAIN_TEXT, _LIVE, now=_NOW, queue_kind='project',
            candidates=(record,), task_status=_unavailable,
        ) == 'landing_provenance'

    def test_deny_category_is_denied(self) -> None:
        refusal = _executor(_record(category='milestone_gate'))
        assert refusal is not None
        assert refusal.code is RefusalCode.DENIED_RECORD
        assert 'milestone_gate' in refusal.detail

    @pytest.mark.parametrize('agent_role', sorted(EXECUTOR_DENY_ROLES))
    def test_deny_role_is_denied(self, agent_role: str) -> None:
        refusal = _executor(_record(agent_role=agent_role))
        assert refusal is not None
        assert refusal.code is RefusalCode.DENIED_RECORD
        assert agent_role in refusal.detail

    def test_deny_role_outranks_a_missing_claim(self) -> None:
        refusal = _executor(_unclaimed(agent_role='orchestrator-watchdog'))
        assert refusal is not None
        assert refusal.code is RefusalCode.DENIED_RECORD

    @pytest.mark.parametrize(
        ('claimed_at', 'claimed_by'),
        (
            pytest.param(None, None, id='no-claim'),
            pytest.param(_STALE, EXECUTOR_IDENTITY, id='seven-hours-old'),
            pytest.param((_NOW - CLAIM_TTL).isoformat(), EXECUTOR_IDENTITY, id='exactly-ttl'),
            pytest.param(_FRESH, 'interactive', id='other-claimant'),
            pytest.param('not-a-timestamp', EXECUTOR_IDENTITY, id='unparsable'),
        ),
    )
    def test_claim_must_be_fresh_and_the_executors(
        self, claimed_at: str | None, claimed_by: str | None,
    ) -> None:
        refusal = _executor(_record(claimed_at=claimed_at, claimed_by=claimed_by))
        assert refusal is not None
        assert refusal.code is RefusalCode.NO_FRESH_CLAIM

    def test_unknown_class(self) -> None:
        refusal = _executor(_record(policy_class='nope'))
        assert refusal is not None
        assert refusal.code is RefusalCode.UNKNOWN_CLASS
        assert 'nope' in refusal.detail

    def test_row_mismatch_on_category(self) -> None:
        refusal = _executor(_record(category='task_failure'))
        assert refusal is not None
        assert refusal.code is RefusalCode.ROW_MISMATCH
        assert 'task_failure' in refusal.detail

    def test_recon_row_does_not_serve_a_project_queue(self) -> None:
        record = _record(category='recon_stale_run', policy_class='recon_run_self_cleared')
        refusal = _executor(record, state={'recon_run_self_cleared': ClassSwitch.LIVE})
        assert refusal is not None
        assert refusal.code is RefusalCode.ROW_MISMATCH
        assert 'project' in refusal.detail

    def test_project_row_does_not_serve_the_recon_queue(self) -> None:
        refusal = _executor(_record(), queue_kind='reconciliation')
        assert refusal is not None
        assert refusal.code is RefusalCode.ROW_MISMATCH
        assert 'reconciliation' in refusal.detail

    def test_action_must_be_allowed_by_the_row(self) -> None:
        refusal = _executor(_record(), action='resume')
        assert refusal is not None
        assert refusal.code is RefusalCode.ACTION_NOT_ALLOWED
        assert 'resume' in refusal.detail

    @pytest.mark.parametrize(
        'state',
        (
            pytest.param({'landing_provenance': ClassSwitch.SHADOW}, id='shadow'),
            pytest.param({'landing_provenance': ClassSwitch.OFF}, id='off'),
            pytest.param({}, id='absent-means-initial-shadow'),
        ),
    )
    def test_class_must_be_live(self, state: dict[str, ClassSwitch]) -> None:
        refusal = _executor(_record(), state=state)
        assert refusal is not None
        assert refusal.code is RefusalCode.CLASS_NOT_LIVE

    def test_evidence_missing_names_the_unmatched_pattern(self) -> None:
        text = 'found_on_main; git merge-base --is-ancestor main rc=0'
        refusal = _executor(_record(), resolution=text)
        assert refusal is not None
        assert refusal.code is RefusalCode.EVIDENCE_MISSING
        row = policy_row('landing_provenance')
        assert row is not None
        missing = row.missing_evidence(text)
        assert missing
        for pattern in missing:
            assert pattern in refusal.detail

    def test_any_refusal_projects_to_no_class(self) -> None:
        record = _record()
        assert executor_policy_class(
            record, 'resume', _FOUND_ON_MAIN_TEXT, _LIVE, now=_NOW, queue_kind='project',
            candidates=(record,), task_status=_unavailable,
        ) is None

    # -- stale_task_scoped: corroborated by the task store, checked last --

    _STALE_LIVE: ClassVar[dict[str, ClassSwitch]] = {'stale_task_scoped': ClassSwitch.LIVE}

    @staticmethod
    def _stale() -> Escalation:
        return _record(category='task_failure', policy_class='stale_task_scoped')

    def test_a_stale_close_is_admitted_when_the_store_reads_the_task_done(self) -> None:
        reads = _reads({'8422': 'done'})
        refusal = _executor(
            self._stale(), resolution='status: done', state=self._STALE_LIVE, task_status=reads,
        )
        assert refusal is None
        assert reads.asked == ['8422']
        assert executor_policy_class(
            self._stale(), 'close_only', 'status: done', self._STALE_LIVE, now=_NOW,
            queue_kind='project', candidates=(self._stale(),), task_status=reads,
        ) == 'stale_task_scoped'

    def test_a_stale_close_on_a_pending_task_is_not_corroborated(self) -> None:
        refusal = _executor(
            self._stale(), resolution='status: done', state=self._STALE_LIVE,
            task_status=_reads({'8422': 'pending'}),
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.NOT_CORROBORATED
        assert '8422' in refusal.detail and "'pending'" in refusal.detail

    def test_a_stale_close_with_a_pending_members_open_task_is_not_corroborated(self) -> None:
        record = self._stale()
        refusal = _executor(
            record, resolution='status: done', state=self._STALE_LIVE,
            candidates=(record, _member('esc-701-1', '701')),
            task_status=_reads({'8422': 'done', '701': 'pending'}),
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.NOT_CORROBORATED
        assert 'esc-701-1' in refusal.detail

    def test_a_stale_close_the_store_cannot_answer_is_corroboration_unavailable(self) -> None:
        refusal = _executor(
            self._stale(), resolution='status: done', state=self._STALE_LIVE,
            task_status=_store_raises,
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.CORROBORATION_UNAVAILABLE
        assert 'task store connection reset reading 8422' in refusal.detail

    def test_a_shadow_stale_class_is_not_live_without_reading_the_store(self) -> None:
        reads = _reads({'8422': 'done'})
        refusal = _executor(
            self._stale(), resolution='status: done',
            state={'stale_task_scoped': ClassSwitch.SHADOW}, task_status=reads,
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.CLASS_NOT_LIVE
        assert reads.asked == []


def _stale_row() -> PolicyRow:
    row = policy_row('stale_task_scoped')
    assert row is not None
    return row


def _head(task_id: str = _SUBJECT_TASK) -> Escalation:
    return Escalation(
        id=f'esc-{task_id}-1', task_id=task_id, agent_role='some-agent', severity='blocking',
        category='task_failure', summary='corroboration test head', level=2,
    )


class TestCorroborationRefusal:
    """corroboration_refusal: the one enforcement of a row's corroborate predicate, on both doors."""

    def test_a_row_without_a_predicate_is_never_refused_and_reads_nothing(self) -> None:
        row = policy_row('self_cleared_infra')
        assert row is not None
        reads = _reads({})
        head = _head()
        assert corroboration_refusal(row, head, candidates=(head,), task_status=reads) is None
        assert reads.asked == []

    @pytest.mark.parametrize('status', ('done', 'cancelled'))
    def test_a_terminal_read_is_corroborated(self, status: str) -> None:
        head = _head()
        refusal = corroboration_refusal(
            _stale_row(), head, candidates=(head,), task_status=_reads({_SUBJECT_TASK: status}),
        )
        assert refusal is None

    @pytest.mark.parametrize('status', ('pending', 'in-progress', 'blocked', None))
    def test_a_non_terminal_read_is_not_corroborated_naming_what_was_read(
        self, status: str | None,
    ) -> None:
        head = _head()
        refusal = corroboration_refusal(
            _stale_row(), head, candidates=(head,), task_status=_reads({_SUBJECT_TASK: status}),
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.NOT_CORROBORATED
        for fragment in ('stale_task_scoped', head.id, _SUBJECT_TASK, repr(status)):
            assert fragment in refusal.detail, (fragment, refusal.detail)

    def test_a_raising_lookup_is_corroboration_unavailable_naming_the_exception(self) -> None:
        head = _head()
        refusal = corroboration_refusal(
            _stale_row(), head, candidates=(head,), task_status=_store_raises,
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.CORROBORATION_UNAVAILABLE
        for fragment in ('stale_task_scoped', head.id, _SUBJECT_TASK, 'RuntimeError',
                         'task store connection reset reading 604'):
            assert fragment in refusal.detail, (fragment, refusal.detail)

    def test_the_head_is_judged_even_when_no_candidate_is_pending(self) -> None:
        """A cascade with no pending candidates is never corroborated vacuously."""
        head = _head()
        refusal = corroboration_refusal(
            _stale_row(), head, candidates=(), task_status=_reads({_SUBJECT_TASK: 'pending'}),
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.NOT_CORROBORATED

    def test_a_pending_members_open_task_names_the_member(self) -> None:
        head = _head()
        member = _member('esc-701-1', '701')
        refusal = corroboration_refusal(
            _stale_row(), head, candidates=(head, member),
            task_status=_reads({_SUBJECT_TASK: 'done', '701': 'pending'}),
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.NOT_CORROBORATED
        assert 'esc-701-1' in refusal.detail and '701' in refusal.detail

    def test_a_task_shared_by_head_and_member_is_read_once(self) -> None:
        head = _head()
        reads = _reads({_SUBJECT_TASK: 'done'})
        refusal = corroboration_refusal(
            _stale_row(), head, candidates=(head, _member('esc-604-2', _SUBJECT_TASK)),
            task_status=reads,
        )
        assert refusal is None
        assert reads.asked == [_SUBJECT_TASK]

    def test_reads_stop_at_the_first_failure(self) -> None:
        head = _head()
        reads = _reads({_SUBJECT_TASK: 'pending', '701': 'done'})
        corroboration_refusal(
            _stale_row(), head, candidates=(head, _member('esc-701-1', '701')), task_status=reads,
        )
        assert reads.asked == [_SUBJECT_TASK]

    def test_a_refusal_names_the_rows_own_fact_and_what_its_predicate_read(self) -> None:
        """The enforcement is generic: the row, not corroboration_refusal, says what must hold."""
        fact = "the record's task to read 'done'"
        row = _row(
            policy_class='done_only', evidence=(), corroborated_fact=fact,
            corroborate=lambda record, read: read(record.task_id) == 'done',
        )
        head = _head()
        refusal = corroboration_refusal(
            row, head, candidates=(head,), task_status=_reads({_SUBJECT_TASK: 'cancelled'}),
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.NOT_CORROBORATED
        assert fact in refusal.detail, refusal.detail
        assert "{'604': 'cancelled'}" in refusal.detail, refusal.detail
        assert SUBJECT_TASK_TERMINAL_FACT not in refusal.detail

    def test_an_unavailable_read_is_logged_at_warning(self, caplog: pytest.LogCaptureFixture) -> None:
        head = _head()
        with caplog.at_level(logging.WARNING, logger='escalation.authority'):
            corroboration_refusal(_stale_row(), head, candidates=(head,), task_status=_store_raises)
        warnings = [r for r in caplog.records if r.name == 'escalation.authority']
        assert len(warnings) == 1, warnings
        assert warnings[0].levelno == logging.WARNING
        message = warnings[0].getMessage()
        for fragment in ('stale_task_scoped', head.id, _SUBJECT_TASK, 'RuntimeError',
                         'task store connection reset reading 604'):
            assert fragment in message, (fragment, message)

    def test_a_predicate_that_does_not_hold_logs_nothing(self, caplog: pytest.LogCaptureFixture) -> None:
        head = _head()
        with caplog.at_level(logging.WARNING, logger='escalation.authority'):
            corroboration_refusal(
                _stale_row(), head, candidates=(head,), task_status=_reads({_SUBJECT_TASK: 'pending'}),
            )
        assert [r for r in caplog.records if r.name == 'escalation.authority'] == []

    def test_a_bug_in_the_predicate_is_unavailable_naming_the_exception(self) -> None:
        def broken(record: Escalation, read: TaskStatusLookup) -> bool:
            raise AttributeError("'Escalation' object has no attribute 'subject'")

        row = _row(
            policy_class='broken_read', evidence=(), corroborate=broken,
            corroborated_fact='a fact the predicate never reaches',
        )
        head = _head()
        refusal = corroboration_refusal(row, head, candidates=(head,), task_status=_reads({}))
        assert refusal is not None
        assert refusal.code is RefusalCode.CORROBORATION_UNAVAILABLE
        assert "AttributeError: 'Escalation' object has no attribute 'subject'" in refusal.detail

    def test_no_read_starts_once_the_budget_is_spent(self) -> None:
        head = _head()
        reads = _reads({_SUBJECT_TASK: 'done'})
        refusal = corroboration_refusal(
            _stale_row(), head, candidates=(head,), task_status=reads, budget_s=0.0,
        )
        assert refusal is not None
        assert refusal.code is RefusalCode.CORROBORATION_UNAVAILABLE
        assert 'TimeoutError' in refusal.detail, refusal.detail
        assert reads.asked == []

    def test_subject_task_terminal_reads_the_records_own_task(self) -> None:
        reads = _reads({_SUBJECT_TASK: 'cancelled'})
        assert subject_task_terminal(_head(), reads) is True
        assert reads.asked == [_SUBJECT_TASK]
        assert subject_task_terminal(_head(), _reads({_SUBJECT_TASK: 'pending'})) is False


class TestClaimRefusal:
    def test_shadow_class_is_claimable(self) -> None:
        assert _claim(_unclaimed()) is None

    def test_deny_record(self) -> None:
        refusal = _claim(_unclaimed(agent_role='orchestrator-watchdog'))
        assert refusal is not None
        assert refusal.code is RefusalCode.DENIED_RECORD

    def test_unknown_class(self) -> None:
        refusal = _claim(_unclaimed(), 'nope')
        assert refusal is not None
        assert refusal.code is RefusalCode.UNKNOWN_CLASS

    def test_row_mismatch(self) -> None:
        refusal = _claim(_unclaimed(category='task_failure'))
        assert refusal is not None
        assert refusal.code is RefusalCode.ROW_MISMATCH

    def test_off_class_is_not_claimable(self) -> None:
        refusal = _claim(_unclaimed(), state={'landing_provenance': ClassSwitch.OFF})
        assert refusal is not None
        assert refusal.code is RefusalCode.CLASS_OFF

    def test_fresh_claim_blocks_a_second(self) -> None:
        refusal = _claim(_record())
        assert refusal is not None
        assert refusal.code is RefusalCode.ALREADY_CLAIMED

    def test_stale_claim_is_reclaimable(self) -> None:
        assert _claim(_record(claimed_at=_STALE)) is None

    def test_file_writing_row_needs_a_clean_project_root(self) -> None:
        record = _unclaimed(category='preexisting_main_break')
        refusal = _claim(record, 'red_main_recovery', clean=False)
        assert refusal is not None
        assert refusal.code is RefusalCode.PROJECT_ROOT_DIRTY
        assert _claim(record, 'red_main_recovery', clean=True) is None


class TestCoordinatorDenied:
    def test_fresh_live_class_claim_denies_the_coordinator(self) -> None:
        assert coordinator_denied(_record(), _LIVE, now=_NOW) is True

    @pytest.mark.parametrize(
        'state',
        (
            pytest.param({'landing_provenance': ClassSwitch.SHADOW}, id='shadow'),
            pytest.param({'landing_provenance': ClassSwitch.OFF}, id='off'),
            pytest.param({}, id='absent-means-initial-shadow'),
        ),
    )
    def test_a_fresh_claim_on_a_class_that_is_not_live_leaves_the_coordinator_free(
        self, state: dict[str, ClassSwitch],
    ) -> None:
        assert coordinator_denied(_record(), state, now=_NOW) is False

    def test_a_fresh_claim_naming_no_row_leaves_the_coordinator_free(self) -> None:
        record = _record(policy_class='nope')
        assert coordinator_denied(record, {'nope': ClassSwitch.LIVE, **_LIVE}, now=_NOW) is False

    @pytest.mark.parametrize(
        ('claimed_at', 'claimed_by'),
        (
            pytest.param(_STALE, EXECUTOR_IDENTITY, id='seven-hours-old'),
            pytest.param((_NOW - CLAIM_TTL).isoformat(), EXECUTOR_IDENTITY, id='exactly-ttl'),
            pytest.param(None, None, id='no-claim'),
            pytest.param('not-a-timestamp', EXECUTOR_IDENTITY, id='unparsable'),
            pytest.param(_FRESH, 'interactive', id='non-executor-claimant'),
        ),
    )
    def test_anything_else_leaves_the_coordinator_free(
        self, claimed_at: str | None, claimed_by: str | None,
    ) -> None:
        record = _record(claimed_at=claimed_at, claimed_by=claimed_by)
        assert coordinator_denied(record, _LIVE, now=_NOW) is False


class TestReleaseRefusal:
    def test_a_fresh_executor_claim_is_releasable(self) -> None:
        assert release_refusal(_record(), now=_NOW) is None

    @pytest.mark.parametrize(
        ('claimed_at', 'claimed_by'),
        (
            pytest.param(None, None, id='no-claim'),
            pytest.param(_STALE, EXECUTOR_IDENTITY, id='seven-hours-old'),
            pytest.param((_NOW - CLAIM_TTL).isoformat(), EXECUTOR_IDENTITY, id='exactly-ttl'),
            pytest.param(_FRESH, 'interactive', id='another-claimant'),
            pytest.param('not-a-timestamp', EXECUTOR_IDENTITY, id='unparsable'),
        ),
    )
    def test_anything_but_a_fresh_executor_claim_is_refused(
        self, claimed_at: str | None, claimed_by: str | None,
    ) -> None:
        refusal = release_refusal(_record(claimed_at=claimed_at, claimed_by=claimed_by), now=_NOW)
        assert refusal is not None
        assert refusal.code is RefusalCode.NO_FRESH_CLAIM


class TestClassTransitions:
    @pytest.mark.parametrize(
        ('current', 'target'),
        (
            (ClassSwitch.OFF, ClassSwitch.SHADOW),
            (ClassSwitch.SHADOW, ClassSwitch.LIVE),
            (ClassSwitch.LIVE, ClassSwitch.SHADOW),
        ),
    )
    def test_allowed_transitions(self, current: ClassSwitch, target: ClassSwitch) -> None:
        check_class_transition('landing_provenance', current, target)

    @pytest.mark.parametrize(
        ('current', 'target'),
        (
            (ClassSwitch.SHADOW, ClassSwitch.OFF),
            (ClassSwitch.LIVE, ClassSwitch.OFF),
            (ClassSwitch.OFF, ClassSwitch.LIVE),
        ),
    )
    def test_illegal_transitions_name_slug_current_and_target(
        self, current: ClassSwitch, target: ClassSwitch,
    ) -> None:
        with pytest.raises(IllegalClassTransition) as excinfo:
            check_class_transition('landing_provenance', current, target)
        assert isinstance(excinfo.value, ValueError)
        message = str(excinfo.value)
        assert 'landing_provenance' in message
        assert str(current) in message and str(target) in message

    def test_storm_escape_drops_a_live_class_over_its_cap_to_shadow(self) -> None:
        assert storm_escape_target(ClassSwitch.LIVE, 31, 30) is ClassSwitch.SHADOW

    @pytest.mark.parametrize(
        ('current', 'closes'),
        ((ClassSwitch.LIVE, 30), (ClassSwitch.SHADOW, 99), (ClassSwitch.OFF, 99)),
    )
    def test_storm_escape_leaves_everything_else(self, current: ClassSwitch, closes: int) -> None:
        assert storm_escape_target(current, closes, 30) is None


class TestAuditEscape:
    """The audit flip rule (PRD §3 decision 8): a live class whose audited closes run wrong drops to shadow."""

    @pytest.mark.parametrize(
        ('audited', 'wrong', 'expected'),
        (
            (3, 1, ClassSwitch.SHADOW),
            (3, 0, None),
            (20, 1, None),
            (20, 2, ClassSwitch.SHADOW),
            (40, 2, None),
        ),
        ids=('below-n-any-wrong', 'below-n-none-wrong', 'at-the-ceiling', 'above-the-ceiling', 'under-the-ceiling'),
    )
    def test_a_live_class(self, audited: int, wrong: int, expected: ClassSwitch | None) -> None:
        assert audit_escape_target(ClassSwitch.LIVE, audited, wrong) is expected

    @pytest.mark.parametrize('current', (ClassSwitch.SHADOW, ClassSwitch.OFF))
    @pytest.mark.parametrize(('audited', 'wrong'), ((3, 1), (20, 20), (0, 0)))
    def test_nothing_to_escape_unless_live(self, current: ClassSwitch, audited: int, wrong: int) -> None:
        assert audit_escape_target(current, audited, wrong) is None

    @pytest.mark.parametrize(('audited', 'wrong'), ((1, 2), (-1, 0), (3, -1)))
    def test_impossible_counts_are_refused_naming_both(self, audited: int, wrong: int) -> None:
        with pytest.raises(ValueError) as excinfo:
            audit_escape_target(ClassSwitch.LIVE, audited, wrong)
        message = str(excinfo.value)
        assert str(audited) in message and str(wrong) in message


_RESIDUE_ROWS = rows_to_json([child_row(910011)])


def _residue(
    escalation_id: str = 'esc-91001-1',
    *,
    status: str = 'pending',
    cancel_children: list[dict[str, Any]] | None = _RESIDUE_ROWS,
) -> Escalation:
    return Escalation(
        id=escalation_id, task_id='91001', agent_role='reconciliation', severity='blocking',
        category='scope_violation', summary='s', level=1, status=status,
        cancel_children=cancel_children,
    )


class TestResidueCloseBlockers:
    """Task 12940: neither the auto-watcher nor the executor may archive a pending cancel-children residue record."""

    WATCHER = WATCHER_AUTO_IDENTITY

    def test_the_forbidden_seats_are_the_watcher_and_the_executor_never_the_coordinator(self) -> None:
        assert self.WATCHER in ROLE_LEVEL_ALLOWLIST
        assert {self.WATCHER, EXECUTOR_IDENTITY} <= RESIDUE_CLOSE_FORBIDDEN
        assert COORDINATOR_IDENTITY not in RESIDUE_CLOSE_FORBIDDEN

    @pytest.mark.parametrize('identity', sorted(ROLE_LEVEL_ALLOWLIST))
    def test_every_rotation_identity_is_refused_by_every_automated_seat_policy(self, identity: str) -> None:
        """Every policy is a denylist, so a rotation identity missing from one would pass its gate."""
        assert identity in RESIDUE_CLOSE_FORBIDDEN
        assert identity in RULED_BY_HUMAN_FORBIDDEN
        assert identity in HALT_CLOSE_FORBIDDEN

    @pytest.mark.parametrize('identity', (WATCHER, EXECUTOR_IDENTITY))
    def test_a_forbidden_seat_is_blocked_by_a_pending_residue(self, identity: str) -> None:
        residue = _residue()
        assert residue_close_blockers(identity, [residue]) == (residue,)

    @pytest.mark.parametrize('identity', (None, COORDINATOR_IDENTITY, 'some-other-identity'))
    def test_any_other_caller_is_never_blocked(self, identity: str | None) -> None:
        assert residue_close_blockers(identity, [_residue()]) == ()

    @pytest.mark.parametrize('status', ('dismissed', 'resolved'))
    def test_an_archived_residue_no_longer_blocks(self, status: str) -> None:
        assert residue_close_blockers(self.WATCHER, [_residue(status=status)]) == ()

    def test_a_record_without_cancel_children_does_not_block(self) -> None:
        unset = _residue(cancel_children=None)
        empty = _residue(cancel_children=[])
        assert residue_close_blockers(self.WATCHER, [unset, empty]) == ()

    def test_the_blockers_keep_input_order(self) -> None:
        ordinary = _residue('esc-91003-1', cancel_children=None)
        first, second = _residue('esc-91001-1'), _residue('esc-91002-1')
        assert residue_close_blockers(EXECUTOR_IDENTITY, [ordinary, first, second]) == (first, second)


def _halt_record(
    escalation_id: str = 'esc-4838-1', *, category: str = 'wip_conflict', status: str = 'pending',
) -> Escalation:
    return Escalation(
        id=escalation_id, task_id='4838', agent_role='orchestrator', severity='blocking',
        category=category, summary='s', level=1, status=status,
    )


class TestHaltCloseBlockers:
    """Task 14655: neither the auto-watcher nor the executor may archive a pending merge-halt record."""

    WATCHER = WATCHER_AUTO_IDENTITY

    def test_the_halt_categories_match_orchestrator(self) -> None:
        """Duplicated per the module docstring's layer rule; the orchestrator set is the home."""
        from orchestrator.merge_halt_escalation import MERGE_HALT_CATEGORIES as ORCH

        assert frozenset(ORCH) == MERGE_HALT_CATEGORIES

    def test_the_forbidden_seats_are_the_watcher_and_the_executor_never_the_coordinator(self) -> None:
        assert {self.WATCHER, EXECUTOR_IDENTITY} <= HALT_CLOSE_FORBIDDEN
        assert COORDINATOR_IDENTITY not in HALT_CLOSE_FORBIDDEN

    @pytest.mark.parametrize('category', sorted(MERGE_HALT_CATEGORIES))
    @pytest.mark.parametrize('identity', (WATCHER, EXECUTOR_IDENTITY))
    def test_a_forbidden_seat_is_blocked_by_a_pending_halt_record(self, identity: str, category: str) -> None:
        record = _halt_record(category=category)
        assert halt_close_blockers(identity, [record]) == (record,)

    @pytest.mark.parametrize('identity', (None, COORDINATOR_IDENTITY, 'some-other-identity'))
    def test_any_other_caller_is_never_blocked(self, identity: str | None) -> None:
        assert halt_close_blockers(identity, [_halt_record()]) == ()

    @pytest.mark.parametrize('status', ('dismissed', 'resolved'))
    def test_an_archived_halt_record_no_longer_blocks(self, status: str) -> None:
        assert halt_close_blockers(self.WATCHER, [_halt_record(status=status)]) == ()

    @pytest.mark.parametrize('category', ('worktree_rebase_conflict', 'cleanup_needed', 'task_failure'))
    def test_a_record_outside_the_halt_categories_does_not_block(self, category: str) -> None:
        assert halt_close_blockers(self.WATCHER, [_halt_record(category=category)]) == ()

    def test_the_blockers_keep_input_order(self) -> None:
        ordinary = _halt_record('esc-4838-3', category='task_failure')
        first = _halt_record('esc-4838-1', category='stash_failed')
        second = _halt_record('esc-4838-2', category='wip_conflict')
        assert halt_close_blockers(EXECUTOR_IDENTITY, [ordinary, first, second]) == (first, second)



# ---------------------------------------------------------------------------
# S2 ε (plans/review-all-s2-typed-escalation-record-facts-prd.md ε, C6, D11):
# the one ceiling, the one human set, the authority-bearing rows, the identity
# refusal (row 18a) and the resolver attribution.
# ---------------------------------------------------------------------------


def _caller_defaulting_unidentified(
    identity: str | None = None,
    levels: frozenset[int] | None = None,
    channel: CallerChannel | None = None,
) -> CallerIdentity:
    """A parsed caller; the channel defaults to IDENTIFIED with an identity, else UNIDENTIFIED.

    test_ladder_gates.py::_caller_defaulting_in_process defaults to IN_PROCESS instead: name
    the channel explicitly when a test's result depends on it.
    """
    if channel is None:
        channel = CallerChannel.IDENTIFIED if identity is not None else CallerChannel.UNIDENTIFIED
    return CallerIdentity(identity=identity, levels=levels, channel=channel)


class TestEffectiveLevels:
    """``effective_levels`` is the one ceiling: a role's allowlist, narrowed by a levels header."""

    @pytest.mark.parametrize('channel', [CallerChannel.IN_PROCESS, CallerChannel.UNIDENTIFIED])
    def test_no_identity_and_no_levels_is_unrestricted(self, channel: CallerChannel) -> None:
        assert effective_levels(_caller_defaulting_unidentified(channel=channel)) is None

    def test_levels_without_identity_are_the_header_levels(self) -> None:
        caller = _caller_defaulting_unidentified(levels=frozenset({0, 1}))
        assert effective_levels(caller) == frozenset({0, 1})

    @pytest.mark.parametrize(('levels', 'expected'), [
        (None, frozenset({0, 1})),
        (frozenset({0, 1, 2}), frozenset({0, 1})),
        (frozenset({0}), frozenset({0})),
    ])
    def test_the_watcher_role_is_authoritative_and_a_header_only_narrows_it(
        self, levels: frozenset[int] | None, expected: frozenset[int],
    ) -> None:
        caller = _caller_defaulting_unidentified(WATCHER_AUTO_IDENTITY, levels)
        assert effective_levels(caller) == expected

    def test_the_executor_ceiling_is_every_level(self) -> None:
        caller = _caller_defaulting_unidentified(EXECUTOR_IDENTITY)
        assert effective_levels(caller) == frozenset({0, 1, 2})

    def test_an_identity_outside_the_allowlist_gets_its_header_levels(self) -> None:
        caller = _caller_defaulting_unidentified('interactive', frozenset({1}))
        assert effective_levels(caller) == frozenset({1})
        assert effective_levels(_caller_defaulting_unidentified('interactive')) is None


class TestHumanIdentitiesAndPromoteAllowed:
    """D11: one human set, and every human channel may promote."""

    def test_human_identities_is_the_one_human_set(self) -> None:
        assert frozenset({'interactive', 'escalation-watcher', COORDINATOR_IDENTITY}) == HUMAN_IDENTITIES

    def test_promote_allowed_is_the_automated_promoters_and_every_human(self) -> None:
        assert frozenset({WATCHER_AUTO_IDENTITY, EXECUTOR_IDENTITY}) | HUMAN_IDENTITIES == PROMOTE_ALLOWED


_TOOL_LEVEL_ROWS = (
    'promote_to_l2', 'stamp_triage', 'amend_escalation', 'claim_policy_class',
    'release_policy_class', 'declare_pin',
)


def test_authority_bearing_is_every_resolve_action_and_the_tool_rows() -> None:
    assert frozenset(
        {('resolve_issue', str(action)) for action in RESOLVE_ACTIONS}
        | {(tool, None) for tool in _TOOL_LEVEL_ROWS}
    ) == AUTHORITY_BEARING


_IDENTITY_REQUIRED_TAIL = (
    ' is an authority-bearing escalation act, and this connection sent no '
    'X-Escalation-Identity header. Add the header to the escalation server\'s entry '
    'in the MCP configuration this session was launched with (the project\'s '
    '.mcp.json, or the file passed to --mcp-config): '
    '"headers": {"X-Escalation-Identity": "<your identity>"}'
)


class TestIdentityRequiredRefusal:
    """Row 18a: an UNIDENTIFIED authority-bearing call gets a self-explaining identity refusal."""

    @pytest.mark.parametrize(('tool', 'action'), sorted(AUTHORITY_BEARING, key=repr))
    def test_every_authority_bearing_row_is_refused_for_an_unidentified_caller(
        self, tool: str, action: str | None,
    ) -> None:
        refusal = identity_required_refusal(
            _caller_defaulting_unidentified(channel=CallerChannel.UNIDENTIFIED),
            tool=tool, action=action, level=1,
        )
        assert isinstance(refusal, IdentityRequired)
        assert (refusal.tool, refusal.action, refusal.level) == (tool, action, 1)
        assert refusal.code == IDENTITY_REQUIRED_CODE == 'identity_required'
        message = refusal.message()
        for part in (
            IDENTITY_HEADER, tool, f'action={action!r}', f'level={1!r}', '.mcp.json',
            '--mcp-config', '"headers"',
        ):
            assert part in message, (part, message)

    def test_the_resolve_message_is_pinned_word_for_word(self) -> None:
        refusal = IdentityRequired('resolve_issue', 'close_only', 0)
        assert refusal.message() == (
            "resolve_issue(action='close_only', level=0) is an authority-bearing escalation "
            'act, and this connection sent no X-Escalation-Identity header. Add the header to '
            "the escalation server's entry in the MCP configuration this session was launched "
            "with (the project's .mcp.json, or the file passed to --mcp-config): "
            '"headers": {"X-Escalation-Identity": "<your identity>"}'
        )

    def test_the_promote_message_is_pinned_word_for_word(self) -> None:
        refusal = IdentityRequired('promote_to_l2', None, 2)
        assert refusal.message() == 'promote_to_l2(action=None, level=2)' + _IDENTITY_REQUIRED_TAIL

    @pytest.mark.parametrize(('tool', 'action'), [('escalate_blocker', None), ('get_escalation', None)])
    def test_a_non_authority_bearing_tool_is_never_refused(self, tool: str, action: str | None) -> None:
        assert identity_required_refusal(
            _caller_defaulting_unidentified(channel=CallerChannel.UNIDENTIFIED),
            tool=tool, action=action, level=1,
        ) is None

    def test_an_unknown_resolve_action_is_not_a_row(self) -> None:
        assert identity_required_refusal(
            _caller_defaulting_unidentified(channel=CallerChannel.UNIDENTIFIED),
            tool='resolve_issue', action='bogus', level=1,
        ) is None

    @pytest.mark.parametrize(('tool', 'action'), sorted(AUTHORITY_BEARING, key=repr))
    def test_an_in_process_caller_is_never_refused(self, tool: str, action: str | None) -> None:
        assert identity_required_refusal(
            _caller_defaulting_unidentified(channel=CallerChannel.IN_PROCESS),
            tool=tool, action=action, level=1,
        ) is None

    @pytest.mark.parametrize(('tool', 'action'), sorted(AUTHORITY_BEARING, key=repr))
    def test_an_identified_caller_is_never_refused(self, tool: str, action: str | None) -> None:
        assert identity_required_refusal(
            _caller_defaulting_unidentified('interactive'), tool=tool, action=action, level=1,
        ) is None


class TestResolveAttribution:
    """D11: an identity names the resolver; a human identity keeps its own argument as detail."""

    def test_no_identity_keeps_the_claimed_resolver(self) -> None:
        assert resolve_attribution(_caller_defaulting_unidentified(), 'steward') == Attribution(
            'steward', None,
        )

    def test_a_human_identity_keeps_a_differing_claim_as_detail(self) -> None:
        caller = _caller_defaulting_unidentified('interactive')
        assert resolve_attribution(caller, 'claude-team-7174-carry') == Attribution(
            'interactive', 'claude-team-7174-carry',
        )

    @pytest.mark.parametrize('claimed', [None, 'interactive'])
    def test_a_human_identity_with_no_differing_claim_has_no_detail(self, claimed: str | None) -> None:
        caller = _caller_defaulting_unidentified('interactive')
        assert resolve_attribution(caller, claimed) == Attribution('interactive', None)

    def test_a_non_human_identity_overrides_the_claim_without_detail(self) -> None:
        caller = _caller_defaulting_unidentified('claude-task-9-steward')
        assert resolve_attribution(caller, 'x') == Attribution(
            'claude-task-9-steward', None,
        )
