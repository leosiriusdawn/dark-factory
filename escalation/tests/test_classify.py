"""Tests for escalation.classify — resolver→tier classification, the
effective-benign predicate, and the per-path benign default helper
(plans/escalation-lifecycle-dashboard-prd.md Contract Seam 1).
"""

from __future__ import annotations

import pytest
from _info_l0_records import done_step_tripwire, info_l0_note, info_scope_divergence

from escalation.authority import COORDINATOR_IDENTITY, HUMAN_IDENTITIES
from escalation.classify import (
    DONE_STEP_COMMIT_ORPHAN_CLASS,
    INFO_L0_MECHANICAL_ROLES,
    RESOLVER_TIERS,
    SeatTier,
    classify_resolver_tier,
    closed_by_non_sweep_resolver,
    closing_seat,
    default_resolution_class_for_resolver,
    effective_benign,
    info_l0_mechanical_class,
    is_done_step_commit_orphan,
    is_harness_filed,
    record_seat,
    resolver_tier,
)
from escalation.models import (
    HARNESS_SENTINEL_ROLE_PREFIXES,
    OPEN_STATUSES,
    TERMINAL_STATUSES,
    Escalation,
    EscalationStatus,
    UnknownEscalationValue,
)


def _make_escalation(
    esc_id: str = 'esc-1-1',
    *,
    status: str = 'pending',
    resolution_class: str | None = None,
    resolved_by: str | None = None,
    cascade_parent_id: str | None = None,
) -> Escalation:
    esc = Escalation(
        id=esc_id,
        task_id='1',
        agent_role='orchestrator',
        severity='blocking',
        category='task_failure',
        summary='Something failed',
    )
    esc.status = status
    esc.resolution_class = resolution_class
    esc.resolved_by = resolved_by
    esc.cascade_parent_id = cascade_parent_id
    return esc


class TestClassifyResolverTierHuman:
    """classify_resolver_tier() maps human resolvers to tier 'human'."""

    def test_interactive_is_human(self):
        """resolved_by='interactive' classifies as 'human'."""
        assert classify_resolver_tier('interactive') == 'human'

    def test_coordinator_identity_is_human(self):
        """A sitting's closes count in the human tier (PRD decision-stream §3 decision 3)."""
        assert classify_resolver_tier(COORDINATOR_IDENTITY) == 'human'

    def test_escalation_watcher_is_human(self):
        """resolved_by='escalation-watcher' (exact) classifies as 'human'."""
        assert classify_resolver_tier('escalation-watcher') == 'human'


class TestClassifyResolverTierCascade:
    """A cascade is a record fact (``cascade_parent_id``), never a resolver string (S2 β2)."""

    def test_the_retired_l2_cascade_string_is_other_auto(self):
        """resolved_by='l2-cascade:esc-5-1' names no tier: the string-only tier reads no prefix."""
        assert classify_resolver_tier('l2-cascade:esc-5-1') == 'other-auto'

    def test_a_close_a_cascade_makes_is_cascade_whoever_resolved_the_l2(self):
        assert closing_seat(COORDINATOR_IDENTITY, via_cascade=True) is SeatTier.CASCADE

    def test_a_stored_record_with_a_cascade_parent_is_cascade(self):
        record = _make_escalation(
            status='resolved', resolved_by=COORDINATOR_IDENTITY, cascade_parent_id='esc-5-1',
        )
        assert record_seat(record) is SeatTier.CASCADE


class TestClassifyResolverTierAutoWatcher:
    """classify_resolver_tier() maps auto-watcher resolvers to tier 'auto-watcher'."""

    def test_escalation_watcher_auto_is_auto_watcher(self):
        """resolved_by='escalation-watcher-auto' classifies as 'auto-watcher'."""
        assert classify_resolver_tier('escalation-watcher-auto') == 'auto-watcher'

    def test_orchestrator_escalation_watcher_auto_is_auto_watcher(self):
        """resolved_by='orchestrator-escalation-watcher-auto' classifies as 'auto-watcher'."""
        assert classify_resolver_tier('orchestrator-escalation-watcher-auto') == 'auto-watcher'

    def test_escalation_watcher_vs_escalation_watcher_auto_disambiguation(self):
        """Exact 'escalation-watcher' is 'human'; 'escalation-watcher-auto' is 'auto-watcher' — not conflated."""
        assert classify_resolver_tier('escalation-watcher') == 'human'
        assert classify_resolver_tier('escalation-watcher-auto') == 'auto-watcher'


class TestClassifyResolverTierSteward:
    """classify_resolver_tier() maps claude-task-*-steward resolvers to tier 'steward'."""

    def test_claude_task_steward_is_steward(self):
        """resolved_by='claude-task-2656-steward' classifies as 'steward'."""
        assert classify_resolver_tier('claude-task-2656-steward') == 'steward'


class TestClassifyResolverTierReaperSweep:
    """classify_resolver_tier() maps automated-sweep resolvers to tier 'reaper-sweep'."""

    def test_harness_orphan_reaper_is_reaper_sweep(self):
        """resolved_by='harness-orphan-reaper' classifies as 'reaper-sweep'."""
        assert classify_resolver_tier('harness-orphan-reaper') == 'reaper-sweep'

    def test_auto_dismissed_is_reaper_sweep(self):
        """resolved_by='auto-dismissed' classifies as 'reaper-sweep'."""
        assert classify_resolver_tier('auto-dismissed') == 'reaper-sweep'

    def test_harness_escalation_revalidation_sweep_is_reaper_sweep(self):
        """resolved_by='harness-escalation-revalidation-sweep' classifies as 'reaper-sweep'."""
        assert classify_resolver_tier('harness-escalation-revalidation-sweep') == 'reaper-sweep'

    def test_orchestrator_starvation_watchdog_is_reaper_sweep(self):
        """resolved_by='orchestrator-starvation-watchdog' classifies as 'reaper-sweep'."""
        assert classify_resolver_tier('orchestrator-starvation-watchdog') == 'reaper-sweep'


class TestClassifyResolverTierUnknownAndOther:
    """classify_resolver_tier() maps None to 'unknown' and unrecognised values to 'other-auto'."""

    def test_none_is_unknown(self):
        """resolved_by=None classifies as 'unknown'."""
        assert classify_resolver_tier(None) == 'unknown'

    def test_random_role_is_other_auto(self):
        """resolved_by='random-role' (unrecognised) classifies as 'other-auto'."""
        assert classify_resolver_tier('random-role') == 'other-auto'


_HUMAN_SEATS = ('interactive', 'escalation-watcher', COORDINATOR_IDENTITY)
_NON_HUMAN_RESOLVERS = (
    'l2-cascade:esc-5-1',
    'escalation-watcher-auto',
    'orchestrator-escalation-watcher-auto',
    'claude-task-2656-steward',
    'harness-orphan-reaper',
    'auto-dismissed',
    'harness-escalation-revalidation-sweep',
    'orchestrator-starvation-watchdog',
    None,
    'random-role',
)


def _closed(resolved_by: str | None, ruled_by_human: bool | None) -> Escalation:
    esc = _make_escalation(status='resolved', resolution_class='actionable', resolved_by=resolved_by)
    esc.ruled_by_human = ruled_by_human
    return esc


_RULED_RECORDS = [_closed(r, True) for r in _HUMAN_SEATS]
_SEAT_RECORDS = [_closed(r, flag) for r in _HUMAN_SEATS for flag in (None, False)]
_NON_HUMAN_RECORDS = [_closed(r, None) for r in _NON_HUMAN_RESOLVERS]


class TestResolverTier:
    """resolver_tier(record): a cascade first, then the human-ruling flag (S2 β1; instruments-honesty decision 10)."""

    @pytest.mark.parametrize('record', _RULED_RECORDS, ids=lambda r: str(r.resolved_by))
    def test_a_human_ruling_is_human_ruled_whoever_closed_it(self, record: Escalation):
        assert resolver_tier(record) == 'human-ruled'

    @pytest.mark.parametrize(
        'record', _SEAT_RECORDS, ids=lambda r: f'{r.resolved_by}-{r.ruled_by_human}'
    )
    def test_a_human_seat_close_without_a_ruling_is_attended_seat(self, record: Escalation):
        assert resolver_tier(record) == 'attended-seat'

    @pytest.mark.parametrize('record', _NON_HUMAN_RECORDS, ids=lambda r: str(r.resolved_by))
    def test_a_non_human_close_takes_the_resolved_by_tier(self, record: Escalation):
        assert resolver_tier(record) == classify_resolver_tier(record.resolved_by)

    @pytest.mark.parametrize(
        ('resolved_by', 'parent'),
        [
            (COORDINATOR_IDENTITY, 'esc-9-1'),  # β2-shaped member of a ruled L2
            ('l2-cascade:esc-9-1', 'esc-9-1'),  # legacy member, backfilled
        ],
    )
    def test_a_cascade_member_is_cascade_ahead_of_a_human_ruling(self, resolved_by, parent):
        """Lead ruling S2/OQ-8: the cluster's ruling is scored once, on the L2."""
        record = _closed(resolved_by, True)
        record.cascade_parent_id = parent
        assert resolver_tier(record) == 'cascade'

    @pytest.mark.parametrize('resolved_by', ['l2-cascade:esc-9-1', 'l2-cascade:esc-5-1'])
    @pytest.mark.parametrize(
        ('ruled_by_human', 'tier'), [(None, 'other-auto'), (True, 'human-ruled')],
    )
    def test_a_legacy_member_not_yet_backfilled_reads_by_its_own_facts(
        self, resolved_by, ruled_by_human, tier,
    ):
        """Only the startup backfill reads the retired attribution (sweep.backfill_record_facts).

        Until it gives the record its cascade_parent_id, the record states no
        cascade and its resolver string names no tier: a human ruling it
        inherited from its L2 reads as human-ruled, anything else as other-auto.
        """
        record = _closed(resolved_by, ruled_by_human)
        assert record.cascade_parent_id is None
        assert resolver_tier(record) == tier

    @pytest.mark.parametrize(
        'record',
        [*_RULED_RECORDS, *_SEAT_RECORDS, *_NON_HUMAN_RECORDS],
        ids=lambda r: f'{r.resolved_by}-{r.ruled_by_human}',
    )
    def test_every_tier_is_in_the_record_tier_vocabulary(self, record: Escalation):
        assert resolver_tier(record) in RESOLVER_TIERS
        assert 'human' not in RESOLVER_TIERS

    def test_the_record_tier_vocabulary_is_the_human_split_plus_every_other_seat_tier(self):
        other_seats = [tier.value for tier in SeatTier if tier is not SeatTier.HUMAN]
        assert ('human-ruled', 'attended-seat', *other_seats) == RESOLVER_TIERS


class TestEffectiveBenign:
    """effective_benign(record) -> (class, provenance): stamp-first, proxy-fallback."""

    def test_stamped_benign_dismissed(self):
        """Stamped resolution_class='benign' on a dismissed record -> ('benign', 'stamped')."""
        record = _make_escalation(status='dismissed', resolution_class='benign')
        assert effective_benign(record) == ('benign', 'stamped')

    def test_stamped_actionable_resolved(self):
        """Stamped resolution_class='actionable' on a resolved record -> ('actionable', 'stamped')."""
        record = _make_escalation(status='resolved', resolution_class='actionable')
        assert effective_benign(record) == ('actionable', 'stamped')

    def test_unstamped_dismissed_infers_benign(self):
        """Unstamped (resolution_class=None) dismissed record -> ('benign', 'inferred')."""
        record = _make_escalation(status='dismissed', resolution_class=None)
        assert effective_benign(record) == ('benign', 'inferred')

    def test_unstamped_resolved_infers_actionable(self):
        """Unstamped (resolution_class=None) resolved record -> ('actionable', 'inferred')."""
        record = _make_escalation(status='resolved', resolution_class=None)
        assert effective_benign(record) == ('actionable', 'inferred')

    def test_pending_is_excluded(self):
        """Pending record (resolution_class=None, status='pending') -> (None, 'excluded')."""
        record = _make_escalation(status='pending', resolution_class=None)
        assert effective_benign(record) == (None, 'excluded')

    # The unstamped answer for each status member (task 9687).
    _UNSTAMPED_ANSWER = {
        EscalationStatus.PENDING: (None, 'excluded'),
        EscalationStatus.DISMISSED: ('benign', 'inferred'),
        EscalationStatus.RESOLVED: ('actionable', 'inferred'),
    }

    def test_answer_table_covers_the_status_sets(self):
        """The table names every status member, and its excluded rows are
        exactly OPEN_STATUSES, so a new member cannot go unanswered."""
        assert set(self._UNSTAMPED_ANSWER) == set(EscalationStatus)
        excluded = {s for s, answer in self._UNSTAMPED_ANSWER.items() if answer == (None, 'excluded')}
        assert excluded == set(OPEN_STATUSES)

    @pytest.mark.parametrize('status', list(EscalationStatus))
    def test_every_status_member_is_answered(self, status):
        """Each status member is answered from the status sets (task 9687)."""
        record = _make_escalation(status=status, resolution_class=None)
        assert effective_benign(record) == self._UNSTAMPED_ANSWER[status]

    def test_unmodeled_status_raises_unknown_escalation_value(self):
        """A status assigned after construction bypassed the parse; the use-site
        re-parse refuses it rather than folding it into 'excluded'
        (no-silent-fail-soft)."""
        record = _make_escalation(status='pending', resolution_class=None)
        record.status = 'cancelled'
        with pytest.raises(UnknownEscalationValue) as info:
            effective_benign(record)
        assert info.value.field == 'status'
        assert info.value.value == 'cancelled'
        assert info.value.record_id == record.id


class TestDefaultResolutionClassForResolver:
    """default_resolution_class_for_resolver(resolved_by): 'benign' iff reaper-sweep tier, else None."""

    def test_auto_dismissed_defaults_benign(self):
        """resolved_by='auto-dismissed' defaults to 'benign'."""
        assert default_resolution_class_for_resolver('auto-dismissed') == 'benign'

    def test_harness_orphan_reaper_defaults_benign(self):
        """resolved_by='harness-orphan-reaper' defaults to 'benign'."""
        assert default_resolution_class_for_resolver('harness-orphan-reaper') == 'benign'

    def test_orchestrator_starvation_watchdog_defaults_benign(self):
        """resolved_by='orchestrator-starvation-watchdog' defaults to 'benign'."""
        assert default_resolution_class_for_resolver('orchestrator-starvation-watchdog') == 'benign'

    def test_harness_escalation_revalidation_sweep_defaults_benign(self):
        """resolved_by='harness-escalation-revalidation-sweep' defaults to 'benign'."""
        assert default_resolution_class_for_resolver('harness-escalation-revalidation-sweep') == 'benign'

    def test_interactive_defaults_none(self):
        """resolved_by='interactive' (human tier) defaults to None — no auto-benign for humans."""
        assert default_resolution_class_for_resolver('interactive') is None

    def test_escalation_watcher_defaults_none(self):
        """resolved_by='escalation-watcher' (human tier) defaults to None."""
        assert default_resolution_class_for_resolver('escalation-watcher') is None

    def test_escalation_watcher_auto_defaults_none(self):
        """resolved_by='escalation-watcher-auto' (auto-watcher tier) defaults to None — β wires it explicitly."""
        assert default_resolution_class_for_resolver('escalation-watcher-auto') is None

    def test_steward_defaults_none(self):
        """resolved_by='claude-task-2656-steward' (steward tier) defaults to None."""
        assert default_resolution_class_for_resolver('claude-task-2656-steward') is None

    def test_l2_cascade_defaults_none(self):
        """resolved_by='l2-cascade:esc-1-1', a retired attribution, is other-auto, which takes no default."""
        assert default_resolution_class_for_resolver('l2-cascade:esc-1-1') is None

    def test_none_defaults_none(self):
        """resolved_by=None (unknown tier) defaults to None."""
        assert default_resolution_class_for_resolver(None) is None

    def test_random_role_defaults_none(self):
        """resolved_by='random-role' (other-auto tier) defaults to None."""
        assert default_resolution_class_for_resolver('random-role') is None


class TestClosedByNonSweepResolver:
    """closed_by_non_sweep_resolver(record): terminal, and closed outside the reaper-sweep tier."""

    def test_pending_record_is_never_closed(self):
        """A pending record is not closed, whatever its resolved_by stamp says."""
        record = _make_escalation(status='pending', resolved_by='claude-task-42-steward')
        assert closed_by_non_sweep_resolver(record) is False

    def test_steward_resolved_counts(self):
        record = _make_escalation(status='resolved', resolved_by='claude-task-42-steward')
        assert closed_by_non_sweep_resolver(record) is True

    def test_steward_dismissed_counts(self):
        """resolve_issue's close_only and abandon actions dismiss rather than resolve."""
        record = _make_escalation(status='dismissed', resolved_by='claude-task-42-steward')
        assert closed_by_non_sweep_resolver(record) is True

    def test_steward_hand_off_dismissal_counts(self):
        """The steward's give-up dismissal shares the 'steward' stamp with an
        attributed agent close, so the predicate cannot exclude it."""
        record = _make_escalation(status='dismissed', resolved_by='steward')
        assert closed_by_non_sweep_resolver(record) is True

    def test_human_resolved_counts(self):
        record = _make_escalation(status='resolved', resolved_by='interactive')
        assert closed_by_non_sweep_resolver(record) is True

    def test_unattributed_close_counts(self):
        """An agent close the steward has not yet attributed lands in tier 'unknown'."""
        record = _make_escalation(status='resolved', resolved_by=None)
        assert closed_by_non_sweep_resolver(record) is True

    @pytest.mark.parametrize('status', sorted(OPEN_STATUSES))
    def test_every_open_status_is_not_closed(self, status):
        record = _make_escalation(status=status, resolved_by='interactive')
        assert closed_by_non_sweep_resolver(record) is False

    @pytest.mark.parametrize('status', sorted(TERMINAL_STATUSES))
    def test_every_terminal_status_with_a_non_sweep_resolver_counts(self, status):
        record = _make_escalation(status=status, resolved_by='interactive')
        assert closed_by_non_sweep_resolver(record) is True

    @pytest.mark.parametrize('resolved_by', ['auto-dismissed', 'harness-orphan-reaper'])
    def test_reaper_sweep_dismissal_does_not_count(self, resolved_by):
        record = _make_escalation(status='dismissed', resolved_by=resolved_by)
        assert closed_by_non_sweep_resolver(record) is False

    def test_a_member_its_cascade_dismissed_counts_whatever_the_resolver_string(self):
        """An L2 closed by a sweep cascades under the sweep's resolver (β2 shape); its cascade closed the member."""
        member = _make_escalation(
            status='dismissed', resolved_by='auto-dismissed', cascade_parent_id='esc-9-1',
        )
        assert closed_by_non_sweep_resolver(member) is True


class TestSeatOfACloseAndOfARecord:
    """closing_seat is a close being made; record_seat a stored close, field first."""

    def test_a_cascade_close_is_cascade_whatever_the_resolver_string(self):
        assert closing_seat('auto-dismissed', via_cascade=True) is SeatTier.CASCADE

    def test_a_non_cascade_close_takes_the_resolver_tier(self):
        assert closing_seat('auto-dismissed', via_cascade=False) is SeatTier.REAPER_SWEEP

    def test_a_record_naming_a_cascade_parent_sits_in_the_cascade_tier(self):
        member = _make_escalation(
            status='dismissed', resolved_by='auto-dismissed', cascade_parent_id='esc-9-1',
        )
        assert record_seat(member) is SeatTier.CASCADE

    def test_a_cascade_close_takes_no_sweep_default(self):
        assert default_resolution_class_for_resolver('auto-dismissed', via_cascade=True) is None
        assert default_resolution_class_for_resolver('auto-dismissed') == 'benign'


# ---------------------------------------------------------------------------
# Mechanical info-L0 classes (plans/info-l0-disposition-router-prd.md D8)
# ---------------------------------------------------------------------------

class TestInfoL0MechanicalRoles:
    def test_bare_orchestrator_role_is_not_registered(self):
        """The bare 'orchestrator' role also files blocking work, so it may
        only match through a discriminator, never by role alone."""
        assert 'orchestrator' not in INFO_L0_MECHANICAL_ROLES

    def test_done_step_class_key_is_not_a_registered_role(self):
        """The aggregate sentinel is keyed per class key, so the discriminated
        class must not collide with a role-keyed one."""
        assert DONE_STEP_COMMIT_ORPHAN_CLASS not in INFO_L0_MECHANICAL_ROLES

    def test_the_lane_role_is_not_registered(self):
        """The lane's records are not closed as status-info; a missing role routes loudly to the curator."""
        assert 'orchestrator-offline-lane' not in INFO_L0_MECHANICAL_ROLES


class TestIsDoneStepCommitOrphan:
    def test_matches_the_done_step_tripwire_shape(self):
        assert is_done_step_commit_orphan(done_step_tripwire()) is True

    @pytest.mark.parametrize(
        ('field', 'value'),
        [
            ('agent_role', 'implementer'),
            ('category', 'design_concern'),
            ('suggested_action', 'investigate_and_retry'),
        ],
    )
    def test_any_one_differing_field_does_not_match(self, field: str, value: str):
        esc = done_step_tripwire()
        setattr(esc, field, value)
        assert is_done_step_commit_orphan(esc) is False


class TestInfoL0MechanicalClass:
    @pytest.mark.parametrize('role', sorted(INFO_L0_MECHANICAL_ROLES))
    def test_registered_role_is_its_own_class(self, role: str):
        assert info_l0_mechanical_class(info_l0_note(agent_role=role)) == role

    def test_done_step_tripwire_is_the_done_step_class(self):
        assert info_l0_mechanical_class(done_step_tripwire()) == DONE_STEP_COMMIT_ORPHAN_CLASS

    def test_agent_note_is_not_mechanical(self):
        assert info_l0_mechanical_class(info_l0_note()) is None

    def test_unregistered_orchestrator_role_is_not_mechanical(self):
        record = info_l0_note(agent_role='orchestrator-some-new-monitor')
        assert info_l0_mechanical_class(record) is None

    def test_injected_registry_is_honoured(self):
        record = info_l0_note(agent_role='orchestrator-starvation-watchdog')
        assert info_l0_mechanical_class(record, frozenset()) is None

    def test_scope_divergence_shape_is_not_mechanical(self):
        """There is deliberately no scope-divergence class (esc-5221-3).

        Its only filer,
        orchestrator/src/orchestrator/workflow.py::TaskWorkflow._escalate_scope_invariant_violation,
        files severity='blocking' by design (plans/task-escalation-state-graph-prd.md
        D11), so the blocking reaper arm keeps it.  An INFO record of that shape
        is therefore unexpected and must fall to the curator leg (D8 fail-loud)
        rather than close silently as status-info.
        """
        assert info_l0_mechanical_class(info_scope_divergence()) is None


class TestIsHarnessFiled:
    """Whether a record was filed by the harness rather than by an agent."""

    @pytest.mark.parametrize(
        'record',
        [
            pytest.param(
                info_l0_note(
                    agent_role='orchestrator',
                    category='infra_issue',
                    suggested_action='investigate_log_corruption',
                ),
                id='corruption',
            ),
            pytest.param(
                info_l0_note(agent_role='orchestrator', category='review_suggestions'),
                id='suggestions-fallback',
            ),
            pytest.param(done_step_tripwire(), id='done-step-tripwire'),
            pytest.param(info_l0_note(agent_role='orchestrator-workflow'), id='orchestrator-prefixed'),
            pytest.param(info_l0_note(agent_role='harness-orphan-reaper'), id='harness-prefixed'),
        ],
    )
    def test_a_harness_filing_shape_is_harness_filed(self, record: Escalation):
        assert is_harness_filed(record) is True

    @pytest.mark.parametrize('role', sorted(INFO_L0_MECHANICAL_ROLES))
    def test_every_mechanical_role_is_harness_filed(self, role: str):
        assert is_harness_filed(info_l0_note(agent_role=role)) is True

    @pytest.mark.parametrize('prefix', HARNESS_SENTINEL_ROLE_PREFIXES)
    def test_every_sentinel_prefix_is_harness_filed(self, prefix: str):
        assert is_harness_filed(info_l0_note(agent_role=prefix + 'anything')) is True

    @pytest.mark.parametrize(
        'role',
        [
            'implementer',
            'architect',
            'debugger',
            'deep_reviewer',
            'reviewer_comprehensive',
            'steward',
            'orchestrators',
            '',
        ],
    )
    def test_an_agent_role_is_not_harness_filed(self, role: str):
        assert is_harness_filed(info_l0_note(agent_role=role)) is False


@pytest.mark.parametrize('identity', sorted(HUMAN_IDENTITIES))
def test_the_human_tier_reads_the_one_human_set(identity: str) -> None:
    """S2 ε D11: classify's human tier is ``authority.HUMAN_IDENTITIES``, not a second copy."""
    assert classify_resolver_tier(identity) is SeatTier.HUMAN
