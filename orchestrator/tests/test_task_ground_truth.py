"""Tests for TaskGroundTruth — the single ground-truth resolver (task 2242, W10-θ1).

PRD ``plans/harness-supervision-prd.md`` §5.4 (TG-1..3). Delivers the resolver
+ ONE ``_RECOVERY`` classification table + unit tests; the seven-sweep harness
migration is a separate task (θ2) and is out of scope here.

Covers:
  step-1:  pure type-surface contract — the frozen value objects and StrEnum
           vocabularies task_ground_truth.py exports, no resolver logic yet.
  step-3:  table-driven classify_recovery(report) -> RecoveryAction over every
           meaningful TruthReport shape (TG-2's single classification table).
  step-5:  derive_truth's branch_state resolves JOURNAL-FIRST via
           MergeProvenance.lookup — git archaeology is not consulted on a hit.
  step-7:  derive_truth's branch_state GIT-FALLBACK on a journal miss, all
           four BranchStateKind shapes.
  step-9:  derive_truth's live_claimant, read from the task row alone (TG-3).
  step-11: derive_truth's remaining TruthReport fields — db_status,
           worktree_present, open_escalations, deploy_phase.
  step-13: recovery_for(tid) — the derive_truth -> classify_recovery seam
           (G1/G2/D1 boundary scenarios from the PRD's boundary-test sketch).
"""

from __future__ import annotations

import dataclasses
import json
import logging
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, call

import pytest
from escalation.models import Escalation
from escalation.pins import (
    ClusterPinRecord,
    PinRecord,
    _norm_id,
    classify_pins,
    pinned_only_by_human_parked,
)
from escalation.queue import EscalationQueue
from shared.deploy_state import DeployPhase
from shared.task_claimant import CLAIMANT_LIVENESS, compose_claimant_run_id

from orchestrator.artifacts import TaskArtifacts
from orchestrator.merge_lane.landed_outbox import LandedOutbox, LandedRow, MergeProvenance
from orchestrator.task_ground_truth import (
    BranchShaSource,
    BranchState,
    BranchStateKind,
    Claimant,
    EscalationRef,
    RecoveryAction,
    TaskGroundTruth,
    TruthReport,
    classify_recovery,
)

# ---------------------------------------------------------------------------
# step-1 — pure type-surface contract
# ---------------------------------------------------------------------------


class TestRecoveryAction:
    def test_members_have_exact_lowercase_values(self) -> None:
        assert RecoveryAction.MARK_DONE_WITH_PROVENANCE == 'mark_done_with_provenance'
        assert RecoveryAction.REVERT_TO_PENDING == 'revert_to_pending'
        assert RecoveryAction.RE_FILE_ESCALATION == 're_file_escalation'
        # Task 3539 — see test_convert_to_blocked.py for its table contract.
        assert RecoveryAction.CONVERT_TO_BLOCKED == 'convert_to_blocked'
        assert RecoveryAction.LEAVE == 'leave'


class TestBranchStateKind:
    def test_members_have_exact_lowercase_values(self) -> None:
        assert BranchStateKind.ON_MAIN == 'on_main'
        assert BranchStateKind.EXISTS_OFF_MAIN == 'exists_off_main'
        assert BranchStateKind.GONE_WITH_MERGE_MARKER == 'gone_with_merge_marker'
        assert BranchStateKind.GONE_NO_MARKER == 'gone_no_marker'


class TestFrozenValueObjects:
    """BranchState / Claimant / EscalationRef are frozen dataclasses."""

    def test_branch_state_is_frozen(self) -> None:
        state = BranchState(BranchStateKind.ON_MAIN, 'deadbeef')
        with pytest.raises(dataclasses.FrozenInstanceError):
            state.sha = 'other'  # type: ignore[misc]

    def test_claimant_is_frozen(self) -> None:
        claimant = Claimant(
            run_id='run-1', heartbeat_at='2026-07-12T00:00:00+00:00',
        )
        with pytest.raises(dataclasses.FrozenInstanceError):
            claimant.run_id = 'other'  # type: ignore[misc]

    def test_escalation_ref_is_frozen(self) -> None:
        ref = EscalationRef(id='esc-1-1', level=1)
        with pytest.raises(dataclasses.FrozenInstanceError):
            ref.level = 2  # type: ignore[misc]


class TestBranchStateLandingSha:
    """``landing_sha`` is the sha only when its source names a landing commit."""

    @pytest.mark.parametrize(('kind', 'source'), [
        (BranchStateKind.ON_MAIN, BranchShaSource.JOURNAL),
        (BranchStateKind.ON_MAIN, BranchShaSource.CITATION),
        (BranchStateKind.GONE_WITH_MERGE_MARKER, BranchShaSource.MERGE_MARKER),
    ])
    def test_independent_sources_are_landing_evidence(
        self, kind: BranchStateKind, source: BranchShaSource,
    ) -> None:
        assert BranchState(kind, 'abc', source).landing_sha == 'abc'

    def test_branch_tip_is_not_landing_evidence(self) -> None:
        state = BranchState(BranchStateKind.ON_MAIN, 'tip', BranchShaSource.BRANCH_TIP)
        assert state.landing_sha is None

    def test_unstated_source_is_not_landing_evidence(self) -> None:
        assert BranchState(BranchStateKind.ON_MAIN, 'abc').landing_sha is None

    def test_a_source_without_a_sha_is_rejected(self) -> None:
        with pytest.raises(ValueError, match='sha_source'):
            BranchState(BranchStateKind.ON_MAIN, None, BranchShaSource.CITATION)


class TestEscalationRefCarriesSeverityAndFilingIdentity:
    """EscalationRef carries severity + filing identity (task 3533).

    Spec ``docs/task-escalation-state-spec.md`` S6: "Severity and level must
    therefore travel with every escalation reference — a predicate that cannot
    see severity cannot implement this spec."
    """

    def test_constructs_with_all_five_fields(self) -> None:
        ref = EscalationRef(
            id='esc-1-1',
            level=0,
            category='infra_issue',
            severity='blocking',
            filing_claimant_run_id='run-A/sess-A/pid=1',
        )
        assert ref.id == 'esc-1-1'
        assert ref.level == 0
        assert ref.category == 'infra_issue'
        assert ref.severity == 'blocking'
        assert ref.filing_claimant_run_id == 'run-A/sess-A/pid=1'

    def test_existing_construction_sites_keep_working(self) -> None:
        """BACKWARD COMPAT: both new fields are defaulted, so the ~10 existing
        ``EscalationRef(id=..., level=...)`` sites in this file and in
        test_stranded_verified_green.py compile and assert unchanged."""
        ref = EscalationRef(id='esc-1-1', level=1)
        assert ref.category == ''
        assert ref.severity == ''
        assert ref.filing_claimant_run_id is None

    def test_still_frozen_on_the_new_fields(self) -> None:
        ref = EscalationRef(id='esc-1-1', level=0, severity='blocking')
        with pytest.raises(dataclasses.FrozenInstanceError):
            ref.severity = 'info'  # type: ignore[misc]

    def test_equality_is_field_wise(self) -> None:
        base = {'id': 'esc-1-1', 'level': 0, 'category': 'infra_issue'}
        assert EscalationRef(**base, severity='blocking') == EscalationRef(
            **base, severity='blocking',
        )

    def test_refs_differing_only_in_severity_are_unequal(self) -> None:
        base = {'id': 'esc-1-1', 'level': 0, 'category': 'infra_issue'}
        assert EscalationRef(**base, severity='blocking') != EscalationRef(
            **base, severity='info',
        )

    def test_refs_differing_only_in_filing_identity_are_unequal(self) -> None:
        base = {'id': 'esc-1-1', 'level': 0, 'severity': 'blocking'}
        assert EscalationRef(**base, filing_claimant_run_id='run-A/sess-A/pid=1') != (
            EscalationRef(**base, filing_claimant_run_id='run-B/sess-B/pid=2')
        )


class TestEscalationRefSatisfiesPinRecord:
    """THE cross-package seam this task exists to create: EscalationRef feeds
    ``escalation.pins.classify_pins`` directly, with no adapter.

    orchestrator/tests/conftest.py already puts ``escalation/src`` on
    sys.path, so no new fixture or dependency edit is needed.
    """

    def test_escalation_ref_is_structurally_a_pin_record(self) -> None:
        """Checked statically by pyright too — this assignment fails type-check
        if EscalationRef and PinRecord ever drift."""
        record: PinRecord = EscalationRef(id='esc-1-1', level=0, severity='blocking')
        assert record.id == 'esc-1-1'
        assert record.filing_claimant_run_id is None

    def test_escalation_ref_is_structurally_a_cluster_pin_record(self) -> None:
        """Checked statically by pyright too: the members-carrying sub-protocol
        ``pinned_only_by_human_parked`` reads (task 7709)."""
        record: ClusterPinRecord = EscalationRef(
            id='esc-1-1', level=2, severity='blocking', members=('esc-1-2',),
        )
        assert record.members == ('esc-1-2',)

    def test_real_refs_classify_into_the_three_buckets(self) -> None:
        refs = [
            EscalationRef(
                id='esc-1-1', level=0, category='infra_issue', severity='blocking',
                filing_claimant_run_id='run-A/sess-A/pid=1',
            ),
            EscalationRef(id='esc-1-2', level=1, category='design_concern', severity='blocking'),
            EscalationRef(id='esc-1-3', level=0, category='cleanup_needed', severity='info'),
        ]

        report = classify_pins(
            '1', refs, live_claimant=True, live_claimant_id='run-B/sess-B/pid=2',
        )

        # esc-1-1's filing incarnation is not the live one -> convertible.
        assert report.dead_l0 == ('esc-1-1',)
        # esc-1-2 is a queue-backed L1 handoff -> pins.
        assert report.queue_handoff == ('esc-1-2',)
        # esc-1-3 is info -> never pins.
        assert report.non_pinning == ('esc-1-3',)
        assert report.pins is True
        assert report.vetoes_done_flip is True


class TestTruthReportConstruction:
    def test_constructs_with_all_six_fields(self) -> None:
        report = TruthReport(
            db_status='in-progress',
            live_claimant=None,
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER, None),
            worktree_present=True,
            open_escalations=[],
            deploy_phase=None,
        )
        assert report.db_status == 'in-progress'
        assert report.live_claimant is None
        assert report.branch_state == BranchState(BranchStateKind.GONE_NO_MARKER, None)
        assert report.worktree_present is True
        assert report.open_escalations == []
        assert report.deploy_phase is None

    def test_deploy_phase_and_open_escalations_accept_real_values(self) -> None:
        claimant = Claimant(run_id='run-1', heartbeat_at=None)
        report = TruthReport(
            db_status='in-progress',
            live_claimant=claimant,
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha'),
            worktree_present=False,
            open_escalations=[EscalationRef(id='esc-1-1', level=1)],
            deploy_phase=DeployPhase.RAN,
        )
        assert report.live_claimant == claimant
        assert report.deploy_phase == DeployPhase.RAN
        assert report.open_escalations == [EscalationRef(id='esc-1-1', level=1)]


# ---------------------------------------------------------------------------
# step-3 — table-driven classify_recovery (TG-2: ONE classification table)
# ---------------------------------------------------------------------------


class TestClassifyRecovery:
    """TruthReport shape -> expected RecoveryAction.

    Each row is a distinct, meaningful shape from PRD §5.4 / plan.json
    step-3. Unmapped/degenerate shapes default to LEAVE (fail-safe — never
    phantom-done); see row (i).
    """

    @staticmethod
    def _report(
        *,
        db_status: str = 'in-progress',
        live_claimant: Claimant | None = None,
        branch_state: BranchState,
        open_escalations: list[EscalationRef] | None = None,
        deploy_phase: DeployPhase | None = None,
    ) -> TruthReport:
        return TruthReport(
            db_status=db_status,
            live_claimant=live_claimant,
            branch_state=branch_state,
            worktree_present=True,
            open_escalations=open_escalations or [],
            deploy_phase=deploy_phase,
        )

    def test_a_in_progress_no_claimant_on_main_no_open_l1_marks_done(self) -> None:
        report = self._report(branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-a'))
        assert classify_recovery(report) == RecoveryAction.MARK_DONE_WITH_PROVENANCE

    def test_b_in_progress_no_claimant_gone_with_marker_marks_done(self) -> None:
        report = self._report(
            branch_state=BranchState(BranchStateKind.GONE_WITH_MERGE_MARKER, 'sha-b'),
        )
        assert classify_recovery(report) == RecoveryAction.MARK_DONE_WITH_PROVENANCE

    def test_c_in_progress_no_claimant_exists_off_main_reverts_to_pending(self) -> None:
        report = self._report(branch_state=BranchState(BranchStateKind.EXISTS_OFF_MAIN))
        assert classify_recovery(report) == RecoveryAction.REVERT_TO_PENDING

    def test_d_in_progress_no_claimant_gone_no_marker_reverts_to_pending(self) -> None:
        report = self._report(branch_state=BranchState(BranchStateKind.GONE_NO_MARKER))
        assert classify_recovery(report) == RecoveryAction.REVERT_TO_PENDING

    def test_e_any_status_live_claimant_present_leaves(self) -> None:
        claimant = Claimant(
            run_id='run-1', heartbeat_at='2026-07-12T00:00:00+00:00',
        )
        report = self._report(
            db_status='blocked',
            live_claimant=claimant,
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-e'),
        )
        assert classify_recovery(report) == RecoveryAction.LEAVE

    def test_f_on_main_open_l1_converts_to_blocked(self) -> None:
        # Task 3539: row (f) used to map to LEAVE, so the sweep held
        # SILENTLY and the row churned `in-progress` forever.  It now names
        # the honest resting status.  The surviving guarantee — the veto
        # proper — is that it is still NOT a mark-done.
        report = self._report(
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-f'),
            open_escalations=[EscalationRef(id='esc-1-1', level=1)],
        )
        assert classify_recovery(report) == RecoveryAction.CONVERT_TO_BLOCKED
        assert classify_recovery(report) != RecoveryAction.MARK_DONE_WITH_PROVENANCE

    def test_f2_on_main_open_l2_also_converts_to_blocked(self) -> None:
        # The veto is "any open escalation, any level" — not L1-only.
        # Before review finding #1's fix, `_shape` checked `level == 1`
        # only, so an open L2 (the actual human-facing tier — see
        # escalation/models.py's consumer-per-level contract) slipped
        # through and this shape still hit row (a)'s auto-flip.
        report = self._report(
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-f2'),
            open_escalations=[EscalationRef(id='esc-1-2', level=2)],
        )
        assert classify_recovery(report) == RecoveryAction.CONVERT_TO_BLOCKED
        assert classify_recovery(report) != RecoveryAction.MARK_DONE_WITH_PROVENANCE

    def test_g_blocked_no_claimant_gone_no_marker_no_open_escalation_refiles(self) -> None:
        report = self._report(db_status='blocked', branch_state=BranchState(BranchStateKind.GONE_NO_MARKER))
        assert classify_recovery(report) == RecoveryAction.RE_FILE_ESCALATION

    def test_g2_blocked_with_open_l0_escalation_does_not_refile(self) -> None:
        # Before review finding #1's fix, an already-open L0/L2 escalation
        # was invisible to `_shape` (only level==1 counted), so this shape
        # still hit row (g)'s RE_FILE_ESCALATION — risking a duplicate/
        # competing escalation once θ2 wires the action to a real re-file.
        report = self._report(
            db_status='blocked',
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER),
            open_escalations=[EscalationRef(id='esc-2-1', level=0)],
        )
        assert classify_recovery(report) == RecoveryAction.LEAVE

    def test_h_deterministic_task_deploy_phase_ran_refiles_not_phantom_done(self) -> None:
        # D1 (PRD §7): a deploy crashed between 'ran' and 'verified' must
        # recover to a defined action, never phantom-done.
        report = self._report(
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER),
            deploy_phase=DeployPhase.RAN,
        )
        assert classify_recovery(report) == RecoveryAction.RE_FILE_ESCALATION

    def test_h4_deploy_ran_with_open_l2_escalation_does_not_refile(self) -> None:
        # The motivating case from review finding #1: a deterministic
        # deploy stranded at DeployPhase.RAN typically already carries the
        # runner's own born-at-L2 escalation (task_kind='deterministic's
        # "Born-at-L2 escalations" convention). Re-filing a second one over
        # an already-open L2 would risk a duplicate/competing escalation,
        # so this shape must fall through to LEAVE, not row (h).
        report = self._report(
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER),
            deploy_phase=DeployPhase.RAN,
            open_escalations=[EscalationRef(id='esc-3-1', level=2)],
        )
        assert classify_recovery(report) == RecoveryAction.LEAVE

    def test_h2_deploy_phase_failed_defaults_to_leave_deliberately(self) -> None:
        # FAILED is NOT in _RECOVERY (only RAN is, per D1/row (h)) — a
        # FAILED deploy already has its own mandatory DS-2 escalation path
        # (FAILED -> ESCALATED is a required, loud transition — see
        # orchestrator/deploy_state.py's `_LEGAL` + `enforce_transition`), so
        # this table deliberately leaves it rather than risking a
        # second/competing escalation. Pinned so the gap is a tested choice,
        # not an accidental one (review finding #4).
        report = self._report(
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER),
            deploy_phase=DeployPhase.FAILED,
        )
        assert classify_recovery(report) == RecoveryAction.LEAVE

    def test_h3_deploy_phase_verified_defaults_to_leave_deliberately(self) -> None:
        # VERIFIED is a terminal-success phase; a task stranded alongside
        # one is a degenerate shape, not D1's crashed-mid-deploy case (that's
        # RAN). Pinned so the LEAVE default is deliberate, not an accidental
        # gap (review finding #4).
        report = self._report(
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER),
            deploy_phase=DeployPhase.VERIFIED,
        )
        assert classify_recovery(report) == RecoveryAction.LEAVE

    def test_i_unmapped_degenerate_shape_defaults_to_leave(self) -> None:
        report = self._report(db_status='pending', branch_state=BranchState(BranchStateKind.EXISTS_OFF_MAIN))
        assert classify_recovery(report) == RecoveryAction.LEAVE


# ---------------------------------------------------------------------------
# step-5 — derive_truth's branch_state resolves JOURNAL-FIRST (TG-1)
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _reset_merge_provenance():
    """``MergeProvenance._outbox`` is a process-global — never leak a bound
    outbox into another test (mirrors test_workflow_merge_provenance.py's
    identically-named fixture)."""
    MergeProvenance._outbox = None
    yield
    MergeProvenance._outbox = None


def _bind_landed_row(tmp_path: Path, *, task_id: str, advanced_sha: str) -> None:
    """Bind a real LandedOutbox (via MergeProvenance.bind) holding a row for *task_id*."""
    outbox = LandedOutbox(tmp_path / 'landed.json')
    outbox.record(LandedRow(
        task_id=task_id, branch_tip_sha='branchtip', advanced_sha=advanced_sha,
        landed_at=1.0,
    ))
    MergeProvenance.bind(outbox)


def _fake_git_ops(
    *,
    branch_prefix: str = 'task/',
    main_branch: str = 'main',
    is_ancestor: bool = False,
    branch_sha: str | None = None,
    marker_sha: str | None = None,
    citation_sha: str | None = None,
    commit_citation_pattern: str | None = None,
) -> MagicMock:
    """A minimal git_ops double exposing exactly the async surface
    TaskGroundTruth's branch-state archaeology consumes, plus the
    ``config.branch_prefix`` / ``config.main_branch`` /
    ``config.commit_citation_pattern`` attributes it derives the branch name,
    main-ref, and citation pattern from.

    ``citation_sha`` stubs ``find_task_citation_commit`` — the positive-citation
    attribution guard the ON_MAIN git-archaeology fast-path applies (task 2787).
    Defaults to ``None`` (no commit on main cites the task), which the guard
    treats as a non-attributable trivial-ancestor branch (EXISTS_OFF_MAIN).

    ``commit_citation_pattern`` sets ``config.commit_citation_pattern``. Defaults
    to ``None`` (real default: use the built-in pattern, guard active). Set to
    ``''`` to model a project that has EXPLICITLY disabled citations — the guard
    then short-circuits to the pre-2787 legacy ON_MAIN(branch tip) classification
    (task 2787 amendment)."""
    git_ops = MagicMock()
    git_ops.config = MagicMock(
        branch_prefix=branch_prefix,
        main_branch=main_branch,
        commit_citation_pattern=commit_citation_pattern,
    )
    git_ops.is_ancestor = AsyncMock(return_value=is_ancestor)
    git_ops.resolve_branch_sha = AsyncMock(return_value=branch_sha)
    git_ops.find_merge_marker = AsyncMock(return_value=marker_sha)
    git_ops.find_task_citation_commit = AsyncMock(return_value=citation_sha)
    return git_ops


def _fake_scheduler(
    *,
    is_actively_held: bool = False,
    task: dict | None = None,
) -> MagicMock:
    """A minimal scheduler double exposing exactly the TG-3 liveness surface
    (``is_actively_held`` — sync) and the task-fetch surface
    (``get_task`` — async) TaskGroundTruth's live_claimant resolution
    consumes."""
    scheduler = MagicMock()
    scheduler.is_actively_held = MagicMock(return_value=is_actively_held)
    scheduler.get_task = AsyncMock(return_value=task)
    return scheduler


def _make_ground_truth(
    *,
    git_ops: MagicMock | None = None,
    scheduler: MagicMock | None = None,
    escalation_queue: MagicMock | EscalationQueue | None = None,
    worktree_resolver=None,
    now_fn=None,
    heartbeat_ttl: timedelta | None = None,
) -> TaskGroundTruth:
    kwargs = {}
    if now_fn is not None:
        kwargs['now_fn'] = now_fn
    if heartbeat_ttl is not None:
        kwargs['heartbeat_ttl'] = heartbeat_ttl
    return TaskGroundTruth(
        git_ops or _fake_git_ops(),
        scheduler or _fake_scheduler(),
        escalation_queue,
        worktree_resolver or (lambda tid: Path('/nonexistent-worktree') / tid),
        **kwargs,
    )


@pytest.fixture
def worktree(tmp_path: Path) -> Path:
    """A worktree whose ``.task-meta`` siblings are private to this test.

    The task root is keyed by task id alone, so a worktree at ``tmp_path``
    itself would put ``task-<tid>`` in pytest's session-wide basetemp, shared
    by every test resolving the same tid.
    """
    wt = tmp_path / 'wt'
    wt.mkdir()
    return wt


class TestDefaultHeartbeatTtl:
    def test_default_is_the_stranded_ttl_of_the_liveness_rule(self):
        assert _make_ground_truth().heartbeat_ttl == CLAIMANT_LIVENESS.stranded_ttl


@pytest.mark.asyncio
class TestDeriveTruthBranchStateJournalFirst:
    """A ``MergeProvenance`` journal hit is authoritative and short-circuits
    before any git archaeology runs."""

    async def test_journal_hit_resolves_on_main_without_touching_git(
        self, tmp_path: Path,
    ) -> None:
        _bind_landed_row(tmp_path, task_id='42', advanced_sha='advancedsha123')
        git_ops = _fake_git_ops()
        resolver = _make_ground_truth(git_ops=git_ops)

        report = await resolver.derive_truth('42')

        assert report.branch_state == BranchState(
            BranchStateKind.ON_MAIN, 'advancedsha123', BranchShaSource.JOURNAL,
        )
        git_ops.is_ancestor.assert_not_awaited()
        git_ops.resolve_branch_sha.assert_not_awaited()
        git_ops.find_merge_marker.assert_not_awaited()


# ---------------------------------------------------------------------------
# step-7 — derive_truth's branch_state GIT-FALLBACK on a journal miss (TG-1)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestDeriveTruthBranchStateGitFallback:
    """On a journal miss (``MergeProvenance`` unbound / no row for *tid*),
    derive_truth falls back to git archaeology: all four ``BranchStateKind``
    shapes, with ``find_merge_marker`` consulted only on the branch-gone
    path."""

    async def test_ancestor_true_with_citation_resolves_on_main_via_citation(self) -> None:
        """task 2787 corrected contract, relaxed by task 2870: a branch that is
        an ancestor of main AND carries a positive on-main citation resolves
        ON_MAIN with the CITATION sha (the authoritative landing commit) — not
        the raw branch tip. Task 2870 DROPPED the FIX 2 bidirectional
        is_ancestor lineage guard (mirroring validate_landing_evidence's
        relaxed DISCOVERY mode), so a positive citation is accepted with only
        the (branch, main) ancestry check — no citation-lineage is_ancestor
        calls."""
        citation_sha = 'cafefeed' + 'b' * 32
        git_ops = _fake_git_ops(
            is_ancestor=True, branch_sha='tipsha123', citation_sha=citation_sha,
        )
        resolver = _make_ground_truth(git_ops=git_ops)

        report = await resolver.derive_truth('7')

        assert report.branch_state == BranchState(
            BranchStateKind.ON_MAIN, citation_sha, BranchShaSource.CITATION,
        )
        git_ops.find_task_citation_commit.assert_awaited_once()
        # FIX-A mirror (task 2870): the citation-lineage is_ancestor calls are
        # dropped — a positive citation is accepted regardless of branch-ref
        # lineage, so ONLY the (branch, main) ancestry check runs.
        assert git_ops.is_ancestor.await_count == 1
        git_ops.is_ancestor.assert_has_awaits([call('task/7', 'main')])
        # The ON_MAIN fast-path no longer consults the raw branch tip.
        git_ops.resolve_branch_sha.assert_not_awaited()
        git_ops.find_merge_marker.assert_not_awaited()

    async def test_ancestor_true_no_citation_resolves_exists_off_main(self) -> None:
        """task 2787 regression: a branch trivially an ancestor of main (a
        zero-commit tip == a FOREIGN task's merge commit — the main HEAD
        captured at branch-create time) with NO commit on main citing this
        task is NOT an attributable landing.  The ON_MAIN git-archaeology
        fast-path must require a positive find_task_citation_commit hit and,
        finding none, classify EXISTS_OFF_MAIN — never ON_MAIN carrying the
        foreign branch tip (the 2729-stamped-with-2753's-merge recurrence).

        RED on current main: the fast-path returns ON_MAIN(foreign tip)
        unconditionally and never consults find_task_citation_commit."""
        foreign_sha = 'fac4c813' + 'd' * 32
        git_ops = _fake_git_ops(
            is_ancestor=True, branch_sha=foreign_sha, citation_sha=None,
        )
        resolver = _make_ground_truth(git_ops=git_ops)

        report = await resolver.derive_truth('2729')

        assert report.branch_state == BranchState(BranchStateKind.EXISTS_OFF_MAIN)
        git_ops.find_task_citation_commit.assert_awaited_once()

    async def test_ancestor_true_citation_lineage_fails_resolves_on_main_via_citation(self) -> None:
        """FIX-A mirror (task 2870 / esc-5252-9): a citation IS found on main
        but the branch ref has diverged/realigned so NEITHER
        is_ancestor(citation, branch) NOR is_ancestor(branch, citation) holds.
        The relaxed guard (mirroring validate_landing_evidence's relaxed
        DISCOVERY mode) now resolves ON_MAIN carrying the CITATION sha (the
        authoritative landing commit) rather than reverting the task to
        EXISTS_OFF_MAIN: every ON_MAIN caller pre-establishes is_ancestor(
        branch, main) and find_task_citation_commit greps ``git log main``, so
        branch-ref lineage is NOT the landing authority. BOTH citation-lineage
        is_ancestor calls are dropped — only the (branch, main) check runs.

        RED on current main: the guard still requires a passing bidirectional
        lineage check and classifies EXISTS_OFF_MAIN here (with 3 is_ancestor
        awaits)."""
        citation_sha = 'deadbeef' + 'c' * 32

        async def _is_ancestor(a: str, b: str) -> bool:
            # (branch, main) ancestry holds (a trivial-ancestor branch); the
            # citation-lineage directions would BOTH fail if consulted — but
            # the relaxed guard no longer consults them (the divergent shape).
            return (a, b) == ('task/2729', 'main')

        git_ops = _fake_git_ops(
            is_ancestor=True, branch_sha='tipsha123', citation_sha=citation_sha,
        )
        git_ops.is_ancestor = AsyncMock(side_effect=_is_ancestor)
        resolver = _make_ground_truth(git_ops=git_ops)

        report = await resolver.derive_truth('2729')

        assert report.branch_state == BranchState(
            BranchStateKind.ON_MAIN, citation_sha, BranchShaSource.CITATION,
        )
        git_ops.find_task_citation_commit.assert_awaited_once()
        # The citation-lineage is_ancestor calls are dropped — only the
        # (branch, main) ancestry check runs.
        assert git_ops.is_ancestor.await_count == 1
        git_ops.is_ancestor.assert_awaited_once_with('task/2729', 'main')
        # The ON_MAIN fast-path anchors on the citation, not the raw branch tip.
        git_ops.resolve_branch_sha.assert_not_awaited()

    async def test_ancestor_true_citations_disabled_resolves_on_main_via_branch_tip(self) -> None:
        """task 2787 amendment (robustness): on a project that has EXPLICITLY
        disabled citations (empty commit_citation_pattern),
        find_task_citation_commit always returns None, so the attribution guard
        can never find a citation. The ON_MAIN fast-path must SHORT-CIRCUIT to
        the pre-2787 legacy classification — ON_MAIN carrying the raw branch tip
        — rather than misclassifying a genuinely-landed journal-miss task as
        EXISTS_OFF_MAIN and re-dispatch-looping it. Mirrors the citation-disabled
        degradation merge_queue._commits_already_merged documents."""
        git_ops = _fake_git_ops(
            is_ancestor=True, branch_sha='tipsha123', citation_sha=None,
            commit_citation_pattern='',
        )
        resolver = _make_ground_truth(git_ops=git_ops)

        report = await resolver.derive_truth('7')

        assert report.branch_state == BranchState(
            BranchStateKind.ON_MAIN, 'tipsha123', BranchShaSource.BRANCH_TIP,
        )
        # Citations disabled → the attribution guard is skipped entirely.
        git_ops.find_task_citation_commit.assert_not_awaited()
        # Only the (branch, main) ancestry check runs — no citation lineage check.
        git_ops.is_ancestor.assert_awaited_once_with('task/7', 'main')
        git_ops.resolve_branch_sha.assert_awaited_once_with('task/7')

    async def test_citations_disabled_tip_vanishing_mid_derivation_carries_no_source(self) -> None:
        """The branch ref deleted between the ancestry probe and the tip read
        leaves no sha, so there is no source to record, and resolving does not raise."""
        git_ops = _fake_git_ops(
            is_ancestor=True, branch_sha=None, citation_sha=None,
            commit_citation_pattern='',
        )
        resolver = _make_ground_truth(git_ops=git_ops)

        report = await resolver.derive_truth('7')

        assert report.branch_state == BranchState(BranchStateKind.ON_MAIN, None)

    async def test_branch_exists_not_ancestor_resolves_exists_off_main(self) -> None:
        git_ops = _fake_git_ops(is_ancestor=False, branch_sha='tipsha456')
        resolver = _make_ground_truth(git_ops=git_ops)

        report = await resolver.derive_truth('8')

        assert report.branch_state == BranchState(BranchStateKind.EXISTS_OFF_MAIN)
        git_ops.is_ancestor.assert_awaited_once_with('task/8', 'main')
        git_ops.resolve_branch_sha.assert_awaited_once_with('task/8')
        git_ops.find_merge_marker.assert_not_awaited()

    async def test_branch_gone_with_marker_resolves_gone_with_merge_marker(self) -> None:
        git_ops = _fake_git_ops(is_ancestor=False, branch_sha=None, marker_sha='markersha789')
        resolver = _make_ground_truth(git_ops=git_ops)

        report = await resolver.derive_truth('9')

        assert report.branch_state == BranchState(
            BranchStateKind.GONE_WITH_MERGE_MARKER, 'markersha789', BranchShaSource.MERGE_MARKER,
        )
        git_ops.is_ancestor.assert_awaited_once_with('task/9', 'main')
        git_ops.find_merge_marker.assert_awaited_once_with('task/9')

    async def test_branch_gone_no_marker_resolves_gone_no_marker(self) -> None:
        git_ops = _fake_git_ops(is_ancestor=False, branch_sha=None, marker_sha=None)
        resolver = _make_ground_truth(git_ops=git_ops)

        report = await resolver.derive_truth('10')

        assert report.branch_state == BranchState(BranchStateKind.GONE_NO_MARKER, None)
        git_ops.is_ancestor.assert_awaited_once_with('task/10', 'main')
        git_ops.find_merge_marker.assert_awaited_once_with('task/10')


# ---------------------------------------------------------------------------
# step-9 — derive_truth's live_claimant composition (TG-3)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestDeriveTruthLiveClaimant:
    """live_claimant is the row's claimant when ``claimant_run_id`` is present
    and NOT ``is_stranded_any_status``; no in-memory hold or plan.lock counts.
    """

    async def test_an_in_memory_hold_without_a_row_claimant_is_not_live(self) -> None:
        scheduler = _fake_scheduler(
            is_actively_held=True,
            task={'status': 'in-progress', 'claimant_run_id': None, 'heartbeat_at': None, 'metadata': {}},
        )
        resolver = _make_ground_truth(
            git_ops=_fake_git_ops(is_ancestor=False, branch_sha='b' * 40),
            scheduler=scheduler,
            escalation_queue=_fake_escalation_queue(),
        )

        report, action = await resolver.recovery_for('11')

        assert report.live_claimant is None
        assert action == RecoveryAction.REVERT_TO_PENDING

    async def test_fresh_db_claimant_returns_db_claimant(self) -> None:
        fixed_now = datetime(2026, 7, 12, 12, 0, 0, tzinfo=UTC)
        task = {
            'status': 'in-progress',
            'claimant_run_id': 'run-1/session-1/pid=123',
            'heartbeat_at': '2026-07-12T11:55:00+00:00',  # 5 minutes stale
        }
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(
            scheduler=scheduler, now_fn=lambda: fixed_now, heartbeat_ttl=timedelta(minutes=10),
        )

        report = await resolver.derive_truth('12')

        assert report.live_claimant == Claimant(
            run_id='run-1/session-1/pid=123',
            heartbeat_at='2026-07-12T11:55:00+00:00',
        )
        scheduler.get_task.assert_awaited_once_with('12')

    async def test_a_fresh_plan_lock_without_a_row_claimant_is_not_live(
        self, worktree: Path,
    ) -> None:
        lock = TaskArtifacts.for_task(worktree, '13').artifact_path('plan.lock')
        lock.parent.mkdir(parents=True)
        lock.write_text(json.dumps({
            'session_id': 'sess-13-abc123',
            'run_id': 'run-13',
            'owner_pid': os.getpid(),
            'locked_at': datetime.now(UTC).isoformat(),
        }))
        task = {'status': 'in-progress', 'claimant_run_id': None, 'heartbeat_at': None, 'metadata': {}}
        resolver = _make_ground_truth(
            git_ops=_fake_git_ops(is_ancestor=False, branch_sha='b' * 40),
            scheduler=_fake_scheduler(task=task),
            escalation_queue=_fake_escalation_queue(),
            worktree_resolver=lambda tid: worktree,
        )

        report, action = await resolver.recovery_for('13')

        assert report.live_claimant is None
        assert action == RecoveryAction.REVERT_TO_PENDING

    async def test_stale_db_claimant_returns_none(self) -> None:
        fixed_now = datetime(2026, 7, 12, 12, 0, 0, tzinfo=UTC)
        task = {
            'status': 'in-progress',
            'claimant_run_id': 'run-1/session-1/pid=999',
            'heartbeat_at': '2026-07-12T11:00:00+00:00',  # 60 minutes stale
        }
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(
            scheduler=scheduler, now_fn=lambda: fixed_now, heartbeat_ttl=timedelta(minutes=10),
        )

        report = await resolver.derive_truth('14')

        assert report.live_claimant is None

    async def test_stale_db_claimant_on_blocked_task_is_not_live(self) -> None:
        """A claimant stale past the TTL is dead on any status
        (docs/prds/claimant-invariant-enforcement.md D4 / C4-E6)."""
        fixed_now = datetime(2026, 7, 12, 12, 0, 0, tzinfo=UTC)
        task = {
            'status': 'blocked',
            'claimant_run_id': 'run-1/session-1/pid=123',
            'heartbeat_at': '2026-07-12T00:00:00+00:00',  # 12 hours stale
        }
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(
            scheduler=scheduler, now_fn=lambda: fixed_now, heartbeat_ttl=timedelta(minutes=10),
        )

        report = await resolver.derive_truth('28')

        assert report.live_claimant is None

    async def test_no_claimant_returns_none(self) -> None:
        task = {'status': 'pending', 'claimant_run_id': None, 'heartbeat_at': None}
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(scheduler=scheduler)

        report = await resolver.derive_truth('15')

        assert report.live_claimant is None

    async def test_missing_task_row_returns_none(self) -> None:
        scheduler = _fake_scheduler(is_actively_held=False, task=None)
        resolver = _make_ground_truth(scheduler=scheduler)

        report = await resolver.derive_truth('16')

        assert report.live_claimant is None


@pytest.mark.asyncio
class TestClaimantRunIdIsTheRowsVerbatim:
    """``Claimant.run_id`` is the row's composed ``claimant_run_id``, kept verbatim.

    ``shared.task_claimant`` ships a composer and DELIBERATELY no parser (the
    identity is compared verbatim by ``escalation.pins``, never parsed).
    """

    async def test_the_row_identity_is_not_decomposed(self) -> None:
        fixed_now = datetime(2026, 7, 12, 12, 0, 0, tzinfo=UTC)
        composed = compose_claimant_run_id('run-1', 'session-1', 123)
        task = {
            'status': 'in-progress',
            'claimant_run_id': composed,
            'heartbeat_at': '2026-07-12T11:55:00+00:00',
        }
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(
            scheduler=scheduler, now_fn=lambda: fixed_now, heartbeat_ttl=timedelta(minutes=10),
        )

        report = await resolver.derive_truth('12')

        assert report.live_claimant is not None
        assert report.live_claimant.run_id == composed
        assert _norm_id(report.live_claimant.run_id) == composed

# ---------------------------------------------------------------------------
# step-11 — derive_truth's remaining TruthReport fields
# ---------------------------------------------------------------------------


def _fake_escalation_queue(*, rows: list[Escalation] | None = None) -> MagicMock:
    """A minimal escalation_queue double exposing exactly the sync
    ``get_by_task`` surface TaskGroundTruth's open_escalations resolution
    consumes."""
    queue = MagicMock()
    queue.get_by_task = MagicMock(return_value=rows or [])
    return queue


@pytest.mark.asyncio
class TestDeriveTruthRemainingFields:
    """db_status / worktree_present / open_escalations / deploy_phase —
    the four TruthReport fields left stubbed through step-10. Also locks in
    that the task row backing db_status/deploy_phase is fetched exactly
    ONCE per derive_truth call (shared with live_claimant's db-claimant
    check — step-12 GREEN must not double-fetch)."""

    async def test_db_status_passes_through_from_task_row(self) -> None:
        task = {'status': 'blocked', 'claimant_run_id': None, 'heartbeat_at': None}
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(scheduler=scheduler)

        report = await resolver.derive_truth('17')

        assert report.db_status == 'blocked'

    async def test_worktree_present_true_when_path_exists(self, tmp_path: Path) -> None:
        resolver = _make_ground_truth(worktree_resolver=lambda tid: tmp_path)

        report = await resolver.derive_truth('18')

        assert report.worktree_present is True

    async def test_worktree_present_false_when_path_missing(self) -> None:
        resolver = _make_ground_truth()

        report = await resolver.derive_truth('19')

        assert report.worktree_present is False

    async def test_open_escalations_maps_pending_rows_to_refs(self) -> None:
        rows = [
            Escalation(
                id='esc-20-1', task_id='20', agent_role='implementer',
                severity='blocking', category='scope_violation', summary='s1', level=1,
            ),
            Escalation(
                id='esc-20-2', task_id='20', agent_role='implementer',
                severity='info', category='cleanup_needed', summary='s2', level=0,
            ),
        ]
        escalation_queue = _fake_escalation_queue(rows=rows)
        resolver = _make_ground_truth(escalation_queue=escalation_queue)

        report = await resolver.derive_truth('20')

        # ``created_at`` travels from the row's ``timestamp`` (task 3535), so
        # a veto site can age a hold without a second store read.
        assert report.open_escalations == [
            EscalationRef(
                id='esc-20-1', level=1, category='scope_violation', severity='blocking',
                created_at=rows[0].timestamp,
            ),
            EscalationRef(
                id='esc-20-2', level=0, category='cleanup_needed', severity='info',
                created_at=rows[1].timestamp,
            ),
        ]
        escalation_queue.get_by_task.assert_called_once_with('20', status='pending')

    async def test_open_escalations_empty_when_queue_none(self) -> None:
        resolver = _make_ground_truth()  # escalation_queue defaults to None

        report = await resolver.derive_truth('21')

        assert report.open_escalations == []

    # -----------------------------------------------------------------------
    # step-13 — REAL-queue round-trip: severity + filing identity survive JSON
    # serialisation, the atomic file write, and from_dict rehydration.
    # -----------------------------------------------------------------------

    def _real_queue(self, tmp_path: Path) -> EscalationQueue:
        return EscalationQueue(tmp_path / 'escalations')

    async def test_refs_round_trip_severity_and_filing_identity_via_real_queue(
        self, tmp_path: Path,
    ) -> None:
        queue = self._real_queue(tmp_path)
        queue.submit(Escalation(
            id='esc-30-1', task_id='30', agent_role='implementer',
            severity='blocking', category='infra_issue', summary='s1', level=0,
            filing_claimant_run_id='run-A/sess-A/pid=1',
        ))
        queue.submit(Escalation(
            id='esc-30-2', task_id='30', agent_role='implementer',
            severity='info', category='cleanup_needed', summary='s2', level=1,
        ))
        resolver = _make_ground_truth(escalation_queue=queue)

        report = await resolver.derive_truth('30')

        # ``created_at`` is stamped by the queue at submit time, so it is
        # stripped for this identity comparison and asserted on its own below.
        assert [
            dataclasses.replace(ref, created_at=None)
            for ref in sorted(report.open_escalations, key=lambda r: r.id)
        ] == [
            EscalationRef(
                id='esc-30-1', level=0, category='infra_issue', severity='blocking',
                filing_claimant_run_id='run-A/sess-A/pid=1',
            ),
            EscalationRef(
                id='esc-30-2', level=1, category='cleanup_needed', severity='info',
                filing_claimant_run_id=None,
            ),
        ]
        assert all(ref.created_at for ref in report.open_escalations), (
            'the filing time must survive the JSON round-trip (task 3535)'
        )

    async def test_refs_round_trip_members_via_real_queue(self, tmp_path: Path) -> None:
        """Task 7709: the L2's members survive JSON, the atomic write and
        from_dict, so the reconcile sweep's predicate sees the promoted hold."""
        queue = self._real_queue(tmp_path)
        queue.submit(Escalation(
            id='esc-40-1', task_id='40', agent_role='implementer',
            severity='blocking', category='infra_issue', summary='s1', level=1,
        ))
        queue.submit(Escalation(
            id='esc-40-2', task_id='40', agent_role='escalation-watcher-auto',
            severity='blocking', category='infra_issue', summary='s2', level=2,
            members=['esc-40-1'],
        ))
        resolver = _make_ground_truth(escalation_queue=queue)

        report = await resolver.derive_truth('40')

        refs = sorted(report.open_escalations, key=lambda r: r.id)
        assert [(ref.id, ref.members) for ref in refs] == [
            ('esc-40-1', ()),
            ('esc-40-2', ('esc-40-1',)),
        ]
        assert pinned_only_by_human_parked(
            classify_pins('40', refs, live_claimant=False), refs,
        ) is True

    async def test_legacy_on_disk_record_without_filing_identity_resolves_to_none(
        self, tmp_path: Path,
    ) -> None:
        """ZERO MIGRATION through a real queue: a pre-3533 JSON file on disk
        has no filing_claimant_run_id key at all."""
        queue = self._real_queue(tmp_path)
        (queue.queue_dir / 'esc-31-1.json').write_text(json.dumps({
            'id': 'esc-31-1', 'task_id': '31', 'agent_role': 'implementer',
            'severity': 'blocking', 'category': 'infra_issue', 'summary': 'legacy',
            'status': 'pending', 'level': 0,
            # NOTE: filing_claimant_run_id intentionally absent
        }))
        resolver = _make_ground_truth(escalation_queue=queue)

        report = await resolver.derive_truth('31')

        assert [
            dataclasses.replace(ref, created_at=None) for ref in report.open_escalations
        ] == [
            EscalationRef(
                id='esc-31-1', level=0, category='infra_issue', severity='blocking',
                filing_claimant_run_id=None,
            ),
        ]

    async def test_null_severity_on_disk_is_an_unparseable_record_not_read(
        self, tmp_path: Path, caplog,
    ) -> None:
        """A null severity is outside the vocabulary, so the record is
        unparseable (task 9687): the queue's scan skips it with a WARNING, and
        derive_truth neither raises nor reports it as open.

        Before task 9687 such a record failed safe to pinning (severity '');
        now the WARNING is its only trace, so the test pins the WARNING and a
        valid sibling that proves the queue was actually read."""
        queue = self._real_queue(tmp_path)
        (queue.queue_dir / 'esc-32-1.json').write_text(json.dumps({
            'id': 'esc-32-1', 'task_id': '32', 'agent_role': 'implementer',
            'severity': None, 'category': 'infra_issue', 'summary': 'null severity',
            'status': 'pending', 'level': 0,
        }))
        queue.submit(Escalation(
            id='esc-32-2', task_id='32', agent_role='implementer',
            severity='blocking', category='infra_issue', summary='valid sibling', level=0,
        ))
        resolver = _make_ground_truth(escalation_queue=queue)

        with caplog.at_level(logging.WARNING):
            report = await resolver.derive_truth('32')

        assert [ref.id for ref in report.open_escalations] == ['esc-32-2']
        assert any(
            r.levelno >= logging.WARNING
            and 'esc-32-1.json' in r.getMessage()
            and 'severity' in r.getMessage()
            for r in caplog.records
        ), [(r.levelname, r.getMessage()) for r in caplog.records]

    async def test_end_to_end_real_queue_refs_classify_through_classify_pins(
        self, tmp_path: Path,
    ) -> None:
        """The full producer-to-predicate path this task delivers: real
        Escalation records -> real queue -> derive_truth -> EscalationRefs ->
        classify_pins."""
        queue = self._real_queue(tmp_path)
        queue.submit(Escalation(
            id='esc-30-1', task_id='30', agent_role='implementer',
            severity='blocking', category='infra_issue', summary='s1', level=0,
            filing_claimant_run_id='run-A/sess-A/pid=1',
        ))
        queue.submit(Escalation(
            id='esc-30-2', task_id='30', agent_role='implementer',
            severity='info', category='cleanup_needed', summary='s2', level=1,
        ))
        resolver = _make_ground_truth(escalation_queue=queue)

        report = await resolver.derive_truth('30')
        pins = classify_pins(
            '30',
            sorted(report.open_escalations, key=lambda r: r.id),
            live_claimant=False,
        )

        assert pins.dead_l0 == ('esc-30-1',)
        assert pins.non_pinning == ('esc-30-2',)
        assert pins.queue_handoff == ()
        # The dead L0 does not block conversion...
        assert pins.pins is False
        # ...but a non-info open record still vetoes a done-flip (PRD D3).
        assert pins.vetoes_done_flip is True

    async def test_deploy_phase_from_present_deploy_state_slice(self) -> None:
        task = {
            'status': 'in-progress',
            'claimant_run_id': None,
            'heartbeat_at': None,
            'metadata': {'deploy_state': {'phase': 'ran'}},
        }
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(scheduler=scheduler)

        report = await resolver.derive_truth('22')

        assert report.deploy_phase == DeployPhase.RAN

    async def test_deploy_phase_none_when_slice_absent(self) -> None:
        task = {
            'status': 'in-progress', 'claimant_run_id': None, 'heartbeat_at': None,
            'metadata': {},
        }
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(scheduler=scheduler)

        report = await resolver.derive_truth('23')

        assert report.deploy_phase is None

    async def test_deploy_phase_none_when_slice_has_invalid_phase_value(self) -> None:
        # DeployState.from_metadata does cls(**slice_) once the slice is
        # confirmed to be a dict — an invalid `phase` value (not one of
        # DeployPhase's members) raises pydantic ValidationError, which
        # must degrade to deploy_phase=None rather than propagate out of
        # derive_truth and abort the whole ground-truth sweep for this
        # task (amendment review finding #1).
        task = {
            'status': 'in-progress', 'claimant_run_id': None, 'heartbeat_at': None,
            'metadata': {'deploy_state': {'phase': 'bogus'}},
        }
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(scheduler=scheduler)

        report = await resolver.derive_truth('34')

        assert report.deploy_phase is None

    async def test_deploy_phase_none_when_slice_missing_required_phase_key(self) -> None:
        # `phase` has no default on DeployState — a deploy_state slice
        # without it (e.g. a torn write that dropped the field) also
        # raises pydantic ValidationError and must degrade the same way
        # (amendment review finding #1).
        task = {
            'status': 'in-progress', 'claimant_run_id': None, 'heartbeat_at': None,
            'metadata': {'deploy_state': {}},
        }
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(scheduler=scheduler)

        report = await resolver.derive_truth('35')

        assert report.deploy_phase is None

    async def test_fetches_task_row_exactly_once(self) -> None:
        task = {'status': 'pending', 'claimant_run_id': None, 'heartbeat_at': None}
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(scheduler=scheduler)

        await resolver.derive_truth('24')

        scheduler.get_task.assert_awaited_once_with('24')

    async def test_resolves_worktree_path_exactly_once(self, worktree: Path) -> None:
        task = {'status': 'pending', 'claimant_run_id': None, 'heartbeat_at': None}
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        worktree_resolver = MagicMock(side_effect=lambda tid: worktree)
        resolver = _make_ground_truth(scheduler=scheduler, worktree_resolver=worktree_resolver)

        await resolver.derive_truth('29')

        worktree_resolver.assert_called_once_with('29')


# ---------------------------------------------------------------------------
# step-13 — recovery_for(tid): the derive_truth -> classify_recovery seam
# ---------------------------------------------------------------------------


_CLAIMED_RUN_ID = 'run-1/session-1/pid=123'


async def _recover_claimed_row(
    *, status: str, heartbeat_at: str, metadata: dict | None = None,
) -> tuple[TruthReport, RecoveryAction]:
    """``recovery_for`` over a claimed row at 2026-07-12T12:00Z, TTL 10 minutes,
    branch GONE_NO_MARKER and no open escalation."""
    task = {
        'status': status,
        'claimant_run_id': _CLAIMED_RUN_ID,
        'heartbeat_at': heartbeat_at,
        'metadata': metadata or {},
    }
    resolver = _make_ground_truth(
        scheduler=_fake_scheduler(is_actively_held=False, task=task),
        escalation_queue=_fake_escalation_queue(),
        now_fn=lambda: datetime(2026, 7, 12, 12, 0, 0, tzinfo=UTC),
        heartbeat_ttl=timedelta(minutes=10),
    )
    return await resolver.recovery_for('4623')


@pytest.mark.asyncio
class TestRecoveryFor:
    """``recovery_for(tid)`` composes ``derive_truth`` -> ``classify_recovery``
    — the thin seam θ2's seven sweeps will call. Boundary scenarios from the
    PRD's boundary-test sketch (G1/G2/D1)."""

    async def test_g1_stale_in_progress_journal_on_main_marks_done(
        self, tmp_path: Path,
    ) -> None:
        _bind_landed_row(tmp_path, task_id='30', advanced_sha='g1advancedsha')
        fixed_now = datetime(2026, 7, 12, 12, 0, 0, tzinfo=UTC)
        task = {
            'status': 'in-progress',
            'claimant_run_id': 'run-1/session-1/pid=1',
            'heartbeat_at': '2026-07-12T11:00:00+00:00',  # 60 minutes stale
        }
        git_ops = _fake_git_ops()
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(
            git_ops=git_ops, scheduler=scheduler,
            now_fn=lambda: fixed_now, heartbeat_ttl=timedelta(minutes=10),
        )

        report, action = await resolver.recovery_for('30')

        assert report.branch_state == BranchState(
            BranchStateKind.ON_MAIN, 'g1advancedsha', BranchShaSource.JOURNAL,
        )
        assert report.live_claimant is None
        assert action == RecoveryAction.MARK_DONE_WITH_PROVENANCE
        git_ops.find_merge_marker.assert_not_awaited()

    async def test_g2_journal_miss_git_marker_marks_done(self) -> None:
        fixed_now = datetime(2026, 7, 12, 12, 0, 0, tzinfo=UTC)
        task = {
            'status': 'in-progress',
            'claimant_run_id': 'run-1/session-1/pid=2',
            'heartbeat_at': '2026-07-12T11:00:00+00:00',  # 60 minutes stale
        }
        git_ops = _fake_git_ops(is_ancestor=False, branch_sha=None, marker_sha='g2markersha')
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(
            git_ops=git_ops, scheduler=scheduler,
            now_fn=lambda: fixed_now, heartbeat_ttl=timedelta(minutes=10),
        )

        report, action = await resolver.recovery_for('31')

        assert report.branch_state == BranchState(
            BranchStateKind.GONE_WITH_MERGE_MARKER, 'g2markersha', BranchShaSource.MERGE_MARKER,
        )
        assert action == RecoveryAction.MARK_DONE_WITH_PROVENANCE
        git_ops.find_merge_marker.assert_awaited_once_with('task/31')

    async def test_d1_deterministic_deploy_ran_refiles_not_phantom_done(self) -> None:
        task = {
            'status': 'in-progress',
            'claimant_run_id': None,
            'heartbeat_at': None,
            'metadata': {'deploy_state': {'phase': 'ran'}},
        }
        git_ops = _fake_git_ops(is_ancestor=False, branch_sha=None, marker_sha=None)
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(git_ops=git_ops, scheduler=scheduler)

        report, action = await resolver.recovery_for('32')

        assert report.branch_state == BranchState(BranchStateKind.GONE_NO_MARKER, None)
        assert report.deploy_phase == DeployPhase.RAN
        assert action == RecoveryAction.RE_FILE_ESCALATION

    # B7-B9: docs/prds/claimant-invariant-enforcement.md boundary rows for
    # the status-agnostic liveness read (task 4623). Each row is a
    # GONE_NO_MARKER branch with no open escalation.

    async def test_b7_stale_claimant_blocked_gone_no_marker_refiles(self) -> None:
        report, action = await _recover_claimed_row(
            status='blocked', heartbeat_at='2026-07-12T00:00:00+00:00',
        )

        assert report.live_claimant is None
        assert action == RecoveryAction.RE_FILE_ESCALATION

    async def test_b8_fresh_claimant_blocked_is_still_live_and_left(self) -> None:
        report, action = await _recover_claimed_row(
            status='blocked', heartbeat_at='2026-07-12T11:55:00+00:00',
        )

        assert report.live_claimant == Claimant(
            run_id=_CLAIMED_RUN_ID,
            heartbeat_at='2026-07-12T11:55:00+00:00',
        )
        assert action == RecoveryAction.LEAVE

    async def test_b9_infra_hold_carve_out_keeps_stale_in_progress_row_live(self) -> None:
        report, action = await _recover_claimed_row(
            status='in-progress',
            heartbeat_at='2026-07-12T00:00:00+00:00',
            metadata={'infra_hold': True},
        )

        assert report.live_claimant is not None
        assert action == RecoveryAction.LEAVE


# ---------------------------------------------------------------------------
# task 3535 (beta) — the store-correctness THIRD state, and the ages source.
#
# The canonical WHY for the emission mechanism these fields feed lives in
# orchestrator/src/orchestrator/recovery_emission.py (module docstring).
# ---------------------------------------------------------------------------


class TestEscalationRefCreatedAt:
    """``created_at`` is the only ages source available at the veto site."""

    def test_created_at_defaults_to_none_meaning_unknown(self):
        """Defaulted, so every existing construction site keeps working."""
        ref = EscalationRef(id='esc-1', level=1)
        assert ref.created_at is None

    def test_created_at_is_carried_verbatim(self):
        ref = EscalationRef(id='esc-1', level=1, created_at='2026-08-10T12:00:00+00:00')
        assert ref.created_at == '2026-08-10T12:00:00+00:00'


class TestEscalationRefMembers:
    """``members`` names the ids an L2's cluster holds (task 7709)."""

    def test_members_defaults_to_holding_nothing(self):
        """Defaulted, so every existing construction site keeps working."""
        assert EscalationRef(id='esc-1', level=1).members == ()


class TestTruthReportStoreUnavailable:
    """The third state closes the KNOWN GAP the docstrings hand to this task."""

    def test_escalation_store_unavailable_defaults_to_false(self):
        report = TruthReport(
            db_status='in-progress',
            live_claimant=None,
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'abc'),
            worktree_present=False,
            open_escalations=[],
            deploy_phase=None,
        )
        assert report.escalation_store_unavailable is False


@pytest.mark.asyncio
class TestResolveOpenEscalationsThirdState:
    """"no open records" and "could not read the store" must be distinguishable.

    A false ``[]`` routes a genuinely-pinned strand into the plain revert
    branch — the esc-3163 collapse ``classify_pins(records=None)`` exists to
    make impossible.
    """

    async def test_absent_queue_is_unavailable_not_empty(self):
        resolver = _make_ground_truth()  # escalation_queue defaults to None

        report = await resolver.derive_truth('3535')

        assert report.open_escalations == []
        assert report.escalation_store_unavailable is True, (
            'an absent queue means the read was never PERFORMED — it is not '
            'evidence that the task carries no open escalation'
        )

    async def test_a_read_that_succeeds_with_no_rows_is_available(self):
        resolver = _make_ground_truth(escalation_queue=_fake_escalation_queue(rows=[]))

        report = await resolver.derive_truth('3535')

        assert report.open_escalations == []
        assert report.escalation_store_unavailable is False

    @pytest.mark.parametrize(
        'exc', [OSError('disk gone'), RuntimeError('queue wedged')],
    )
    async def test_a_raising_read_degrades_loudly_without_propagating(self, exc, caplog):
        """A store fault must never abort the whole ground-truth sweep.

        Same degradation shape as the deploy-state resolver in this class, and logged at WARNING so the outage is visible.
        """
        queue = MagicMock()
        queue.get_by_task = MagicMock(side_effect=exc)
        resolver = _make_ground_truth(escalation_queue=queue)

        with caplog.at_level(logging.WARNING, logger='orchestrator.task_ground_truth'):
            report = await resolver.derive_truth('3535')

        assert report.open_escalations == []
        assert report.escalation_store_unavailable is True
        assert any('3535' in r.getMessage() for r in caplog.records), (
            'the outage must name the task it degraded'
        )

    async def test_created_at_is_populated_from_the_row_timestamp(self):
        """So a veto site can age a hold without a second store read."""
        row = Escalation(
            id='esc-3535-1', task_id='3535', agent_role='implementer',
            severity='blocking', category='risk_identified', summary='s', level=1,
        )
        resolver = _make_ground_truth(escalation_queue=_fake_escalation_queue(rows=[row]))

        report = await resolver.derive_truth('3535')

        assert report.open_escalations[0].created_at == row.timestamp


class TestStoreUnavailableChangesNoDisposition:
    """ZERO-DISPOSITION-CHANGE regression pin (task 3535's whole contract)."""

    @pytest.mark.asyncio
    async def test_store_unavailable_off_main_strand_still_reverts_to_pending(self):
        """The fold that must NOT happen.

        Folding ``escalation_store_unavailable`` into ``_shape``'s table key
        would flip this shape from REVERT_TO_PENDING to LEAVE — a genuine
        disposition change during a store outage, and precisely what tasks
        delta/eta own behind the operator flip.  Emission-before-behavior means
        the third state becomes VISIBLE now while the decision stays put.
        """
        task = {'status': 'in-progress', 'claimant_run_id': None, 'heartbeat_at': None}
        git_ops = _fake_git_ops(is_ancestor=False, branch_sha='deadbeef', marker_sha=None)
        scheduler = _fake_scheduler(is_actively_held=False, task=task)
        resolver = _make_ground_truth(  # no escalation_queue => store unavailable
            git_ops=git_ops, scheduler=scheduler,
        )

        report, action = await resolver.recovery_for('3535')

        assert report.escalation_store_unavailable is True
        assert action == RecoveryAction.REVERT_TO_PENDING, (
            'a store outage must not silently start pinning strands'
        )

    def test_shape_output_ignores_the_new_flag_entirely(self):
        """``_shape``'s key must be byte-identical with the flag either way."""
        from orchestrator.task_ground_truth import _shape

        base = {
            'db_status': 'in-progress',
            'live_claimant': None,
            'branch_state': BranchState(BranchStateKind.ON_MAIN, 'abc'),
            'worktree_present': False,
            'open_escalations': [],
            'deploy_phase': None,
        }
        available = TruthReport(**base, escalation_store_unavailable=False)
        unavailable = TruthReport(**base, escalation_store_unavailable=True)

        assert _shape(available) == _shape(unavailable)
        assert classify_recovery(available) == classify_recovery(unavailable)


def _leave_report(**overrides) -> TruthReport:
    """A TruthReport that classifies LEAVE unless an override says otherwise."""
    base = {
        'db_status': 'in-progress',
        'live_claimant': None,
        'branch_state': BranchState(BranchStateKind.ON_MAIN, 'abc'),
        'worktree_present': False,
        'open_escalations': [EscalationRef(id='esc-1', level=1, severity='blocking')],
        'deploy_phase': None,
        'escalation_store_unavailable': False,
    }
    base.update(overrides)
    return TruthReport(**base)


class TestLeaveReason:
    """The pure description of a LEAVE — never a new decision (task 3535).

    ``leave_reason`` adds a DESCRIPTION of what ``classify_recovery`` already
    decided.  Its precedence chain is documented at the implementation; these
    tests pin it as a contract rather than an implementation accident.
    """

    def test_returns_none_for_every_non_leave_action(self):
        """A caller must never be able to mislabel an ACTION as a hold."""
        from orchestrator.task_ground_truth import leave_reason

        acted = [
            # (a) MARK_DONE_WITH_PROVENANCE
            _leave_report(open_escalations=[]),
            # (c) REVERT_TO_PENDING
            _leave_report(
                open_escalations=[],
                branch_state=BranchState(BranchStateKind.EXISTS_OFF_MAIN, None),
            ),
            # (g) RE_FILE_ESCALATION
            _leave_report(
                db_status='blocked', open_escalations=[],
                branch_state=BranchState(BranchStateKind.GONE_NO_MARKER, None),
            ),
        ]
        for report in acted:
            assert classify_recovery(report) != RecoveryAction.LEAVE, 'fixture drift'
            assert leave_reason(report) is None

    def test_a_live_claimant_leave_is_reported_as_such(self):
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = _leave_report(
            live_claimant=Claimant(run_id='r', heartbeat_at=None),
        )
        assert leave_reason(report) == LeaveReason.live_claimant

    def test_a_pinned_leave_is_escalation_pinned(self):
        """Boundary #9's classification half.

        RE-ANCHORED by task 3539.  This used to key on row (f) —
        IN_PROGRESS + no claimant + ON_MAIN + an open record — but that shape
        now classifies CONVERT_TO_BLOCKED, so ``leave_reason`` correctly
        returns None for it (the contract: never mislabel an ACTION as a
        hold; see test_convert_to_blocked.py).  The ``escalation_pinned``
        PRECEDENCE link is what this test exists to cover, so it is re-keyed
        onto a shape that still classifies LEAVE while carrying an open
        record: BLOCKED + no claimant + ON_MAIN + pinned, which is exactly
        the post-conversion resting state.
        """
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = _leave_report(db_status='blocked')
        assert classify_recovery(report) == RecoveryAction.LEAVE
        assert leave_reason(report) == LeaveReason.escalation_pinned

    def test_any_other_leave_with_open_records_is_escalation_pinned(self):
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = _leave_report(
            db_status='blocked',
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER, None),
        )
        assert classify_recovery(report) == RecoveryAction.LEAVE
        assert leave_reason(report) == LeaveReason.escalation_pinned

    def test_store_unavailable_outranks_unmapped_shape(self):
        """"we could not read the store" is a strictly better explanation."""
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = _leave_report(
            open_escalations=[],
            db_status='cancelled',  # a shape the table does not map
            escalation_store_unavailable=True,
        )
        assert classify_recovery(report) == RecoveryAction.LEAVE
        assert leave_reason(report) == LeaveReason.escalation_store_unavailable

    @pytest.mark.parametrize(
        'phase',
        [
            DeployPhase.VERIFIED, DeployPhase.FAILED, DeployPhase.SCHEDULED,
            DeployPhase.ESCALATED, DeployPhase.DONE,
        ],
    )
    def test_a_deliberately_unmapped_deploy_phase_is_reported_as_in_flight(self, phase):
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = _leave_report(
            open_escalations=[],
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER, None),
            deploy_phase=phase,
        )
        assert classify_recovery(report) == RecoveryAction.LEAVE
        assert leave_reason(report) == LeaveReason.deploy_phase_in_flight

    def test_every_remaining_leave_is_unmapped_shape(self):
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = _leave_report(open_escalations=[], db_status='cancelled')
        assert classify_recovery(report) == RecoveryAction.LEAVE
        assert leave_reason(report) == LeaveReason.unmapped_shape

    def test_live_claimant_outranks_an_open_escalation(self):
        """A pinned-AND-held task is HELD: there is nothing to recover yet.

        Load-bearing for emission volume — a live-claimant LEAVE emits nothing,
        and it is the healthy majority of every sweep.
        """
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = _leave_report(
            live_claimant=Claimant(
                run_id='r', heartbeat_at=None,
            ),
        )
        assert leave_reason(report) == LeaveReason.live_claimant

    def test_an_open_escalation_outranks_a_deploy_phase(self):
        """A RAN deploy holding an open record is PINNED, not merely in flight."""
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = _leave_report(
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER, None),
            deploy_phase=DeployPhase.RAN,
        )
        assert classify_recovery(report) == RecoveryAction.LEAVE
        assert leave_reason(report) == LeaveReason.escalation_pinned

    def test_store_unavailable_outranks_a_deploy_phase(self):
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = _leave_report(
            open_escalations=[],
            branch_state=BranchState(BranchStateKind.GONE_NO_MARKER, None),
            deploy_phase=DeployPhase.FAILED,
            escalation_store_unavailable=True,
        )
        assert leave_reason(report) == LeaveReason.escalation_store_unavailable


class TestRecoveryShapeStr:
    """The emitted shape and the ``_RECOVERY`` table key must never drift."""

    def test_matches_render_shape_over_the_same_five_elements(self):
        from orchestrator.recovery_emission import render_shape
        from orchestrator.task_ground_truth import _shape, recovery_shape_str

        report = _leave_report()
        key = _shape(report)
        assert recovery_shape_str(report) == render_shape(*key)

    @pytest.mark.parametrize(
        'report',
        [
            _leave_report(),
            _leave_report(open_escalations=[]),
            _leave_report(
                live_claimant=Claimant(
                    run_id='r', heartbeat_at=None,
                ),
            ),
            _leave_report(db_status='blocked', deploy_phase=DeployPhase.RAN),
        ],
    )
    def test_stays_bound_to_the_table_key_across_shapes(self, report):
        from orchestrator.recovery_emission import render_shape
        from orchestrator.task_ground_truth import _shape, recovery_shape_str

        assert recovery_shape_str(report) == render_shape(*_shape(report))


# ---------------------------------------------------------------------------
# task 3541 (eta) — the resolver seam becomes PIN-CLASS-AWARE.
#
# `_shape`'s escalation element stops being `bool(report.open_escalations)` and
# becomes `classify_pins(...).vetoes_done_flip`.  That attribute, not `.pins`,
# is deliberate and load-bearing: a DEAD_L0 must keep vetoing a done-flip (PRD
# boundary #9 / D3 "any non-info open record still vetoes MARK_DONE"), while
# `.pins`'s dead-L0 relaxation is consumed at the RECOVERY/REDISPATCH sites
# instead.  The ONE disposition this seam changes is boundary #8: an
# info-severity-only strand stops keying True and takes the plain
# revert-to-pending path.
# ---------------------------------------------------------------------------


def _pin_report(
    *,
    db_status: str = 'in-progress',
    branch_state: BranchState,
    open_escalations: list[EscalationRef],
    live_claimant: Claimant | None = None,
    deploy_phase: DeployPhase | None = None,
    escalation_store_unavailable: bool = False,
) -> TruthReport:
    return TruthReport(
        db_status=db_status,
        live_claimant=live_claimant,
        branch_state=branch_state,
        worktree_present=True,
        open_escalations=open_escalations,
        deploy_phase=deploy_phase,
        escalation_store_unavailable=escalation_store_unavailable,
    )


def _info_ref(esc_id: str = 'esc-3541-info', *, level: int = 0) -> EscalationRef:
    """An annotation, never a handoff — link 1 of the pins precedence chain."""
    return EscalationRef(
        id=esc_id, level=level, category='risk_identified', severity='info',
    )


def _dead_l0_ref(esc_id: str = 'esc-3541-l0') -> EscalationRef:
    """A blocking L0 with an unknown filer.

    At these fixtures' `live_claimant=None` the classifier's link 4 reaches its
    identity-INDEPENDENT branch ("no incarnation is live at all, so the filing
    one is necessarily dead"), so this is a genuine DEAD_L0 without needing a
    composed identity on either side.
    """
    return EscalationRef(
        id=esc_id, level=0, category='task_failure', severity='blocking',
    )


class TestResolverKeysOnVetoesDoneFlip:
    """PRD boundary rows #7/#8/#9/#21 at the `_RECOVERY` seam."""

    def test_info_only_off_main_strand_reverts_to_pending(self) -> None:
        """Boundary #8 — the ONE disposition this seam changes.

        Today an info record keys the escalation element True and lands row
        (j)'s CONVERT_TO_BLOCKED.  An info record is an ANNOTATION: it must not
        hold a strand out of the plain revert path.
        """
        report = _pin_report(
            branch_state=BranchState(BranchStateKind.EXISTS_OFF_MAIN),
            open_escalations=[_info_ref()],
        )
        assert classify_recovery(report) == RecoveryAction.REVERT_TO_PENDING

    def test_dead_l0_off_main_strand_still_converts_to_blocked(self) -> None:
        """Boundary #7 — a dead-L0 pin does NOT relax the done-flip veto.

        `.pins` would call this unpinned; `.vetoes_done_flip` (what the
        resolver keys on) still says True, so the row rests in `blocked`
        rather than being re-dispatched.
        """
        report = _pin_report(
            branch_state=BranchState(BranchStateKind.EXISTS_OFF_MAIN),
            open_escalations=[_dead_l0_ref()],
        )
        assert classify_recovery(report) == RecoveryAction.CONVERT_TO_BLOCKED

    def test_dead_l0_on_main_strand_never_marks_done(self) -> None:
        """Boundary #9/#21 — the PROTECTIVE half of the veto family.

        Keying the resolver on `.pins` instead would drop this shape into row
        (a) and phantom-complete a task past an unconsumed handoff: the exact
        inverse hazard the already-landed dispatch gate closed.
        """
        report = _pin_report(
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-dead-l0'),
            open_escalations=[_dead_l0_ref()],
        )
        action = classify_recovery(report)
        assert action != RecoveryAction.MARK_DONE_WITH_PROVENANCE
        assert action == RecoveryAction.CONVERT_TO_BLOCKED

    def test_info_only_on_main_strand_marks_done(self) -> None:
        """An annotation does not hold back landing evidence either."""
        report = _pin_report(
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-info'),
            open_escalations=[_info_ref()],
        )
        assert classify_recovery(report) == RecoveryAction.MARK_DONE_WITH_PROVENANCE

    def test_blank_severity_still_keys_true(self) -> None:
        """`EscalationRef`'s `severity=''` default is UNKNOWN, which fails safe.

        This is why EVERY pre-existing fixture in this file — all of which omit
        `severity` — keeps its current disposition across this change.
        """
        report = _pin_report(
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-blank'),
            open_escalations=[EscalationRef(id='esc-blank', level=1)],
        )
        assert classify_recovery(report) == RecoveryAction.CONVERT_TO_BLOCKED

    def test_mixed_info_and_blocking_keys_true(self) -> None:
        """One non-info record is enough — `vetoes_done_flip` is an ANY, not an all."""
        report = _pin_report(
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-mixed'),
            open_escalations=[_info_ref(), _dead_l0_ref()],
        )
        assert classify_recovery(report) == RecoveryAction.CONVERT_TO_BLOCKED

    @pytest.mark.parametrize('level', [0, 1, 2])
    def test_info_never_keys_true_at_any_level(self, level: int) -> None:
        from orchestrator.task_ground_truth import _shape

        report = _pin_report(
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-any'),
            open_escalations=[_info_ref(level=level)],
        )
        assert _shape(report)[3] is False


class TestLeaveReasonIsPinClassAware:
    """Link 3 reads the SAME answer `_shape` does — never a second derivation."""

    @staticmethod
    def _blocked_off_main(records: list[EscalationRef]) -> TruthReport:
        """A shape absent from `_RECOVERY`, so it classifies LEAVE on its merits."""
        return _pin_report(
            db_status='blocked',
            branch_state=BranchState(BranchStateKind.EXISTS_OFF_MAIN),
            open_escalations=records,
        )

    def test_info_only_leave_is_not_labelled_escalation_pinned(self) -> None:
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = self._blocked_off_main([_info_ref()])
        assert classify_recovery(report) == RecoveryAction.LEAVE
        assert leave_reason(report) == LeaveReason.unmapped_shape

    def test_dead_l0_leave_is_still_labelled_escalation_pinned(self) -> None:
        """`vetoes_done_flip` keeps a dead-L0 on link 3, matching `_shape`."""
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = self._blocked_off_main([_dead_l0_ref()])
        assert classify_recovery(report) == RecoveryAction.LEAVE
        assert leave_reason(report) == LeaveReason.escalation_pinned

    def test_l1_leave_is_still_labelled_escalation_pinned(self) -> None:
        from orchestrator.task_ground_truth import LeaveReason, leave_reason

        report = self._blocked_off_main(
            [EscalationRef(id='esc-l1', level=1, severity='blocking')],
        )
        assert leave_reason(report) == LeaveReason.escalation_pinned


class TestRecoveryTableIsUnchanged:
    """TG-2 "one table": task eta adds NO rows and changes no key's alphabet."""

    #: The ten rows the table shipped with before task eta — (a) (b) (c) (d)
    #: (f) (i) (j) (k) (g) (h).  A COUNT alone would not catch a swap, so the
    #: key SET is pinned too.
    _EXPECTED_ROWS = 10

    def test_row_count_is_untouched(self) -> None:
        from orchestrator.task_ground_truth import _RECOVERY

        assert len(_RECOVERY) == self._EXPECTED_ROWS, (
            'task eta rewires the KEY ELEMENT, never the table: a new row here '
            'means a disposition was added rather than reclassified'
        )

    def test_every_key_keeps_a_bool_escalation_element(self) -> None:
        from orchestrator.task_ground_truth import _RECOVERY

        for key in _RECOVERY:
            assert isinstance(key[3], bool), key

    def test_shape_still_produces_a_bool_for_the_escalation_element(self) -> None:
        from orchestrator.task_ground_truth import _shape

        report = _pin_report(
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-bool'),
            open_escalations=[_dead_l0_ref()],
        )
        assert isinstance(_shape(report)[3], bool)

    def test_recovery_shape_str_still_renders_that_bool(self) -> None:
        """The emitted shape alphabet is unchanged: still 'true' / 'false'.

        An operator reading a `recovery_vetoed` row must see the same element
        spelling after the rewiring as before it, and the two pin classes must
        still be DISTINGUISHABLE there.
        """
        from orchestrator.task_ground_truth import _shape, recovery_shape_str

        rendered = {}
        for label, records in (('pinning', [_dead_l0_ref()]), ('info', [_info_ref()])):
            report = _pin_report(
                branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-render'),
                open_escalations=records,
            )
            element = recovery_shape_str(report).split('|')[3]
            assert element == str(_shape(report)[3]).lower()
            assert element in {'true', 'false'}
            rendered[label] = element

        assert rendered == {'pinning': 'true', 'info': 'false'}


class TestShapeNeverFakesAStoreOutage:
    """`_shape` performs NO read, so it may never pass `records=None`.

    `classify_pins`'s store-correctness obligation 2 binds a caller that
    PERFORMED a failed read.  `_shape` is handed a report; the third state
    travels separately on `report.escalation_store_unavailable` and is already
    surfaced by `leave_reason` link 2.  Passing `records=None` here would
    silently fold the outage into the table key — the disposition change task
    eta deliberately declined.
    """

    @pytest.mark.parametrize('store_unavailable', [False, True])
    def test_records_argument_is_always_the_report_list(
        self, store_unavailable: bool,
    ) -> None:
        from unittest.mock import patch

        from orchestrator.task_ground_truth import _shape

        report = _pin_report(
            branch_state=BranchState(BranchStateKind.ON_MAIN, 'sha-store'),
            open_escalations=[],
            escalation_store_unavailable=store_unavailable,
        )
        with patch(
            'orchestrator.task_ground_truth.classify_pins', wraps=classify_pins,
        ) as spy:
            _shape(report)

        assert spy.call_count == 1
        records = spy.call_args.args[1] if len(spy.call_args.args) > 1 else (
            spy.call_args.kwargs['records']
        )
        assert records is report.open_escalations
        assert records is not None
