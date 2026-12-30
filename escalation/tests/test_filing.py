"""escalation/filing.py: the one escalation filing entry point (S1 α).

The value layer (subjects, drafts, policies, outcomes) is tested without I/O;
the filer's pipeline is tested against real queues under ``tmp_path``.
"""

from __future__ import annotations

import asyncio
import dataclasses
import os
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import pytest
from shared.escalation_layout import archive_dir_for_date
from shared.testing_own_time import exited_unreaped, wait_on_own_time

from escalation.categories import EscalationCategory, UnregisteredEscalationCategory
from escalation.dedupe import DedupeConfig
from escalation.filing import (
    AutoResolved,
    Contained,
    EscalationDraft,
    EscalationFiler,
    EvalLaneScope,
    Filed,
    FilingFailed,
    FilingLookups,
    FilingMisuse,
    FilingOnLoopThread,
    FilingOutcome,
    FilingPolicy,
    Fingerprint,
    Folded,
    NoDedup,
    NotedToFile,
    OpenAtLevel,
    Refreshed,
    RefreshOpen,
    ReservedId,
    RootCause,
    SentinelSubject,
    Subject,
    Suppressed,
    TaskSubject,
    TerminalTask,
    UnexpectedFilingOutcome,
    Unpersisted,
    expect_written,
    subject_for,
    written_id,
)
from escalation.models import (
    EVAL_LANE_CONTAINMENT_RESOLVER,
    PRE_SUBMIT_CHECK_RESOLVER,
    CallerChannel,
    Escalation,
    FilingSite,
    Sentinel,
    Severity,
    TrainState,
    UnknownEscalationValue,
)
from escalation.queue import REFRESH_FIELDS, EscalationQueue

pytestmark = pytest.mark.medium


def _draft(**overrides) -> EscalationDraft:
    fields = {
        'subject': TaskSubject('42'),
        'agent_role': 'implementer',
        'severity': 'blocking',
        'category': 'task_failure',
        'summary': 'the build broke',
    }
    fields.update(overrides)
    return EscalationDraft(**fields)


def _train_state() -> TrainState:
    return {'id': 't-1', 'order': 0, 'parked_members': ['1', '2'], 'failing_member': '42'}


# ---------------------------------------------------------------------------
# Row 9: subjects
# ---------------------------------------------------------------------------


class TestSubjects:

    @pytest.mark.parametrize(('task_id', 'names'), [
        ('__fm_read_storm__', ('__fm_read_storm__', 'Sentinel.FM_READ_STORM')),
        (Sentinel.FM_READ_STORM.value, ('__fm_read_storm__', 'Sentinel.FM_READ_STORM')),
        ('mcp-markup-residue', ('mcp-markup-residue', 'Sentinel.MCP_MARKUP_RESIDUE')),
        ('review-42', ('review-42', 'Sentinel.REVIEW')),
        ('__never_registered__', ('__never_registered__', 'Sentinel')),
    ])
    def test_task_subject_refuses_system_ids_naming_the_member(self, task_id, names):
        with pytest.raises(ValueError) as info:
            TaskSubject(task_id)
        for name in names:
            assert name in str(info.value)

    def test_subject_for_an_exact_sentinel(self):
        assert subject_for('__fm_read_storm__') == SentinelSubject(Sentinel.FM_READ_STORM)

    def test_subject_for_a_store_task(self):
        assert subject_for('42') == TaskSubject('42')

    def test_subject_for_a_prefix_form(self):
        subject = subject_for('review-42')
        assert subject == SentinelSubject(Sentinel.REVIEW, '42')
        assert subject.task_id == 'review-42'

    def test_the_longest_registered_prefix_wins(self):
        subject = subject_for('recon-esd-growth-sweep:dark_factory')
        assert subject == SentinelSubject(Sentinel.RECON_ESD_GROWTH_SWEEP, 'dark_factory')
        assert subject_for('recon-1a2b3c4d') == SentinelSubject(Sentinel.RECON_RUN, '1a2b3c4d')

    def test_subject_for_an_unregistered_dunder_is_refused(self):
        with pytest.raises(ValueError, match='__never_registered__'):
            subject_for('__never_registered__')

    def test_a_qualifier_needs_a_prefix_member(self):
        with pytest.raises(ValueError, match='FM_READ_STORM'):
            SentinelSubject(Sentinel.FM_READ_STORM, 'x')

    @pytest.mark.parametrize(('subject', 'task_id'), [
        (TaskSubject('42'), '42'),
        (SentinelSubject(Sentinel.FM_READ_STORM), '__fm_read_storm__'),
        (SentinelSubject(Sentinel.MERGE_COALESCE_LIVE_ORIGINAL, 'req-7'),
         '__merge_coalesce_live_original__req-7'),
        (SentinelSubject(Sentinel.GRAPH, 'g1'), 'graph:g1'),
    ])
    def test_task_id_renders_the_persisted_string(self, subject, task_id):
        assert subject.task_id == task_id
        assert subject_for(task_id) == subject


# ---------------------------------------------------------------------------
# EscalationDraft
# ---------------------------------------------------------------------------


class TestEscalationDraft:

    def test_category_is_stored_as_its_member(self):
        assert _draft().category is EscalationCategory('task_failure')

    def test_unregistered_category_raises(self):
        with pytest.raises(UnregisteredEscalationCategory):
            _draft(category='not-a-category')

    @pytest.mark.parametrize('summary', ['', '   \n'])
    def test_empty_summary_raises(self, summary):
        with pytest.raises(ValueError, match='summary'):
            _draft(summary=summary)

    def test_unknown_severity_raises(self):
        with pytest.raises(UnknownEscalationValue):
            _draft(severity='apocalyptic')

    def test_malformed_evidence_raises(self):
        with pytest.raises(UnknownEscalationValue):
            _draft(evidence=({'observation': 'o', 'measured_at': 'm'},))

    def test_closed_fact_fields_are_stored_as_members(self):
        draft = _draft(filing_site='done_step_commit_orphan', original_severity='urgent')
        assert draft.filing_site is FilingSite.DONE_STEP_COMMIT_ORPHAN
        assert draft.original_severity is Severity.URGENT

    @pytest.mark.parametrize(
        ('field_name', 'raw'), [('filing_site', 'nope'), ('original_severity', 'severe')],
    )
    def test_an_unknown_closed_fact_value_names_its_field(self, field_name, raw):
        with pytest.raises(UnknownEscalationValue) as info:
            _draft(**{field_name: raw})
        assert info.value.field == field_name
        assert info.value.value == raw

    @pytest.mark.parametrize(
        ('raw', 'stored'), [('sig-x', 'sig-x'), ('  sig-x \n', 'sig-x'), ('', None), (' \t\n', None)],
    )
    def test_the_failure_signature_is_stored_stripped_and_a_blank_one_as_absent(self, raw, stored):
        assert _draft(failure_signature=raw).failure_signature == stored

    def test_draft_is_frozen(self):
        draft = _draft()
        pytest.raises(dataclasses.FrozenInstanceError, setattr, draft, 'summary', 'changed')

    def test_caller_mutation_after_construction_does_not_reach_the_draft(self):
        train_state = _train_state()
        entry = {'observation': 'o', 'measured_at': 'm', 'ref': 'r'}
        draft = _draft(train_state=train_state, evidence=(entry,))
        train_state['id'] = 't-2'
        train_state['parked_members'].append('3')
        entry['ref'] = 'changed'
        assert draft.train_state is not None
        assert draft.train_state['id'] == 't-1'
        assert draft.train_state['parked_members'] == ('1', '2')
        assert draft.evidence[0]['ref'] == 'r'

    def test_nested_values_are_read_only_through_the_draft(self):
        draft = _draft(
            train_state=_train_state(),
            cancel_children=({'id': '7', 'reasons': ['a'], 'meta': {'k': ['v']}},),
        )
        assert draft.train_state is not None and draft.cancel_children is not None
        # Typed Any on purpose: these statements attempt mutations the frozen
        # view's static type forbids, to prove the runtime refuses them too.
        parked: Any = draft.train_state['parked_members']
        with pytest.raises(AttributeError):
            parked.append('3')
        row: Any = draft.cancel_children[0]
        with pytest.raises(AttributeError):
            row['reasons'].append('b')
        with pytest.raises(TypeError):
            row['meta']['k'] = 'x'

    @pytest.mark.asyncio
    async def test_the_written_record_is_rebuilt_mutable(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        outcome = await _filer(queue).file(
            _draft(
                train_state=_train_state(),
                cancel_children=({'id': '7', 'reasons': ['a'], 'meta': {'k': ['v']}},),
            ),
            FilingPolicy.none(0),
        )
        assert isinstance(outcome, Filed)
        record = queue.get(outcome.id)
        assert record is not None and record.train_state is not None
        assert record.train_state['parked_members'] == ['1', '2']
        assert record.cancel_children == [{'id': '7', 'reasons': ['a'], 'meta': {'k': ['v']}}]

    def test_draft_mappings_refuse_item_assignment(self):
        draft = _draft(
            train_state=_train_state(),
            evidence=({'observation': 'o', 'measured_at': 'm', 'ref': 'r'},),
        )
        assert draft.train_state is not None
        with pytest.raises(TypeError):
            draft.train_state['id'] = 'x'
        with pytest.raises(TypeError):
            draft.evidence[0]['ref'] = 'x'

    def test_sequences_are_stored_as_tuples(self):
        draft = _draft(options=['A: x'], members=['esc-1-1'], pin_declared_by=['gate'])
        assert (draft.options, draft.members, draft.pin_declared_by) == (
            ('A: x',), ('esc-1-1',), ('gate',),
        )


# ---------------------------------------------------------------------------
# FilingPolicy
# ---------------------------------------------------------------------------


class TestFilingPolicy:

    def test_promotion_needs_root_cause_naming_both(self):
        with pytest.raises(ValueError) as info:
            FilingPolicy(dedup=NoDedup(), promotion=True)
        assert 'NoDedup' in str(info.value)
        assert 'promotion' in str(info.value)

    @pytest.mark.parametrize('level', [2, -1, True, False])
    def test_level_outside_zero_and_one_is_refused(self, level):
        with pytest.raises(ValueError, match='level'):
            FilingPolicy(dedup=NoDedup(), level=level)

    def test_any_level_with_a_level_is_refused(self):
        with pytest.raises(ValueError, match='any_level'):
            OpenAtLevel(level=1, any_level=True)

    def test_refresh_open_refreshing_a_level_other_than_the_stamped_one_is_refused(self, tmp_path):
        async def scenario() -> None:
            with pytest.raises(ValueError) as info:
                await _filer(EscalationQueue(tmp_path)).file(
                    _draft(subject=_STORM, agent_role='orchestrator-x'),
                    FilingPolicy.refresh_open(level=2),
                )
            assert 'level=2' in str(info.value) and 'stamped level 1' in str(info.value)

        asyncio.run(scenario())
        assert list(tmp_path.glob('esc-*')) == []

    def test_refresh_open_at_level_zero_is_refused(self):
        with pytest.raises(ValueError, match='level'):
            RefreshOpen(level=0)

    def test_refresh_open_refuses_an_unknown_field(self):
        unknown_field: dict[str, Any] = {'refresh': frozenset({'status'})}
        with pytest.raises(ValueError, match='status'):
            RefreshOpen(**unknown_field)

    def test_open_l1(self):
        policy = FilingPolicy.open_l1()
        assert (policy.dedup, policy.level) == (OpenAtLevel(), 1)

    def test_born_at_l2(self):
        assert FilingPolicy.born_at_l2().dedup == RootCause()

    def test_promoted_l2(self):
        policy = FilingPolicy.promoted_l2()
        assert policy.promotion is True
        assert policy.dedup == RootCause()
        assert policy.terminal_task is TerminalTask.FILE

    def test_folded(self):
        cfg = DedupeConfig()
        assert FilingPolicy.folded(cfg).dedup == Fingerprint(cfg)

    def test_refresh_open_rewrites_every_field(self):
        dedup = FilingPolicy.refresh_open().dedup
        assert isinstance(dedup, RefreshOpen)
        assert dedup.refresh == REFRESH_FIELDS

    def test_none(self):
        policy = FilingPolicy.none(0)
        assert (policy.dedup, policy.level) == (NoDedup(), 0)

    def test_defaults(self):
        policy = FilingPolicy(dedup=NoDedup())
        assert policy.eval_lane is EvalLaneScope.ABOVE_L0
        assert policy.terminal_task is TerminalTask.AUTO_RESOLVE
        assert policy.level == 1
        assert policy.promotion is False


# ---------------------------------------------------------------------------
# Outcomes: today's MCP response shapes
# ---------------------------------------------------------------------------


class TestToolResponses:

    def test_filed_pending_is_queued(self):
        assert Filed(id='esc-1-1', level=1, status='pending').tool_response() == {
            'id': 'esc-1-1', 'status': 'queued', 'level': 1,
        }

    def test_filed_resolved_at_filing_reports_observed_state(self):
        outcome = Filed(
            id='esc-1-1', level=0, status='resolved', resolution='swept', resolved_by='sweeper',
        )
        assert outcome.tool_response() == {
            'id': 'esc-1-1', 'status': 'resolved', 'resolution': 'swept',
            'resolved_by': 'sweeper', 'level': 0,
        }

    def test_folded_is_dedup_skipped(self):
        assert Folded(parent_id='esc-1-1', child_id='esc-1-2', level=0).tool_response() == {
            'id': 'esc-1-1', 'status': 'dedup_skipped', 'parent_id': 'esc-1-1',
            'child_id': 'esc-1-2', 'level': 0,
        }

    def test_contained(self):
        outcome = Contained(
            id='esc-1-1', reason='eval worktree', level=1, status='resolved',
            resolution='contained', resolved_by='escalation-eval-lane-containment',
        )
        response = outcome.tool_response()
        assert response == {
            'id': 'esc-1-1', 'status': 'resolved', 'resolution': 'contained',
            'resolved_by': 'escalation-eval-lane-containment', 'level': 1,
        }

    def test_auto_resolved(self):
        outcome = AutoResolved(
            id='esc-1-1', task_status='done', level=0, status='resolved',
            resolution='task already done', resolved_by='escalation-mcp-pre-submit-check',
        )
        assert outcome.tool_response() == {
            'id': 'esc-1-1', 'status': 'resolved', 'resolution': 'task already done',
            'resolved_by': 'escalation-mcp-pre-submit-check', 'level': 0,
        }

    def test_noted_to_file(self):
        outcome = NotedToFile(id='esc-1-1', level=0, status='resolved', resolution_class='note-to-file')
        assert outcome.tool_response() == {
            'id': 'esc-1-1', 'status': 'resolved', 'resolution_class': 'note-to-file', 'level': 0,
        }

    def test_unpersisted(self):
        assert Unpersisted(id='esc-1-1', persist_check='absent', level=1).tool_response() == {
            'id': 'esc-1-1', 'status': 'accepted_unpersisted', 'persist_check': 'absent', 'level': 1,
        }

    def test_suppressed(self):
        assert Suppressed(open_id='esc-1-1', level=1).tool_response() == {
            'id': 'esc-1-1', 'status': 'suppressed', 'level': 1,
        }

    def test_refreshed(self):
        assert Refreshed(id='esc-1-1', level=1).tool_response() == {
            'id': 'esc-1-1', 'status': 'refreshed', 'level': 1,
        }


_WROTE_OWN_RECORD: list[FilingOutcome] = [
    Filed(id='esc-1-1', level=0, status='pending'),
    Unpersisted(id='esc-1-1', persist_check='absent', level=1),
    Contained(
        id='esc-1-1', reason='eval worktree', level=1, status='resolved',
        resolution='contained', resolved_by='escalation-eval-lane-containment',
    ),
    AutoResolved(
        id='esc-1-1', task_status='done', level=0, status='resolved',
        resolution='task already done', resolved_by='escalation-mcp-pre-submit-check',
    ),
    NotedToFile(id='esc-1-1', level=0, status='resolved', resolution_class='note-to-file'),
]
_WROTE_NO_RECORD: list[FilingOutcome] = [
    Folded(parent_id='esc-1-0', child_id='esc-1-1', level=0),
    Suppressed(open_id='esc-1-0', level=1),
    Refreshed(id='esc-1-0', level=1),
]


class TestWrittenId:
    """The one home of "which outcomes wrote a record of their own"."""

    @pytest.mark.parametrize('outcome', _WROTE_OWN_RECORD, ids=lambda o: type(o).__name__)
    def test_an_outcome_that_wrote_its_own_record_names_it(self, outcome: FilingOutcome):
        assert written_id(outcome) == 'esc-1-1'
        assert expect_written(outcome, 'a test filing') == 'esc-1-1'

    @pytest.mark.parametrize('outcome', _WROTE_NO_RECORD, ids=lambda o: type(o).__name__)
    def test_an_outcome_naming_another_record_names_none(self, outcome: FilingOutcome):
        assert written_id(outcome) is None
        with pytest.raises(UnexpectedFilingOutcome, match='a test filing returned'):
            expect_written(outcome, 'a test filing')


# ---------------------------------------------------------------------------
# The filer's write core (C2 step 9), on real queues
# ---------------------------------------------------------------------------

#: Every draft field at a distinct non-default value.  The fact payloads are
#: opaque to the queue (TypedDicts, unvalidated on disk), so any dict will do.
#: note_to_file stays False: True is the note-to-file pipeline branch, which
#: never writes a pending record.
_FULL_DRAFT: dict[str, Any] = {
    'subject': TaskSubject('4242'),
    'agent_role': 'implementer-x',
    'severity': 'info',
    'category': 'design_concern',
    'summary': 'full summary',
    'detail': 'full detail',
    'suggested_action': 'expand_scope',
    'worktree': '/tmp/wt-4242',
    'workflow_state': 'executing',
    'filing_claimant_run_id': 'run-4242',
    'dedupe_fingerprint': 'fp-4242',
    'root_cause': 'the root cause',
    'options': ('A: one', 'B: two'),
    'members': ('esc-1-1', 'esc-1-2'),
    'evidence': ({'observation': 'red', 'measured_at': 'HEAD=abc', 'ref': 'rerun#1'},),
    'project_id': 'dark_factory',
    'train_state': {'id': 't-1', 'order': 1, 'parked_members': ['7'], 'failing_member': '4242'},
    'index_health': {'kind': 'index', 'n': 1},
    'delivered_check_owner': {'owner': '77'},
    'verify_failure': {'unit': 'u1'},
    'citation_sha': 'abc123',
    'review_due': {'due': 'soon'},
    'review_due_withheld': 'withheld because',
    'target_task_id': '77',
    'pin_declared_by': ('gate-a',),
    'pin_declared_reason': 'gate reason',
    'cancel_children': ({'id': '8', 'status': 'pending'},),
    'ewa_rate_trip': {'rate': 0.5},
    'park_stop_trip': {'parks': 3},
    'retry_cap_trip': {'retries': 9},
    'task_meta_gc_failure': {'path': '/x'},
    'note_to_file': False,
    'id_namespace': 'ns-4242',
    'filing_site': FilingSite.DONE_STEP_COMMIT_ORPHAN,
    'failure_signature': 'sig-4242',
    # With severity 'info' no downgrade happens, so the draft's own
    # declaration is what reaches the record.
    'original_severity': 'critical',
    'hypothesis': 'a guess',
    # Non-default channels (S2 ε, C6), so both are proven to reach the record.
    'filed_via': 'unidentified',
    'resolved_via': 'identified',
}

_REQUIRED_ONLY: dict[str, Any] = {
    'subject': TaskSubject('4242'),
    'agent_role': 'implementer',
    'severity': 'blocking',
    'category': 'task_failure',
    'summary': 'minimal',
}


def _as_record_value(value: object) -> object:
    """A draft value as the persisted record carries it: tuples as lists, mappings as dicts."""
    if isinstance(value, tuple):
        return [_as_record_value(v) for v in value]
    if isinstance(value, dict):
        return {k: _as_record_value(v) for k, v in value.items()}
    return value


def _draft_field_names() -> list[str]:
    return [f.name for f in dataclasses.fields(EscalationDraft)]


#: Draft fields the filer reads to build the record, rather than record fields.
_FILER_INPUTS = ('subject', 'id_namespace', 'reserved_id')


class TestFilerWriteCore:

    def test_every_draft_field_reaches_the_record(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        policy = FilingPolicy.none(0)
        outcome = EscalationFiler(queue).file_blocking(EscalationDraft(**_FULL_DRAFT), policy)
        assert isinstance(outcome, Filed)
        assert outcome.id.startswith('esc-ns-4242-')
        record = queue.get(outcome.id)
        assert record is not None
        assert record.task_id == '4242'
        assert record.level == policy.level == outcome.level
        for name in _draft_field_names():
            if name in _FILER_INPUTS:
                continue
            assert getattr(record, name) == _as_record_value(_FULL_DRAFT[name]), name

    @pytest.mark.defect('followup:15607:af26d3c40d7ef639')
    def test_nested_values_under_an_evidence_entrys_extra_keys_reach_the_record(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        cited = {'measured_at': '2026-12-30T00:00:00+00:00', 'ref': 'plan-deviation-census'}
        evidence = (
            {'observation': 'deviations by kind', **cited, 'kind_counts': {'descoped': 3}},
            {'observation': 'busiest tasks', **cited, 'top_task_ids': [{'task_id': '7', 'count': 2}]},
        )
        outcome = EscalationFiler(queue).file_blocking(
            _draft(**_REQUIRED_ONLY, evidence=evidence), FilingPolicy.none(0),
        )
        assert isinstance(outcome, Filed)
        record = queue.get(outcome.id)
        assert record is not None
        assert record.evidence == list(evidence)

    def test_without_id_namespace_the_id_is_minted_from_the_task_id(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        outcome = EscalationFiler(queue).file_blocking(
            EscalationDraft(**_REQUIRED_ONLY), FilingPolicy.none(1),
        )
        assert isinstance(outcome, Filed)
        assert outcome.id.startswith('esc-4242-')

    def test_an_all_defaults_draft_gives_escalation_defaults(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        outcome = EscalationFiler(queue).file_blocking(
            EscalationDraft(**_REQUIRED_ONLY), FilingPolicy.none(0),
        )
        record = queue.get(outcome.id if isinstance(outcome, Filed) else '')
        assert record is not None
        default = Escalation(
            id='esc-4242-0', task_id='4242', agent_role='implementer', severity='blocking',
            category='task_failure', summary='minimal',
        )
        escalation_fields = {f.name for f in dataclasses.fields(Escalation)}
        for name in _draft_field_names():
            if name in _FILER_INPUTS:
                continue
            assert name in escalation_fields, name
            if name == 'filed_via':
                # The one explicit exemption: the draft's default (C6, an
                # in-process filer) deliberately differs from a directly
                # constructed record's None.
                assert record.filed_via is CallerChannel.IN_PROCESS
                continue
            assert getattr(record, name) == getattr(default, name), name

    def test_file_blocking_on_a_loop_thread_is_refused(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)

        async def on_the_loop() -> None:
            filer.file_blocking(EscalationDraft(**_REQUIRED_ONLY), FilingPolicy.none(0))

        with pytest.raises(FilingOnLoopThread):
            asyncio.run(on_the_loop())
        assert list(tmp_path.glob('esc-*')) == []

    def test_file_blocking_with_lookups_is_misuse(self, tmp_path):
        async def status(task_id: str) -> str | None:
            return None

        filer = EscalationFiler(EscalationQueue(tmp_path), lookups=FilingLookups(task_status=status))
        with pytest.raises(FilingMisuse):
            filer.file_blocking(EscalationDraft(**_REQUIRED_ONLY), FilingPolicy.none(0))

    def test_a_raising_submit_is_filing_failed(self, tmp_path):
        class RaisingSubmit(EscalationQueue):
            def submit(self, escalation: Escalation) -> str:
                raise OSError('disk gone')

        with pytest.raises(FilingFailed) as info:
            EscalationFiler(RaisingSubmit(tmp_path)).file_blocking(
                EscalationDraft(**_REQUIRED_ONLY), FilingPolicy.none(0),
            )
        assert info.value.subject == '4242'
        assert info.value.category == 'task_failure'
        assert isinstance(info.value.__cause__, OSError)

    def test_an_unreadable_reread_is_unpersisted(self, tmp_path):
        class BlindGet(EscalationQueue):
            def get(self, escalation_id: str) -> Escalation | None:
                return None

        outcome = EscalationFiler(BlindGet(tmp_path)).file_blocking(
            EscalationDraft(**_REQUIRED_ONLY), FilingPolicy.none(1),
        )
        assert isinstance(outcome, Unpersisted)
        assert (outcome.persist_check, outcome.level) == ('unreadable', 1)

    def test_awaited_file_writes_the_same_record(self, tmp_path):
        blocking_queue = EscalationQueue(tmp_path / 'blocking')
        awaited_queue = EscalationQueue(tmp_path / 'awaited')
        draft = EscalationDraft(**_FULL_DRAFT)
        policy = FilingPolicy.none(1)
        blocking = EscalationFiler(blocking_queue).file_blocking(draft, policy)
        awaited = asyncio.run(EscalationFiler(awaited_queue).file(draft, policy))
        assert isinstance(blocking, Filed)
        assert isinstance(awaited, Filed)
        assert awaited.id == blocking.id
        a, b = awaited_queue.get(awaited.id), blocking_queue.get(blocking.id)
        assert a is not None and b is not None
        assert {**a.to_dict(), 'timestamp': None} == {**b.to_dict(), 'timestamp': None}

    def test_for_queue_dir_files_into_that_directory(self, tmp_path):
        queue_dir = tmp_path / 'per-project'
        outcome = EscalationFiler.for_queue_dir(queue_dir).file_blocking(
            EscalationDraft(**_REQUIRED_ONLY), FilingPolicy.none(0),
        )
        assert isinstance(outcome, Filed)
        assert (queue_dir / f'{outcome.id}.json').exists()


# ---------------------------------------------------------------------------
# Ladder steps 2-7 through file()
# ---------------------------------------------------------------------------


class _Lookups:
    """Async lookup fakes that record every call."""

    def __init__(
        self, *, status: str | None = None, claimant: str | None = None,
        status_raises: bool = False, claimant_raises: bool = False,
    ) -> None:
        self.status = status
        self.claimant = claimant
        self.status_raises = status_raises
        self.claimant_raises = claimant_raises
        self.calls: list[tuple[str, str]] = []

    async def task_status(self, task_id: str) -> str | None:
        self.calls.append(('status', task_id))
        if self.status_raises:
            raise RuntimeError('status store down')
        return self.status

    async def task_claimant(self, task_id: str) -> str | None:
        self.calls.append(('claimant', task_id))
        if self.claimant_raises:
            raise RuntimeError('claimant store down')
        return self.claimant

    def filing_lookups(self) -> FilingLookups:
        return FilingLookups(task_status=self.task_status, task_claimant=self.task_claimant)


def _filer(queue: EscalationQueue, lookups: _Lookups | None = None) -> EscalationFiler:
    return EscalationFiler(queue, lookups=None if lookups is None else lookups.filing_lookups())


class TestLadder:

    @pytest.mark.asyncio
    async def test_row2_a_non_sentinel_critical_is_downgraded(self, tmp_path, caplog):
        queue = EscalationQueue(tmp_path)
        draft = _draft(subject=TaskSubject('5'), agent_role='implementer', severity='critical')
        with caplog.at_level('WARNING', logger='escalation.filing'):
            outcome = await _filer(queue).file(draft, FilingPolicy.none(0))
        assert isinstance(outcome, Filed)
        assert outcome.level == 0
        record = queue.get(outcome.id)
        assert record is not None
        assert record.severity == 'blocking'
        assert record.level == 0
        assert record.summary == draft.summary
        assert record.original_severity == 'critical'
        warnings = [r for r in caplog.records if r.name == 'escalation.filing' and r.levelname == 'WARNING']
        assert any("'implementer'" in r.getMessage() and "'5'" in r.getMessage() for r in warnings)

    @pytest.mark.asyncio
    async def test_row14_a_downgraded_filing_keeps_its_declared_facts(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        draft = _draft(
            subject=TaskSubject('5'), agent_role='implementer', severity='critical',
            summary='merge lost the link', failure_signature='sig-5',
            filing_site=FilingSite.SCOPE_DIVERGENCE, hypothesis='H: a stale lock',
        )
        outcome = await _filer(queue).file(draft, FilingPolicy.none(0))
        assert isinstance(outcome, Filed)
        record = queue.get(outcome.id)
        assert record is not None
        assert (record.severity, record.original_severity) == ('blocking', 'critical')
        assert record.summary == 'merge lost the link'
        assert record.failure_signature == 'sig-5'
        assert record.filing_site is FilingSite.SCOPE_DIVERGENCE
        assert record.hypothesis == 'H: a stale lock'

    @pytest.mark.asyncio
    async def test_a_sentinel_urgent_records_no_original_severity(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        outcome = await _filer(queue).file(
            _draft(subject=TaskSubject('5'), agent_role='orchestrator-x', severity='urgent'),
            FilingPolicy.none(1),
        )
        assert isinstance(outcome, Filed)
        record = queue.get(outcome.id)
        assert record is not None
        assert (record.severity, record.original_severity) == ('urgent', None)

    @pytest.mark.asyncio
    async def test_row3_a_sentinel_urgent_is_born_at_l2_and_never_folded(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        cat = 'infra_issue'
        parent = await _filer(queue).file(
            _draft(subject=TaskSubject('5'), category=cat, summary='watcher is down now'),
            FilingPolicy.none(1),
        )
        assert isinstance(parent, Filed)
        outcome = await _filer(queue).file(
            _draft(
                subject=TaskSubject('5'), agent_role='orchestrator-x', severity='urgent',
                category=cat, summary='watcher is down now',
            ),
            FilingPolicy.folded(DedupeConfig(infra_dedupe_categories=(cat,))),
        )
        assert isinstance(outcome, Filed)
        assert outcome.id != parent.id
        assert outcome.level == 2
        record = queue.get(outcome.id)
        assert record is not None
        assert (record.level, record.severity, record.status) == (2, 'urgent', 'pending')
        root = queue.get(parent.id)
        assert root is not None and root.dedupe_count == 0

    @pytest.mark.parametrize(('role', 'severity', 'policy'), [
        ('implementer', 'blocking', FilingPolicy.none(1)),
        ('orchestrator-x', 'critical', FilingPolicy.none(1)),
        ('implementer', 'critical', FilingPolicy.none(1)),
        ('implementer', 'blocking', FilingPolicy(dedup=NoDedup(), level=0, eval_lane=EvalLaneScope.ALL_LEVELS)),
    ], ids=['level-1', 'level-2', 'non-sentinel-critical', 'level-0-all-levels'])
    @pytest.mark.asyncio
    async def test_row4_an_eval_fixture_filing_is_contained(self, tmp_path, caplog, role, severity, policy):
        queue = EscalationQueue(tmp_path)
        notified: list[str] = []
        queue.set_notify_callback(lambda esc: notified.append(esc.id))
        lookups = _Lookups(status='done', claimant='run-1')
        with caplog.at_level('WARNING', logger='escalation.filing'):
            outcome = await _filer(queue, lookups).file(
                _draft(subject=TaskSubject('df_task_7'), agent_role=role, severity=severity), policy,
            )
        assert not [r for r in caplog.records if 'Downgraded severity' in r.getMessage()]
        assert isinstance(outcome, Contained)
        assert outcome.reason == 'fixture-task-id:df_task_7'
        record = queue.get(outcome.id)
        assert record is not None
        assert record.status == 'resolved'
        assert record.resolution_action == 'close_only'
        assert record.resolved_by == EVAL_LANE_CONTAINMENT_RESOLVER
        assert record.resolution_class == 'benign'
        assert record.severity == severity
        assert record.original_severity is None
        assert record.level == policy.level == outcome.level
        assert record.filing_claimant_run_id is None
        assert outcome.tool_response() == {
            'id': record.id, 'status': 'resolved', 'resolution': record.resolution,
            'resolved_by': EVAL_LANE_CONTAINMENT_RESOLVER, 'level': policy.level,
        }
        assert notified == []
        assert lookups.calls == []

    @pytest.mark.asyncio
    async def test_row4b_an_eval_fixture_at_level_0_is_filed_under_the_default_scope(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        outcome = await _filer(queue).file(
            _draft(subject=TaskSubject('df_task_7')), FilingPolicy.none(0),
        )
        assert isinstance(outcome, Filed)
        assert (outcome.level, outcome.status) == (0, 'pending')

    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    @pytest.mark.asyncio
    async def test_row8_a_terminal_task_is_auto_resolved(self, tmp_path, status):
        queue = EscalationQueue(tmp_path)
        lookups = _Lookups(status=status)
        outcome = await _filer(queue, lookups).file(_draft(), FilingPolicy.none(0))
        assert isinstance(outcome, AutoResolved)
        assert outcome.task_status == status
        record = queue.get(outcome.id)
        assert record is not None
        assert record.status == 'resolved'
        assert record.resolved_by == PRE_SUBMIT_CHECK_RESOLVER
        assert record.resolution_class == 'benign'
        assert record.resolution == f'auto-resolved: task already terminal (status={status})'
        assert ('status', '42') in lookups.calls

    @pytest.mark.asyncio
    async def test_row8_a_raising_status_lookup_fails_open(self, tmp_path, caplog):
        queue = EscalationQueue(tmp_path)
        with caplog.at_level('WARNING', logger='escalation.filing'):
            outcome = await _filer(queue, _Lookups(status_raises=True)).file(
                _draft(), FilingPolicy.none(0),
            )
        assert isinstance(outcome, Filed)
        assert outcome.status == 'pending'
        assert any(
            r.name == 'escalation.filing' and r.levelname == 'WARNING' and '42' in r.getMessage()
            for r in caplog.records
        )

    @pytest.mark.asyncio
    async def test_row8_terminal_file_runs_no_status_lookup(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        lookups = _Lookups(status='done')
        policy = FilingPolicy(dedup=NoDedup(), level=0, terminal_task=TerminalTask.FILE)
        outcome = await _filer(queue, lookups).file(_draft(), policy)
        assert isinstance(outcome, Filed)
        assert outcome.status == 'pending'
        assert [kind for kind, _ in lookups.calls] == ['claimant']

    @pytest.mark.parametrize(('claimant', 'stamped'), [('run-9', 'run-9'), ('  ', None), (None, None)])
    @pytest.mark.asyncio
    async def test_the_claimant_is_stamped_from_the_lookup(self, tmp_path, claimant, stamped):
        queue = EscalationQueue(tmp_path)
        outcome = await _filer(queue, _Lookups(claimant=claimant)).file(_draft(), FilingPolicy.none(0))
        assert isinstance(outcome, Filed)
        record = queue.get(outcome.id)
        assert record is not None
        assert record.filing_claimant_run_id == stamped

    @pytest.mark.asyncio
    async def test_a_raising_claimant_lookup_leaves_it_unknown(self, tmp_path, caplog):
        queue = EscalationQueue(tmp_path)
        with caplog.at_level('WARNING', logger='escalation.filing'):
            outcome = await _filer(queue, _Lookups(claimant_raises=True)).file(
                _draft(), FilingPolicy.none(0),
            )
        assert isinstance(outcome, Filed)
        record = queue.get(outcome.id)
        assert record is not None
        assert record.filing_claimant_run_id is None
        assert any(
            r.name == 'escalation.filing' and r.levelname == 'WARNING' and '42' in r.getMessage()
            for r in caplog.records
        )

    @pytest.mark.asyncio
    async def test_a_draft_claimant_is_neither_looked_up_nor_overwritten(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        lookups = _Lookups(claimant='run-other')
        outcome = await _filer(queue, lookups).file(
            _draft(filing_claimant_run_id='run-mine'), FilingPolicy.none(0),
        )
        assert isinstance(outcome, Filed)
        record = queue.get(outcome.id)
        assert record is not None
        assert record.filing_claimant_run_id == 'run-mine'
        assert ('claimant', '42') not in lookups.calls

    @pytest.mark.asyncio
    async def test_a_sentinel_subject_runs_no_lookup(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        lookups = _Lookups(status='done', claimant='run-1')
        outcome = await _filer(queue, lookups).file(
            _draft(subject=SentinelSubject(Sentinel.FM_READ_STORM)), FilingPolicy.none(1),
        )
        assert isinstance(outcome, Filed)
        assert outcome.status == 'pending'
        assert lookups.calls == []
        record = queue.get(outcome.id)
        assert record is not None
        assert record.task_id == '__fm_read_storm__'
        assert record.filing_claimant_run_id is None

    @pytest.mark.asyncio
    async def test_a_note_to_file_is_noted_archived_and_claimed(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        outcome = await _filer(queue, _Lookups(claimant='run-3')).file(
            _draft(severity='info', note_to_file=True), FilingPolicy.none(0),
        )
        assert isinstance(outcome, NotedToFile)
        assert outcome.resolution_class == 'note-to-file'
        record = queue.get(outcome.id)
        assert record is not None
        assert record.status == 'resolved'
        assert record.resolution_class == 'note-to-file'
        assert record.filing_claimant_run_id == 'run-3'
        assert not (tmp_path / f'{record.id}.json').exists()
        assert record.resolved_at is not None
        assert (archive_dir_for_date(tmp_path, record.resolved_at) / f'{record.id}.json').is_file()

    @pytest.mark.asyncio
    async def test_a_promotion_files_at_l2_with_no_downgrade_lookup_or_auto_resolve(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        lookups = _Lookups(status='done', claimant='run-1')
        outcome = await _filer(queue, lookups).file(
            _draft(agent_role='escalation-watcher-auto', severity='blocking', root_cause='watcher down'),
            FilingPolicy.promoted_l2(),
        )
        assert isinstance(outcome, Filed)
        assert outcome.level == 2
        record = queue.get(outcome.id)
        assert record is not None
        assert (record.level, record.severity, record.status) == (2, 'blocking', 'pending')
        assert record.original_severity is None
        assert record.filing_claimant_run_id is None
        assert lookups.calls == []

    @pytest.mark.asyncio
    async def test_refresh_open_resolving_to_level_0_is_refused_before_any_write(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        policy = FilingPolicy(dedup=RefreshOpen(), level=0)
        with pytest.raises(ValueError, match='RefreshOpen'):
            await _filer(queue).file(_draft(), policy)
        assert list(tmp_path.glob('esc-*')) == []


# ---------------------------------------------------------------------------
# C2 step 8: the dedup members
# ---------------------------------------------------------------------------

_FILING_CHILD = Path(__file__).parent / '_filing_child.py'
#: CPU seconds of its own one filing child may spend before the test calls it
#: hung; bounded on the child's own time, so a loaded host cannot expire it.
_CHILD_OWN_TIME_BUDGET_S = 25.0


def _race_two_children(argvs: list[list[str]]) -> list[str]:
    """Run one ``_filing_child.py`` per argv behind one start gate; return every stdout line."""
    env = os.environ.copy()
    procs = [
        subprocess.Popen(
            args, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True,
        )
        for args in argvs
    ]
    lines: list[str] = []
    try:
        # The start gate: release the children only once all are ready,
        # so start-up skew cannot serialise their filings.
        for proc in procs:
            assert proc.stdout is not None
            assert proc.stdout.readline().strip() == 'ready'
        for proc in procs:
            assert proc.stdin is not None
            proc.stdin.write('go\n')
            proc.stdin.flush()  # left open: communicate() below closes it
        for proc in procs:
            wait_on_own_time(
                proc.pid, lambda proc=proc: exited_unreaped(proc.pid),
                budget=_CHILD_OWN_TIME_BUDGET_S,
            )
        for proc in procs:
            out, err = proc.communicate()
            assert proc.returncode == 0, err
            lines.extend(out.splitlines())
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    return lines
_STORM = SentinelSubject(Sentinel.FM_READ_STORM)


def _sentinel_draft(**overrides) -> EscalationDraft:
    return _draft(**{'subject': _STORM, 'agent_role': 'orchestrator-x', **overrides})


def _pending(queue: EscalationQueue, task_id: str, level: int | None = None) -> list[Escalation]:
    return queue.get_by_task(task_id, status='pending', level=level)


def _seed(queue: EscalationQueue, *, task_id: str, level: int, **fields) -> Escalation:
    esc = Escalation(**{
        'id': queue.make_id(task_id), 'task_id': task_id, 'agent_role': 'orchestrator-x',
        'severity': 'blocking', 'category': 'task_failure', 'summary': 'seeded', 'level': level,
        **fields,
    })
    queue.submit(esc)
    return esc


class TestOpenAtLevel:

    @pytest.mark.asyncio
    async def test_row7_two_concurrent_filings_give_one_record(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)
        outcomes = await asyncio.gather(
            filer.file(_sentinel_draft(), FilingPolicy.open_l1()),
            filer.file(_sentinel_draft(), FilingPolicy.open_l1()),
        )
        filed = [o for o in outcomes if isinstance(o, Filed)]
        suppressed = [o for o in outcomes if isinstance(o, Suppressed)]
        assert (len(filed), len(suppressed)) == (1, 1)
        assert suppressed[0].open_id == filed[0].id
        assert [e.id for e in _pending(queue, _STORM.task_id, 1)] == [filed[0].id]

    def test_row7_two_processes_give_one_record(self, tmp_path):
        queue_dir = tmp_path / 'queue'
        EscalationQueue(queue_dir)
        count = 20
        prefix = Sentinel.PROGRESS_STALL
        args = [sys.executable, str(_FILING_CHILD), str(queue_dir), prefix.value, str(count)]
        lines = _race_two_children([args, args])
        assert len(lines) == 2 * count
        outcomes: dict[str, list[str]] = {}
        for line in lines:
            qualifier, outcome = line.split()
            outcomes.setdefault(qualifier, []).append(outcome)
        assert set(outcomes) == {str(i) for i in range(count)}
        queue = EscalationQueue(queue_dir)
        for qualifier, seen in outcomes.items():
            assert sorted(seen) == ['Filed', 'Suppressed'], (qualifier, seen)
            subject = SentinelSubject(prefix, qualifier)
            assert len(_pending(queue, subject.task_id)) == 1, qualifier

    def test_row10b_two_processes_promote_one_root_cause_to_one_l2(self, tmp_path):
        """Two interpreters promote each root cause under different subjects: one L2 per cause."""
        queue_dir = tmp_path / 'queue'
        EscalationQueue(queue_dir)
        count = 20
        lines = _race_two_children([
            [sys.executable, str(_FILING_CHILD), str(queue_dir), tag, str(count), 'promoted_l2']
            for tag in ('a-', 'b-')
        ])
        assert len(lines) == 2 * count
        outcomes: dict[str, list[tuple[str, str]]] = {}
        for line in lines:
            index, outcome, level = line.split()
            outcomes.setdefault(index, []).append((outcome, level))
        assert set(outcomes) == {str(i) for i in range(count)}
        queue = EscalationQueue(queue_dir)
        pending_l2 = [e for e in queue.get_pending() if e.level == 2]
        for index, seen in outcomes.items():
            assert sorted(seen) == [('Filed', '2'), ('Suppressed', '2')], (index, seen)
            holders = [e for e in pending_l2 if e.root_cause == f'cause {index}']
            assert len(holders) == 1, (index, [e.id for e in holders])

    @pytest.mark.asyncio
    async def test_the_stamped_level_is_matched_by_default(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        l1 = _seed(queue, task_id=_STORM.task_id, level=1)
        filer = EscalationFiler(queue)
        first = await filer.file(_sentinel_draft(severity='critical'), FilingPolicy.open_l1())
        assert isinstance(first, Filed)
        assert first.level == 2
        assert first.id != l1.id
        second = await filer.file(_sentinel_draft(severity='critical'), FilingPolicy.open_l1())
        assert second == Suppressed(open_id=first.id, level=2)

    @pytest.mark.asyncio
    async def test_any_level_is_suppressed_by_a_record_at_any_level(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        l0 = _seed(queue, task_id=_STORM.task_id, level=0)
        policy = FilingPolicy(dedup=OpenAtLevel(any_level=True), level=1)
        outcome = await EscalationFiler(queue).file(_sentinel_draft(), policy)
        assert isinstance(outcome, Suppressed)
        assert outcome.open_id == l0.id

    @pytest.mark.parametrize(('seed', 'policy', 'draft'), [
        ({'category': 'design_concern'}, FilingPolicy.open_l1(category=EscalationCategory('task_failure')), {}),
        ({'agent_role': 'orchestrator-other'}, FilingPolicy.open_l1(agent_role='orchestrator-x'), {}),
        ({'dedupe_fingerprint': 'fp-old'}, FilingPolicy.open_l1(same_fingerprint=True),
         {'dedupe_fingerprint': 'fp-new'}),
    ], ids=['category', 'agent_role', 'same_fingerprint'])
    @pytest.mark.asyncio
    async def test_each_filter_lets_a_non_matching_filing_through(self, tmp_path, seed, policy, draft):
        queue = EscalationQueue(tmp_path)
        seeded = _seed(queue, task_id=_STORM.task_id, level=1, **seed)
        outcome = await EscalationFiler(queue).file(_sentinel_draft(**draft), policy)
        assert isinstance(outcome, Filed)
        assert outcome.id != seeded.id

    @pytest.mark.asyncio
    async def test_a_matching_filter_suppresses(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        seeded = _seed(queue, task_id=_STORM.task_id, level=1, dedupe_fingerprint='fp-1')
        outcome = await EscalationFiler(queue).file(
            _sentinel_draft(dedupe_fingerprint='fp-1'), FilingPolicy.open_l1(same_fingerprint=True),
        )
        assert outcome == Suppressed(open_id=seeded.id, level=1)


class TestFingerprint:

    _CFG = DedupeConfig(infra_dedupe_categories=('infra_issue',))

    def _infra(self, task_id: str = '5') -> EscalationDraft:
        return _draft(subject=TaskSubject(task_id), category='infra_issue', summary='watcher is down now')

    @pytest.mark.asyncio
    async def test_a_same_key_filing_folds_into_its_pending_parent(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)
        parent = await filer.file(self._infra(), FilingPolicy.folded(self._CFG))
        assert isinstance(parent, Filed)
        child = await filer.file(self._infra('6'), FilingPolicy.folded(self._CFG))
        assert isinstance(child, Folded)
        assert child.parent_id == parent.id
        assert child.level == 1
        root = queue.get(parent.id)
        assert root is not None
        assert root.dedupe_count == 1
        assert root.dedupe_children[-1] == child.child_id
        assert queue.get(child.child_id) is None
        assert child.tool_response()['status'] == 'dedup_skipped'

    @pytest.mark.asyncio
    async def test_after_the_parent_is_resolved_a_new_record_is_filed(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)
        parent = await filer.file(self._infra(), FilingPolicy.folded(self._CFG))
        assert isinstance(parent, Filed)
        queue.resolve(parent.id, 'fixed')
        again = await filer.file(self._infra(), FilingPolicy.folded(self._CFG))
        assert isinstance(again, Filed)
        assert again.id != parent.id


class TestRootCause:

    def _l2(self, subject: Subject, root_cause: str) -> EscalationDraft:
        return _draft(subject=subject, agent_role='orchestrator-x', severity='critical', root_cause=root_cause)

    @pytest.mark.asyncio
    async def test_a_canonically_equal_pending_l2_suppresses(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        seeded = _seed(
            queue, task_id='7', level=2, severity='critical', root_cause='Watcher-Down.',
        )
        outcome = await EscalationFiler(queue).file(
            self._l2(TaskSubject('8'), 'watcher down'), FilingPolicy.born_at_l2(),
        )
        assert outcome == Suppressed(open_id=seeded.id, level=2)

    @pytest.mark.asyncio
    async def test_two_concurrent_filings_of_one_new_cause_under_different_subjects(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)
        outcomes = await asyncio.gather(
            filer.file(self._l2(TaskSubject('8'), 'Watcher down'), FilingPolicy.born_at_l2()),
            filer.file(self._l2(TaskSubject('9'), 'watcher-down!'), FilingPolicy.born_at_l2()),
        )
        filed = [o for o in outcomes if isinstance(o, Filed)]
        suppressed = [o for o in outcomes if isinstance(o, Suppressed)]
        assert (len(filed), len(suppressed)) == (1, 1)
        assert suppressed[0].open_id == filed[0].id


class TestRefreshOpen:

    @pytest.mark.asyncio
    async def test_row9b_refresh_then_file_afresh_after_resolve(self, tmp_path, monkeypatch):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)
        first = await filer.file(_sentinel_draft(summary='s1', detail='d1'), FilingPolicy.refresh_open())
        assert isinstance(first, Filed)
        before = queue.get(first.id)
        assert before is not None

        submits: list[str] = []
        real_submit = EscalationQueue.submit

        def recording_submit(self: EscalationQueue, escalation: Escalation) -> str:
            submits.append(escalation.id)
            return real_submit(self, escalation)

        monkeypatch.setattr(EscalationQueue, 'submit', recording_submit)
        second = await filer.file(_sentinel_draft(summary='s2', detail='d2'), FilingPolicy.refresh_open())
        assert second == Refreshed(id=first.id, level=1)
        assert submits == []
        after = queue.get(first.id)
        assert after is not None
        assert (after.dedupe_count, after.summary, after.detail) == (1, 's2', 'd2')
        assert after.timestamp != before.timestamp
        unchanged = {'summary', 'detail', 'timestamp', 'dedupe_count'}
        assert {k: v for k, v in after.to_dict().items() if k not in unchanged} == {
            k: v for k, v in before.to_dict().items() if k not in unchanged
        }

        queue.resolve(first.id, 'handled')
        third = await filer.file(_sentinel_draft(summary='s3'), FilingPolicy.refresh_open())
        assert isinstance(third, Filed)
        assert third.id != first.id
        assert submits == [third.id]

    @pytest.mark.asyncio
    async def test_a_level_1_refresh_does_not_touch_a_pending_level_2(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        l2 = _seed(queue, task_id=_STORM.task_id, level=2, severity='critical')
        outcome = await EscalationFiler(queue).file(_sentinel_draft(), FilingPolicy.refresh_open())
        assert isinstance(outcome, Filed)
        assert outcome.level == 1
        untouched = queue.get(l2.id)
        assert untouched is not None and untouched.dedupe_count == 0


# ---------------------------------------------------------------------------
# Row 5 (INV-8) and the loop-context entries
# ---------------------------------------------------------------------------

#: A safety bound on a cross-thread handshake, so a broken filer fails the test
#: instead of hanging it; the handshake itself is the assertion, not this bound.
_HANDSHAKE_BOUND_S = 60.0
#: drain()'s bound where every scheduled filing is expected to finish.
_DRAIN_BOUND_S = 60.0


class _ThreadProbeQueue(EscalationQueue):
    """A real queue that records the thread of each probed public call."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.threads: dict[str, list[int]] = {}

    def _record(self, method: str) -> None:
        self.threads.setdefault(method, []).append(threading.get_ident())

    def get_by_task(self, *args: Any, **kwargs: Any) -> list[Escalation]:
        self._record('get_by_task')
        return super().get_by_task(*args, **kwargs)

    def get_pending(self) -> list[Escalation]:
        self._record('get_pending')
        return super().get_pending()

    def make_id(self, task_id: str) -> str:
        self._record('make_id')
        return super().make_id(task_id)

    def submit(self, escalation: Escalation) -> str:
        self._record('submit')
        return super().submit(escalation)

    def get(self, escalation_id: str) -> Escalation | None:
        self._record('get')
        return super().get(escalation_id)

    def resolve(self, *args: Any, **kwargs: Any) -> Escalation | None:
        self._record('resolve')
        return super().resolve(*args, **kwargs)


class _GatedSubmitQueue(EscalationQueue):
    """A real queue whose submit announces itself, then blocks until *gate* is set."""

    def __init__(self, *args: Any, gate: threading.Event, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.gate = gate
        self.on_entered: Any = None

    def submit(self, escalation: Escalation) -> str:
        if self.on_entered is not None:
            self.on_entered()
        assert self.gate.wait(_HANDSHAKE_BOUND_S), 'the gate was never released'
        return super().submit(escalation)


class _RaisingSubmitQueue(EscalationQueue):
    def submit(self, escalation: Escalation) -> str:
        raise OSError('disk gone')


class TestLoopContext:

    @pytest.mark.asyncio
    async def test_row5_every_queue_call_runs_off_the_loop(self, tmp_path):
        loop_thread = threading.get_ident()
        queue = _ThreadProbeQueue(tmp_path)
        callback_threads: list[int] = []
        queue.set_notify_callback(
            lambda esc: callback_threads.append(threading.get_ident()),
            deliver_on=asyncio.get_running_loop(),
        )
        filer = EscalationFiler(queue)
        assert isinstance(await filer.file(_sentinel_draft(), FilingPolicy.open_l1()), Filed)
        # get_pending is read by the Fingerprint fold's parent scan, not by OpenAtLevel.
        infra = _draft(category='infra_issue', summary='watcher is down now')
        await filer.file(infra, FilingPolicy.folded(DedupeConfig()))
        for _ in range(100):
            if callback_threads:
                break
            await asyncio.sleep(0)
        for method in ('get_by_task', 'get_pending', 'make_id', 'submit', 'get'):
            threads = queue.threads.get(method, [])
            assert threads, f'{method} was never called'
            assert loop_thread not in threads, f'{method} ran on the loop thread'
        assert callback_threads
        assert set(callback_threads) == {loop_thread}

    @pytest.mark.asyncio
    async def test_row5_the_loop_keeps_running_while_the_write_blocks(self, tmp_path):
        loop = asyncio.get_running_loop()
        gate = threading.Event()
        entered = asyncio.Event()
        queue = _GatedSubmitQueue(tmp_path, gate=gate)
        queue.on_entered = lambda: loop.call_soon_threadsafe(entered.set)

        async def release_once_the_write_is_blocked() -> None:
            await entered.wait()
            gate.set()

        releaser = asyncio.create_task(release_once_the_write_is_blocked())
        outcome = await EscalationFiler(queue).file(_draft(), FilingPolicy.none(0))
        await releaser
        assert isinstance(outcome, Filed)

    @pytest.mark.asyncio
    async def test_file_soon_schedules_and_drain_awaits(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)

        def sync_caller() -> None:
            assert filer.file_soon(_draft(), FilingPolicy.none(0)) is None

        sync_caller()
        assert queue.get_by_task('42') == []
        assert await filer.drain(_DRAIN_BOUND_S) == 0
        assert len(queue.get_by_task('42', status='pending')) == 1

    @pytest.mark.asyncio
    async def test_file_soon_logs_a_failed_write_and_never_raises(self, tmp_path, caplog):
        filer = EscalationFiler(_RaisingSubmitQueue(tmp_path))
        with caplog.at_level('ERROR', logger='escalation.filing'):
            filer.file_soon(_draft(agent_role='implementer-z'), FilingPolicy.none(0))
            assert await filer.drain(_DRAIN_BOUND_S) == 0
        errors = [r for r in caplog.records if r.name == 'escalation.filing' and r.levelname == 'ERROR']
        assert len(errors) == 1
        message = errors[0].getMessage()
        assert "'42'" in message and 'task_failure' in message and "'implementer-z'" in message

    @pytest.mark.asyncio
    async def test_a_cancelled_file_soon_is_logged_not_dropped_silently(self, tmp_path, caplog):
        entered = asyncio.Event()
        never = asyncio.Event()

        async def gated_status(task_id: str) -> str | None:
            entered.set()
            await never.wait()
            return None

        filer = EscalationFiler(EscalationQueue(tmp_path), lookups=FilingLookups(task_status=gated_status))
        with caplog.at_level('WARNING', logger='escalation.filing'):
            filer.file_soon(_draft(agent_role='implementer-z'), FilingPolicy.none(0))
            await entered.wait()
            (task,) = filer._scheduled
            task.cancel()
            assert await filer.drain(_DRAIN_BOUND_S) == 0
        warnings = [
            r for r in caplog.records
            if r.name == 'escalation.filing' and r.levelname == 'WARNING' and 'cancelled' in r.getMessage()
        ]
        assert len(warnings) == 1
        message = warnings[0].getMessage()
        assert "'42'" in message and 'task_failure' in message and "'implementer-z'" in message
        assert 'may or may not have been written' in message
        assert list(tmp_path.glob('esc-*.json')) == []

    def test_file_soon_without_a_running_loop_is_misuse(self, tmp_path):
        with pytest.raises(FilingMisuse):
            EscalationFiler(EscalationQueue(tmp_path)).file_soon(_draft(), FilingPolicy.none(0))
        assert list(tmp_path.glob('esc-*.json')) == []

    def test_file_soon_refuses_invalid_input_synchronously(self, tmp_path):
        async def scenario() -> None:
            filer = EscalationFiler(EscalationQueue(tmp_path))
            with pytest.raises(ValueError, match='RefreshOpen'):
                filer.file_soon(_draft(), FilingPolicy(dedup=RefreshOpen(), level=0))
            assert await filer.drain(_DRAIN_BOUND_S) == 0

        asyncio.run(scenario())

    @pytest.mark.timing(reason="drain's timeout is the behaviour under test: it reports a filing still running")
    @pytest.mark.asyncio
    async def test_drain_counts_a_filing_still_running(self, tmp_path):
        gate = threading.Event()
        filer = EscalationFiler(_GatedSubmitQueue(tmp_path, gate=gate))
        filer.file_soon(_draft(), FilingPolicy.none(0))
        try:
            assert await filer.drain(0.05) == 1
        finally:
            gate.set()
        assert await filer.drain(_DRAIN_BOUND_S) == 0

    @pytest.mark.asyncio
    async def test_resolve_filed_resolves_this_filings_record_off_the_loop(self, tmp_path):
        queue = _ThreadProbeQueue(tmp_path)
        filer = EscalationFiler(queue)
        outcome = await filer.file(_draft(), FilingPolicy.none(0))
        assert isinstance(outcome, Filed)
        resolved = await filer.resolve_filed(
            outcome, 'moot', resolution_class='benign', resolved_by='the-caller',
        )
        assert resolved is True
        record = queue.get(outcome.id)
        assert record is not None
        assert (record.status, record.resolution, record.resolved_by, record.resolution_class) == (
            'resolved', 'moot', 'the-caller', 'benign',
        )
        assert queue.threads['resolve']
        assert threading.get_ident() not in queue.threads['resolve']

    @pytest.mark.asyncio
    async def test_resolve_filed_leaves_other_outcomes_alone(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)
        cfg = DedupeConfig()
        infra = _draft(category='infra_issue', summary='watcher is down now')
        parent = await filer.file(infra, FilingPolicy.folded(cfg))
        folded = await filer.file(infra, FilingPolicy.folded(cfg))
        open_l1 = await filer.file(_sentinel_draft(), FilingPolicy.open_l1())
        suppressed = await filer.file(_sentinel_draft(), FilingPolicy.open_l1())
        assert isinstance(parent, Filed) and isinstance(open_l1, Filed)
        assert isinstance(folded, Folded) and isinstance(suppressed, Suppressed)
        for outcome in (folded, suppressed):
            assert await filer.resolve_filed(
                outcome, 'moot', resolution_class='benign', resolved_by='the-caller',
            ) is False
        for esc_id in (parent.id, open_l1.id):
            record = queue.get(esc_id)
            assert record is not None and record.status == 'pending'


# ---------------------------------------------------------------------------
# Reserved ids: a record whose content names its own id
# ---------------------------------------------------------------------------


class TestReservedId:

    @pytest.mark.asyncio
    async def test_a_reserved_id_is_the_records_id_and_is_never_reused(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)

        reserved = await filer.reserve_id(TaskSubject('4242'))
        outcome = await filer.file(_draft(**_REQUIRED_ONLY, reserved_id=reserved), FilingPolicy.none(1))
        later = await filer.file(_draft(**_REQUIRED_ONLY), FilingPolicy.none(1))

        assert reserved == ReservedId(id='esc-4242-1', key='4242', queue_dir=tmp_path)
        assert isinstance(outcome, Filed)
        assert outcome.id == reserved.id
        record = queue.get(reserved.id)
        assert record is not None and record.task_id == '4242'
        assert isinstance(later, Filed)
        assert later.id == 'esc-4242-2'

    @pytest.mark.asyncio
    async def test_a_reservation_is_keyed_like_the_drafts_id_namespace(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)

        namespaced = await filer.reserve_id(TaskSubject('4242'), id_namespace='ns-4242')
        outcome = await filer.file(
            _draft(**_REQUIRED_ONLY, id_namespace='ns-4242', reserved_id=namespaced), FilingPolicy.none(1),
        )
        assert isinstance(outcome, Filed)
        assert outcome.id == namespaced.id
        assert namespaced.id.startswith('esc-ns-4242-')

        by_task = await filer.reserve_id(TaskSubject('4242'))
        with pytest.raises(ValueError) as info:
            await filer.file(
                _draft(**_REQUIRED_ONLY, id_namespace='ns-4242', reserved_id=by_task), FilingPolicy.none(1),
            )
        assert "'4242'" in str(info.value) and "'ns-4242'" in str(info.value)
        assert queue.get(by_task.id) is None

    @pytest.mark.asyncio
    async def test_a_reservation_from_another_queue_is_refused(self, tmp_path):
        here, there = tmp_path / 'here', tmp_path / 'there'
        foreign = await EscalationFiler(EscalationQueue(there)).reserve_id(TaskSubject('4242'))
        queue = EscalationQueue(here)

        with pytest.raises(ValueError) as info:
            await EscalationFiler(queue).file(
                _draft(**_REQUIRED_ONLY, reserved_id=foreign), FilingPolicy.none(1),
            )

        assert str(here) in str(info.value) and str(there) in str(info.value)
        assert queue.get_by_task('4242') == []

    @pytest.mark.asyncio
    async def test_a_reserved_id_already_filed_is_not_overwritten(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)
        reserved = await filer.reserve_id(TaskSubject('4242'))
        draft = _draft(**_REQUIRED_ONLY, reserved_id=reserved)
        first = await filer.file(draft, FilingPolicy.none(1))
        assert isinstance(first, Filed)
        path = tmp_path / f'{reserved.id}.json'
        before = path.read_bytes()

        with pytest.raises(FilingFailed) as info:
            await filer.file(draft, FilingPolicy.none(1))

        assert reserved.id in str(info.value.__cause__)
        assert path.read_bytes() == before

    @pytest.mark.asyncio
    async def test_a_suppressed_filing_leaves_the_reservation_unwritten(self, tmp_path):
        queue = EscalationQueue(tmp_path)
        filer = EscalationFiler(queue)
        open_record = await filer.file(_draft(**_REQUIRED_ONLY), FilingPolicy.none(1))
        assert isinstance(open_record, Filed)
        reserved = await filer.reserve_id(TaskSubject('4242'))

        outcome = await filer.file(
            _draft(**_REQUIRED_ONLY, reserved_id=reserved),
            FilingPolicy(dedup=OpenAtLevel(any_level=True)),
        )

        assert outcome == Suppressed(open_id=open_record.id, level=1)
        assert queue.get(reserved.id) is None
