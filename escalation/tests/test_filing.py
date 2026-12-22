"""escalation/filing.py: the one escalation filing entry point (S1 α).

The value layer (subjects, drafts, policies, outcomes) is tested without I/O;
the filer's pipeline is tested against real queues under ``tmp_path``.
"""

from __future__ import annotations

import asyncio
import dataclasses
from typing import Any

import pytest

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
    FilingPolicy,
    Fingerprint,
    Folded,
    NoDedup,
    NotedToFile,
    OpenAtLevel,
    Refreshed,
    RefreshOpen,
    RootCause,
    SentinelSubject,
    Suppressed,
    TaskSubject,
    TerminalTask,
    Unpersisted,
    subject_for,
)
from escalation.models import Escalation, Sentinel, TrainState, UnknownEscalationValue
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
        assert draft.train_state['parked_members'] == ['1', '2']
        assert draft.evidence[0]['ref'] == 'r'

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
            if name in ('subject', 'id_namespace'):
                continue
            assert getattr(record, name) == _as_record_value(_FULL_DRAFT[name]), name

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
            if name in ('subject', 'id_namespace'):
                continue
            assert name in escalation_fields, name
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
