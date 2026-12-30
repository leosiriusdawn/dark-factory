"""Resolved scope grants whose files the branch never touched become plan steps (task 10298)."""

from __future__ import annotations

import json
from pathlib import Path

from escalation.models import Escalation

from orchestrator.artifacts import TaskArtifacts
from orchestrator.grant_edits import (
    CLOSE_UNCHANGED_TOOL,
    GrantClosure,
    GrantClosureRefused,
    ScopeGrants,
    UnmadeGrantEdit,
    append_grant_steps,
    close_grant_step,
    grant_closure,
    granted_files,
    scope_grants,
    unmade_grant_edits,
)


def _record(
    seq: int,
    *,
    granted: list[str],
    status: str = 'resolved',
    resolution: str | None = 'grant it',
    resolved_at: str | None = '2026-11-14T21:38:13+00:00',
) -> Escalation:
    return Escalation(
        id=f'esc-42-{seq}',
        task_id='42',
        agent_role='steward',
        severity='blocking',
        category='scope_violation',
        summary=f'record {seq}',
        status=status,
        resolution=resolution,
        resolved_at=resolved_at,
        granted_files=granted,
    )


def _artifacts_with_done_plan(tmp_path: Path) -> TaskArtifacts:
    artifacts = TaskArtifacts(tmp_path)
    artifacts.init('42', 'title', 'description')
    artifacts.write_plan({
        'task_id': '42',
        'title': 'title',
        'files': ['a.py', 'b.py', 'lib.py'],
        'steps': [
            {'id': 'step-1', 'type': 'test', 'description': 'red', 'status': 'done', 'commit': 'aaa'},
            {'id': 'step-2', 'type': 'impl', 'description': 'green', 'status': 'done', 'commit': 'bbb'},
        ],
        '_finalized_at': '2026-11-14T10:00:00+00:00',
        '_confirmed_by': 'architect',
    })
    artifacts.stamp_plan_provenance('sess')
    return artifacts


def _plan_on_disk(artifacts: TaskArtifacts) -> dict:
    return json.loads(artifacts.artifact_path('plan.json').read_text())


class TestGrantedFiles:
    def test_unions_resolved_records_in_order_without_duplicates(self) -> None:
        records = [
            _record(1, granted=['a.py', 'b.py']),
            _record(2, granted=['x.py'], status='pending'),
            _record(3, granted=['y.py'], status='dismissed'),
            _record(4, granted=['b.py', 'c.py']),
        ]

        assert granted_files(records) == ['a.py', 'b.py', 'c.py']

    def test_no_records_grant_nothing(self) -> None:
        assert granted_files([]) == []


class TestUnmadeGrantEdits:
    def test_one_edit_per_resolved_record_with_an_untouched_grant(self) -> None:
        records = [
            _record(1, granted=['a.py', 'b.py', 'c.py'], resolution='edit a and c'),
            _record(2, granted=['d.py'], status='pending'),
        ]

        edits = unmade_grant_edits(records, untouched=['c.py', 'a.py', 'd.py'])

        assert edits == (UnmadeGrantEdit(escalation_id='esc-42-1', files=('a.py', 'c.py'), resolution='edit a and c'),)

    def test_missing_resolution_text_reads_as_empty(self) -> None:
        edits = unmade_grant_edits([_record(1, granted=['a.py'], resolution=None)], untouched=['a.py'])

        assert [edit.resolution for edit in edits] == ['']

    def test_fully_touched_or_empty_grants_yield_nothing(self) -> None:
        records = [_record(1, granted=['a.py', 'b.py']), _record(2, granted=[])]

        assert unmade_grant_edits(records, untouched=['z.py']) == ()

    def test_ordered_by_resolution_time_then_id(self) -> None:
        records = [
            _record(9, granted=['a.py'], resolved_at='2026-11-15T00:00:00+00:00'),
            _record(3, granted=['b.py'], resolved_at='2026-11-14T00:00:00+00:00'),
            _record(2, granted=['c.py'], resolved_at='2026-11-15T00:00:00+00:00'),
        ]

        edits = unmade_grant_edits(records, untouched=['a.py', 'b.py', 'c.py'])

        assert [edit.escalation_id for edit in edits] == ['esc-42-3', 'esc-42-2', 'esc-42-9']


class TestUnmadeGrantEditStep:
    def test_step_id_names_the_granting_escalation(self) -> None:
        edit = UnmadeGrantEdit(escalation_id='esc-42-4', files=('lib.py',), resolution='r')

        assert edit.step_id == 'grant-esc-42-4'

    def test_as_step_is_a_pending_impl_step_carrying_the_grant(self) -> None:
        edit = UnmadeGrantEdit(
            escalation_id='esc-42-4',
            files=('lib.py', 'tests/test_lib.py'),
            resolution='Add the history leg assertion to lib.py.',
        )

        step = edit.as_step()

        assert {key: step[key] for key in ('id', 'type', 'status', 'commit', 'files', 'escalation_id')} == {
            'id': 'grant-esc-42-4',
            'type': 'impl',
            'status': 'pending',
            'commit': None,
            'files': ['lib.py', 'tests/test_lib.py'],
            'escalation_id': 'esc-42-4',
        }
        for fragment in (
            'lib.py',
            'tests/test_lib.py',
            'esc-42-4',
            'Add the history leg assertion to lib.py.',
            CLOSE_UNCHANGED_TOOL,
        ):
            assert fragment in step['description']


class TestAppendGrantSteps:
    def test_appends_one_pending_step_and_keeps_the_rest_of_the_plan(self, tmp_path: Path) -> None:
        artifacts = _artifacts_with_done_plan(tmp_path)
        before = _plan_on_disk(artifacts)
        edit = UnmadeGrantEdit(escalation_id='esc-42-4', files=('lib.py',), resolution='edit lib.py')

        added = append_grant_steps(artifacts, [edit])

        after = _plan_on_disk(artifacts)
        assert added == ('grant-esc-42-4',)
        assert after['steps'] == [*before['steps'], edit.as_step()]
        for key in ('files', '_finalized_at', '_session_id', '_created_at'):
            assert after[key] == before[key], key
        assert [step['id'] for step in artifacts.get_pending_steps()] == ['grant-esc-42-4']

    def test_a_grant_step_lands_before_the_pending_rider_steps(self, tmp_path: Path) -> None:
        artifacts = _artifacts_with_done_plan(tmp_path)
        before = [step['id'] for step in _plan_on_disk(artifacts)['steps']]
        plan = artifacts.read_plan()
        plan['steps'].append({
            'id': 'rider-1', 'type': 'impl', 'description': 'd', 'status': 'pending', 'commit': None, 'rider_id': 8601,
        })
        artifacts.write_plan(plan)
        edits = [
            UnmadeGrantEdit(escalation_id=f'esc-42-{seq}', files=('lib.py',), resolution='edit lib.py') for seq in (4, 5)
        ]

        assert append_grant_steps(artifacts, edits) == ('grant-esc-42-4', 'grant-esc-42-5')

        assert [step['id'] for step in _plan_on_disk(artifacts)['steps']] == [
            *before, 'grant-esc-42-4', 'grant-esc-42-5', 'rider-1',
        ]

    def test_an_existing_grant_step_is_never_appended_again(self, tmp_path: Path) -> None:
        artifacts = _artifacts_with_done_plan(tmp_path)
        edit = UnmadeGrantEdit(escalation_id='esc-42-4', files=('lib.py',), resolution='edit lib.py')
        append_grant_steps(artifacts, [edit])
        artifacts.update_step_status(edit.step_id, 'done', 'ccc')
        steps_before = _plan_on_disk(artifacts)['steps']

        added = append_grant_steps(artifacts, [edit])

        assert added == ()
        assert _plan_on_disk(artifacts)['steps'] == steps_before

    def test_a_prerequisite_holding_the_grant_step_id_blocks_the_append(self, tmp_path: Path) -> None:
        artifacts = _artifacts_with_done_plan(tmp_path)
        edit = UnmadeGrantEdit(escalation_id='esc-42-4', files=('lib.py',), resolution='edit lib.py')
        plan = artifacts.read_plan()
        plan['prerequisites'] = [{'id': edit.step_id, 'description': 'already planned', 'status': 'done'}]
        artifacts.write_plan(plan)
        before = _plan_on_disk(artifacts)

        assert append_grant_steps(artifacts, [edit]) == ()
        assert _plan_on_disk(artifacts) == before

    def test_no_plan_means_no_write(self, tmp_path: Path) -> None:
        artifacts = TaskArtifacts(tmp_path)
        artifacts.init('42', 'title', 'description')
        edit = UnmadeGrantEdit(escalation_id='esc-42-4', files=('lib.py',), resolution='edit lib.py')

        assert append_grant_steps(artifacts, [edit]) == ()
        assert not artifacts.artifact_path('plan.json').exists()


_GRANT = UnmadeGrantEdit(escalation_id='esc-42-4', files=('lib.py',), resolution='r')


def _closure_plan(*, grant: UnmadeGrantEdit = _GRANT, files: list[str] | None = None) -> dict:
    return {
        'files': ['a.py', 'b.py', 'lib.py'] if files is None else files,
        'prerequisites': [],
        'steps': [
            {'id': 'step-15', 'type': 'impl', 'description': 'census', 'status': 'done', 'commit': 'c15'},
            {'id': 'step-16', 'type': 'impl', 'description': 'later', 'status': 'pending', 'commit': None},
            grant.as_step(),
        ],
    }


def _refusal(plan: dict, **overrides: str) -> str:
    arguments = {'step_id': 'grant-esc-42-4', 'confirmed_by_step': 'step-15', 'reason': 'census found no change'}
    arguments.update(overrides)
    try:
        grant_closure(plan, **arguments)
    except GrantClosureRefused as refused:
        return str(refused)
    raise AssertionError(f'grant_closure accepted {arguments}')


class TestGrantClosure:
    def test_closes_a_pending_grant_step_at_the_confirming_steps_commit(self) -> None:
        closure = grant_closure(
            _closure_plan(), step_id='grant-esc-42-4', confirmed_by_step='step-15', reason='census found no change'
        )

        assert closure == GrantClosure(
            step_id='grant-esc-42-4', confirmed_by_step='step-15', commit='c15', files=('lib.py',)
        )

    def test_drops_only_grant_files_the_plan_still_declares_in_grant_order(self) -> None:
        grant = UnmadeGrantEdit(escalation_id='esc-42-4', files=('lib.py', 'gone.py', 'a.py'), resolution='r')

        closure = grant_closure(
            _closure_plan(grant=grant), step_id='grant-esc-42-4', confirmed_by_step='step-15', reason='why'
        )

        assert closure.files == ('lib.py', 'a.py')

    def test_a_grant_whose_files_are_all_already_undeclared_still_closes(self) -> None:
        closure = grant_closure(
            _closure_plan(files=['a.py', 'b.py']), step_id='grant-esc-42-4', confirmed_by_step='step-15', reason='why'
        )

        assert closure.files == ()

    def test_a_done_prerequisite_may_confirm(self) -> None:
        plan = _closure_plan()
        plan['prerequisites'] = [{'id': 'pre-1', 'description': 'census', 'status': 'done', 'commit': 'p1'}]

        closure = grant_closure(plan, step_id='grant-esc-42-4', confirmed_by_step='pre-1', reason='why')

        assert closure.commit == 'p1'

    def test_a_blank_reason_is_refused(self) -> None:
        assert 'reason' in _refusal(_closure_plan(), reason='   ')

    def test_closing_marks_only_the_grant_step_done_at_the_closure_commit(self) -> None:
        plan = _closure_plan()
        closure = grant_closure(plan, step_id='grant-esc-42-4', confirmed_by_step='step-15', reason='why')

        close_grant_step(plan, closure)

        assert [(step['id'], step['status'], step['commit']) for step in plan['steps']] == [
            ('step-15', 'done', 'c15'),
            ('step-16', 'pending', None),
            ('grant-esc-42-4', 'done', 'c15'),
        ]

    def test_an_unknown_step_is_refused(self) -> None:
        assert 'grant-esc-42-9' in _refusal(_closure_plan(), step_id='grant-esc-42-9')

    def test_a_step_that_is_not_a_grant_step_is_refused(self) -> None:
        message = _refusal(_closure_plan(), step_id='step-16')

        assert 'step-16' in message
        assert 'grant step' in message

    def test_a_grant_prefixed_step_without_an_escalation_is_refused(self) -> None:
        plan = _closure_plan()
        plan['steps'].append({'id': 'grant-handmade', 'type': 'impl', 'status': 'pending', 'commit': None})

        message = _refusal(plan, step_id='grant-handmade')

        assert 'grant-handmade' in message
        assert 'grant step' in message

    def test_a_grant_step_already_done_is_refused(self) -> None:
        plan = _closure_plan()
        plan['steps'][-1].update(status='done', commit='c99')

        message = _refusal(plan)

        assert 'grant-esc-42-4' in message
        assert 'pending' in message

    def test_an_unknown_confirming_step_is_refused(self) -> None:
        assert 'step-99' in _refusal(_closure_plan(), confirmed_by_step='step-99')

    def test_a_pending_confirming_step_is_refused(self) -> None:
        message = _refusal(_closure_plan(), confirmed_by_step='step-16')

        assert 'step-16' in message
        assert 'done' in message

    def test_a_confirming_step_without_a_commit_is_refused(self) -> None:
        plan = _closure_plan()
        plan['steps'][0]['commit'] = None

        message = _refusal(plan)

        assert 'step-15' in message
        assert 'commit' in message

    def test_a_grant_step_cannot_confirm_a_grant_step(self) -> None:
        plan = _closure_plan()
        other = UnmadeGrantEdit(escalation_id='esc-42-2', files=('b.py',), resolution='r').as_step()
        other.update(status='done', commit='c2')
        plan['steps'].append(other)

        message = _refusal(plan, confirmed_by_step='grant-esc-42-2')

        assert 'grant-esc-42-2' in message
        assert 'grant step' in message


class TestScopeGrants:
    def test_granted_is_the_ordered_union_over_resolved_records_only(self) -> None:
        records = [
            _record(1, granted=['b.py', 'a.py']),
            _record(2, granted=['p.py'], status='pending', resolution=None, resolved_at=None),
            _record(3, granted=['a.py', 'c.py']),
        ]

        grants = scope_grants(records, resolving=frozenset())

        assert grants.granted == ('b.py', 'a.py', 'c.py')
        assert grants.regranted == ()

    def test_regranted_is_the_union_over_the_resolving_records(self) -> None:
        records = [_record(1, granted=['b.py']), _record(2, granted=['c.py', 'd.py']), _record(3, granted=['d.py'])]

        assert scope_grants(records, resolving={'esc-42-2', 'esc-42-3'}).regranted == ('c.py', 'd.py')

    def test_a_pending_resolving_record_regrants_nothing(self) -> None:
        records = [_record(1, granted=['b.py'], status='pending', resolution=None, resolved_at=None)]

        assert scope_grants(records, resolving={'esc-42-1'}) == ScopeGrants(granted=(), regranted=())

    def test_to_fold_skips_declared_and_historically_dropped_paths_but_folds_a_regrant(self) -> None:
        plan = {
            'files': ['a.py'],
            'dropped_files': [{'path': 'b.py', 'reason': 'no change'}, {'path': 'd.py', 'reason': 'no change'}],
        }
        records = [_record(1, granted=['a.py', 'b.py', 'c.py']), _record(2, granted=['d.py'])]

        assert scope_grants(records, resolving={'esc-42-2'}).to_fold(plan) == ['c.py', 'd.py']

    def test_a_plan_without_drops_folds_every_undeclared_grant(self) -> None:
        grants = ScopeGrants(granted=('b.py', 'a.py'), regranted=())

        assert grants.to_fold({'files': ['a.py']}) == ['b.py']

    def test_malformed_drop_records_are_ignored(self) -> None:
        plan = {'files': [], 'dropped_files': ['b.py', {'reason': 'pathless'}, {'path': 7}, {'path': 'c.py'}]}

        assert ScopeGrants(granted=('b.py', 'c.py'), regranted=()).to_fold(plan) == ['b.py']

    def test_a_non_list_dropped_files_is_ignored(self) -> None:
        grants = ScopeGrants(granted=('b.py',), regranted=())

        assert grants.to_fold({'files': [], 'dropped_files': 'b.py'}) == ['b.py']
