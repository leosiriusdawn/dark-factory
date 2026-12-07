"""Resolved scope grants whose files the branch never touched become plan steps (task 10298)."""

from __future__ import annotations

import json
from pathlib import Path

from escalation.models import Escalation

from orchestrator.artifacts import TaskArtifacts
from orchestrator.grant_edits import (
    UnmadeGrantEdit,
    append_grant_steps,
    granted_files,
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
        for fragment in ('lib.py', 'tests/test_lib.py', 'esc-42-4', 'Add the history leg assertion to lib.py.'):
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
