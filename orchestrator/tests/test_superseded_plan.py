"""A replan ruling retires the plan it supersedes into the task-root archive (task 7708).

``archive_superseded_plan`` moves plan.json aside, never deleting and never
overwriting; ``render_superseded_plan_section`` is the reference-only view the
fresh architect is briefed with.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from orchestrator.artifacts import Plan, TaskArtifacts
from orchestrator.escalation_rulings import Ruling
from orchestrator.superseded_plan import (
    SupersededPlan,
    archive_superseded_plan,
    render_superseded_plan_section,
)

_AT = datetime(2026, 12, 23, 9, 8, 7, tzinfo=UTC)
_PLAN = {
    'task_id': '42',
    'title': 'T',
    'analysis': 'the old approach',
    'files': ['src/pkg/old_approach.py', 'tests/test_old_approach.py'],
    'prerequisites': [],
    'steps': [
        {
            'id': 'step-1', 'type': 'test', 'status': 'done', 'commit': 'abc123',
            'description': 'RED: pin the old wrapper\nmore detail the section leaves out',
        },
        {
            'id': 'step-2', 'type': 'impl', 'status': 'pending',
            'description': 'GREEN: keep the solver wrap',
        },
    ],
}
_RULING = Ruling(
    escalation_id='esc-42-3', level=2,
    summary='drop the solver\nwrap entirely',
    resolution='DROP the wrap; plan fresh', resolved_at='2026-12-23T09:00:00+00:00',
    resolved_by='interactive', resolution_action='restart', replan=True,
)


@pytest.fixture()
def artifacts(tmp_path: Path) -> TaskArtifacts:
    worktree = tmp_path / 'worktrees' / '_lane-0'
    worktree.mkdir(parents=True)
    ta = TaskArtifacts.for_task(worktree, '42')
    ta.init('42', 'T', 'd')
    ta.write_plan(json.loads(json.dumps(_PLAN)))
    ta.ensure_lane_symlinks()
    return ta


def _archived(artifacts: TaskArtifacts) -> SupersededPlan:
    superseded = archive_superseded_plan(artifacts, _RULING, at=_AT)
    assert superseded is not None
    return superseded


class TestArchiveSupersededPlan:
    def test_moves_plan_json_into_the_task_root_archive(self, artifacts):
        plan_path = artifacts.artifact_path('plan.json')
        before = plan_path.read_bytes()

        superseded = _archived(artifacts)

        archived = superseded.archived_as
        assert archived.parent == artifacts.task_root / 'superseded-plans'
        assert archived.read_bytes() == before
        assert not plan_path.exists()

    def test_the_archive_name_carries_the_ruling_id_and_a_compact_utc_stamp(self, artifacts):
        superseded = _archived(artifacts)

        assert superseded.archived_as.name == 'plan.esc-42-3.20261223T090807Z.json'

    def test_carries_the_ruling_and_the_archived_plan(self, artifacts):
        superseded = _archived(artifacts)

        assert superseded.ruling == _RULING
        assert superseded.plan == Plan.from_json(json.loads(superseded.archived_as.read_text()))
        assert [step['id'] for step in superseded.plan.steps] == ['step-1', 'step-2']

    def test_no_plan_returns_none_and_creates_nothing(self, tmp_path):
        worktree = tmp_path / 'worktrees' / '_lane-1'
        worktree.mkdir(parents=True)
        bare = TaskArtifacts.for_task(worktree, '43')
        bare.init('43', 'T', 'd')

        assert archive_superseded_plan(bare, _RULING, at=_AT) is None
        assert not (bare.task_root / 'superseded-plans').exists()

    def test_never_overwrites_an_existing_archive(self, artifacts):
        target = artifacts.task_root / 'superseded-plans' / 'plan.esc-42-3.20261223T090807Z.json'
        target.parent.mkdir(parents=True)
        target.write_text('{"earlier": true}')
        plan_path = artifacts.artifact_path('plan.json')
        before = plan_path.read_bytes()

        with pytest.raises(FileExistsError):
            archive_superseded_plan(artifacts, _RULING, at=_AT)

        assert target.read_text() == '{"earlier": true}'
        assert plan_path.read_bytes() == before


class TestRenderSupersededPlanSection:
    def test_none_renders_nothing(self):
        assert render_superseded_plan_section(None) == ''

    def test_names_the_ruling_the_archive_and_every_plan_file(self, artifacts):
        superseded = _archived(artifacts)

        section = render_superseded_plan_section(superseded)

        assert section.startswith('## Superseded Plan (reference only)')
        assert 'esc-42-3' in section
        assert 'drop the solver wrap entirely' in section
        assert superseded.archived_as.name in section
        for path in _PLAN['files']:
            assert path in section

    def test_lists_every_step_with_the_first_line_of_its_description(self, artifacts):
        section = render_superseded_plan_section(_archived(artifacts))

        assert '`step-1` test done: RED: pin the old wrapper' in section
        assert '`step-2` impl pending: GREEN: keep the solver wrap' in section
        assert 'more detail the section leaves out' not in section

    def test_says_the_plan_is_reference_only_and_not_to_be_restored(self, artifacts):
        section = render_superseded_plan_section(_archived(artifacts)).lower()

        assert 'reference only' in section
        assert 'wholesale' in section
