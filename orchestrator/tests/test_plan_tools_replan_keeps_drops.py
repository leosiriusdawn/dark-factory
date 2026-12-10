"""A plan re-creation keeps every recorded drop the new files list does not re-declare (task 13175)."""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestrator.artifacts import TaskArtifacts
from orchestrator.mcp.plan_tools import _create_plan, _drop_plan_file

pytestmark = pytest.mark.medium

_REASON = 'Declared for a rename the final design avoided'


@pytest.fixture
def artifacts(tmp_path: Path) -> TaskArtifacts:
    artifacts = TaskArtifacts(tmp_path)
    artifacts.init('42', 'title', 'description')
    return artifacts


def _plan_with_b_dropped(artifacts: TaskArtifacts) -> None:
    _create_plan(artifacts, '42', 'title', 'analysis', ['a.py', 'b.py', 'c.py'])
    assert _drop_plan_file(artifacts, 'b.py', _REASON)['status'] == 'ok'


def test_a_re_plan_keeps_a_recorded_drop(artifacts: TaskArtifacts) -> None:
    _plan_with_b_dropped(artifacts)

    _create_plan(artifacts, '42', 'title', 're-planned', ['a.py', 'c.py'])

    assert artifacts.read_plan()['dropped_files'] == [{'path': 'b.py', 'reason': _REASON}]


def test_a_drops_provenance_keys_survive_the_re_plan_verbatim(artifacts: TaskArtifacts) -> None:
    _create_plan(artifacts, '42', 'title', 'analysis', ['a.py', 'c.py'])
    drop = {'path': 'lib.py', 'reason': 'census found no change', 'grant_step': 'grant-esc-42-4',
            'confirmed_by_step': 'step-15'}
    plan = artifacts.read_plan()
    plan['dropped_files'] = [drop]
    artifacts.write_plan(plan)

    _create_plan(artifacts, '42', 'title', 're-planned', ['a.py', 'c.py'])

    assert artifacts.read_plan()['dropped_files'] == [drop]


def test_a_re_declared_path_forgets_its_drop(artifacts: TaskArtifacts) -> None:
    _plan_with_b_dropped(artifacts)

    _create_plan(artifacts, '42', 'title', 're-planned', ['a.py', 'b.py'])

    plan = artifacts.read_plan()
    assert plan['files'] == ['a.py', 'b.py']
    assert plan['dropped_files'] == []


def test_a_first_plan_records_no_drops(artifacts: TaskArtifacts) -> None:
    _create_plan(artifacts, '42', 'title', 'analysis', ['a.py'])

    assert artifacts.read_plan()['dropped_files'] == []
