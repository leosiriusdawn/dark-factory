"""TaskRootArtifacts reads a task's TASK root and refuses every LANE-rooted access (task 12181)."""

from __future__ import annotations

import pytest

from orchestrator.artifacts import ARTIFACT_ROOTS, ArtifactRoot, TaskArtifacts, TaskRootArtifacts

pytestmark = pytest.mark.medium


def test_a_task_rooted_artifact_is_read_from_the_task_root_whatever_lane_wrote_it(tmp_path):
    TaskArtifacts.task_root_for(tmp_path, '42').mkdir(parents=True)
    record = {'suggestion': {'description': 'd'}, 'raised_at': 'abc123'}
    TaskArtifacts.for_task(tmp_path / 'lane-1', '42').append_deferred_suggestions([record])

    assert TaskRootArtifacts.of(tmp_path, '42').read_deferred_suggestions() == [record]


@pytest.mark.parametrize('key', sorted(k for k, root in ARTIFACT_ROOTS.items() if root is ArtifactRoot.LANE))
def test_a_lane_rooted_artifact_is_refused(tmp_path, key):
    with pytest.raises(LookupError, match=key):
        TaskRootArtifacts.of(tmp_path, '42').artifact_path(key)


def test_the_lane_root_and_lane_links_are_refused(tmp_path):
    artifacts = TaskRootArtifacts.of(tmp_path, '42')

    with pytest.raises(LookupError):
        _ = artifacts.lane_root
    with pytest.raises(LookupError):
        artifacts.ensure_lane_symlinks()
    with pytest.raises(LookupError):
        artifacts.init('42', 'title', 'description')
