"""The fixtures a ``TaskWorkflow._invoke`` probe runs on: a real repo, its GitOps, one assignment.

A probe builds the workflow with ``_workflow_helpers._make_transcript_workflow``
and patches ``invoke_with_cap_retry`` to act as the agent would. A uniquely
named module rather than ``conftest.py``, for the reason
``_merge_phase_fixtures.py`` gives. A consumer imports all three fixtures by
redundant alias (``from _invoke_probe_fixtures import git_repo as git_repo``),
because pytest resolves a fixture's dependencies only from the requesting
module's namespace.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _workflow_helpers import _init_transcript_repo, _make_git_ops

from orchestrator.git_ops import GitOps
from orchestrator.scheduler import TaskAssignment

TASK_ID = '42'


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'repo'
    repo.mkdir()
    _init_transcript_repo(repo)
    return repo


@pytest.fixture
def git_ops(git_repo: Path) -> GitOps:
    return _make_git_ops(git_repo)


@pytest.fixture
def task_assignment() -> TaskAssignment:
    return TaskAssignment(
        task_id=TASK_ID,
        task={
            'id': TASK_ID,
            'title': 'X',
            'description': 'Y',
            'status': 'pending',
            'metadata': {'files': ['lib']},
            'dependencies': [],
        },
        modules=['lib'],
    )
