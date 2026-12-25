"""Pin how a test merge lane gets its verify: it is injected, never rebound (task 5777).

No autouse fixture rebinds the verify a lane on the production verifier
(``orchestrator/src/orchestrator/merge_lane/worker.py::PRODUCTION_VERIFIER``)
runs, so such a lane runs the real ``orchestrator.verify.run_scoped_verification``.
A test lane that must not shell out injects a ``VerifyPort`` where it is built:
``verifier=FakeVerifier()`` on the lane, ``merge_verifier=`` on a Harness, or
``_merge_lane_fakes.py::make_lane``, whose default verifier is a passing fake.
A test that means to run the real verify builds its lane on
``PRODUCTION_VERIFIER`` and says so in its own code.
"""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _git_fixtures import seed_repo
from _merge_intake_fixtures import INTAKE_GIT
from _merge_lane_fakes import branch_merge_request, lane_scene_config, make_lane, merge_through_lane

import orchestrator.merge_lane.worker as worker
from orchestrator import verify
from orchestrator.git_ops import GitOps


def test_no_autouse_fixture_rebinds_the_lane_verify() -> None:
    binding = worker.run_scoped_verification
    assert binding is verify.run_scoped_verification, binding
    assert not isinstance(binding, AsyncMock), binding


@pytest.mark.medium
@pytest.mark.asyncio
async def test_a_lane_from_the_test_composition_root_lands_a_merge_on_its_default_verify(
    tmp_path,
) -> None:
    repo = seed_repo(tmp_path / 'repo')
    config = lane_scene_config(repo, INTAKE_GIT)
    git_ops = GitOps(INTAKE_GIT, repo)
    request = await branch_merge_request(git_ops, config, '301', filename='injected.txt')
    queue: asyncio.Queue[Any] = asyncio.Queue()

    outcome = await merge_through_lane(make_lane(git_ops, queue), queue, request)

    assert outcome.status == 'done', outcome
