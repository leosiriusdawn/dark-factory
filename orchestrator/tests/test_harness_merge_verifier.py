"""The Harness builds its own merge lane on the verifier its constructor is handed.

``Harness(..., merge_verifier=...)`` is the composition root's seam for the
lane's verify. Production passes nothing and keeps the production verifier.
Driven over the merge-lane harness's real Scheduler, merge journal, git
repository and merge worker.

This file imports no ``orchestrator.merge_lane`` or ``orchestrator.git_ops``
module: it reads harness privates, which the merge-lane ratchet
(``scripts/merge_lane_metrics.py``) would count against any lane-importing file.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _merge_lane_fakes import FakeVerifier, fails
from _park_test_helpers import make_task
from _startup_harness import (
    journal_merge_request,
    merged_outcome,
    recovered_from_journal,
    rejoin_scene,
)

pytestmark = pytest.mark.medium

_TID = '40'


@pytest.mark.asyncio
async def test_the_harness_lane_verifies_through_the_injected_verifier(tmp_path: Path) -> None:
    verifier = FakeVerifier(default=fails(category='test_failure', summary='injected red'))
    scene = await rejoin_scene(
        tmp_path, [make_task(_TID, 'medium', [f'{_TID}.txt'], status='in-progress')],
        merge_verifier=verifier,
    )
    h = scene.harness
    main_before = await h.git_ops.get_main_sha()
    await journal_merge_request(h, _TID)
    [request] = await recovered_from_journal(h)

    outcome = await merged_outcome(h, request.result, label=f'task {_TID} merge outcome')

    assert (outcome.status, outcome.failure_category) == ('blocked', 'test_failure'), outcome
    assert 'injected red' in outcome.reason
    assert await h.git_ops.get_main_sha() == main_before
    assert verifier.verified == [_TID]
