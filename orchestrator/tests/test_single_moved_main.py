"""A main that moves under a single branch's verify: the rebased head is gated, then lands.

Task 6269.  The single-branch equivalents of test_train_moved_main.py.  Each
scenario drives one ``MergeRequest`` through the production lane over a real
git repo, and moves main from inside the merge verify or the CAS advance,
which is where a direct commit or a queued landing really moves it.  The
gate's decision is read from its public rows: ``merge_reverify_gate`` and
the ``merge_attempt`` rows.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from _merge_lane_fakes import make_merge_request
from _moved_main_scene import (
    ContendedAdvance,
    MovedMainRepo,
    Mover,
    VerifyCall,
    VerifyDouble,
    commit,
    disjoint_drift,
    events,
    files_at,
    main_sha,
    parents_of,
    queue_landed,
    rewrite_shared_line,
    run_through_lane,
    seed_moved_main_repo,
    shared_drift,
    shared_lines_at,
)
from _recording_event_store import _RecordingEventStore

from orchestrator.git_ops import AdvanceOutcome
from orchestrator.merge_lane import MergeLane, MergeOutcome, MergeRequest

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_TASK = 'mm-single'
_BRANCH_FILE = 'single.txt'
_BRANCH_LINE_2 = 'shared line 2, edited by the branch'


async def _single_request(seeded: MovedMainRepo) -> MergeRequest:
    """The branch adds its own file and edits shared.txt line 2."""
    worktree = (await seeded.git_ops.create_worktree(_TASK)).path
    (worktree / _BRANCH_FILE).write_text(f'{_TASK}\n')
    rewrite_shared_line(worktree, 2, _BRANCH_LINE_2)
    commit(worktree, f'{_TASK}: own work', _BRANCH_FILE, 'shared.txt')
    return make_merge_request(
        _TASK, f'{seeded.config.git.branch_prefix}{_TASK}', worktree, seeded.config,
    )


def _attempts(store: _RecordingEventStore, outcome: str) -> list[dict[str, Any]]:
    return [data for data in events(store, 'merge_attempt') if data['outcome'] == outcome]


def _attempt_numbers(store: _RecordingEventStore, outcome: str) -> list[int]:
    return [row['attempt'] for row in _attempts(store, outcome)]


async def _merge(
    seeded: MovedMainRepo, verify: VerifyDouble, store: _RecordingEventStore,
) -> MergeOutcome:
    return await run_through_lane(seeded.git_ops, await _single_request(seeded), verify, store)


def _branch_and_drift_on_main(repo: Path, drift: str) -> None:
    assert _BRANCH_FILE in files_at(repo, 'main')
    landed_shared = shared_lines_at(repo, 'main')
    assert landed_shared[1] == _BRANCH_LINE_2
    assert landed_shared[17] == shared_lines_at(repo, drift)[17]


# ─── (A) main unmoved: the happy path is pinned ─────────────────────────────


async def test_unmoved_main_verifies_once_and_lands_the_merge_commit(tmp_path: Path) -> None:
    seeded = seed_moved_main_repo(tmp_path)
    verify = VerifyDouble(seeded.repo)
    store = _RecordingEventStore()
    pre_merge_main = main_sha(seeded.repo)

    outcome = await _merge(seeded, verify, store)

    assert outcome.status == 'done', outcome
    assert len(verify.calls) == 1
    landed = main_sha(seeded.repo)
    assert parents_of(seeded.repo, landed)[0] == pre_merge_main
    assert _BRANCH_FILE in files_at(seeded.repo, 'main')
    assert not _attempts(store, 'cas_retry')
    assert not _attempts(store, 'gate_retry')


@pytest.mark.parametrize(
    ('mover', 'contended_advances'),
    [pytest.param(None, 0, id='unmoved'), pytest.param(disjoint_drift, 1, id='rebased-once')],
)
async def test_only_an_advance_after_a_spent_retry_is_logged_at_info(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
    mover: Mover | None, contended_advances: int,
) -> None:
    """The INFO advance line marks contention, so the first, uncontended advance is silent."""
    seeded = seed_moved_main_repo(tmp_path)
    verify = VerifyDouble(seeded.repo, mover=mover)
    caplog.set_level(logging.INFO, logger='orchestrator.merge_lane')

    outcome = await _merge(seeded, verify, _RecordingEventStore())

    assert outcome.status == 'done', outcome
    advances = [r for r in caplog.records if 'advancing main to' in r.getMessage()]
    assert len(advances) == contended_advances


# ─── (B) a direct commit lands during the verify ────────────────────────────


async def test_direct_commit_during_verify_reverifies_the_rebased_head_and_lands(
    tmp_path: Path,
) -> None:
    seeded = seed_moved_main_repo(tmp_path)
    verify = VerifyDouble(seeded.repo, mover=disjoint_drift)
    store = _RecordingEventStore()

    outcome = await _merge(seeded, verify, store)

    assert outcome.status == 'done', outcome
    assert len(verify.calls) == 2
    [drift] = verify.drifts
    landed = main_sha(seeded.repo)
    assert verify.calls[1] == VerifyCall(head=landed, main=drift)
    assert {'unrelated.txt', _BRANCH_FILE} <= files_at(seeded.repo, 'main')
    assert len(_attempts(store, 'gate_retry')) == 1


# ─── (J) after a lost CAS, the gate's delta starts at the verified base ─────


async def test_rebase_after_a_lost_cas_is_gated_against_the_verified_base_not_the_reread_main(
    tmp_path: Path,
) -> None:
    """A queue-landed overlap that won the CAS sits below the re-read main, not above it.

    advance_main reports ``rebased_from`` as the main it was handed, which
    after a lost CAS is the re-read main itself, so a delta measured from it
    is empty and the overlap would land unverified (task 6232).
    """
    seeded = seed_moved_main_repo(tmp_path, merge_verify_breadth='scoped')
    verify = VerifyDouble(seeded.repo)
    store = _RecordingEventStore()
    drifts: list[str] = []
    real_advance_main = seeded.git_ops.advance_main

    async def overlap_wins_the_first_cas(*args: Any, **kwargs: Any) -> AdvanceOutcome:
        if not drifts:
            drifts.append(queue_landed(shared_drift)(seeded.repo))
            return AdvanceOutcome('cas_failed')
        return await real_advance_main(*args, **kwargs)

    with patch.object(seeded.git_ops, 'advance_main', new=overlap_wins_the_first_cas):
        outcome = await _merge(seeded, verify, store)

    assert outcome.status == 'done', outcome
    [gate] = events(store, 'merge_reverify_gate')
    assert (gate['reason'], gate['overlap'], gate['reverify']) == ('overlap', ['shared.txt'], True)
    assert len(verify.calls) == 2
    [overlap] = drifts
    _branch_and_drift_on_main(seeded.repo, overlap)
    assert len(_attempts(store, 'cas_retry')) == 1
    assert len(_attempts(store, 'gate_retry')) == 1


# ─── (C/D/E) the _disjoint_skip_blockers matrix, for a single branch ────────


@pytest.mark.parametrize(
    ('mover', 'breadth', 'expected_verifies', 'expected_reason'),
    [
        pytest.param(
            queue_landed(disjoint_drift), 'scoped', 1, 'disjoint',
            id='C-disjoint-queue-landed',
        ),
        pytest.param(
            queue_landed(disjoint_drift), 'full', 2, 'disjoint_untrusted',
            id='D-disjoint-whole-tree-gate',
        ),
        pytest.param(
            queue_landed(shared_drift), 'scoped', 2, 'overlap',
            id='E-drift-on-the-branchs-file',
        ),
    ],
)
async def test_moved_main_costs_a_reverify_only_when_disjointness_cannot_be_trusted(
    tmp_path: Path, mover: Mover, breadth: str, expected_verifies: int, expected_reason: str,
) -> None:
    seeded = seed_moved_main_repo(tmp_path, merge_verify_breadth=breadth)
    verify = VerifyDouble(seeded.repo, mover=mover)
    store = _RecordingEventStore()

    outcome = await _merge(seeded, verify, store)

    assert outcome.status == 'done', outcome
    assert len(verify.calls) == expected_verifies
    [gate] = events(store, 'merge_reverify_gate')
    assert (gate['reason'], gate['reverify']) == (expected_reason, expected_verifies == 2)
    [drift] = verify.drifts
    _branch_and_drift_on_main(seeded.repo, drift)


# ─── One budget: lost CASes and rebases spend the same retries ──────────────


async def test_lost_cases_and_rebases_spend_one_budget(tmp_path: Path) -> None:
    """Three lost CASes and two cleared rebases spend the budget; the third rebase exhausts it."""
    seeded = seed_moved_main_repo(tmp_path, merge_verify_breadth='scoped')
    verify = VerifyDouble(seeded.repo)
    store = _RecordingEventStore()
    contended = ContendedAdvance(seeded.repo, seeded.git_ops.advance_main, lost=3, rebased=3)

    with patch.object(seeded.git_ops, 'advance_main', new=contended):
        outcome = await _merge(seeded, verify, store)

    assert outcome.status == 'blocked', outcome
    assert 'CAS retry limit exhausted' in outcome.reason, outcome.reason
    assert _attempt_numbers(store, 'cas_retry') == [1, 2, 3]
    assert _attempt_numbers(store, 'gate_retry') == [4, 5]
    assert _attempt_numbers(store, 'cas_exhausted') == [MergeLane.MAX_CAS_RETRIES + 1]
    assert _BRANCH_FILE not in files_at(seeded.repo, 'main')


# ─── One budget across a dispatch-time re-merge ───


async def test_a_head_remerged_at_dispatch_keeps_the_budget_it_spent(tmp_path: Path) -> None:
    """Main moves inside every verify and again before each rebased head dispatches.

    Each rebased head is therefore re-merged at its dispatch, and the request's
    one CAS budget must still end it rather than restart with every re-merge.
    """
    seeded = seed_moved_main_repo(tmp_path)
    cap = MergeLane.MAX_CAS_RETRIES
    verify = VerifyDouble(seeded.repo, mover=disjoint_drift, move_on=range(1, cap + 3))
    store = _RecordingEventStore()
    real_advance_main = seeded.git_ops.advance_main

    async def main_moves_before_the_head_dispatches(*args: Any, **kwargs: Any) -> AdvanceOutcome:
        advanced = await real_advance_main(*args, **kwargs)
        if advanced.result == 'rebased_pending_reverify':
            disjoint_drift(seeded.repo)
        return advanced

    with patch.object(seeded.git_ops, 'advance_main', new=main_moves_before_the_head_dispatches):
        outcome = await _merge(seeded, verify, store)

    assert outcome.status == 'blocked', outcome
    assert 'CAS retry limit exhausted' in outcome.reason, outcome.reason
    assert len(verify.calls) == cap + 1
    assert _attempt_numbers(store, 'cas_exhausted') == [cap + 1]
    assert [d['reason'] for d in events(store, 'speculative_discard')] == ['main_advanced'] * cap
    assert _BRANCH_FILE not in files_at(seeded.repo, 'main')
