"""The post-merge equivalence gate's verdicts, driven over real git (task 6413).

Pins what the gate tells a human when a landing diverges from the branch: the
blocked reason, its rename-suppression proof and the ``merge_attempt`` row it
leaves.  Every test drives ``_finalize_advanced_merge`` over a real repository,
a real :class:`GitOps` and a real task worktree.  Faults are injected only
through a ``git`` shim placed first on PATH.
"""
from __future__ import annotations

import logging
import time
from pathlib import Path

import pytest
from _git_faults import fail_git_argv
from _git_fixtures import seed_repo
from _merge_gate_drives import (
    BASE_MODULE,
    MAIN_MODULE,
    TASK_ID,
    commit,
    finalize_landing,
    land_relocation,
    land_task_dropping_its_work,
    land_task_linearly,
    landing_request,
    unmeasured_rows,
)
from _merge_lane_fakes import lane_scene_config
from _reverify_gate_fixtures import git

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.gates import (
    POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX,
)
from orchestrator.merge_lane.types import MergeOutcome, OutcomeKind

pytestmark = pytest.mark.medium

GATES_LOGGER = 'orchestrator.merge_lane'


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


@pytest.fixture
def git_ops(git_config: GitConfig, repo: Path) -> GitOps:
    return GitOps(git_config, repo)


@pytest.fixture
def lane_config(repo: Path, git_config: GitConfig) -> OrchestratorConfig:
    return lane_scene_config(repo, git_config)


@pytest.fixture
def event_store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', run_id=f'run-{TASK_ID}')


def _blocked_reason(outcome: MergeOutcome) -> str:
    assert outcome.status == 'blocked', outcome
    assert outcome.reason is not None
    return outcome.reason


@pytest.mark.asyncio
async def test_a_failed_second_parent_probe_compares_the_task_worktree_head(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A real merge whose parents could not be read falls back to the task worktree's HEAD.

    No tip is recoverable and the landing cannot be shown to be linear, so the
    gate compares the worktree's live HEAD and still sees the dropped file.
    """
    scene = land_task_dropping_its_work(repo, tmp_path, {'feature.txt': 'branch work\n'})
    fail_git_argv(monkeypatch, tmp_path / 'bin', f'rev-list --parents -n 1 {scene.landed}')

    outcome = await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    reason = _blocked_reason(outcome)
    assert reason.startswith(POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX)
    assert 'feature.txt' in reason
    assert outcome.merge_sha == scene.landed


@pytest.mark.asyncio
async def test_a_linear_landing_with_no_tip_on_record_ignores_a_drifted_worktree_head(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    """A single-parent landing with no recorded tip skips the worktree-HEAD comparison, so a worktree that moved on after landing cannot block it."""
    scene = land_task_linearly(repo, tmp_path)
    assert len(git(repo, 'show', '-s', '--format=%P', scene.landed).split()) == 1
    commit(scene.worktree, {'feature.txt': 'drifted after landing\n'}, 'drift')

    outcome = await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    assert outcome.status == 'done', outcome
    assert outcome.merge_sha == scene.landed


@pytest.mark.asyncio
async def test_the_triage_hint_names_a_placeholder_when_no_tip_is_on_record(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a recorded tip the triage command names ``<branch-tip>`` for the human to fill in."""
    scene = land_task_dropping_its_work(repo, tmp_path, {'feature.txt': 'branch work\n'})
    fail_git_argv(monkeypatch, tmp_path / 'bin', f'rev-list --parents -n 1 {scene.landed}')

    outcome = await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    assert f'Triage with `git diff <branch-tip> {scene.landed[:12]} -- <path>`' in _blocked_reason(outcome)


@pytest.mark.asyncio
async def test_every_diverging_path_is_listed_comma_separated(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    """The reason lists each diverging path in git's order, separated by a comma and a space."""
    scene = land_task_dropping_its_work(
        repo, tmp_path, {'feature.txt': 'branch work\n', 'notes.txt': 'branch notes\n'},
    )

    outcome = await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    assert 'branch and main diverge in feature.txt, notes.txt. ' in _blocked_reason(outcome)


@pytest.mark.asyncio
async def test_the_triage_hint_names_the_merged_tip_and_the_landing(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    """The triage command diffs the merged branch tip against the landing, both at 12 characters."""
    scene = land_task_dropping_its_work(repo, tmp_path, {'feature.txt': 'branch work\n'})

    outcome = await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    assert (
        f'Triage with `git diff {scene.branch_tip[:12]} {scene.landed[:12]} -- <path>`'
        in _blocked_reason(outcome)
    )


def _messages(caplog: pytest.LogCaptureFixture, level: int) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.levelno == level]


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return _messages(caplog, logging.WARNING)


def _infos(caplog: pytest.LogCaptureFixture) -> list[str]:
    return _messages(caplog, logging.INFO)


@pytest.mark.asyncio
async def test_a_faithful_top_level_relocation_lands(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    """A relocation whose edit re-applies against the merged blob is not reported as diverging.

    Main edited the source too, so the proof must stage the merged blob and
    reverse-apply the branch's patch; at the top level that staging happens
    directly in the scratch directory.
    """
    scene = land_relocation(repo, tmp_path)

    outcome = await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    assert (outcome.status, outcome.merge_sha) == ('done', scene.landed)


@pytest.mark.asyncio
async def test_the_verified_relocation_is_logged_against_the_task(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The rename suppression is logged once, naming the task it belongs to."""
    scene = land_relocation(repo, tmp_path)

    with caplog.at_level(logging.INFO, logger=GATES_LOGGER):
        await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    verified = [
        message for message in _infos(caplog)
        if message.startswith('post-merge-equiv: content verified at the new name')
        and message.endswith(f'task_id={TASK_ID}')
    ]
    assert len(verified) == 1, _infos(caplog)


@pytest.mark.asyncio
async def test_an_unreadable_branch_delta_keeps_the_relocation_flagged(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    event_store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the branch's own delta cannot be read, the relocated path is compared and flagged."""
    scene = land_relocation(repo, tmp_path)
    fail_git_argv(
        monkeypatch, tmp_path / 'bin', f'diff {scene.fork}:a.py {scene.branch_tip}:b.py',
    )

    outcome = await finalize_landing(
        git_ops, landing_request(lane_config, scene), scene, event_store=event_store,
    )

    reason = _blocked_reason(outcome)
    assert reason.startswith(POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX)
    assert 'b.py' in reason
    [row] = unmeasured_rows(event_store)
    assert (row['gate'], row['probe'], row['rc'], row['disposition']) == (
        'post_merge_equivalence', 'equivalence.delta_survival', 128, 'flag',
    )
    assert row['reason'] == (
        f'branch-delta diff {scene.fork}:a.py..{scene.branch_tip}:b.py failed'
    )
    [closing] = event_store.fetch_events_by_type(EventType.merge_attempt)
    assert closing['data']['gates_unmeasured'] == ['post_merge_equivalence']


@pytest.mark.asyncio
async def test_an_undecodable_merged_blob_keeps_the_relocation_flagged(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    event_store: EventStore,
) -> None:
    """A merged blob that is not UTF-8 cannot be patch-verified, so the relocation stays flagged.

    Main's latin-1 edit sits far from the branch's hunk, so the branch's patch
    itself stays ASCII and only the merged blob is undecodable.
    """
    scene = land_relocation(
        repo, tmp_path, main_module=MAIN_MODULE.encode().replace(b'MAIN_EDIT', b'MAIN_\xe9DIT'),
    )

    outcome = await finalize_landing(
        git_ops, landing_request(lane_config, scene), scene, event_store=event_store,
    )

    assert 'b.py' in _blocked_reason(outcome)
    [row] = unmeasured_rows(event_store)
    assert (row['probe'], row['rc'], row['disposition']) == (
        'equivalence.delta_survival', None, 'flag',
    )
    assert row['reason'] == f'merged blob {scene.landed}:b.py is not valid UTF-8'


@pytest.mark.asyncio
async def test_an_unreadable_merged_blob_keeps_the_relocation_flagged(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    event_store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the merged blob cannot be read, the relocated path is compared and flagged."""
    scene = land_relocation(repo, tmp_path)
    fail_git_argv(monkeypatch, tmp_path / 'bin', f'show {scene.landed}:b.py')

    outcome = await finalize_landing(
        git_ops, landing_request(lane_config, scene), scene, event_store=event_store,
    )

    assert 'b.py' in _blocked_reason(outcome)
    [row] = unmeasured_rows(event_store)
    assert (row['probe'], row['rc'], row['disposition']) == (
        'equivalence.delta_survival', 128, 'flag',
    )
    assert row['reason'] == f'reading merged blob {scene.landed}:b.py failed'


@pytest.mark.asyncio
async def test_a_working_tree_file_cannot_stand_in_for_a_dropped_relocation(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A pure relocation the resolution deleted is flagged, even beside a file named like its blob.

    The branch's delta is empty, so only the merged path's existence separates
    "relocated" from "dropped".  An untracked file literally named
    ``<landing>:b.py`` in the main checkout must not pass for that blob.
    """
    scene = land_relocation(repo, tmp_path, branch_module=BASE_MODULE, drop=True)
    (repo / f'{scene.landed}:b.py').write_text('not a blob\n')

    with caplog.at_level(logging.INFO, logger=GATES_LOGGER):
        outcome = await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    assert 'b.py' in _blocked_reason(outcome)
    assert any(
        message.startswith(
            f'post_merge_equivalence: merged path {scene.landed}:b.py resolves to no blob'
        )
        for message in _warnings(caplog)
    ), _warnings(caplog)


# The blocked landing is timed from a start a fixed 1_000_000 s in the past, so
# its duration is that offset plus finalize's real elapsed time.  The real part
# is bounded by the per-test timeout, and the ceiling stays far short of the
# offset, so a duration measured in the wrong unit or scale cannot land inside.
PRETEND_ELAPSED_S = 1_000_000.0
PRETEND_ELAPSED_MS = 1_000_000_000
REAL_ELAPSED_CEILING_MS = 600_000


@pytest.mark.asyncio
async def test_a_blocked_landing_records_one_timed_train_tagged_row(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    event_store: EventStore,
) -> None:
    """A landing the gate blocks records the gate's failure and nothing after it."""
    scene = land_task_dropping_its_work(repo, tmp_path, {'feature.txt': 'branch work\n'})

    outcome = await finalize_landing(
        git_ops, landing_request(lane_config, scene), scene,
        event_store=event_store, merged_branch_tip=scene.branch_tip,
        started_monotonic=time.monotonic() - PRETEND_ELAPSED_S,
        train_id=f'train-{TASK_ID}', member_task_ids=[TASK_ID, '6414'],
    )

    assert _blocked_reason(outcome).startswith(POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX)
    [row] = event_store.fetch_events_by_type(EventType.merge_attempt)
    assert (row['task_id'], row['phase'], row['data']) == (
        TASK_ID, 'merge', {
            'outcome': OutcomeKind.post_merge_equivalence_failed,
            'train_id': f'train-{TASK_ID}',
            'member_task_ids': [TASK_ID, '6414'],
        },
    )
    assert row['duration_ms'] is not None
    assert (
        PRETEND_ELAPSED_MS
        <= row['duration_ms']
        <= PRETEND_ELAPSED_MS + REAL_ELAPSED_CEILING_MS
    )
