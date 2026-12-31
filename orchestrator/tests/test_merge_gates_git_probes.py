"""The post-advance finalize path and its git-history probes, driven over real git.

Every scene is a real repository seeded by ``_git_fixtures.seed_repo``, a real
:class:`GitOps` and a real task worktree, so the git probes' own answers decide
each outcome.  Nothing here patches the equivalence or pyright gates out.
"""
from __future__ import annotations

import logging
import time
from dataclasses import replace
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _merge_gate_drives import (
    TASK_ID,
    Landing,
    commit,
    finalize_landing,
    land_task,
    land_task_linearly,
    landing_request,
)
from _merge_lane_fakes import lane_scene_config
from _reverify_gate_fixtures import git

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import gates
from orchestrator.merge_lane.gates import (
    POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX,
    Gate,
    GateVerdict,
    is_cross_repo_task,
    resolve_already_landed_branch,
)
from orchestrator.merge_lane.types import OutcomeKind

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


def _linear_landing_with_drifted_worktree(repo: Path, tmp_path: Path) -> Landing:
    """Main lands ``feature.txt`` as a single-parent commit; the worktree drifts.

    After the landing's snapshot the task worktree committed different content
    to the same file, so its live HEAD disagrees with what main holds.
    """
    landing = land_task_linearly(repo, tmp_path)
    drifted = commit(
        landing.worktree, {'feature.txt': 'drifted after snapshot\n'}, 'drift after snapshot',
    )
    return replace(landing, branch_tip=drifted)


@pytest.mark.asyncio
async def test_linear_landing_without_a_recoverable_tip_does_not_consult_the_drifted_worktree(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    """A positively linear landing with no tip on record lands without reading the worktree.

    No second parent, no caller-supplied tip and no snapshot tip: the landed
    commit is the branch's work by construction, so the task-1928 fail-safe
    suppresses the live worktree-HEAD comparison that would otherwise report
    the post-snapshot drift as a dropped file.
    """
    scene = _linear_landing_with_drifted_worktree(repo, tmp_path)

    outcome = await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    assert (outcome.status, outcome.merge_sha, outcome.push_status) == (
        'done', scene.landed, 'noop',
    )


@pytest.mark.asyncio
async def test_snapshot_tip_is_the_last_tip_tier(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    """With no second parent and no caller tip, the request's snapshot tip is compared.

    The same drift the fail-safe ignores is caught as soon as a tip is on
    record, which is what makes the linear-landing test above meaningful.
    """
    scene = _linear_landing_with_drifted_worktree(repo, tmp_path)

    outcome = await finalize_landing(
        git_ops, landing_request(lane_config, scene, snapshot_tip=scene.branch_tip), scene,
    )

    assert outcome.status == 'blocked'
    assert outcome.reason.startswith(POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX)
    assert 'feature.txt' in outcome.reason
    assert outcome.merge_sha == scene.landed


# The landing is timed from a start a fixed 1_000_000 s in the past, so its
# duration is that offset plus finalize's real elapsed time.  The real part is
# bounded by the per-test timeout (540 s ini default, 300 s under verify), and
# the ceiling stays well short of the offset itself, so a duration measured in
# the wrong unit or scale cannot land inside the window.
PRETEND_ELAPSED_S = 1_000_000.0
PRETEND_ELAPSED_MS = 1_000_000_000
REAL_ELAPSED_CEILING_MS = 600_000
TRAIN_TAGS = {'train_id': 'train-6411', 'member_task_ids': ['6411', '6412']}


@pytest.fixture
def event_store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', run_id='run-6411')


def _assert_single_train_tagged_row(
    event_store: EventStore, outcome: OutcomeKind, **landing_keys: str,
) -> None:
    rows = event_store.fetch_events_by_type(EventType.merge_attempt)
    assert len(rows) == 1, rows
    row = rows[0]
    assert (row['task_id'], row['phase'], row['data']) == (
        TASK_ID, 'merge', {'outcome': outcome, **TRAIN_TAGS, **landing_keys},
    )
    assert row['duration_ms'] is not None
    assert PRETEND_ELAPSED_MS <= row['duration_ms'] <= PRETEND_ELAPSED_MS + REAL_ELAPSED_CEILING_MS


@pytest.mark.asyncio
async def test_done_landing_records_one_merge_attempt_row(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    event_store: EventStore,
) -> None:
    """A clean landing persists exactly one train-tagged ``done`` row, timed from the caller's start."""
    scene = land_task(repo, tmp_path)

    outcome = await finalize_landing(
        git_ops, landing_request(lane_config, scene), scene,
        event_store=event_store,
        started_monotonic=time.monotonic() - PRETEND_ELAPSED_S,
        **TRAIN_TAGS,
    )

    assert outcome.status == 'done'
    _assert_single_train_tagged_row(event_store, OutcomeKind.done, post_landing_typecheck='ran')


@pytest.mark.asyncio
async def test_blocked_landing_records_the_gate_outcome_row(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    event_store: EventStore,
) -> None:
    """A gate-blocked landing persists exactly one train-tagged row naming the gate's outcome.

    No ``done`` row follows it: the blocked landing's row is the whole record.
    """
    scene = _linear_landing_with_drifted_worktree(repo, tmp_path)

    outcome = await finalize_landing(
        git_ops, landing_request(lane_config, scene, snapshot_tip=scene.branch_tip), scene,
        event_store=event_store,
        started_monotonic=time.monotonic() - PRETEND_ELAPSED_S,
        **TRAIN_TAGS,
    )

    assert outcome.status == 'blocked'
    _assert_single_train_tagged_row(event_store, OutcomeKind.post_merge_equivalence_failed)


@pytest.mark.asyncio
async def test_unlabelled_finalize_names_the_bare_task_in_its_gate_run_line(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Without a log label the gate-run line names the task alone, then lists every gate run."""
    scene = land_task(repo, tmp_path)

    with caplog.at_level(logging.INFO, logger=GATES_LOGGER):
        await finalize_landing(git_ops, landing_request(lane_config, scene), scene)

    gate_run_lines = [
        record for record in caplog.records
        if record.getMessage() == f'Task {TASK_ID}: post-advance gates run: equivalence, pyright'
    ]
    assert len(gate_run_lines) == 1, [record.getMessage() for record in caplog.records]


@pytest.mark.asyncio
async def test_log_label_reaches_the_equivalence_failure_warning(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The caller's log label follows the task id in the equivalence gate's failure warning."""
    scene = _linear_landing_with_drifted_worktree(repo, tmp_path)

    with caplog.at_level(logging.INFO, logger=GATES_LOGGER):
        await finalize_landing(
            git_ops, landing_request(lane_config, scene, snapshot_tip=scene.branch_tip), scene,
            log_label=' (speculative)',
        )

    warnings = [
        record.getMessage() for record in caplog.records if record.levelno == logging.WARNING
    ]
    assert any(
        message.startswith(f'Task {TASK_ID} (speculative): post-merge equivalence failed')
        for message in warnings
    ), warnings


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('reason', 'emit_subtype'),
    [
        (None, OutcomeKind.post_merge_equivalence_failed),
        ('hand-built reason', None),
    ],
    ids=['reason-unset', 'emit-subtype-unset'],
)
async def test_a_gate_returning_a_hand_built_blocked_verdict_is_refused_loudly(
    reason: str | None,
    emit_subtype: OutcomeKind | None,
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A blocked verdict missing either its reason or its outcome kind stops finalize outright.

    Only ``GateVerdict.block()`` guarantees both; a registered gate that builds
    the verdict by hand must fail loudly, naming itself, rather than land a
    row or an outcome with a hole in it.
    """
    async def run(_ctx: object) -> GateVerdict:
        return GateVerdict(passed=False, reason=reason, emit_subtype=emit_subtype)

    monkeypatch.setattr(gates, 'POST_ADVANCE_GATES', [Gate('misbuilt', run)])
    scene = land_task(repo, tmp_path)

    with pytest.raises(AssertionError, match=r"gate 'misbuilt' returned a blocked GateVerdict"):
        await finalize_landing(git_ops, landing_request(lane_config, scene), scene)


LANDED_TASK_ID = '9101'
LANDED_BRANCH = f'task/{LANDED_TASK_ID}'


@pytest.fixture
def landed_and_reparked(repo: Path) -> str:
    """Task 9101's work is merged into main, and its branch re-parked on that merge.

    The branch range is then empty, the merge subject attributes the landing
    to the task, and the landing touched ``pkg/a.py``, ``pkg/b.py`` and
    ``docs/INDEX/a.md``.  Returns the merge commit.
    """
    git(repo, 'checkout', '-b', LANDED_BRANCH)
    commit(
        repo,
        {'pkg/a.py': 'A = 1\n', 'pkg/b.py': 'B = 2\n', 'docs/INDEX/a.md': '# a\n'},
        f'impl({LANDED_TASK_ID}): deliver',
    )
    git(repo, 'checkout', 'main')
    git(repo, 'merge', '--no-ff', '-m', f'Merge {LANDED_BRANCH} into main', LANDED_BRANCH)
    merge = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'branch', '-f', LANDED_BRANCH, merge)
    return merge


async def _matched_files(git_ops: GitOps, landed: str, plan_files: list[str]) -> list[str] | None:
    result = await resolve_already_landed_branch(
        plan_files, landed, landed, git_ops, task_id=LANDED_TASK_ID, branch=LANDED_BRANCH,
    )
    return None if result is None else result.matched_files


@pytest.mark.asyncio
async def test_a_declared_directory_is_covered_by_a_file_beneath_it(
    git_ops: GitOps, landed_and_reparked: str,
) -> None:
    """A declared directory counts as delivered when the landing touched a file inside it."""
    assert await _matched_files(git_ops, landed_and_reparked, ['pkg']) == ['pkg']


@pytest.mark.asyncio
async def test_only_the_trailing_separator_is_trimmed_from_a_declared_directory(
    git_ops: GitOps, landed_and_reparked: str,
) -> None:
    """Only a trailing separator is trimmed from a declared directory, never its own last letters."""
    assert await _matched_files(git_ops, landed_and_reparked, ['docs/INDEX']) == ['docs/INDEX']


@pytest.mark.asyncio
async def test_trailing_whitespace_is_not_trimmed_into_a_different_directory(
    git_ops: GitOps, landed_and_reparked: str,
) -> None:
    """``'pkg '`` names a different path from ``pkg``, so the landing does not cover it."""
    assert await _matched_files(git_ops, landed_and_reparked, ['pkg ']) is None


@pytest.mark.asyncio
async def test_a_leading_slash_entry_is_not_rerooted_onto_the_repo(
    git_ops: GitOps, landed_and_reparked: str,
) -> None:
    """``'/pkg'`` is an absolute path, not the repo's ``pkg``, so the landing does not cover it."""
    assert await _matched_files(git_ops, landed_and_reparked, ['/pkg']) is None


@pytest.mark.asyncio
async def test_every_declared_entry_is_matched(
    git_ops: GitOps, landed_and_reparked: str,
) -> None:
    """Coverage keeps checking after a hit, and reports every declared entry it matched."""
    matched = await _matched_files(git_ops, landed_and_reparked, ['pkg/a.py', 'pkg/b.py'])

    assert matched == ['pkg/a.py', 'pkg/b.py']


@pytest.mark.asyncio
async def test_an_uncovered_entry_after_a_covered_one_fails_closed(
    git_ops: GitOps, landed_and_reparked: str,
) -> None:
    """A partial landing never excuses the branch: one uncovered entry declines the whole set."""
    assert await _matched_files(git_ops, landed_and_reparked, ['pkg/a.py', 'other/c.py']) is None


@pytest.mark.asyncio
async def test_a_blank_entry_is_skipped_not_terminal(
    git_ops: GitOps, landed_and_reparked: str,
) -> None:
    """A blank declared entry is ignored and the entries after it are still checked."""
    assert await _matched_files(git_ops, landed_and_reparked, ['', 'pkg/a.py']) == ['pkg/a.py']


def test_plan_files_of_only_blank_entries_are_not_cross_repo(tmp_path: Path) -> None:
    """Declared entries that are all blank name no foreign project, so the task is not cross-repo."""
    assert is_cross_repo_task(['', ''], tmp_path, None) is False
