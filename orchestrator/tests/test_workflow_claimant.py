"""Tests for TaskWorkflow's claimant_run_id/heartbeat_at dispatch stamp.

PRD plans/task-status-authority-prd.md contract C4/D4 (task 2188, omega1).

Covers:
  - step-13/14: the pending->in-progress dispatch write (inside
    _setup_worktree_and_artifacts) stamps claimant_run_id (composed from the
    process run_id, workflow session_id, and os.getpid()) and heartbeat_at
    (now, UTC ISO-8601) atomically with the status write.
  - task 10941: the workflow writes nothing after that stamp; the claimant
    lease (orchestrator/src/orchestrator/claimant_lease.py::ClaimantLease)
    refreshes the heartbeat.
"""

from __future__ import annotations

import ast
import asyncio
import dataclasses
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _orch_helpers import pydantic_spec
from escalation.pins import _norm_id, classify_pins
from shared.task_claimant import compose_claimant_run_id

import orchestrator.workflow as workflow_module
from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import WorktreeInfo
from orchestrator.workflow import TaskWorkflow

pytestmark = pytest.mark.medium


@dataclasses.dataclass(frozen=True)
class _FilingRec:
    """A minimal ``escalation.pins.PinRecord`` double (task 3563).

    Mirrors ``escalation/tests/test_pins.py``'s ``_Rec`` — keeps these tests
    independent of ``Escalation``'s much wider constructor.
    """

    id: str
    level: int
    severity: str
    filing_claimant_run_id: str | None


def _make_workflow(
    *,
    project_root: Path,
    task_id: str = '101',
    run_id: str | None = 'run-abc123',
) -> TaskWorkflow:
    """Return a minimal TaskWorkflow with scheduler/git_ops mocked."""
    assignment = MagicMock()
    assignment.task_id = task_id
    assignment.task = {'id': task_id, 'title': 'T', 'description': 'd'}
    assignment.modules = ['mod_a']

    _spec = pydantic_spec(OrchestratorConfig)
    config = MagicMock(spec_set=_spec)
    config.fused_memory.project_id = 'dark_factory'
    config.fused_memory.url = 'http://localhost:8002'
    config.lock_depth = 2
    config.project_root = project_root

    scheduler = MagicMock()
    scheduler.set_task_status = AsyncMock(return_value=None)
    scheduler.set_task_claimant = AsyncMock(return_value=None)
    scheduler.update_task = AsyncMock(return_value=True)
    # _setup_worktree_and_artifacts reads live status at dispatch before
    # claiming 'in-progress'; None -> non-terminal -> proceed.
    scheduler.get_status = AsyncMock(return_value=None)

    git_ops = MagicMock()
    git_ops.worktree_base = project_root / '.worktrees'

    wf = TaskWorkflow(
        assignment=assignment,
        config=config,
        git_ops=git_ops,
        scheduler=scheduler,
        briefing=MagicMock(),
        mcp=MagicMock(),
        run_id=run_id,
    )
    return wf


async def _setup(wf: TaskWorkflow, base_sha: str = 'a' * 40) -> None:
    """Drive the create_worktree path of _setup_worktree_and_artifacts.

    The worktree sits at ``<worktree_base>/<task id>``, as in production, so
    its ``.task-meta/task-<id>`` root stays inside this test's tmp dir.
    """
    worktree = wf.git_ops.worktree_base / wf.task_id
    worktree.mkdir(parents=True, exist_ok=True)
    wf.git_ops.create_worktree = AsyncMock(
        return_value=WorktreeInfo(path=worktree, base_commit=base_sha)
    )
    wf._sync_worktree_venvs = AsyncMock()
    with patch('orchestrator.workflow._run', new=AsyncMock(return_value=(0, '', ''))):
        await wf._setup_worktree_and_artifacts('task/101')


# ---------------------------------------------------------------------------
# step-13/14: dispatch stamp
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_dispatch_stamps_claimant_run_id_and_heartbeat(tmp_path: Path):
    """The pending->in-progress write stamps claimant_run_id + heartbeat_at."""
    wf = _make_workflow(project_root=tmp_path, task_id='101', run_id='run-abc123')

    fixed_now = datetime(2026, 7, 8, 12, 0, 0, tzinfo=UTC)
    with patch('orchestrator.workflow.datetime') as mock_datetime:
        mock_datetime.now.return_value = fixed_now
        await _setup(wf)

    expected_claimant = compose_claimant_run_id('run-abc123', wf.session_id, os.getpid())
    wf.scheduler.set_task_status.assert_awaited_once_with(  # type: ignore[attr-defined]
        '101', 'in-progress',
        claimant_run_id=expected_claimant,
        heartbeat_at=fixed_now.isoformat(),
    )


@pytest.mark.asyncio
async def test_dispatch_stamp_embeds_run_id_session_id_and_pid(tmp_path: Path):
    """claimant_run_id verbatim-embeds run_id, session_id, and os.getpid()."""
    wf = _make_workflow(project_root=tmp_path, task_id='202', run_id='run-xyz789')

    await _setup(wf)

    kwargs = wf.scheduler.set_task_status.call_args.kwargs  # type: ignore[attr-defined]
    claimant_run_id = kwargs['claimant_run_id']
    assert 'run-xyz789' in claimant_run_id
    assert wf.session_id in claimant_run_id
    assert f'pid={os.getpid()}' in claimant_run_id


# ---------------------------------------------------------------------------
# task 10941: the claimant lease, not the workflow, refreshes the heartbeat
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_dispatch_stamp_leaves_no_background_refresher(tmp_path: Path):
    wf = _make_workflow(project_root=tmp_path)
    before = asyncio.all_tasks()

    await _setup(wf)

    assert asyncio.all_tasks() - before == set()
    for _name, cleanup in wf._on_terminal_cleanups():
        await cleanup(None)
    cast(MagicMock, wf.scheduler).set_task_claimant.assert_not_awaited()


# ---------------------------------------------------------------------------
# task 3550: the FILING incarnation's identity
# ---------------------------------------------------------------------------


class TestFilingClaimantIdentity:
    """``TaskWorkflow._filing_claimant_run_id`` — the identity stamped on
    every ``Escalation`` this workflow files (task 3550).

    Spec ``docs/task-escalation-state-spec.md`` S6 / ``escalation.pins``
    Link 4: an L0 is a live handoff ONLY while the incarnation that FILED it
    lives, judged by an EXACT whole-string comparison of the filed identity
    against the live claimant.  The live claimant is read from the DB column
    the dispatch stamp writes, so the filed identity has to be
    byte-identical to that stamp or a live filer's own L0 classifies
    ``dead_l0`` — the unsafe direction.  These tests pin that equality at the
    source: one property, one expression, no second copy to drift.
    """

    @pytest.mark.asyncio
    async def test_property_is_the_composed_identity(self, tmp_path: Path):
        """The property is exactly compose_claimant_run_id(run_id, session, pid)."""
        wf = _make_workflow(project_root=tmp_path, task_id='101', run_id='run-abc123')

        assert wf._filing_claimant_run_id == compose_claimant_run_id(
            'run-abc123', wf.session_id, os.getpid(),
        )

    @pytest.mark.asyncio
    async def test_property_is_byte_identical_to_the_db_dispatch_stamp(
        self, tmp_path: Path,
    ):
        """The filed identity and the DB claimant stamp are the SAME string.

        Link 4 compares them whole (``shared.task_claimant`` ships a composer
        and deliberately no parser), so anything short of byte-identity —
        a differing ``pid=`` suffix included — reads as a DIFFERENT
        incarnation.
        """
        wf = _make_workflow(project_root=tmp_path, task_id='101', run_id='run-abc123')

        await _setup(wf)

        db_identity = wf.scheduler.set_task_status.call_args.kwargs['claimant_run_id']  # type: ignore[attr-defined]
        assert wf._filing_claimant_run_id == db_identity

    @pytest.mark.asyncio
    async def test_the_public_claimant_identity_is_the_db_dispatch_stamp(
        self, tmp_path: Path,
    ):
        """The identity the claimant lease re-asserts is the one the dispatch stamp writes."""
        wf = _make_workflow(project_root=tmp_path, task_id='101', run_id='run-abc123')

        await _setup(wf)

        assert wf.claimant_run_id == wf.scheduler.set_task_status.call_args.kwargs['claimant_run_id']  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_property_passes_the_pins_shape_guard(self, tmp_path: Path):
        """``escalation.pins._norm_id`` leaves the value untouched.

        A value without the ``/pid=`` marker collapses to UNKNOWN inside
        ``_norm_id`` and Link 4 then fails safe to pinning — the stamp would
        be inert.  ``_norm_id(prop) == prop`` is the guard that the stamp is
        actually COMPARABLE, not merely present.
        """
        wf = _make_workflow(project_root=tmp_path, task_id='101', run_id='run-abc123')

        prop = wf._filing_claimant_run_id
        assert _norm_id(prop) == prop

    @pytest.mark.asyncio
    async def test_a_real_workflow_filing_carries_the_identity_and_drives_link_4(
        self, tmp_path: Path,
    ):
        """A REAL level-0 filing path stamps the identity, and pins acts on it.

        ``_escalate_plan_overwrite`` is one of the six level-0 non-``info``
        sites in ``workflow.py`` — the ones Link 4 actually governs.  Driving
        it end to end and feeding the resulting record straight into
        :func:`classify_pins` is the point of this whole task: the rule fires
        on a PRODUCTION-shaped record, not only on a synthetic double.
        """
        wf = _make_workflow(project_root=tmp_path, task_id='404', run_id='run-abc123')

        submitted: list[object] = []
        queue = MagicMock()
        queue.make_id = MagicMock(return_value='esc-404-1')
        queue.submit = MagicMock(side_effect=submitted.append)
        wf.escalation_queue = queue
        wf.event_store = None
        wf.artifacts = None

        wf._escalate_plan_overwrite()

        assert len(submitted) == 1
        esc = submitted[0]
        assert esc.filing_claimant_run_id == wf._filing_claimant_run_id  # type: ignore[attr-defined]
        assert esc.level == 0 and esc.severity == 'blocking'  # type: ignore[attr-defined]

        live_id = wf._filing_claimant_run_id
        # The filing incarnation is still live — its handoff has a consumer.
        assert classify_pins(
            '404', [esc], live_claimant=True, live_claimant_id=live_id,  # type: ignore[list-item]
        ).queue_handoff == ('esc-404-1',)
        # A DIFFERENT incarnation holds the claim — differing pid only.
        other_id = compose_claimant_run_id('run-abc123', wf.session_id, os.getpid() + 1)
        assert other_id != live_id
        assert classify_pins(
            '404', [esc], live_claimant=True, live_claimant_id=other_id,  # type: ignore[list-item]
        ).dead_l0 == ('esc-404-1',)


def _escalation_call_sites(module_path: Path) -> list[ast.Call]:
    """Every ``Escalation(...)`` construction in *module_path*.

    MUST be ``ast``, never a regex: both ``workflow.py`` and ``harness.py``
    carry docstring/comment prose mentioning ``Escalation(category=...,
    summary=..., detail=...)``, which a regex would report as an unstamped
    filing site.
    """
    tree = ast.parse(module_path.read_text(encoding='utf-8'))
    return [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == 'Escalation'
    ]


class TestEveryWorkflowFilingSiteIsStamped:
    """Structural tripwire: no ``Escalation(...)`` in ``workflow.py`` may omit
    ``filing_claimant_run_id`` (task 3550).

    A TOTAL rule on purpose, with no allowlist.  The field is load-bearing
    only for level-0 non-``info`` records (``pins._classify_record`` Links
    1/2/3/3b short-circuit above Link 4), so a minimal fix would stamp six of
    the seventeen sites — but then a site whose level later flips to 0 would
    silently lose the stamp, which is precisely how this defect arose.
    Stamping everywhere is harmless, is useful provenance, and leaves nothing
    to rot.
    """

    _MODULE = Path(workflow_module.__file__)

    def test_all_escalation_constructions_pass_filing_claimant_run_id(self):
        calls = _escalation_call_sites(self._MODULE)
        # Baseline at the time of writing; a drop means sites moved out of
        # this module and the tripwire's coverage silently shrank.
        assert len(calls) >= 17, f'expected >=17 Escalation(...) sites, found {len(calls)}'

        unstamped = [
            node.lineno for node in calls
            if not any(kw.arg == 'filing_claimant_run_id' for kw in node.keywords)
        ]
        assert not unstamped, (
            f'{self._MODULE.name}: Escalation(...) without filing_claimant_run_id '
            f'at lines {unstamped} — every filing site must stamp the filing '
            f'incarnation (task 3550); use self._filing_claimant_run_id.'
        )
