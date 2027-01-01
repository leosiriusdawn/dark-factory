"""Tests for the harness-injected train-callback factory.

Covers:
1. Worker-side surface (step 1/2): TrainCallbacks/TrainCallbackFactory types and
   SpeculativeMergeWorker accepting train_callback_factory kwarg.
2. Real-task flip (step 3/4): build_train_callback_factory + FakeScheduler prove
   mark_member_done flips a seeded task to 'done' with kind='merged' provenance.
3. Non-task tolerance + synthetic status + error-park (step 5/6):
   - mark_member_done no-ops (does not raise) for a member with no scheduler task.
   - status_check synthesizes 'merge-deferred' for non-task members (worker pre-check
     admitted) while preserving real statuses.
   - On get_statuses error, status_check returns partial dict (parks train_incomplete).
4. Harness wiring (step 7/8): _start_merge_worker injects a non-None, callable
   train_callback_factory kwarg into SpeculativeMergeWorker.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _orch_helpers import pydantic_spec
from _workflow_helpers import FakeScheduler
from shared.branch_names import QueuedBranch
from shared.task_metadata import parse_metadata

from orchestrator.config import OrchestratorConfig
from orchestrator.merge_lane.landed_outbox import LandedOutbox, LandedRow, MergeProvenance
from orchestrator.merge_lane.landing_evidence import (
    DifferentialOutcome,
    LandingMethod,
    LandingReason,
    LandingVerdict,
    found_on_main_note,
)
from orchestrator.task_write import MetadataWriteFailed


@pytest.fixture(autouse=True)
def _reset_merge_provenance():
    """MergeProvenance._outbox is a process-global — never leak a bound outbox."""
    MergeProvenance._outbox = None
    yield
    MergeProvenance._outbox = None

# ---------------------------------------------------------------------------
# Step 1 / Step 2 — worker-side surface
# ---------------------------------------------------------------------------


class TestWorkerSideSurface:
    """TrainCallbacks + TrainCallbackFactory exist in merge_queue; worker accepts the kwarg."""

    def test_import_train_callbacks_and_factory(self) -> None:
        """Importing TrainCallbacks and TrainCallbackFactory from merge_queue must not raise."""
        from orchestrator.merge_lane.types import TrainCallbacks  # noqa: F401

    def test_train_callbacks_holds_two_fields(self) -> None:
        """TrainCallbacks is a dataclass with status_check and mark_member_done attributes."""
        from orchestrator.merge_lane.types import TrainCallbacks

        async def _fake_status_check(ids: list[str]) -> dict[str, str]:
            return {}

        async def _fake_mark_done(mid: str, sha: str) -> None:
            return None

        cbs = TrainCallbacks(
            status_check=_fake_status_check,
            mark_member_done=_fake_mark_done,
        )
        assert cbs.status_check is _fake_status_check
        assert cbs.mark_member_done is _fake_mark_done

    def test_worker_accepts_train_callback_factory_kwarg(self) -> None:
        """SpeculativeMergeWorker stores the injected factory as _train_callback_factory."""
        from orchestrator.merge_lane.worker import SpeculativeMergeWorker

        sentinel = object()
        worker = SpeculativeMergeWorker(
            MagicMock(),  # git_ops
            asyncio.Queue(),
            train_callback_factory=sentinel,  # type: ignore[arg-type]
        )
        assert worker._train_callback_factory is sentinel

    def test_worker_defaults_train_callback_factory_to_none(self) -> None:
        """SpeculativeMergeWorker._train_callback_factory defaults to None."""
        from orchestrator.merge_lane.worker import SpeculativeMergeWorker

        worker = SpeculativeMergeWorker(
            MagicMock(),  # git_ops
            asyncio.Queue(),
        )
        assert worker._train_callback_factory is None


# ---------------------------------------------------------------------------
# Step 3 / Step 4 — signal 1: real-task flip
# ---------------------------------------------------------------------------


class TestRealTaskFlip:
    """build_train_callback_factory flips a real (seeded) scheduler task to 'done'."""

    @pytest.mark.asyncio
    async def test_mark_member_done_flips_real_task(self) -> None:
        """Factory callbacks mark a seeded task done with kind='merged' provenance."""
        from orchestrator.harness import build_train_callback_factory
        from orchestrator.merge_lane.types import TrainCallbacks
        from orchestrator.merge_lane.worker import GroupMergeRequest, MergeOutcome

        sched = FakeScheduler()
        await sched.set_task_status('4442', 'merge-deferred')

        factory = build_train_callback_factory(sched)
        cbs = factory('train-xyz')
        assert isinstance(cbs, TrainCallbacks)

        # Build a GroupMergeRequest wired with factory callbacks, as γ would.
        future: asyncio.Future[MergeOutcome] = asyncio.get_running_loop().create_future()
        config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
        req = GroupMergeRequest(
            task_id='4442',
            branch=QueuedBranch.parse('4442', 'task/'),
            worktree=MagicMock(),
            pre_rebased=False,
            task_files=None,
            module_configs=[],
            config=config,
            result=future,
            train_id='train-xyz',
            member_task_ids=['4442'],
            tip_branch=QueuedBranch.parse('4442', 'task/'),
            tip_task_id='4442',
            status_check=cbs.status_check,
            mark_member_done=cbs.mark_member_done,
        )

        await req.mark_member_done('4442', 'deadbeefcafe')

        assert sched.statuses['4442'][-1] == 'done', (
            f"expected 'done', got {sched.statuses['4442'][-1]!r}"
        )
        assert sched.provenance['4442'] == {
            'kind': 'merged',
            'commit': 'deadbeefcafe',
            'note': 'train train-xyz',
        }, f"unexpected provenance: {sched.provenance['4442']!r}"

    @pytest.mark.asyncio
    async def test_mark_member_done_consumes_landed_row(self, tmp_path: Path) -> None:
        """mark_member_done consumes the tip's write-ahead LandedRow on success (task 2280, PRD B1).

        The train journals ONE LandedRow keyed by the tip task_id
        (merge_queue.py:5061). When the tip member flips 'done' the row must be
        consumed inline so it no longer survives to the next orchestrator startup
        for RC-3 to prune (the task-2155 KNOWN LIMITATION). Mirrors the 2681
        single-branch precedent (test_workflow_merge_provenance.py:841-857).
        """
        from orchestrator.harness import build_train_callback_factory

        outbox = LandedOutbox(tmp_path / 'landed_outbox.json')
        outbox.record(LandedRow(
            task_id='4442', branch_tip_sha='tip',
            advanced_sha='deadbeefcafe', landed_at=1.0,
        ))
        MergeProvenance.bind(outbox)

        sched = FakeScheduler()
        await sched.set_task_status('4442', 'merge-deferred')

        cbs = build_train_callback_factory(sched)('train-xyz')

        # Row present BEFORE the done-write.
        assert outbox.lookup('4442') is not None

        await cbs.mark_member_done('4442', 'deadbeefcafe')

        # Member flipped done ...
        assert sched.statuses['4442'][-1] == 'done', (
            f"expected 'done', got {sched.statuses['4442'][-1]!r}"
        )
        # ... AND its write-ahead row consumed (PRD B1: lookup==None after done).
        assert outbox.lookup('4442') is None


# ---------------------------------------------------------------------------
# Step 5 / Step 6 — signal 2: non-task tolerance + synthetic status + error-park
# ---------------------------------------------------------------------------


class TestNonTaskToleranceAndSyntheticStatus:
    """mark_member_done is a no-op for non-task members; status_check synthesizes merge-deferred."""

    @pytest.mark.asyncio
    async def test_mark_member_done_noop_for_nonscheduler_member(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """mark_member_done for a member with no scheduler task must NOT raise.

        A raise would hit the worker's post-advance partial-flip path
        (merge_queue.py:3742-3766) and falsely trigger TRAIN_PARTIAL_FLIP with
        'manual cleanup required'. The no-op + info-log is the correct behaviour.
        """
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        factory = build_train_callback_factory(sched)
        cbs = factory('train-xyz')

        with caplog.at_level(logging.INFO):
            # Must not raise.
            await cbs.mark_member_done('cargo-run-prebuilt-fix', 'sha123')

        # No scheduler state was written.
        assert 'cargo-run-prebuilt-fix' not in sched.statuses
        assert 'cargo-run-prebuilt-fix' not in sched.provenance

        # A log line mentioning the member and "no scheduler task" (or similar) was emitted.
        matching = [r for r in caplog.records if 'cargo-run-prebuilt-fix' in r.getMessage()]
        assert matching, (
            "Expected an INFO log line mentioning 'cargo-run-prebuilt-fix' "
            f"but got records: {[r.getMessage() for r in caplog.records]}"
        )

    @pytest.mark.asyncio
    async def test_status_check_synthesizes_merge_deferred_for_nonscheduler_member(self) -> None:
        """status_check returns 'merge-deferred' for non-task members (worker pre-check pass).

        The worker pre-check (merge_queue.py:3508) parks the train if any member's
        status != 'merge-deferred'. Synthesizing 'merge-deferred' for non-task members
        (e.g. MCP-submitted branches) lets a mixed task/non-task train pass the gate.
        """
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        await sched.set_task_status('4442', 'merge-deferred')
        await sched.set_task_status('pending-task', 'pending')

        factory = build_train_callback_factory(sched)
        cbs = factory('train-xyz')

        # Non-task member gets synthesized 'merge-deferred'; real member keeps its status.
        result = await cbs.status_check(['4442', 'cargo-run-prebuilt-fix'])
        assert result == {'4442': 'merge-deferred', 'cargo-run-prebuilt-fix': 'merge-deferred'}, (
            f"Unexpected status_check result: {result!r}"
        )

        # Real status is preserved, not overwritten.
        result2 = await cbs.status_check(['pending-task'])
        assert result2 == {'pending-task': 'pending'}, (
            f"Real status should not be synthesized over: {result2!r}"
        )

    @pytest.mark.asyncio
    async def test_status_check_parks_on_get_statuses_error(self) -> None:
        """On get_statuses error, status_check returns {} (parks train_incomplete, no synthesis).

        Prevents advancing a train on a lie when the backend is down.
        The worker pre-check treats a missing key as 'missing' → parks train_incomplete.
        """
        from orchestrator.harness import build_train_callback_factory

        class ErrorScheduler:
            """get_statuses always fails with a transient error."""

            async def get_statuses(
                self, ids: list[str] | None = None
            ) -> tuple[dict[str, str], Exception | None]:
                return {}, RuntimeError('backend down')

        sched = ErrorScheduler()
        factory = build_train_callback_factory(sched)
        cbs = factory('train-xyz')

        result = await cbs.status_check(['4442'])
        # Must return the partial dict (empty here) without synthesizing.
        assert result == {}, f"Expected empty dict on error, got: {result!r}"


# ---------------------------------------------------------------------------
# Step-1867-1 / Step-1867-2 — redrive_member callback
# ---------------------------------------------------------------------------


class TestRedriveMember:
    """build_train_callback_factory returns a redrive_member callback that drives
    parked train members to pending (re-dispatch) or done (found_on_main)."""

    @pytest.mark.asyncio
    async def test_redrive_not_on_main_flips_to_pending(self) -> None:
        """redrive_member(mid, False, None) flips a merge-deferred member to pending."""
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        await sched.set_task_status('5001', 'merge-deferred')

        factory = build_train_callback_factory(sched)
        cbs = factory('train-xyz')

        assert cbs.redrive_member is not None
        await cbs.redrive_member('5001', False, None)

        assert sched.statuses['5001'][-1] == 'pending', (
            f"expected 'pending', got {sched.statuses['5001'][-1]!r}"
        )

    @pytest.mark.asyncio
    async def test_redrive_clears_the_requeue_counts_before_the_pending_flip(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Clearing rewrites metadata.retry_ledger, which a dispatched member's workflow also writes."""
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        await sched.set_task_status('5001', 'merge-deferred')
        log = _ordered_call_log(sched, monkeypatch)

        cbs = build_train_callback_factory(sched)('train-xyz')
        assert cbs.redrive_member is not None
        await cbs.redrive_member('5001', False, None)

        assert log.index(('clear_requeue_count', '5001', None)) < log.index(
            ('set_task_status', '5001', 'pending'),
        )

    @pytest.mark.asyncio
    async def test_redrive_on_main_marks_done_found_on_main(self) -> None:
        """redrive_member(mid, True, sha) marks seeded member done with found_on_main provenance."""
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        await sched.set_task_status('5002', 'merge-deferred')

        factory = build_train_callback_factory(sched)
        cbs = factory('train-abc')

        assert cbs.redrive_member is not None
        await cbs.redrive_member('5002', True, 'cafe1234beef')

        assert sched.statuses['5002'][-1] == 'done', (
            f"expected 'done', got {sched.statuses['5002'][-1]!r}"
        )
        prov = sched.provenance.get('5002', {})
        assert prov.get('kind') == 'found_on_main', f"kind mismatch: {prov!r}"
        assert prov.get('commit') == 'cafe1234beef', f"commit mismatch: {prov!r}"
        note = prov.get('note', '')
        assert 'on main' in note, f"note missing 'on main': {note!r}"
        assert 'train-abc' in note, f"note missing train_id: {note!r}"

    @pytest.mark.asyncio
    async def test_redrive_on_main_consumes_landed_row(self, tmp_path: Path) -> None:
        """redrive_member found_on_main guard consumes a bound LandedRow (task 2280, PRD B1).

        When a partner's merge already brought the branch into main,
        redrive_member flips the member 'done' (kind='found_on_main'); if that
        member is the train tip it owns the write-ahead LandedRow, which must be
        consumed inline so it does not survive to the next startup for RC-3.
        """
        from orchestrator.harness import build_train_callback_factory

        outbox = LandedOutbox(tmp_path / 'landed_outbox.json')
        outbox.record(LandedRow(
            task_id='5002', branch_tip_sha='tip',
            advanced_sha='cafe1234beef', landed_at=1.0,
        ))
        MergeProvenance.bind(outbox)

        sched = FakeScheduler()
        await sched.set_task_status('5002', 'merge-deferred')

        cbs = build_train_callback_factory(sched)('train-abc')
        assert cbs.redrive_member is not None

        # Row present BEFORE the done-write.
        assert outbox.lookup('5002') is not None

        await cbs.redrive_member('5002', True, 'cafe1234beef')

        assert sched.statuses['5002'][-1] == 'done', (
            f"expected 'done', got {sched.statuses['5002'][-1]!r}"
        )
        assert sched.provenance.get('5002', {}).get('kind') == 'found_on_main', (
            f"kind mismatch: {sched.provenance.get('5002')!r}"
        )
        # Row CONSUMED on the found_on_main done-write (PRD B1: lookup==None after done).
        assert outbox.lookup('5002') is None

    @pytest.mark.asyncio
    async def test_redrive_noop_for_nontask_member(self) -> None:
        """redrive_member for a non-seeded member must NOT raise and must NOT write status."""
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        factory = build_train_callback_factory(sched)
        cbs = factory('train-xyz')

        # Must not raise.
        assert cbs.redrive_member is not None
        await cbs.redrive_member('nonexistent-9999', False, None)

        # No scheduler state was written.
        assert 'nonexistent-9999' not in sched.statuses
        assert 'nonexistent-9999' not in sched.provenance

    @pytest.mark.asyncio
    async def test_factory_built_redrive_member_is_callable(self) -> None:
        """Factory-built TrainCallbacks.redrive_member is callable (not None)."""
        from orchestrator.harness import build_train_callback_factory
        from orchestrator.merge_lane.types import TrainCallbacks

        sched = FakeScheduler()
        factory = build_train_callback_factory(sched)
        cbs = factory('train-xyz')

        assert isinstance(cbs, TrainCallbacks)
        assert cbs.redrive_member is not None, "redrive_member must not be None"
        assert callable(cbs.redrive_member), "redrive_member must be callable"

    @pytest.mark.asyncio
    async def test_redrive_falls_through_on_get_statuses_error(self) -> None:
        """When get_statuses returns a transient error, redrive_member still attempts the flip.

        The documented fall-through: if err is not None the existence probe cannot
        determine whether the member is a real task, so the closure proceeds
        conservatively and attempts the status write (fail-open policy, mirrors
        mark_member_done accepted limitation).

        Pins the contract so a regression that changed the error path to early-return
        would be caught.
        """
        from orchestrator.harness import build_train_callback_factory

        class ErrorScheduler:
            """get_statuses always fails; other methods record calls normally."""

            def __init__(self):
                self.statuses: dict[str, list[str]] = {}
                self.provenance: dict[str, dict] = {}

            async def get_statuses(
                self, ids: list[str] | None = None
            ) -> tuple[dict[str, str], Exception | None]:
                return {}, RuntimeError('transient backend error')

            async def set_task_status(
                self, task_id: str, status: str, **_kwargs
            ) -> None:
                self.statuses.setdefault(task_id, []).append(status)

            async def clear_requeue_count(self, task_id: str) -> None:
                pass

        sched = ErrorScheduler()
        factory = build_train_callback_factory(sched)
        cbs = factory('train-err-fallthrough')

        assert cbs.redrive_member is not None
        # Seed nothing — existence probe will return (empty, error).
        # The closure must still attempt the flip (fail-open fall-through).
        await cbs.redrive_member('task-9001', False, None)

        assert 'task-9001' in sched.statuses, (
            "redrive_member must attempt set_task_status even when get_statuses errors"
        )
        assert sched.statuses['task-9001'][-1] == 'pending', (
            f"expected 'pending' on error fall-through; got {sched.statuses['task-9001']!r}"
        )

    @pytest.mark.asyncio
    async def test_found_on_main_note_discloses_a_rescued_landing(self) -> None:
        """A rescued landing's provenance says so, through the note every other stamp site uses."""
        from orchestrator.harness import build_train_callback_factory

        sha = 'cafe1234beef'
        rescued = _accepted_landing(sha, probe={
            'survival_rejected': True,
            'delivered_checks_outcome': DifferentialOutcome.confirmed,
            'delivered_checks_legs': [
                {'name': 'cap-x', 'verdict': 'made_true_by_this_commit'},
            ],
        })
        assert rescued.rescued_by_delivered_checks
        sched = FakeScheduler()
        await sched.set_task_status('a', 'merge-deferred')
        await sched.set_task_status('b', 'merge-deferred')

        cbs = build_train_callback_factory(sched)('train-r')
        assert cbs.redrive_member is not None
        await cbs.redrive_member('a', True, sha)
        await cbs.redrive_member('b', True, sha, landing=rescued)

        plain, disclosed = sched.provenance['a'], sched.provenance['b']
        assert disclosed['note'] == found_on_main_note(plain['note'], rescued)
        assert disclosed['note'] != plain['note']
        for provenance in (plain, disclosed):
            assert (provenance['kind'], provenance['commit']) == ('found_on_main', sha)

    @pytest.mark.asyncio
    async def test_a_fully_guarded_landing_leaves_the_note_unchanged(self) -> None:
        from orchestrator.harness import build_train_callback_factory

        sha = 'cafe1234beef'
        sched = FakeScheduler()
        await sched.set_task_status('a', 'merge-deferred')
        await sched.set_task_status('b', 'merge-deferred')

        cbs = build_train_callback_factory(sched)('train-r')
        assert cbs.redrive_member is not None
        await cbs.redrive_member('a', True, sha)
        await cbs.redrive_member('b', True, sha, landing=_accepted_landing(sha, probe={}))

        assert sched.provenance['b']['note'] == sched.provenance['a']['note']

    @pytest.mark.asyncio
    async def test_pending_redrive_keeps_the_landed_row_and_the_lane(self, tmp_path: Path) -> None:
        """A member handed back to pending is not done, so nothing terminal happens to it.

        Its re-dispatch recovers from the write-ahead LandedRow and reuses its
        warm lane, so neither is consumed or released on this arm.
        """
        from orchestrator.harness import build_train_callback_factory

        outbox = LandedOutbox(tmp_path / 'landed_outbox.json')
        outbox.record(LandedRow(
            task_id='5001', branch_tip_sha='TIP-SHA',
            advanced_sha='cafe1234beef', landed_at=1.0,
        ))
        MergeProvenance.bind(outbox)
        git_ops = _StampGitOps()
        sched = FakeScheduler()
        await sched.set_task_status('5001', 'merge-deferred')

        cbs = build_train_callback_factory(sched, git_ops)('train-xyz')
        assert cbs.redrive_member is not None
        await cbs.redrive_member('5001', False, None)

        assert sched.statuses['5001'][-1] == 'pending'
        assert outbox.lookup('5001') is not None
        git_ops.release_lane_for_terminal_task.assert_not_awaited()


def _accepted_landing(sha: str, *, probe: dict[str, Any]) -> LandingVerdict:
    return LandingVerdict(
        accepted=True, evidence_sha=sha, reason=LandingReason.ok, probe=probe,
        method=LandingMethod.citation,
    )


class _StampGitOps:
    """git_ops stand-in for the re-drive stamp (task 6658): branch tip + main SHA."""

    def __init__(self, *, tip: str | None = 'TIP-SHA', main: str = 'MAIN-SHA') -> None:
        self.config = MagicMock(branch_prefix='task/', main_branch='main')
        self._tip = tip
        self._main = main
        self.resolved: list[str] = []
        self.release_lane_for_terminal_task = AsyncMock()

    async def resolve_branch_sha(self, branch_name: str) -> str | None:
        self.resolved.append(branch_name)
        return self._tip if branch_name == 'task/5001' else None

    async def get_main_sha(self) -> str:
        return self._main


def _ordered_call_log(
    sched: FakeScheduler, monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[str, str, Any]]:
    """Wrap the fake's writers so their relative order is recorded."""
    log: list[tuple[str, str, Any]] = []
    orig_update, orig_status = sched.update_task, sched.set_task_status
    orig_clear = sched.clear_requeue_count

    async def update_task(task_id, metadata, **kwargs):
        log.append(('update_task', task_id, metadata))
        return await orig_update(task_id, metadata, **kwargs)

    async def set_task_status(task_id, status, **kwargs):
        log.append(('set_task_status', task_id, status))
        return await orig_status(task_id, status, **kwargs)

    async def clear_requeue_count(task_id):
        log.append(('clear_requeue_count', task_id, None))
        await orig_clear(task_id)

    monkeypatch.setattr(sched, 'update_task', update_task)
    monkeypatch.setattr(sched, 'set_task_status', set_task_status)
    monkeypatch.setattr(sched, 'clear_requeue_count', clear_requeue_count)
    return log


@pytest.mark.asyncio
class TestRedriveStampsMergeRetryPending:
    """task 6658: a member re-pended by redrive_member resumes at the merge phase.

    The not-on-main arm stamps ``metadata.merge_retry_pending`` with the
    member's branch tip BEFORE the pending flip, so any dispatch that reads
    'pending' also reads the stamp that the 2795 resume guard accepts.
    """

    async def test_not_on_main_stamps_branch_tip_before_the_pending_flip(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from datetime import datetime

        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        await sched.set_task_status('5001', 'merge-deferred')
        log = _ordered_call_log(sched, monkeypatch)
        git_ops = _StampGitOps()

        cbs = build_train_callback_factory(sched, git_ops)('train-xyz')
        assert cbs.redrive_member is not None
        await cbs.redrive_member('5001', False, None)

        stamps = [
            entry for entry in log
            if entry[0] == 'update_task' and 'merge_retry_pending' in entry[2]
        ]
        assert len(stamps) == 1, log
        _, task_id, metadata = stamps[0]
        assert task_id == '5001'
        stamp = metadata['merge_retry_pending']
        assert stamp['branch_head'] == 'TIP-SHA'
        assert stamp['base_sha'] == 'MAIN-SHA'
        datetime.fromisoformat(stamp['resolved_at'])  # ISO timestamp
        # The fused-memory write boundary accepts the stamp the re-drive
        # persists, which FakeScheduler does not check.
        _, warnings = parse_metadata(metadata, direction='write', enforce=True)
        assert warnings == []
        assert git_ops.resolved == ['task/5001']

        flip = ('set_task_status', '5001', 'pending')
        assert flip in log, log
        assert log.index(stamps[0]) < log.index(flip), (
            f'stamp must be written before the pending flip: {log!r}'
        )
        assert sched.statuses['5001'][-1] == 'pending'

    async def test_found_on_main_writes_no_stamp(self) -> None:
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        await sched.set_task_status('5002', 'merge-deferred')
        cbs = build_train_callback_factory(sched, _StampGitOps())('train-abc')
        assert cbs.redrive_member is not None
        await cbs.redrive_member('5002', True, 'cafe1234beef')

        assert not any(
            isinstance(md, dict) and 'merge_retry_pending' in md
            for _, md in sched.update_task_calls
        ), sched.update_task_calls
        assert sched.statuses['5002'][-1] == 'done'

    async def test_member_a_live_workflow_owns_gets_neither_stamp_nor_flip(self) -> None:
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        await sched.set_task_status('5001', 'in-progress')
        cbs = build_train_callback_factory(sched, _StampGitOps())('train-xyz')
        assert cbs.redrive_member is not None
        await cbs.redrive_member('5001', False, None)

        assert sched.update_task_calls == []
        assert sched.statuses['5001'] == ['in-progress']

    @pytest.mark.parametrize(
        'failure', ['tip_unresolved', 'main_sha_raises', 'update_raises', 'update_refused'],
    )
    async def test_stamp_failure_never_blocks_the_pending_flip(
        self, failure: str, caplog, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        await sched.set_task_status('5001', 'merge-deferred')
        git_ops = _StampGitOps(tip=None if failure == 'tip_unresolved' else 'TIP-SHA')
        if failure == 'main_sha_raises':
            monkeypatch.setattr(
                git_ops, 'get_main_sha', AsyncMock(side_effect=RuntimeError('git down')),
            )
        elif failure == 'update_raises':
            outage = MetadataWriteFailed.unreachable('5001', ConnectionError('mcp down'))
            monkeypatch.setattr(sched, 'update_task', AsyncMock(side_effect=outage))
        elif failure == 'update_refused':
            refusal = MetadataWriteFailed.refused('5001', {'error': 'refused', 'error_type': 'X'})
            monkeypatch.setattr(sched, 'update_task', AsyncMock(side_effect=refusal))

        cbs = build_train_callback_factory(sched, git_ops)('train-xyz')
        assert cbs.redrive_member is not None
        with caplog.at_level(logging.WARNING, logger='orchestrator.harness'):
            await cbs.redrive_member('5001', False, None)  # must NOT raise

        assert sched.statuses['5001'][-1] == 'pending'
        warned = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert any(
            '5001' in r.getMessage() and 'train-xyz' in r.getMessage() for r in warned
        ), [r.getMessage() for r in warned]
        if failure in ('update_raises', 'update_refused'):
            assert all(r.exc_info is None for r in warned), 'a write that did not land is no crash'
        if failure == 'main_sha_raises':
            # base_sha is advisory: the stamp still lands, carrying ''.
            stamps = [
                md['merge_retry_pending'] for tid, md in sched.update_task_calls
                if tid == '5001' and isinstance(md, dict) and 'merge_retry_pending' in md
            ]
            assert len(stamps) == 1, sched.update_task_calls
            assert stamps[0]['branch_head'] == 'TIP-SHA'
            assert stamps[0]['base_sha'] == ''


# ---------------------------------------------------------------------------
# Step 7 / Step 8 — harness wiring
# ---------------------------------------------------------------------------


class TestHarnessWiring:
    """_start_merge_worker injects a non-None callable train_callback_factory."""

    @pytest.mark.asyncio
    async def test_start_merge_worker_injects_train_callback_factory(
        self, tmp_path: Any,
    ) -> None:
        """_start_merge_worker passes train_callback_factory to SpeculativeMergeWorker.

        Mirrors the pattern from test_harness_resume_scheduler._make_harness:
        - Real OrchestratorConfig
        - Harness with scheduler = FakeScheduler
        - SpeculativeMergeWorker patched to a capturing fake
        - enforce_merge_liveness_margin / enforce_persistent_worktree_serial_lane patched
          to no-ops so the guard conditions don't interfere.
        """
        from orchestrator.config import OrchestratorConfig
        from orchestrator.event_store import EventStore
        from orchestrator.harness import Harness
        from orchestrator.merge_lane.types import TrainCallbacks

        config = OrchestratorConfig(project_root=tmp_path)
        harness = Harness(config)
        harness.event_store = EventStore(tmp_path / 'events.db', 'run-wiring-0001')

        # Inject a FakeScheduler with one seeded member.
        sched = FakeScheduler()
        await sched.set_task_status('4442', 'merge-deferred')
        # task 3057: the harness now arms the factory with self.config, so the
        # delivered-checks guard makes a get_task round-trip per member. Seed
        # the record a real scheduler would have — an ABSENT one is the
        # fail-safe "unknown metadata -> withhold" case, not the happy path
        # this test is about (that case has its own coverage in
        # TestTrainCallbacksDeliveredChecksGuard).
        sched.task_data['4442'] = {'id': '4442', 'metadata': {}}
        harness.scheduler = sched  # type: ignore[assignment]

        # Stub git_ops so the worker constructor doesn't fail on project_root.
        harness.git_ops = MagicMock()
        harness.git_ops.project_root = None  # no shadow-state path needed
        # B3 warm-lane release on member-done is awaited (harness.py:403);
        # stub it async so mark_member_done doesn't await a sync MagicMock.
        harness.git_ops.release_lane_for_terminal_task = AsyncMock()

        # Capturing fake that records kwargs and provides an async no-op run().
        captured: dict[str, Any] = {}

        class CapturingWorker:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                captured.update(kwargs)

            async def run(self) -> None:
                await asyncio.sleep(0)  # no-op coroutine so create_task succeeds

            async def stop(self) -> None:
                pass

        # harness.py binds the worker class and the liveness guards at module level,
        # so the patches target harness's own bindings.
        with (
            patch(
                'orchestrator.harness.SpeculativeMergeWorker',
                CapturingWorker,
            ),
            patch(
                'orchestrator.harness.enforce_merge_liveness_margin',
            ),
            patch(
                'orchestrator.harness.enforce_persistent_worktree_serial_lane',
            ),
            patch.object(
                harness,
                '_build_service_restart_coordinator',
                return_value=MagicMock(note_merge=AsyncMock()),
            ),
        ):
            await harness._start_merge_worker()

        # The factory must have been injected.
        factory = captured.get('train_callback_factory')
        assert factory is not None, (
            f"Expected train_callback_factory kwarg, got captured={captured!r}"
        )
        assert callable(factory), "train_callback_factory must be callable"

        # The injected factory must produce a real TrainCallbacks that flips the
        # seeded FakeScheduler member to 'done' with kind='merged'.
        cbs = factory('train-T1')
        assert isinstance(cbs, TrainCallbacks)
        await cbs.mark_member_done('4442', 'aabbccddeeff')
        assert sched.statuses['4442'][-1] == 'done'
        assert sched.provenance['4442'] == {
            'kind': 'merged',
            'commit': 'aabbccddeeff',
            'note': 'train train-T1',
        }

        # Teardown.
        await harness._stop_merge_worker()


# ---------------------------------------------------------------------------
# Task 3057 step-17 (RED) — seams 3 + 9: the two harness train callbacks.
#
# `mark_member_done` stamps kind='merged' and `redrive_member(found_on_main=True)`
# stamps kind='found_on_main' — both on the strength of a SIBLING's merge having
# advanced main. That is attribution by inference: it proves something of this
# branch reached main, never that THIS member's declared capability rode along.
#
# The overriding constraint at these two seams is that a withholding must RETURN,
# never RAISE: `mark_member_done` is called from `_do_train_merge`'s post-advance
# flip loop, which collects raises into TRAIN_PARTIAL_FLIP. A capability
# withholding is not a partial-flip failure — the merge genuinely advanced main —
# and raising would bounce an otherwise-healthy train.
# ---------------------------------------------------------------------------

_TC_GATE_TARGET = 'orchestrator.harness.gate_mark_done_on_delivered_checks'
_TC_CHECK = {
    'name': 'cap-x', 'kind': 'grep', 'pattern': 'SomePattern', 'expect': 'present',
}
_TC_TRAIN = 'train-dc'


def _tc_block(reason: str = 'failed'):
    from orchestrator.delivered_checks import DeliveredChecksBlock

    return DeliveredChecksBlock(
        reason=reason,  # type: ignore[arg-type]
        main_sha='MAIN',
        failed_check=_TC_CHECK if reason == 'failed' else None,
    )


def _tc_config(*, tmp_path: Path, enabled: bool = True) -> MagicMock:
    from orchestrator.config import DeliveredChecksConfig

    config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
    config.project_root = tmp_path
    config.delivered_checks = DeliveredChecksConfig(
        enabled=enabled, check_timeout_secs=7.5,
    )
    return config


def _tc_scheduler(
    mid: str = '7001',
    *,
    get_task: AsyncMock | None = None,
    member_metadata: dict | None = None,
) -> MagicMock:
    """Scheduler stub whose get_statuses passes the closures' existence probe."""
    sched = MagicMock()
    sched.get_statuses = AsyncMock(return_value=({mid: 'merge-deferred'}, None))
    sched.mark_done = AsyncMock()
    sched.set_task_status = AsyncMock()
    sched.get_task = get_task or AsyncMock(return_value={
        'id': mid,
        'metadata': (
            {'delivered_checks': [_TC_CHECK]}
            if member_metadata is None else member_metadata
        ),
    })
    return sched


async def _tc_drive(cbs, closure: str, mid: str = '7001') -> None:
    """Invoke the closure under test with args that reach its stamp."""
    if closure == 'mark_member_done':
        await cbs.mark_member_done(mid, 'deadbeefcafe')
    else:
        assert cbs.redrive_member is not None
        await cbs.redrive_member(mid, True, 'deadbeefcafe')


_TC_CLOSURES = ['mark_member_done', 'redrive_member']
_TC_SITES = {
    'mark_member_done': 'train-member-merged',
    'redrive_member': 'parked-member-found-on-main',
}


@pytest.mark.asyncio
@pytest.mark.parametrize('closure', _TC_CLOSURES)
class TestTrainCallbacksDeliveredChecksGuard:
    """Task 2794's six-row matrix, applied to both harness train callbacks.

    On every block the seam withholds the stamp and REVERTS the member to
    'pending' (task 3057 step-23/24 — review remediation). It still does NOT
    consume the write-ahead LandedRow (the reconciler needs the crash-window
    record) and does NOT release the lane through
    ``release_lane_for_terminal_task`` (the member is not terminal; the revert
    itself makes the lane a legitimate reclaim victim).

    The revert is the member's ONLY recovery edge: a member left at
    'merge-deferred' is unreachable by every recovery path — see
    ``TestWithheldTrainMemberHasRecoveryEdge`` in test_reconcile_stranded.py,
    which pins the three status filters that make it a permanent wedge.
    """

    # --- row 1: hollow-done regression / FAILED ---------------------------

    async def test_failed_block_withholds_flip_without_raising(
        self, closure: str, tmp_path: Path, caplog,
    ) -> None:
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with caplog.at_level(logging.WARNING, logger='orchestrator.harness'), \
                patch(_TC_GATE_TARGET, AsyncMock(return_value=_tc_block('failed'))), \
                patch('orchestrator.harness.MergeProvenance') as prov:
            await _tc_drive(cbs, closure)  # must NOT raise

        sched.mark_done.assert_not_called()
        prov.consume.assert_not_called()
        git_ops.release_lane_for_terminal_task.assert_not_awaited()
        assert _TC_TRAIN in caplog.text
        assert '7001' in caplog.text

    # --- step-23 (RED): the withhold path's ACTUAL recovery edge ----------

    @pytest.mark.parametrize('reason', ['failed', 'errored', 'main_sha_unresolved'])
    async def test_withheld_member_is_reverted_to_pending(
        self, closure: str, reason: str, tmp_path: Path, caplog,
    ) -> None:
        """A withheld member must be handed back to the scheduler.

        Before step-24 all four train seams withheld by RETURNING with the
        member's status untouched at 'merge-deferred' — a status no recovery
        path can reach (the stranded sweep does not iterate it,
        ``_reconcile_one_stranded`` early-returns on it, the train already
        advanced main so the merge worker will not re-drive it, and warm-lane
        reclaim is barred from taking its lane). The revert to 'pending' IS
        the recovery edge; without it a permanently-ERRORing check descriptor
        wedges the member forever.
        """
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with caplog.at_level(logging.WARNING, logger='orchestrator.harness'), \
                patch(_TC_GATE_TARGET, AsyncMock(return_value=_tc_block(reason))), \
                patch('orchestrator.harness.MergeProvenance') as prov:
            await _tc_drive(cbs, closure)  # must NOT raise

        sched.set_task_status.assert_awaited_once_with('7001', 'pending')
        # UNCHANGED from step-17 — this remediation must not silently relax
        # either contract:
        sched.mark_done.assert_not_called()
        prov.consume.assert_not_called()

        blob = '\n'.join(r.getMessage() for r in caplog.records)
        assert _TC_TRAIN in blob, f'WARNING must name the train: {blob!r}'
        assert '7001' in blob, f'WARNING must name the member: {blob!r}'
        assert reason in blob, f'WARNING must name the block reason: {blob!r}'

    async def test_revert_failure_is_swallowed_not_raised(
        self, closure: str, tmp_path: Path, caplog,
    ) -> None:
        """A FAILED recovery edge must never become a TRAIN_PARTIAL_FLIP.

        ``mark_member_done`` is called from ``_do_train_merge``'s post-advance
        flip loop, which collects raises into TRAIN_PARTIAL_FLIP. If the revert
        itself fails the member simply stays merge-deferred — no worse than
        before this remediation — and that is logged rather than raised.
        """
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        sched.set_task_status = AsyncMock(side_effect=RuntimeError('scheduler down'))
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with caplog.at_level(logging.WARNING, logger='orchestrator.harness'), \
                patch(_TC_GATE_TARGET, AsyncMock(return_value=_tc_block('failed'))), \
                patch('orchestrator.harness.MergeProvenance') as prov:
            await _tc_drive(cbs, closure)  # must NOT raise

        sched.set_task_status.assert_awaited_once_with('7001', 'pending')
        sched.mark_done.assert_not_called()
        prov.consume.assert_not_called()

        blob = '\n'.join(r.getMessage() for r in caplog.records)
        assert '7001' in blob
        assert 'merge-deferred' in blob, (
            'a failed revert must say the member is left parked: ' f'{blob!r}'
        )

    # --- row 2: all_delivered -> byte-identical flip ----------------------

    async def test_all_delivered_flips_with_todays_exact_args_and_ordering(
        self, closure: str, tmp_path: Path,
    ) -> None:
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        calls: list[str] = []
        sched.mark_done = AsyncMock(side_effect=lambda *a, **k: calls.append('mark'))
        git_ops.release_lane_for_terminal_task = AsyncMock(
            side_effect=lambda *a, **k: calls.append('lane'),
        )
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, AsyncMock(return_value=None)), \
                patch('orchestrator.harness.MergeProvenance') as prov:
            prov.consume.side_effect = lambda *a, **k: calls.append('consume')
            await _tc_drive(cbs, closure)

        assert calls == ['mark', 'consume', 'lane'], (
            'mark_done -> MergeProvenance.consume -> lane release ordering '
            'must be byte-identical to today'
        )
        kwargs = sched.mark_done.await_args.kwargs
        if closure == 'mark_member_done':
            assert kwargs['kind'] == 'merged'
            assert kwargs['note'] == f'train {_TC_TRAIN}'
        else:
            assert kwargs['kind'] == 'found_on_main'
            assert 'on main' in kwargs['note']
            assert _TC_TRAIN in kwargs['note']
        assert kwargs['sha'] == 'deadbeefcafe'

    # --- row 3: no delivered_checks -> unchanged flip ---------------------

    async def test_member_without_delivered_checks_flips_unchanged(
        self, closure: str, tmp_path: Path,
    ) -> None:
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler(member_metadata={})
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch('orchestrator.harness.MergeProvenance'):
            await _tc_drive(cbs, closure)

        sched.mark_done.assert_awaited_once()

    # --- rows 4 & 5: fail-safe blocks withhold identically ----------------

    @pytest.mark.parametrize('reason', ['errored', 'main_sha_unresolved'])
    async def test_fail_safe_blocks_withhold_and_revert_to_pending(
        self, closure: str, reason: str, tmp_path: Path,
    ) -> None:
        """A permanently-ERRORing descriptor must not wedge the member.

        A malformed check descriptor ERRORs forever, so the fail-safe arms are
        exactly where a silent park becomes a permanent wedge. They take the
        SAME recovery edge as ``failed``: revert to pending and let the
        scheduler re-dispatch.
        """
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, AsyncMock(return_value=_tc_block(reason))), \
                patch('orchestrator.harness.MergeProvenance') as prov:
            await _tc_drive(cbs, closure)

        sched.mark_done.assert_not_called()
        sched.set_task_status.assert_awaited_once_with('7001', 'pending')
        prov.consume.assert_not_called()

    # --- row 6: config=None -> FULLY inert (every existing caller) --------

    async def test_config_none_keeps_the_guard_fully_inert(
        self, closure: str,
    ) -> None:
        """The bare-worker construction `build_train_callback_factory(sched)`
        must keep working with zero added I/O.

        `git_ops` is deliberately a REAL (mock) handle here so that
        `config is None` is the ONLY thing that can produce inertness.
        Passing `git_ops=None` as well would make this test pass off the
        `git_ops is None` arm instead, and deleting the `config is None`
        check outright would not fail it — the contract this test is named
        after would go untested. The `git_ops is None` degradation has its
        own test below.
        """
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        guard = AsyncMock(return_value=_tc_block('failed'))
        cbs = build_train_callback_factory(sched, git_ops)(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, guard), \
                patch('orchestrator.harness.MergeProvenance'):
            await _tc_drive(cbs, closure)

        guard.assert_not_awaited()
        sched.get_task.assert_not_called()
        sched.mark_done.assert_awaited_once()
        sched.set_task_status.assert_not_called()

    async def test_kill_switch_short_circuits_before_the_metadata_read(
        self, closure: str, tmp_path: Path,
    ) -> None:
        """Retargeted by the task 3057 review.

        This test previously pinned the OPPOSITE contract — that the seam
        forwards `enabled` to the shared gate and short-circuits nowhere
        locally. That is right for the eight seams whose metadata is already
        in scope, but WRONG here: this seam must read another task's row
        FIRST, and that read's fail-safe arms withhold without ever reaching
        the gate. Forwarding alone therefore left the kill switch unable to
        disarm the seam (see
        `test_kill_switch_disarms_the_metadata_pre_read` for the failure it
        allowed). The correct contract at the three pre-read seams is a local
        short-circuit on the SAME config leaf, so one hot reload still
        disarms everything at once.
        """
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        guard = AsyncMock(return_value=None)
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(enabled=False, tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, guard), \
                patch('orchestrator.harness.MergeProvenance'):
            await _tc_drive(cbs, closure)

        guard.assert_not_awaited()
        sched.get_task.assert_not_called()
        sched.mark_done.assert_awaited_once()
        sched.set_task_status.assert_not_called()

    # --- plumbing: ONE metadata read, live config forwarded ---------------

    async def test_metadata_read_once_and_config_forwarded(
        self, closure: str, tmp_path: Path,
    ) -> None:
        from orchestrator.harness import build_train_callback_factory

        meta = {'delivered_checks': [_TC_CHECK]}
        sched = _tc_scheduler(member_metadata=meta)
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        guard = AsyncMock(return_value=None)
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, guard), \
                patch('orchestrator.harness.MergeProvenance'):
            await _tc_drive(cbs, closure)

        sched.get_task.assert_awaited_once_with('7001')
        guard.assert_awaited_once()
        assert guard.await_args is not None
        assert guard.await_args.args[0] == '7001'
        assert guard.await_args.args[1] == meta
        assert guard.await_args.kwargs['project_root'] == str(tmp_path)
        assert guard.await_args.kwargs['check_timeout_secs'] == 7.5
        assert guard.await_args.kwargs['enabled'] is True
        assert guard.await_args.kwargs['site'] == _TC_SITES[closure]
        # The factory's git_ops HANDLE, not merely a truthy sentinel:
        # without it the guard cannot resolve a main SHA and every
        # check-carrying member collapses to `main_sha_unresolved`, i.e.
        # every train flip withheld forever.
        assert guard.await_args.kwargs['git_ops'] is git_ops

    # --- fail-safe: unknown metadata / an errored guard never stamp -------

    @pytest.mark.parametrize('mode', ['none', 'raises'])
    async def test_unreadable_member_metadata_withholds(
        self, closure: str, mode: str, tmp_path: Path,
    ) -> None:
        from orchestrator.harness import build_train_callback_factory

        get_task = (
            AsyncMock(return_value=None) if mode == 'none'
            else AsyncMock(side_effect=RuntimeError('scheduler down'))
        )
        sched = _tc_scheduler(get_task=get_task)
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch('orchestrator.harness.MergeProvenance'):
            await _tc_drive(cbs, closure)  # must NOT raise

        sched.mark_done.assert_not_called()
        # The fail-safe withholds need the recovery edge too — they are the
        # arms most likely to fire repeatedly on a degraded backend, so a
        # silent park here is the same permanent wedge.
        sched.set_task_status.assert_awaited_once_with('7001', 'pending')

    async def test_guard_exception_withholds_rather_than_propagating(
        self, closure: str, tmp_path: Path,
    ) -> None:
        """A raise here would reach `_do_train_merge`'s post-advance flip loop
        and be misreported as TRAIN_PARTIAL_FLIP."""
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, AsyncMock(side_effect=RuntimeError('boom'))), \
                patch('orchestrator.harness.MergeProvenance'):
            await _tc_drive(cbs, closure)  # must NOT raise

        sched.mark_done.assert_not_called()
        sched.set_task_status.assert_awaited_once_with('7001', 'pending')

    # --- git_ops unbound: degrade to TODAY's behavior, but not silently ---

    async def test_git_ops_none_degrades_inert_with_a_debug_line(
        self, closure: str, tmp_path: Path, caplog,
    ) -> None:
        """Mirrors this factory's existing `git_ops is None` lane-release
        degradation: withholding EVERY train flip in a configuration that has
        always worked would be worse than the status quo."""
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        guard = AsyncMock(return_value=_tc_block('failed'))
        cbs = build_train_callback_factory(
            sched, None, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with caplog.at_level(logging.DEBUG, logger='orchestrator.harness'), \
                patch(_TC_GATE_TARGET, guard), \
                patch('orchestrator.harness.MergeProvenance'):
            await _tc_drive(cbs, closure)

        guard.assert_not_awaited()
        sched.mark_done.assert_awaited_once()
        # Assert the SPECIFIC line this arm emits, not the bare token
        # 'git_ops': the pre-3057 B3 lane-release DEBUG line
        # ('factory built without git_ops (missing wiring?)') also fires on
        # this same logger, so a bare-token assertion passes even with the
        # guard's own degradation line deleted.
        assert 'delivered-checks guard inert' in caplog.text, \
            'the degradation must not be silent'

    # --- ordering: the existence probe still wins -------------------------

    async def test_non_task_member_noops_before_any_check_work(
        self, closure: str, tmp_path: Path,
    ) -> None:
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        sched.get_statuses = AsyncMock(return_value=({}, None))
        guard = AsyncMock(return_value=None)
        cbs = build_train_callback_factory(
            sched, MagicMock(), _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, guard), \
                patch('orchestrator.harness.MergeProvenance'):
            await _tc_drive(cbs, closure)

        guard.assert_not_awaited()
        sched.get_task.assert_not_called()
        sched.mark_done.assert_not_called()

    # --- kill switch disarms the PRE-READ, not just the decision ----------

    @pytest.mark.parametrize('mode', ['none', 'raises'])
    async def test_kill_switch_disarms_the_metadata_pre_read(
        self, closure: str, mode: str, tmp_path: Path,
    ) -> None:
        """`enabled=False` must reproduce pre-3057 behaviour EXACTLY.

        This seam reads ANOTHER task's row before reaching the shared
        decision, and that read's fail-safe arms synthesise a block without
        ever calling the gate. Forwarding `enabled` therefore cannot disarm
        them: with the fleet-wide switch off, a transient scheduler failure
        would still withhold the flip AND revert the member to pending — a
        guard that is supposedly off changing behaviour. The kill switch must
        short-circuit BEFORE the read.
        """
        from orchestrator.harness import build_train_callback_factory

        get_task = (
            AsyncMock(return_value=None) if mode == 'none'
            else AsyncMock(side_effect=RuntimeError('scheduler down'))
        )
        sched = _tc_scheduler(get_task=get_task)
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        guard = AsyncMock(return_value=None)
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(enabled=False, tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, guard), \
                patch('orchestrator.harness.MergeProvenance') as prov:
            await _tc_drive(cbs, closure)

        # Not read at all — the short-circuit precedes the round-trip.
        sched.get_task.assert_not_called()
        guard.assert_not_awaited()
        # Pre-3057 behaviour: stamped, row consumed, NOT reverted.
        sched.mark_done.assert_awaited_once()
        prov.consume.assert_called_once_with('7001')
        sched.set_task_status.assert_not_called()


@pytest.mark.asyncio
class TestWithheldRedriveRespectsTheLiveStatusRace:
    """The withhold revert must not clobber a member a live workflow owns.

    `redrive_member`'s not-on-main arm already re-checks the probed status
    before flipping to 'pending', because a member that raced to 'in-progress'
    has a live TaskWorkflow holding its worktree. The found_on_main withhold
    path performs the IDENTICAL write and must inherit that guard — unlike
    `mark_done`, which is terminal, a pending flip opens a concurrent-dispatch
    window.
    """

    @pytest.mark.parametrize('live_status', ['in-progress', 'done'])
    async def test_withhold_skips_the_revert_when_member_moved_on(
        self, live_status: str, tmp_path: Path,
    ) -> None:
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        sched.get_statuses = AsyncMock(return_value=({'7001': live_status}, None))
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, AsyncMock(return_value=_tc_block('failed'))), \
                patch('orchestrator.harness.MergeProvenance'):
            assert cbs.redrive_member is not None
            await cbs.redrive_member('7001', True, 'deadbeefcafe')

        # Withheld (no stamp) AND not clobbered (no pending flip).
        sched.mark_done.assert_not_called()
        sched.set_task_status.assert_not_called()

    async def test_withhold_still_reverts_a_member_still_merge_deferred(
        self, tmp_path: Path,
    ) -> None:
        """The guard must not swallow the recovery edge in the normal case."""
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, AsyncMock(return_value=_tc_block('failed'))), \
                patch('orchestrator.harness.MergeProvenance'):
            assert cbs.redrive_member is not None
            await cbs.redrive_member('7001', True, 'deadbeefcafe')

        sched.mark_done.assert_not_called()
        sched.set_task_status.assert_awaited_once_with('7001', 'pending')

    async def test_untrustworthy_probe_falls_open_to_the_revert(
        self, tmp_path: Path,
    ) -> None:
        """A get_statuses error must not cost the member its only recovery edge.

        Mirrors the fail-open policy the not-on-main arm already applies: an
        unreadable probe means we cannot prove a live workflow owns the member,
        and a member left at 'merge-deferred' is a permanent wedge.
        """
        from orchestrator.harness import build_train_callback_factory

        sched = _tc_scheduler()
        sched.get_statuses = AsyncMock(return_value=({'7001': 'in-progress'}, 'backend down'))
        git_ops = MagicMock()
        git_ops.release_lane_for_terminal_task = AsyncMock()
        cbs = build_train_callback_factory(
            sched, git_ops, _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, AsyncMock(return_value=_tc_block('failed'))), \
                patch('orchestrator.harness.MergeProvenance'):
            assert cbs.redrive_member is not None
            await cbs.redrive_member('7001', True, 'deadbeefcafe')

        sched.mark_done.assert_not_called()
        sched.set_task_status.assert_awaited_once_with('7001', 'pending')


@pytest.mark.asyncio
class TestRedrivePendingArmUnaffectedByTheGuard:
    """`redrive_member(mid, False, None)` stamps nothing — it must stay untouched."""

    async def test_pending_redrive_never_consults_the_guard(
        self, tmp_path: Path,
    ) -> None:
        from orchestrator.harness import build_train_callback_factory

        sched = FakeScheduler()
        await sched.set_task_status('5001', 'merge-deferred')
        guard = AsyncMock(return_value=_tc_block('failed'))
        cbs = build_train_callback_factory(
            sched, MagicMock(), _tc_config(tmp_path=tmp_path),
        )(_TC_TRAIN)

        with patch(_TC_GATE_TARGET, guard):
            assert cbs.redrive_member is not None
            await cbs.redrive_member('5001', False, None)

        guard.assert_not_awaited()
        assert sched.statuses['5001'][-1] == 'pending'
