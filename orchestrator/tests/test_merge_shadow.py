"""Tests for orchestrator.merge_lane.shadow: extracted warm-vs-cold shadow-compare
subsystem (MQ-refactor task γ).

These tests encode the behavior-preserving contracts of the module split,
mirroring task β's test_merge_gates.py:

1. Module-existence — ``orchestrator.merge_lane.shadow`` exists and exports the
   full closure of moved symbols (state/diff types, per-test parsers,
   sentinels, and the shadow-compare functions).
2. Logger-name — the module logs under the lane's one logger name,
   ``orchestrator.merge_lane`` (task 5037), so ``caplog`` assertions
   filtered to that name keep capturing the moved
   shadow-compare's WARNING/INFO lines.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _git import run as _run
from _git_fixtures import seed_repo

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.worker import PRODUCTION_VERIFIER
from orchestrator.verify import VerifyResult
from orchestrator.verify_categories import FailureCategory

pytestmark = pytest.mark.medium


@pytest.mark.asyncio
class TestColdShadowRowsAreLocalByRule:
    """Both cold-shadow legs run on a local-only pool, so their merge_verify
    rows report ``local_only_rule`` and no base relation (task 8523)."""

    @staticmethod
    def _req(repo: Path) -> MagicMock:
        req = MagicMock()
        req.task_id = 'task-8523-shadow'
        req.task_files = None
        req.module_configs = []
        req.config = OrchestratorConfig(project_root=repo)
        return req

    @staticmethod
    def _dispatch_facts(event_store: MagicMock) -> list[tuple]:
        from orchestrator.event_store import EventType

        return [
            (call.kwargs['data']['runner_reason'], call.kwargs['data']['base_relation'])
            for call in event_store.emit.call_args_list
            if call.args[0] == EventType.merge_verify
        ]

    async def test_per_test_cold_shadow_row(
        self, shadow_git_ops: GitOps, shadow_git_repo: Path,
    ) -> None:
        from _merge_lane_fakes import FakeVerifier

        from orchestrator.merge_lane.shadow import _run_cold_shadow_verify

        head = await _shadow_head_sha(shadow_git_ops.project_root)
        event_store = MagicMock()
        await _run_cold_shadow_verify(
            shadow_git_ops, self._req(shadow_git_repo), head, event_store,
            verifier=FakeVerifier(),
        )
        assert self._dispatch_facts(event_store) == [('local_only_rule', None)]

    async def test_suite_cold_shadow_row(
        self, shadow_git_ops: GitOps, shadow_git_repo: Path,
    ) -> None:
        from _merge_lane_fakes import FakeVerifier

        from orchestrator.merge_lane.shadow import _run_cold_shadow_verify_suite

        head = await _shadow_head_sha(shadow_git_ops.project_root)
        event_store = MagicMock()
        await _run_cold_shadow_verify_suite(
            shadow_git_ops, self._req(shadow_git_repo), head, event_store,
            verifier=FakeVerifier(),
        )
        assert self._dispatch_facts(event_store) == [('local_only_rule', None)]


def test_merge_shadow_exports_moved_public_symbols() -> None:
    from orchestrator.merge_lane.shadow import (
        _LIBTEST_TEST_LINE_RE,
        _NEXTEST_SUMMARY_LINE_RE,
        _NEXTEST_TEST_LINE_RE,
        _WARM_COLD_SHADOW_SENTINEL,
        _WARM_COLD_SHADOW_UNPARSEABLE_SENTINEL,
        ShadowCompareDiff,
        ShadowCompareState,
        _alarm_warm_shadow_unparseable,
        _classify_test_status,
        _load_shadow_compare_state,
        _maybe_schedule_shadow_compare,
        _nextest_reported_test_count,
        _persistent_alarm_tests,
        _run_cold_shadow_verify,
        _run_shadow_compare,
        _save_shadow_compare_state,
        _shadow_compare_due,
        _submit_shadow_divergence_escalation,
        diff_per_test_results,
        parse_per_test_results,
    )

    for name, obj in {
        'ShadowCompareState': ShadowCompareState,
        'ShadowCompareDiff': ShadowCompareDiff,
        'parse_per_test_results': parse_per_test_results,
        '_classify_test_status': _classify_test_status,
        '_nextest_reported_test_count': _nextest_reported_test_count,
        '_NEXTEST_TEST_LINE_RE': _NEXTEST_TEST_LINE_RE,
        '_LIBTEST_TEST_LINE_RE': _LIBTEST_TEST_LINE_RE,
        '_NEXTEST_SUMMARY_LINE_RE': _NEXTEST_SUMMARY_LINE_RE,
        'diff_per_test_results': diff_per_test_results,
        '_persistent_alarm_tests': _persistent_alarm_tests,
        '_load_shadow_compare_state': _load_shadow_compare_state,
        '_save_shadow_compare_state': _save_shadow_compare_state,
        '_shadow_compare_due': _shadow_compare_due,
        '_WARM_COLD_SHADOW_SENTINEL': _WARM_COLD_SHADOW_SENTINEL,
        '_WARM_COLD_SHADOW_UNPARSEABLE_SENTINEL': _WARM_COLD_SHADOW_UNPARSEABLE_SENTINEL,
        '_submit_shadow_divergence_escalation': _submit_shadow_divergence_escalation,
        '_alarm_warm_shadow_unparseable': _alarm_warm_shadow_unparseable,
        '_run_cold_shadow_verify': _run_cold_shadow_verify,
        '_run_shadow_compare': _run_shadow_compare,
        '_maybe_schedule_shadow_compare': _maybe_schedule_shadow_compare,
    }.items():
        assert obj is not None, f'{name} must not be None'


def test_merge_shadow_logger_name_is_merge_lane() -> None:
    """The shadow module logs under the lane's one name, 'orchestrator.merge_lane'.

    Every merge-lane module shares it (task 5037), so a
    ``caplog.at_level(..., logger='orchestrator.merge_lane')`` filter
    captures this module's records too.
    """
    import orchestrator.merge_lane.shadow as merge_shadow

    assert merge_shadow.logger.name == 'orchestrator.merge_lane'


# ---------------------------------------------------------------------------
# FIX 2 (task 2886, PRD leaf δ §3.4): off-lane sampling of MAP-LESS lands.
#
# _maybe_schedule_shadow_compare early-returned on empty warm_results, so the
# two populations that CAN actually diverge were NEVER sampled:
#   * trivial-pass lands (ran no suite → empty per-test map), and
#   * remote-verdict lands (verify ran off the warm local _merge-verify lane).
# The empty-warm_results early-return is removed: when cadence is due, a
# map-less land is routed to a COARSE suite-level compare instead of being
# silently skipped.  A land WITH a per-test map still uses the per-test
# _run_shadow_compare (unchanged).
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestScheduleShadowCompareMapLess:
    """FIX 2 scheduling: map-less (empty warm_results) lands are still sampled."""

    async def test_empty_warm_results_schedules_coarse_compare(
        self, tmp_path: Path,
    ) -> None:
        """Empty warm_results + due cadence ⇒ a COARSE compare task is scheduled.

        RED today: ``_maybe_schedule_shadow_compare`` early-returns on empty
        ``warm_results`` (merge_shadow.py ~1162-1163), so no task is ever
        scheduled for a map-less land and ``worker._shadow_compare_tasks`` stays
        empty.  The coarse coroutine must be dispatched via the merge_queue
        reach-back seam (``orchestrator.merge_lane.worker._run_coarse_shadow_compare``),
        NOT the per-test ``_run_shadow_compare``.
        """
        from orchestrator.merge_lane.shadow import _maybe_schedule_shadow_compare

        git_ops = MagicMock()
        config = OrchestratorConfig(
            project_root=tmp_path,
            git=GitConfig(
                warm_verify_shadow_compare=True,
                warm_verify_shadow_compare_every_n_merges=1,
            ),
        )
        req = MagicMock()
        req.config = config

        worker = MagicMock()
        worker._shadow_state_path = tmp_path / 'warm_verify_shadow.json'
        worker._shadow_compare_tasks = set()

        coarse = AsyncMock(return_value=None)
        # The per-test compare MUST NOT be used for a map-less land.
        per_test = AsyncMock(side_effect=AssertionError(
            'per-test _run_shadow_compare must not be scheduled for a map-less land'
        ))

        with (
            # create=True: the reach-back target does not exist until the impl
            # step adds the coroutine + shim re-export; this keeps the RED
            # failure the scheduling assertion, not a patch-time AttributeError.
            patch('orchestrator.merge_lane.shadow._run_coarse_shadow_compare', coarse,
                  create=True),
            patch('orchestrator.merge_lane.shadow._run_shadow_compare', per_test),
        ):
            await _maybe_schedule_shadow_compare(
                worker, git_ops, req, 'commit-sha', {}, None, None,
                verifier=PRODUCTION_VERIFIER,
            )
            assert len(worker._shadow_compare_tasks) == 1, (
                'expected a coarse shadow-compare task to be scheduled for a '
                'map-less (empty warm_results) land'
            )
            task = next(iter(worker._shadow_compare_tasks))
            await task

        per_test.assert_not_called()
        coarse.assert_awaited_once()

    async def test_empty_warm_results_persists_cadence_when_not_due(
        self, tmp_path: Path,
    ) -> None:
        """A map-less land that is NOT yet due still increments persisted cadence.

        With ``every_n_merges=3`` the first map-less land is under cadence: no
        task is scheduled, but the persisted counter must advance to 1 so the
        map-less population contributes to the cadence exactly like a
        map-bearing land (no silent cadence loss).
        """
        from orchestrator.merge_lane.shadow import (
            _load_shadow_compare_state,
            _maybe_schedule_shadow_compare,
        )

        git_ops = MagicMock()
        config = OrchestratorConfig(
            project_root=tmp_path,
            git=GitConfig(
                warm_verify_shadow_compare=True,
                warm_verify_shadow_compare_every_n_merges=3,
                # Isolate the count leg: push the nightly-timer leg far into the
                # future so it never fires (last_shadow_run_at starts at 0.0, so
                # a default 86400 s interval would trivially be "due" against a
                # 2026 wall clock and mask the count-leg cadence under test).
                warm_verify_shadow_compare_nightly_interval_secs=1e12,
            ),
        )
        req = MagicMock()
        req.config = config

        worker = MagicMock()
        worker._shadow_state_path = tmp_path / 'warm_verify_shadow.json'
        worker._shadow_compare_tasks = set()

        coarse = AsyncMock(return_value=None)
        with patch('orchestrator.merge_lane.shadow._run_coarse_shadow_compare', coarse,
                   create=True):
            await _maybe_schedule_shadow_compare(
                worker, git_ops, req, 'commit-sha', {}, None, None,
                verifier=PRODUCTION_VERIFIER,
            )

        assert len(worker._shadow_compare_tasks) == 0, (
            'under cadence (1 of 3), no compare task should be scheduled'
        )
        coarse.assert_not_awaited()
        state = _load_shadow_compare_state(worker._shadow_state_path)
        assert state.merges_since_last_shadow == 1, (
            'a map-less land must still advance the persisted cadence counter'
        )


@pytest.mark.asyncio
class TestCoarseShadowCompare:
    """FIX 2: the COARSE suite-level compare coroutine (task 2886, step-9/10).

    A map-less warm-passed land (trivial-pass / remote-verdict) is compared
    against a cold FULL-gate verify.  The warm land implicitly PASSED (it
    landed), so:

    * cold FULL-gate FAIL  ⇒ born-at-L2 suspected-red alarm,
    * cold FULL-gate PASS  ⇒ ``verdict_parity_ok`` (coarse=True),
    * empty/unparseable cold ⇒ inconclusive no-op (build/compile/infra hiccup —
      mirrors ``_run_shadow_compare``'s inconclusive guard).

    The cold FULL-gate verify is exercised through the merge_queue reach-back
    seam (``orchestrator.merge_lane.worker._run_cold_shadow_verify_suite``) so a test
    patch controls the suite-level :class:`VerifyResult` without shelling out.
    """

    @staticmethod
    def _req() -> MagicMock:
        req = MagicMock()
        req.task_id = 'task-coarse-shadow'
        req.task_files = None
        req.module_configs = []
        return req

    @staticmethod
    def _esc_queue() -> MagicMock:
        eq = MagicMock()
        eq.has_open_l1.return_value = False
        eq.make_id.side_effect = lambda sentinel: f'id::{sentinel}'
        return eq

    async def test_cold_fail_vs_warm_passed_alarms_born_at_l2(self) -> None:
        """cold FULL-gate FAIL on a map-less warm-passed land ⇒ born-at-L2 alarm."""
        from orchestrator.event_store import EventType
        from orchestrator.merge_lane.shadow import _run_coarse_shadow_compare

        git_ops = MagicMock()
        req = self._req()
        esc_queue = self._esc_queue()
        event_store = MagicMock()

        # Cold suite genuinely RAN (FAIL + PASS lines) and FAILED.
        cold_fail = VerifyResult(
            passed=False,
            test_output='FAIL [0.20s] pkg mod::test_x\nPASS [0.01s] pkg mod::test_y',
            lint_output='', type_output='', summary='cold full-gate suite failed',
        )
        with patch(
            'orchestrator.merge_lane.shadow._run_cold_shadow_verify_suite',
            AsyncMock(return_value=cold_fail), create=True,
        ):
            await _run_coarse_shadow_compare(
                git_ops, req, 'deadbeefcafef00d', esc_queue, event_store,
                verifier=PRODUCTION_VERIFIER,
            )

        esc_queue.submit.assert_called_once()
        esc = esc_queue.submit.call_args.args[0]
        assert esc.level == 2, 'coarse divergence must be born at L2'
        assert esc.severity == 'critical'
        assert esc.agent_role.startswith('orchestrator-'), (
            'agent_role must carry the orchestrator- harness-sentinel prefix'
        )
        blob = f'{esc.summary}\n{esc.detail}'
        assert 'deadbeef' in blob, 'escalation must name the merge commit'
        assert 'landed' in blob.lower(), (
            'detail must state the warm merge ALREADY LANDED'
        )
        assert 'main' in blob.lower(), 'detail must state main may be red'
        # A divergence alarm must NOT also emit a parity-ok event.
        for call in event_store.emit.call_args_list:
            assert call.args[0] != EventType.verdict_parity_ok

    async def test_cold_pass_emits_coarse_parity_ok_no_alarm(self) -> None:
        """cold FULL-gate PASS ⇒ verdict_parity_ok(coarse=True), no escalation."""
        from orchestrator.event_store import EventType
        from orchestrator.merge_lane.shadow import _run_coarse_shadow_compare

        git_ops = MagicMock()
        req = self._req()
        esc_queue = self._esc_queue()
        event_store = MagicMock()

        cold_pass = VerifyResult(
            passed=True,
            test_output='PASS [0.01s] pkg mod::test_x\nPASS [0.02s] pkg mod::test_y',
            lint_output='', type_output='', summary='cold full-gate suite passed',
        )
        with patch(
            'orchestrator.merge_lane.shadow._run_cold_shadow_verify_suite',
            AsyncMock(return_value=cold_pass), create=True,
        ):
            await _run_coarse_shadow_compare(
                git_ops, req, 'cafef00ddeadbeef', esc_queue, event_store,
                verifier=PRODUCTION_VERIFIER,
            )

        esc_queue.submit.assert_not_called()
        event_store.emit.assert_called_once()
        assert event_store.emit.call_args.args[0] == EventType.verdict_parity_ok
        data = event_store.emit.call_args.kwargs['data']
        assert data.get('coarse') is True, (
            'the coarse parity-ok event must carry a coarse=True flag'
        )

    async def test_empty_cold_is_inconclusive_no_alarm_no_event(self) -> None:
        """Empty/unparseable cold with NO build category (OOM/transport/disk
        hiccup in the throwaway worktree) ⇒ inconclusive no-op."""
        from orchestrator.merge_lane.shadow import _run_coarse_shadow_compare

        git_ops = MagicMock()
        req = self._req()
        esc_queue = self._esc_queue()
        event_store = MagicMock()

        # Cold leg produced no parseable map AND carries no recognised build
        # category (an OOM/transport/disk hiccup in the throwaway worktree, not a
        # genuine warm-pass/cold-fail flip) → must NOT alarm.
        cold_broken = VerifyResult(
            passed=False,
            test_output='Killed (OOM): the throwaway verify worktree ran out of memory\n',
            lint_output='', type_output='', summary='cold verify infra hiccup',
            category='',
        )
        with patch(
            'orchestrator.merge_lane.shadow._run_cold_shadow_verify_suite',
            AsyncMock(return_value=cold_broken), create=True,
        ):
            await _run_coarse_shadow_compare(
                git_ops, req, 'facefeed12345678', esc_queue, event_store,
                verifier=PRODUCTION_VERIFIER,
            )

        esc_queue.submit.assert_not_called()
        event_store.emit.assert_not_called()

    async def test_cold_build_failure_no_map_alarms_born_at_l2(self) -> None:
        """A cold FULL-gate FAIL with a build/compile category but ZERO parseable
        test lines (the landed commit does not build) ⇒ born-at-L2 alarm, NOT a
        swallowed inconclusive (task 2886 reviewer robustness amendment).

        For the map-less population this coarse path is the SOLE detector, so a
        red main whose commit never compiled must not be silently dropped.
        """
        from orchestrator.event_store import EventType
        from orchestrator.merge_lane.shadow import _run_coarse_shadow_compare

        git_ops = MagicMock()
        req = self._req()
        esc_queue = self._esc_queue()
        event_store = MagicMock()

        # Suite NEVER BUILT: compile error emits build errors + zero test lines,
        # so parse_per_test_results() is empty — but the category identifies a
        # genuine build failure of the landed commit.
        cold_build_fail = VerifyResult(
            passed=False,
            test_output='error[E0433]: failed to resolve: use of undeclared crate\n',
            lint_output='', type_output='', summary='cold FULL-gate build failed',
            category='compile_error',
        )
        with patch(
            'orchestrator.merge_lane.shadow._run_cold_shadow_verify_suite',
            AsyncMock(return_value=cold_build_fail), create=True,
        ):
            await _run_coarse_shadow_compare(
                git_ops, req, 'badc0de099887766', esc_queue, event_store,
                verifier=PRODUCTION_VERIFIER,
            )

        # Born-at-L2 alarm fired despite the empty per-test map.
        esc_queue.submit.assert_called_once()
        esc = esc_queue.submit.call_args.args[0]
        assert esc.level == 2, 'a build-never-built cold FAIL must be born at L2'
        assert esc.severity == 'critical'
        assert 'badc0de0' in f'{esc.summary}\n{esc.detail}'
        # It is an alarm, not a parity-ok.
        for call in event_store.emit.call_args_list:
            assert call.args[0] != EventType.verdict_parity_ok

    async def test_infra_category_no_map_is_inconclusive_no_alarm(self) -> None:
        """A cold FAIL with an INFRA-transient category (e.g. disk_full) and no
        parseable map stays inconclusive — infra hiccups must NOT alarm even
        though they carry a category (guards against over-alarming)."""
        from orchestrator.merge_lane.shadow import _run_coarse_shadow_compare

        git_ops = MagicMock()
        req = self._req()
        esc_queue = self._esc_queue()
        event_store = MagicMock()

        cold_infra = VerifyResult(
            passed=False,
            test_output='No space left on device while writing target/\n',
            lint_output='', type_output='', summary='cold verify disk full',
            category='disk_full',
        )
        with patch(
            'orchestrator.merge_lane.shadow._run_cold_shadow_verify_suite',
            AsyncMock(return_value=cold_infra), create=True,
        ):
            await _run_coarse_shadow_compare(
                git_ops, req, 'd15cfull01020304', esc_queue, event_store,
                verifier=PRODUCTION_VERIFIER,
            )

        esc_queue.submit.assert_not_called()
        event_store.emit.assert_not_called()

    @pytest.mark.parametrize(
        'category',
        [FailureCategory.LINT_ERROR, FailureCategory.TYPE_ERROR, FailureCategory.INFRA_ABORT],
    )
    async def test_task_4843_category_no_map_is_inconclusive_no_alarm(
        self, category: FailureCategory,
    ) -> None:
        """Lint, type and abort reds are not build-STAGE failures: with no
        parseable map they stay inconclusive, as unknown_test_failure always
        did, instead of newly alarming a suspected red main. The build set is
        hand-enumerated, so admitting one must be a loud, deliberate edit."""
        from orchestrator.merge_lane.shadow import _run_coarse_shadow_compare

        esc_queue = self._esc_queue()
        event_store = MagicMock()
        cold_red = VerifyResult(
            passed=False, test_output='', lint_output='', type_output='',
            summary='cold verify red', category=category.value,
        )
        with patch(
            'orchestrator.merge_lane.shadow._run_cold_shadow_verify_suite',
            AsyncMock(return_value=cold_red), create=True,
        ):
            await _run_coarse_shadow_compare(
                MagicMock(), self._req(), 'd15cfull01020304', esc_queue, event_store,
                verifier=PRODUCTION_VERIFIER,
            )

        esc_queue.submit.assert_not_called()
        event_store.emit.assert_not_called()

    async def test_cold_leg_exception_is_swallowed(self) -> None:
        """A cold-leg exception is swallowed (WARNING) — never crashes the worker."""
        from orchestrator.merge_lane.shadow import _run_coarse_shadow_compare

        git_ops = MagicMock()
        req = self._req()
        esc_queue = self._esc_queue()
        event_store = MagicMock()

        with patch(
            'orchestrator.merge_lane.shadow._run_cold_shadow_verify_suite',
            AsyncMock(side_effect=RuntimeError('cold worktree exploded')),
            create=True,
        ):
            # Must NOT raise.
            await _run_coarse_shadow_compare(
                git_ops, req, 'c0ffee00c0ffee00', esc_queue, event_store,
                verifier=PRODUCTION_VERIFIER,
            )

        esc_queue.submit.assert_not_called()
        event_store.emit.assert_not_called()


# ---------------------------------------------------------------------------
# task 3018 (steps 9-10): a LIVE cold-shadow throwaway worktree must survive a
# concurrent periodic reap.
#
# Task 3018 promoted `reap_orphaned_merge_worktrees` from a startup-only sweep
# to a steady-state one fired from the merge worker's `_heartbeat_loop`, which
# silently turned the worktree grace (LaneTimingBudgets.worktree_grace_secs)
# from a *detection*
# threshold into a *destruction* deadline.  The cold-shadow throwaway
# `_merge-<uuid>` worktree is neither registered in `_owned_merge_worktrees`
# nor touched by `_touch_owned_merge_worktrees`, so its measured age is real
# elapsed time and the reap's only remaining liveness gate is the per-lane
# merge-verify flock consulted by `remove_merge_worktree_guarded` (the C1
# primitive the reaper routes through).
#
# These fixtures deliberately use a REAL git repo + REAL throwaway worktree
# (not the MagicMock git_ops the reach-back tests above use) so that
# `lane_lock_path(wt)` names a real file and the flock contention is genuine —
# a mocked git_ops cannot exercise a real lock.  Adapted from the fixture
# pattern in test_remove_merge_worktree_guarded.py:46-84.
# ---------------------------------------------------------------------------


async def _shadow_head_sha(repo: Path) -> str:
    rc, out, _ = await _run(['git', 'rev-parse', 'HEAD'], cwd=repo)
    assert rc == 0
    return out.strip()


@pytest.fixture
def shadow_git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def shadow_git_ops(shadow_git_repo: Path) -> GitOps:
    git_config = GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
    )
    return GitOps(git_config, shadow_git_repo)


@pytest.mark.asyncio
class TestColdShadowVerifyHoldsLaneLease:
    """_run_cold_shadow_verify must hold merge_verify_lease(lane_dir=wt) (3018).

    The lane flock is the codebase's canonical "this tree is live" signal —
    it is exactly what `remove_merge_worktree_guarded`'s acquire-then-remove
    C1 primitive consults (git_ops.py:8486).  Holding it across the cold
    verify makes the throwaway tree's protection independent of how long the
    verify runs, rather than resting on an age heuristic.
    """

    async def test_live_cold_shadow_worktree_survives_concurrent_reap(
        self, shadow_git_ops: GitOps, shadow_git_repo: Path,
    ) -> None:
        """A periodic reap firing mid-verify must be REFUSED, and the tree must
        still be cleaned up once the verify returns.

        Three assertions, in order of load-bearingness:

        (a) the simulated sweep's outcome is ``'skipped_lease_held'`` — a
            concurrent periodic reap CANNOT delete the checkout out from under
            a running cold verify.  This is the assertion that goes RED today:
            with no lease held, the sweep acquires the uncontended
            ``<wt>.lock`` and returns ``'removed'``.
        (b) the worktree still existed at that moment (the skip was real, not
            an artefact of the tree already being gone).
        (c) AFTER `_run_cold_shadow_verify` returns the worktree is GONE —
            pinning that the lease is released BEFORE the existing
            ``finally: cleanup_merge_worktree(wt)``.  If the lease wrapped the
            finally too, the guarded removal's NON-BLOCKING acquire would fail
            against OURSELVES and return ``'skipped_lease_held'``, leaking the
            very tree the finally exists to remove — a worse leak than the one
            being fixed.  (c) passes vacuously in the RED state, which is why
            (a) leads.
        """
        from orchestrator.merge_lane.shadow import _run_cold_shadow_verify

        head = await _shadow_head_sha(shadow_git_ops.project_root)
        recorded: list[tuple[str, bool, Path]] = []

        async def _reaping_scoped(worktree: Path, *args, **kwargs) -> VerifyResult:
            # Simulate the task-3018 periodic sweep firing WHILE the cold
            # verify is running, via the very primitive
            # reap_orphaned_merge_worktrees routes its removals through.
            outcome = await shadow_git_ops.remove_merge_worktree_guarded(
                worktree, reason='periodic-reap-sim',
            )
            recorded.append((outcome, worktree.exists(), worktree))
            return VerifyResult(
                passed=True,
                test_output='PASS [0.01s] pkg cold::marker',
                lint_output='', type_output='', summary='cold',
            )

        req = MagicMock()
        req.task_id = 'task-3018-cold-lease'
        req.task_files = None
        req.module_configs = []
        req.config = OrchestratorConfig(project_root=shadow_git_repo)

        with patch(
            'orchestrator.merge_lane.worker.run_scoped_verification', _reaping_scoped,
        ):
            result = await _run_cold_shadow_verify(shadow_git_ops, req, head, None, verifier=PRODUCTION_VERIFIER)

        assert recorded, (
            'the patched run_scoped_verification never ran, so the concurrent '
            'reap was never simulated — the test proves nothing'
        )
        outcome, existed_mid_verify, wt = recorded[0]
        assert outcome == 'skipped_lease_held', (
            f'a periodic reap firing during a LIVE cold shadow verify must be '
            f'refused by the lane flock, got {outcome!r} — the throwaway '
            f'worktree at {wt} would have been deleted out from under the '
            f'running verify'
        )
        assert existed_mid_verify is True, (
            f'the throwaway worktree {wt} must still exist at the moment the '
            f'reap is refused (otherwise the skip is vacuous)'
        )
        assert not wt.exists(), (
            f'the lease must be released BEFORE the finally-block '
            f'cleanup_merge_worktree, else the cleanup skips on our own lease '
            f'and leaks {wt}'
        )
        assert result == {'pkg cold::marker': 'pass'}, (
            f'the cold verify must still return its parsed per-test results '
            f'unchanged, got {result!r}'
        )
