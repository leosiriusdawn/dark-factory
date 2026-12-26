"""The contract of ``merge_lane/main_health_probe.py`` (PRD κ part 2, task 5040).

The module answers one question for a failed post-merge verify -- does bare
main fail the same way? It is driven here through its public names alone:

- ``classify_main_health_red``, the synchronous classifier;
- ``spawn_main_health_probe``, which puts the off-critical-path classifier in
  flight, or declines to;
- the deferred probe's verdict: a confirmed, still-fresh break goes to the
  handles' ``auto_heal`` callback, else to
  ``file_main_health_escalation``, the dedup'd L1 filer.

What the lane does about a confirmed break (the auto-heal policy) is the
worker's, not this module's: it reaches the probe only as that callback.

Bare main's verdict is scripted by seeding the process-wide probe cache that
``verify.py::verify_failure_is_preexisting_on_main`` answers from before it
pays for a worktree, so the real classifier runs and nothing under test is
patched. Every expected value is today's ``SpeculativeMergeWorker``
behaviour; none is new.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from os.path import commonprefix
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _main_probe_doubles import MainProbeHarness, script_bare_main
from _orch_helpers import make_placeholder_future, wait_responsive
from escalation.queue import EscalationQueue
from shared.branch_names import QueuedBranch
from shared.chain_telemetry import RedMainAttribution
from shared.elision import elision_marker
from shared.runs_read.merge_lane import chain_telemetry_in_window
from shared.runs_read.query import Read, read_runs_db
from shared.testing_elision import ends_in_elided

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import EphemeralWorktreeError, GitOps
from orchestrator.main_health_actions import MainHealthNextAction
from orchestrator.merge_lane.disposition import MergeFailureDisposition
from orchestrator.merge_lane.main_health_probe import (
    MAIN_HEALTH_RED_REASON_PREFIX,
    MainHealthProbeHandles,
    classify_main_health_red,
    file_main_health_escalation,
    spawn_main_health_probe,
)
from orchestrator.merge_lane.types import (
    MergeOutcome,
    MergeRequest,
)
from orchestrator.triage_text import CAUSE_CHARS, SUMMARY_CHARS
from orchestrator.verify import _PROBE_CACHE, VerifyResult, clear_main_probe_caches
from orchestrator.verify_categories import PREEXISTING_BREAK_SKIP_CATEGORIES
from orchestrator.workflow import (
    _normalize_cause_hint,
    compute_preexisting_main_break_fingerprint,
)

MAIN_SHA = 'cafecafe1234567890deadbeef'

COMPILE_ERROR = VerifyResult(
    passed=False,
    test_output='',
    lint_output='',
    type_output='error TS2322: StatusBar.tsx:12',
    summary='tsc failed',
    cause_hint='error TS2322: StatusBar.tsx',
    category='compile_error',
)


@pytest.fixture(autouse=True)
def _fresh_probe_caches() -> Iterator[None]:
    clear_main_probe_caches()
    yield
    clear_main_probe_caches()


def _config(
    tmp_path: Path, *, escalate_preexisting: bool = True, deferred_main_probe_max_concurrent: int = 1,
) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=tmp_path,
        max_concurrent_tasks=1,
        escalate_preexisting_main_break=escalate_preexisting,
        deferred_main_probe_max_concurrent=deferred_main_probe_max_concurrent,
        git=GitConfig(
            main_branch='main', branch_prefix='task/', remote='origin',
            worktree_dir='.worktrees',
        ),
    )


def _git_ops(tmp_path: Path, main_sha: str = MAIN_SHA) -> GitOps:
    git_ops = MagicMock(spec=GitOps)
    git_ops.project_root = tmp_path
    git_ops.get_main_sha = AsyncMock(return_value=main_sha)
    return git_ops


def _request(tmp_path: Path, config: OrchestratorConfig, task_id: str = '99') -> MergeRequest:
    worktree = tmp_path / 'task-wt'
    worktree.mkdir(exist_ok=True)
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(f'task/{task_id}', config.git.branch_prefix),
        worktree=worktree,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=make_placeholder_future(),
        lane='normal',
    )


def _script_bare_main(verify: VerifyResult, *, fails: bool, main_sha: str = MAIN_SHA) -> None:
    """Bare main at *main_sha* fails *verify*'s signature, or passes."""
    key = (main_sha, verify.category or '', _normalize_cause_hint(verify.cause_hint))
    _PROBE_CACHE[key] = (time.monotonic(), fails)


def _confirmed_break(verify: VerifyResult, *, fingerprint: str) -> MergeOutcome:
    """The outcome a probe builds for a confirmed break."""
    return MergeOutcome(
        'blocked',
        reason=f'{MAIN_HEALTH_RED_REASON_PREFIX} (category={verify.category!r}): {verify.cause_hint}',
        failure_category=verify.category,
        failure_cause_hint=verify.cause_hint,
        dedupe_fingerprint=fingerprint,
        disposition=MergeFailureDisposition.MAIN_RED,
    )


# ---------------------------------------------------------------------------
# (a) classify_main_health_red


class TestClassifyMainHealthRed:
    def test_a_failure_bare_main_shares_is_a_main_health_red_block(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        _script_bare_main(COMPILE_ERROR, fails=True)

        outcome = asyncio.run(classify_main_health_red(
            _git_ops(tmp_path), _request(tmp_path, config), COMPILE_ERROR,
        ))

        assert outcome is not None
        assert outcome.status == 'blocked'
        assert outcome.reason.startswith(MAIN_HEALTH_RED_REASON_PREFIX)
        assert outcome.failure_category == 'compile_error'
        assert outcome.failure_cause_hint == COMPILE_ERROR.cause_hint
        assert outcome.dedupe_fingerprint == compute_preexisting_main_break_fingerprint(
            'compile_error', COMPILE_ERROR.cause_hint, MAIN_SHA,
        )
        assert outcome.disposition is MergeFailureDisposition.MAIN_RED

    def test_a_failure_bare_main_passes_is_left_to_the_task(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        _script_bare_main(COMPILE_ERROR, fails=False)

        outcome = asyncio.run(classify_main_health_red(
            _git_ops(tmp_path), _request(tmp_path, config), COMPILE_ERROR,
        ))

        assert outcome is None


# ---------------------------------------------------------------------------
# (b) spawn_main_health_probe


def _skipped_cases() -> list[tuple[str, bool, VerifyResult]]:
    return [
        ('feature off', False, COMPILE_ERROR),
        ('timed out', True, dataclasses.replace(COMPILE_ERROR, timed_out=True)),
        *(
            (f'{category} is never probed', True,
             dataclasses.replace(COMPILE_ERROR, category=str(category)))
            for category in sorted(PREEXISTING_BREAK_SKIP_CATEGORIES)
        ),
    ]


class TestSpawnMainHealthProbe:
    @pytest.mark.parametrize(
        ('escalate_preexisting', 'verify'),
        [case[1:] for case in _skipped_cases()],
        ids=[case[0] for case in _skipped_cases()],
    )
    def test_a_skipped_classification_spawns_nothing(
        self, tmp_path: Path, escalate_preexisting: bool, verify: VerifyResult,
    ) -> None:
        config = _config(tmp_path, escalate_preexisting=escalate_preexisting)
        handles = MainHealthProbeHandles(background_tasks=set())

        async def spawn() -> bool:
            return spawn_main_health_probe(
                handles, _git_ops(tmp_path), _request(tmp_path, config), verify,
            )

        assert asyncio.run(spawn()) is False
        assert handles.background_tasks == set()

    def test_a_classifiable_failure_puts_exactly_one_probe_in_flight(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        _script_bare_main(COMPILE_ERROR, fails=False)
        handles = MainHealthProbeHandles(background_tasks=set())

        async def spawn_and_settle() -> tuple[bool, int]:
            spawned = spawn_main_health_probe(
                handles, _git_ops(tmp_path), _request(tmp_path, config), COMPILE_ERROR,
            )
            in_flight = set(handles.background_tasks)
            await asyncio.gather(*in_flight)
            return spawned, len(in_flight)

        assert asyncio.run(spawn_and_settle()) == (True, 1)
        assert handles.background_tasks == set()


# ---------------------------------------------------------------------------
# (c) The deferred probe's verdict: the auto-heal callback, or the escalation


def _git_ops_answering(tmp_path: Path, *main_shas: str) -> GitOps:
    """Main HEAD as the probe sees it, then as the staleness re-check sees it."""
    git_ops = _git_ops(tmp_path)
    git_ops.get_main_sha = AsyncMock(side_effect=list(main_shas))
    return git_ops


def _settle_deferred_probe(
    tmp_path: Path, git_ops: GitOps, handles: MainHealthProbeHandles,
    queue: EscalationQueue | None = None, event_store: EventStore | None = None,
) -> None:
    config = _config(tmp_path)

    async def spawn_and_settle() -> None:
        assert spawn_main_health_probe(
            handles, git_ops, _request(tmp_path, config), COMPILE_ERROR,
            escalation_queue=queue, event_store=event_store,
        )
        await asyncio.gather(*handles.background_tasks)

    asyncio.run(spawn_and_settle())


class TestDeferredVerdict:
    def test_a_fresh_break_goes_to_the_auto_heal_callback_alone(self, tmp_path: Path) -> None:
        _script_bare_main(COMPILE_ERROR, fails=True)
        healed: list[tuple[MergeOutcome, MergeRequest]] = []

        async def auto_heal(outcome: MergeOutcome, req: MergeRequest) -> None:
            healed.append((outcome, req))

        queue = EscalationQueue(tmp_path / 'escalations')
        handles = MainHealthProbeHandles(background_tasks=set(), auto_heal=auto_heal)
        _settle_deferred_probe(
            tmp_path, _git_ops_answering(tmp_path, MAIN_SHA, MAIN_SHA), handles, queue,
        )

        [(outcome, req)] = healed
        assert req.task_id == '99'
        assert outcome.reason.startswith(MAIN_HEALTH_RED_REASON_PREFIX)
        assert outcome.dedupe_fingerprint == compute_preexisting_main_break_fingerprint(
            'compile_error', COMPILE_ERROR.cause_hint, MAIN_SHA,
        )
        assert queue.get_pending() == [], 'the callback owns filing'

    def test_without_a_callback_a_fresh_break_files_one_l1(self, tmp_path: Path) -> None:
        _script_bare_main(COMPILE_ERROR, fails=True)
        queue = EscalationQueue(tmp_path / 'escalations')
        handles = MainHealthProbeHandles(background_tasks=set())

        _settle_deferred_probe(
            tmp_path, _git_ops_answering(tmp_path, MAIN_SHA, MAIN_SHA), handles, queue,
        )

        [escalation] = queue.get_pending()
        assert escalation.category == 'preexisting_main_break'
        assert escalation.level == 1
        assert escalation.suggested_action == MainHealthNextAction.NO_FIX_OWNER
        assert escalation.summary.startswith(MAIN_HEALTH_RED_REASON_PREFIX)

    def test_a_break_main_has_moved_past_is_dropped(self, tmp_path: Path) -> None:
        _script_bare_main(COMPILE_ERROR, fails=True)
        healed: list[MergeOutcome] = []

        async def auto_heal(outcome: MergeOutcome, req: MergeRequest) -> None:
            healed.append(outcome)

        queue = EscalationQueue(tmp_path / 'escalations')
        handles = MainHealthProbeHandles(background_tasks=set(), auto_heal=auto_heal)
        _settle_deferred_probe(
            tmp_path, _git_ops_answering(tmp_path, MAIN_SHA, 'beefbeef'), handles, queue,
        )

        assert healed == []
        assert queue.get_pending() == []


# ---------------------------------------------------------------------------
# (e) The merge lane asks bare main at its own role, merge


def _main_failing_differently(tmp_path: Path, config: OrchestratorConfig) -> MainProbeHarness:
    """Bare main fails with no category, so no signature matches and no confirm re-run runs."""
    harness = MainProbeHarness(config, MAIN_SHA, tmp_path / 'probe')
    harness.whole_tree_ids = []
    return harness


class TestMergeLaneProbesBareMainAtMerge:
    def test_the_synchronous_classifier_probes_at_merge(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        harness = _main_failing_differently(tmp_path, config)

        with harness.patched():
            outcome = asyncio.run(classify_main_health_red(
                harness.git_ops, _request(tmp_path, config), COMPILE_ERROR,
            ))

        assert outcome is None
        assert harness.whole_tree_runs[0]['role'] == 'merge'

    def test_the_deferred_probe_probes_at_merge(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        harness = _main_failing_differently(tmp_path, config)
        handles = MainHealthProbeHandles(background_tasks=set())

        async def spawn_and_settle() -> None:
            assert spawn_main_health_probe(
                handles, harness.git_ops, _request(tmp_path, config), COMPILE_ERROR,
            )
            await asyncio.gather(*handles.background_tasks)

        with harness.patched():
            asyncio.run(spawn_and_settle())

        assert harness.whole_tree_runs[0]['role'] == 'merge'


# ---------------------------------------------------------------------------
# (f) Deferred probes take turns; the synchronous probe never waits for one


async def _settle() -> None:
    """Yield to the loop enough times for every runnable task to reach its next await."""
    for _ in range(10):
        await asyncio.sleep(0)


class _GatedMain:
    """One git_ops per probe whose main-SHA lookup, the probe's first await,
    logs its entry, parks until released, then logs its exit."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.log: list[str] = []
        self.entered: dict[str, asyncio.Event] = {}
        self.release: dict[str, asyncio.Event] = {}

    def git_ops(self, task_id: str) -> GitOps:
        entered = self.entered[task_id] = asyncio.Event()
        release = self.release[task_id] = asyncio.Event()

        async def main_sha() -> str:
            self.log.append(f'enter {task_id}')
            entered.set()
            await release.wait()
            self.log.append(f'leave {task_id}')
            return MAIN_SHA

        git_ops = _git_ops(self.tmp_path)
        git_ops.get_main_sha = AsyncMock(side_effect=main_sha)
        return git_ops

    async def wait_entered(self, task_id: str) -> None:
        await wait_responsive(self.entered[task_id].wait(), label=f'probe {task_id} entered')

    def spawn(
        self, handles: MainHealthProbeHandles, config: OrchestratorConfig, task_id: str,
    ) -> bool:
        return spawn_main_health_probe(
            handles, self.git_ops(task_id), _request(self.tmp_path, config, task_id),
            COMPILE_ERROR,
        )


class TestDeferredProbesTakeTurns:
    def test_one_turn_runs_deferred_probes_one_after_the_other(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        _script_bare_main(COMPILE_ERROR, fails=False)
        handles = MainHealthProbeHandles(background_tasks=set())

        async def scenario() -> list[str]:
            main = _GatedMain(tmp_path)
            assert main.spawn(handles, config, '1')
            assert main.spawn(handles, config, '2')
            in_flight = set(handles.background_tasks)
            await main.wait_entered('1')
            await _settle()
            assert not main.entered['2'].is_set()

            main.release['1'].set()
            await main.wait_entered('2')
            main.release['2'].set()
            await wait_responsive(asyncio.gather(*in_flight), label='the deferred probes finished')
            return main.log

        assert asyncio.run(scenario()) == ['enter 1', 'leave 1', 'enter 2', 'leave 2']
        assert handles.background_tasks == set()

    def test_two_turns_run_two_deferred_probes_at_once(self, tmp_path: Path) -> None:
        config = _config(tmp_path, deferred_main_probe_max_concurrent=2)
        _script_bare_main(COMPILE_ERROR, fails=False)
        handles = MainHealthProbeHandles(background_tasks=set())

        async def scenario() -> None:
            main = _GatedMain(tmp_path)
            assert main.spawn(handles, config, '1')
            assert main.spawn(handles, config, '2')
            in_flight = set(handles.background_tasks)
            await main.wait_entered('1')
            await main.wait_entered('2')

            main.release['1'].set()
            main.release['2'].set()
            await wait_responsive(asyncio.gather(*in_flight), label='the deferred probes finished')

        asyncio.run(scenario())
        assert handles.background_tasks == set()

    def test_the_synchronous_classifier_never_waits_for_a_turn(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        _script_bare_main(COMPILE_ERROR, fails=False)
        handles = MainHealthProbeHandles(background_tasks=set())

        async def scenario() -> None:
            main = _GatedMain(tmp_path)
            assert main.spawn(handles, config, '1')
            in_flight = set(handles.background_tasks)
            await main.wait_entered('1')

            synchronous = asyncio.create_task(classify_main_health_red(
                _git_ops(tmp_path), _request(tmp_path, config, '2'), COMPILE_ERROR,
            ))
            await _settle()
            assert synchronous.done()
            assert synchronous.result() is None
            assert not any(task.done() for task in in_flight)

            main.release['1'].set()
            await wait_responsive(asyncio.gather(*in_flight), label='the deferred probes finished')

        asyncio.run(scenario())


# ---------------------------------------------------------------------------
# (f) The answer hook hears an answer, never a dropped probe (review:12427:62f66a42cf8f)


class _Heard:
    """An ``on_answer`` hook that records what it hears."""

    def __init__(self) -> None:
        self.heard: list[bool] = []

    async def __call__(self, is_preexisting: bool) -> None:
        self.heard.append(is_preexisting)


def _main_sha_raises(git_ops: GitOps) -> None:
    git_ops.get_main_sha = AsyncMock(side_effect=RuntimeError('main sha unreadable'))


def _main_sha_empty(git_ops: GitOps) -> None:
    git_ops.get_main_sha = AsyncMock(return_value='')


def _probe_worktree_unavailable(git_ops: GitOps) -> None:
    git_ops.ephemeral_worktree = MagicMock(side_effect=EphemeralWorktreeError('worktree add failed'))


_DROPPED = pytest.mark.parametrize(
    'drop',
    [
        pytest.param(_main_sha_raises, id='main sha raises'),
        pytest.param(_main_sha_empty, id='main sha empty'),
        pytest.param(_probe_worktree_unavailable, id='probe worktree add fails'),
    ],
)


class TestTheProbeTellsOnlyAnAnswer:
    @pytest.mark.parametrize('fails', [True, False])
    def test_an_answered_probe_tells_its_answer(self, tmp_path: Path, fails: bool) -> None:
        config = _config(tmp_path)
        _script_bare_main(COMPILE_ERROR, fails=fails)
        hook = _Heard()

        asyncio.run(classify_main_health_red(
            _git_ops(tmp_path), _request(tmp_path, config), COMPILE_ERROR, on_answer=hook,
        ))

        assert hook.heard == [fails]

    @pytest.mark.defect('review:12427:62f66a42cf8f')
    @_DROPPED
    def test_a_dropped_probe_tells_nothing(self, tmp_path: Path, drop) -> None:
        config = _config(tmp_path)
        git_ops = _git_ops(tmp_path)
        drop(git_ops)
        hook = _Heard()

        outcome = asyncio.run(classify_main_health_red(
            git_ops, _request(tmp_path, config), COMPILE_ERROR, on_answer=hook,
        ))

        assert outcome is None
        assert hook.heard == []

    def _settle_deferred(self, tmp_path: Path, git_ops: GitOps, hook: _Heard, queue: EscalationQueue) -> None:
        config = _config(tmp_path)
        handles = MainHealthProbeHandles(background_tasks=set())

        async def spawn_and_settle() -> None:
            assert spawn_main_health_probe(
                handles, git_ops, _request(tmp_path, config), COMPILE_ERROR,
                escalation_queue=queue, on_answer=hook,
            )
            in_flight = set(handles.background_tasks)
            await wait_responsive(asyncio.gather(*in_flight), label='the deferred probe finished')

        asyncio.run(spawn_and_settle())

    def test_an_answered_deferred_probe_tells_its_answer(self, tmp_path: Path) -> None:
        _script_bare_main(COMPILE_ERROR, fails=False)
        hook = _Heard()
        queue = EscalationQueue(tmp_path / 'escalations')

        self._settle_deferred(tmp_path, _git_ops(tmp_path), hook, queue)

        assert hook.heard == [False]
        assert queue.get_pending() == []

    @pytest.mark.defect('review:12427:62f66a42cf8f')
    @_DROPPED
    def test_a_dropped_deferred_probe_tells_nothing(self, tmp_path: Path, drop) -> None:
        git_ops = _git_ops(tmp_path)
        drop(git_ops)
        hook = _Heard()
        queue = EscalationQueue(tmp_path / 'escalations')

        self._settle_deferred(tmp_path, git_ops, hook, queue)

        assert hook.heard == []
        assert queue.get_pending() == []


# ---------------------------------------------------------------------------
# (d) file_main_health_escalation


class TestFileMainHealthEscalation:
    def test_breaks_of_one_signature_fold_into_one_parent(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        queue = EscalationQueue(tmp_path / 'escalations')
        brk = _confirmed_break(COMPILE_ERROR, fingerprint='fp-main')

        first = file_main_health_escalation(
            queue, _request(tmp_path, config, '1'), brk,
            suggested_action=MainHealthNextAction.NO_FIX_OWNER,
        )
        second = file_main_health_escalation(
            queue, _request(tmp_path, config, '2'), brk,
            suggested_action=MainHealthNextAction.NO_FIX_OWNER,
        )

        assert first is not None
        assert second == first
        assert [esc.id for esc in queue.get_pending()] == [first]

    def test_no_queue_files_nothing(self, tmp_path: Path) -> None:
        assert file_main_health_escalation(
            None, _request(tmp_path, _config(tmp_path)),
            _confirmed_break(COMPILE_ERROR, fingerprint='fp-main'),
            suggested_action=MainHealthNextAction.NO_FIX_OWNER,
        ) is None


# ---------------------------------------------------------------------------
# (e) the triage text a main-health-red block carries


def _leg(i: int) -> str:
    return (
        f'FAILED tests/test_widget_{i}.py::test_roundtrip - AssertionError: '
        'expected the widget to survive a save and reload but the reloaded copy '
        'lost its colour, its label and its position in the layout grid'
    )


def _failing_with_cause(cause_hint: str) -> VerifyResult:
    return dataclasses.replace(COMPILE_ERROR, cause_hint=cause_hint, category='test_failure')


def _main_health_outcome(tmp_path: Path, verify: VerifyResult) -> MergeOutcome:
    config = _config(tmp_path)
    _script_bare_main(verify, fails=True)
    outcome = asyncio.run(classify_main_health_red(
        _git_ops(tmp_path), _request(tmp_path, config), verify,
    ))
    assert outcome is not None
    return outcome


def _cause_line(outcome: MergeOutcome) -> str:
    return outcome.reason.split('\n', 1)[0]


def _cause_part(outcome: MergeOutcome, verify: VerifyResult) -> str:
    first_line = _cause_line(outcome)
    prefix = f'{MAIN_HEALTH_RED_REASON_PREFIX} (category={verify.category!r}): '
    assert first_line.startswith(prefix)
    return first_line[len(prefix):]


class TestMainHealthTriageText:
    def test_a_three_leg_cause_hint_survives_whole_in_the_reason(self, tmp_path: Path) -> None:
        cause_hint = ' | '.join(_leg(i) for i in range(3))
        assert 160 < len(cause_hint) < CAUSE_CHARS
        verify = _failing_with_cause(cause_hint)

        outcome = _main_health_outcome(tmp_path, verify)

        assert _cause_part(outcome, verify) == cause_hint

    def test_an_oversized_cause_hint_ends_in_the_counted_house_marker(self, tmp_path: Path) -> None:
        cause_hint = ' | '.join(_leg(i) for i in range(15))
        assert len(cause_hint) > CAUSE_CHARS
        verify = _failing_with_cause(cause_hint)

        cause_part = _cause_part(_main_health_outcome(tmp_path, verify), verify)

        head = commonprefix([cause_part, cause_hint])
        assert len(cause_part) <= CAUSE_CHARS
        assert cause_part == head + elision_marker(len(cause_hint) - len(head))

    def test_the_filed_summary_of_a_long_reason_is_capped_with_the_marker(self, tmp_path: Path) -> None:
        verify = _failing_with_cause(' | '.join(_leg(i) for i in range(15)))
        outcome = _main_health_outcome(tmp_path, verify)
        assert len(outcome.reason) > SUMMARY_CHARS
        queue = EscalationQueue(tmp_path / 'esc')

        file_main_health_escalation(
            queue, _request(tmp_path, _config(tmp_path)), outcome,
            suggested_action=MainHealthNextAction.NO_FIX_OWNER,
        )

        [esc] = queue.get_pending()
        assert len(esc.summary) <= SUMMARY_CHARS
        assert ends_in_elided(esc.summary, _cause_line(outcome))
        assert esc.detail == outcome.reason

    def test_the_filed_summary_is_the_cause_line_not_the_failure_report(self, tmp_path: Path) -> None:
        outcome = _main_health_outcome(tmp_path, _failing_with_cause(_leg(0)))
        assert '\n' in outcome.reason
        queue = EscalationQueue(tmp_path / 'esc')

        file_main_health_escalation(
            queue, _request(tmp_path, _config(tmp_path)), outcome,
            suggested_action=MainHealthNextAction.NO_FIX_OWNER,
        )

        [esc] = queue.get_pending()
        assert esc.summary == _cause_line(outcome)
        assert esc.detail == outcome.reason

    def test_the_filed_summary_of_a_short_reason_is_the_reason(self, tmp_path: Path) -> None:
        outcome = _confirmed_break(COMPILE_ERROR, fingerprint='fp-short')
        queue = EscalationQueue(tmp_path / 'esc')

        file_main_health_escalation(
            queue, _request(tmp_path, _config(tmp_path)), outcome,
            suggested_action=MainHealthNextAction.NO_FIX_OWNER,
        )

        [esc] = queue.get_pending()
        assert esc.summary == outcome.reason


# ---------------------------------------------------------------------------
# (g) Each merge-lane guard call writes one main_probe row and one INFO line (task 12045)


def _probe_rows(store: EventStore) -> list[dict]:
    return store.fetch_events_by_type(EventType.main_probe)


def _info_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.name == 'orchestrator.main_probe_events' and r.getMessage().startswith('contagion_guard ')
    ]


@pytest.fixture
def info(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.INFO, logger='orchestrator.main_probe_events')
    return caplog


def _generation_request(tmp_path: Path, config: OrchestratorConfig) -> MergeRequest:
    return dataclasses.replace(_request(tmp_path, config), generation=3)


class TestMergeLaneMainProbeEvents:
    @pytest.mark.medium  # the sink runs git for main_tip_age_secs
    def test_the_synchronous_classifier_records_one_row_and_one_line(self, tmp_path: Path, info) -> None:
        config = _config(tmp_path)
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        req = _generation_request(tmp_path, config)
        script_bare_main(COMPILE_ERROR, fails=True, main_sha=MAIN_SHA)

        outcome = asyncio.run(classify_main_health_red(_git_ops(tmp_path), req, COMPILE_ERROR, store))

        assert outcome is not None
        [row] = _probe_rows(store)
        assert (row['task_id'], row['role'], row['phase']) == (req.task_id, 'merge', 'verify')
        data = row['data']
        assert (data['attempt'], data['path'], data['verdict'], data['origin_host']) == (
            3, 'probe_cache_hit', 'inherited', 'local',
        )
        [line] = _info_lines(info)
        assert f'task={req.task_id} role=merge attempt=3 ' in line

    @pytest.mark.medium  # the sink runs git for main_tip_age_secs
    def test_a_remote_origin_is_recorded_as_remote(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        script_bare_main(COMPILE_ERROR, fails=True, main_sha=MAIN_SHA)

        asyncio.run(classify_main_health_red(
            _git_ops(tmp_path), _request(tmp_path, config), COMPILE_ERROR, store,
            origin_is_local=False,
        ))

        [row] = _probe_rows(store)
        assert row['data']['origin_host'] == 'remote'

    @pytest.mark.medium  # the sink runs git for main_tip_age_secs
    def test_the_deferred_probe_records_its_verdict_and_origin(self, tmp_path: Path, info) -> None:
        config = _config(tmp_path)
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        script_bare_main(COMPILE_ERROR, fails=False, main_sha=MAIN_SHA)
        handles = MainHealthProbeHandles(background_tasks=set())

        async def spawn_and_settle() -> None:
            assert spawn_main_health_probe(
                handles, _git_ops(tmp_path), _request(tmp_path, config), COMPILE_ERROR,
                event_store=store, origin_is_local=False,
            )
            await asyncio.gather(*handles.background_tasks)

        asyncio.run(spawn_and_settle())

        [row] = _probe_rows(store)
        assert (row['role'], row['data']['verdict'], row['data']['origin_host']) == (
            'merge', 'task_own', 'remote',
        )
        assert len(_info_lines(info)) == 1

    @pytest.mark.parametrize('category', sorted(PREEXISTING_BREAK_SKIP_CATEGORIES))
    def test_a_classification_skip_writes_no_row(self, tmp_path: Path, category: str, info) -> None:
        config = _config(tmp_path)
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        verify = dataclasses.replace(COMPILE_ERROR, category=str(category))

        outcome = asyncio.run(classify_main_health_red(
            _git_ops(tmp_path), _request(tmp_path, config), verify, store,
        ))

        assert outcome is None
        assert _probe_rows(store) == []
        assert _info_lines(info) == []


# ---------------------------------------------------------------------------
# (h) A main_health_red merge_attempt row names the main SHA it judged red (task 7925)


def _main_health_red_rows(store: EventStore) -> list[dict]:
    return [
        row['data'] for row in store.fetch_events_by_type(EventType.merge_attempt)
        if row['data']['outcome'] == 'main_health_red'
    ]


def _read_red_main_attribution(store: EventStore) -> RedMainAttribution:
    """The store's red mains as the shared chain-telemetry reader counts them."""
    result = read_runs_db(
        store.db_path, chain_telemetry_in_window(since=datetime(2000, 1, 1, tzinfo=UTC)),
    )
    assert isinstance(result, Read), f'{result=}'
    return result.value.red_main_attribution


class TestMainHealthRedNamesItsMainSha:
    @pytest.mark.medium  # the main_probe sink runs git for main_tip_age_secs
    def test_the_synchronous_classifier_names_the_red_main(self, tmp_path: Path) -> None:
        config = _config(tmp_path)
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        script_bare_main(COMPILE_ERROR, fails=True, main_sha=MAIN_SHA)

        asyncio.run(classify_main_health_red(
            _git_ops(tmp_path), _request(tmp_path, config), COMPILE_ERROR, store,
        ))

        [data] = _main_health_red_rows(store)
        assert data['main_sha'] == MAIN_SHA
        assert _read_red_main_attribution(store) == RedMainAttribution(red_mains=1)

    @pytest.mark.medium  # the main_probe sink runs git for main_tip_age_secs
    def test_the_deferred_probe_names_the_red_main(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        script_bare_main(COMPILE_ERROR, fails=True, main_sha=MAIN_SHA)

        _settle_deferred_probe(
            tmp_path, _git_ops_answering(tmp_path, MAIN_SHA, MAIN_SHA),
            MainHealthProbeHandles(background_tasks=set()), event_store=store,
        )

        [data] = _main_health_red_rows(store)
        assert (data['main_sha'], data['origin_host'], data['probe_host']) == (
            MAIN_SHA, 'local', 'local',
        )
        assert _read_red_main_attribution(store) == RedMainAttribution(red_mains=1)
