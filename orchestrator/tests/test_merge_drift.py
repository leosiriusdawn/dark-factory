"""Tests for orchestrator.merge_lane.drift: the Lever-C two-host drift check.

Task 11001 reshaped the check around :class:`DriftCheck`. Every Nth counted
landing makes one check owed; the next landing resting on a remote host's
passing merge verify whose commit is on main samples that commit; the remote
verdict is accepted as that host's leg when the gate breadth is full; and each
leg still owed takes its host's next free slot through the
:class:`~orchestrator.verify_runner.HostAllocator` claimant queue.

The scenes drive a REAL allocator with a 'laptop' double, the local leg through
the injected :class:`~orchestrator.merge_lane.ports.VerifyPort`
(``FakeVerifier``), and read outcomes from the recorded events, the escalation
queue, the allocator's ``host_states()`` and the persisted
:class:`~orchestrator.merge_lane.drift_state.DriftStateStore`.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import subprocess
from collections.abc import AsyncIterator, Callable, Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest
from _drift_lanes import registered_drift_lanes
from _gate_fixtures import TEST_DEPLOYED_SHA, gated_remote_runner
from _git_fixtures import seed_repo
from _leaked_task_shapes import survives_one_cancel
from _merge_lane_fakes import (
    FakeClock,
    FakeVerifier,
    VerifyScript,
    branch_merge_request,
    delegates_to,
    hangs_until,
    lane_scene_config,
    passes,
)
from _merge_worker_drive import make_merge_request
from _orch_helpers import wait_responsive
from _seed_script_stubs import (
    CURRENT_LOCKING_SEED_SCRIPT,
    commit_seed_script,
    make_seed_test_repo,
    persistent_lane_pool_git_config,
    seed_default_warm_base,
    warm_pool_git_config,
)
from _verify_artifact_fixtures import registry_config
from escalation.categories import EscalationCategory
from escalation.queue import EscalationQueue
from shared.project_layout import verify_logs_dir, verify_outcomes_db
from shared.testing_virtual_clock import virtual_clock_test

from orchestrator import verify
from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig, VerifyRunnerConfig
from orchestrator.drift_conclusion import DriftLeg
from orchestrator.env_probe_seam import EnvProbeSeam
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import (
    GitOps,
    MergeVerifyLeaseContended,
    MergeVerifyLeaseHeld,
    WorktreeKind,
)
from orchestrator.leg_outcomes import LegOutcomes
from orchestrator.merge_lane import MergeLane, intake
from orchestrator.merge_lane.drift import DriftCheck, DriftCheckPorts
from orchestrator.merge_lane.drift_state import DriftCheckState, DriftSample, DriftStateStore
from orchestrator.merge_lane.host_quarantine import HostQuarantine
from orchestrator.merge_lane.vouching_verdict import VouchingVerdict
from orchestrator.merge_verify_facts import RunnerReason
from orchestrator.verify import VerifyResult
from orchestrator.verify_cancel import lane_lock_path
from orchestrator.verify_outcome_store import (
    NodeExecution,
    Outcome,
    Stage,
    non_passing,
    run_identity,
)
from orchestrator.verify_runner import (
    DriftDetector,
    HostAllocator,
    RemoteRunner,
    RunnerUnavailable,
    result_to_json,
)
from orchestrator.warm_base_pin_alarm import WARM_BASE_PIN_FAILED_SENTINEL, WarmBasePinAlarm
from orchestrator.warm_base_promote import MERGE_VERIFY_BUILT_AT_REF, PromoteDecision, PromoteReason

pytestmark = pytest.mark.medium

# Lever C explicitly OFF for the drift tests that are not about it (task 4537).
#
# conftest.py::_isolate_orch_config is AUTOUSE and pins ORCH_CONFIG_PATH at this
# repo's OWN dark-factory-orchestrator.yaml, which DECLARES verify_env_probes.
# A real OrchestratorConfig built in a test therefore INHERITS them, and an
# un-pinned env check captures the local fingerprint through
# verify_runner.py::env_probe_local_run, i.e. real create_subprocess_exec calls
# against whatever is on PATH (npx, uv, node, python3, plus the hardcoded
# rustc/cargo/sccache), none of them timeout-bounded and npx reaching the npm
# registry on a cold cache.
#
# Saying "no probes" out loud keeps them hermetic on purpose and by
# construction — the guard order in check_env makes an empty list return
# before it touches a host.
_LEVER_C_OFF: list = []


def _no_pool_git_ops(throwaway: Path, *, main_tip: str = 'drift-sha') -> MagicMock:
    """A GitOps double on a host with no warm-lane pool, minting *throwaway* cold.

    Main stands at *main_tip*, by default the drift scene's sampled sha, and
    descends from nothing, so a sampled commit is on main only when it IS the
    tip, and a drift check runs no leg at a main tip unless a test moves main.
    """
    git_ops = MagicMock()
    git_ops.pool_in_use = MagicMock(return_value=False)
    git_ops.create_ephemeral_verify_worktree = AsyncMock(return_value=throwaway)
    git_ops.cleanup_merge_worktree = AsyncMock()
    git_ops.get_main_sha = AsyncMock(return_value=main_tip)
    git_ops.is_ancestor_checked = AsyncMock(return_value=False)
    git_ops.promote_warm_base_if_due = AsyncMock(return_value=None)
    return git_ops


def _persistent_lane_git_ops(lane: Path, *, main_tip: str = 'drift-sha') -> MagicMock:
    """A GitOps double on a host with a warm-lane pool whose merge verifies run in *lane*,
    the persistent merge-verify lane, reset in place for every local run."""
    git_ops = _no_pool_git_ops(lane, main_tip=main_tip)
    git_ops.pool_in_use.return_value = True
    git_ops.config.persistent_merge_worktree = True
    git_ops.reset_persistent_merge_worktree = AsyncMock(return_value=lane)
    return git_ops


def test_merge_drift_logger_name_is_merge_lane() -> None:
    """The drift module logs under the lane's one name, 'orchestrator.merge_lane'.

    Every merge-lane module shares it (task 5037), so a
    ``caplog.at_level(..., logger='orchestrator.merge_lane')`` filter
    captures this module's records too.
    """
    import orchestrator.merge_lane.drift as merge_drift

    assert merge_drift.logger.name == 'orchestrator.merge_lane'


# ---------------------------------------------------------------------------
# task 4537 step-15: env-divergence detection wired into the LIVE drift path
# ---------------------------------------------------------------------------

_ENV_PROBE_CONFIG: Any = [{'key': 'pyright', 'argv': ['npx', 'pyright', '--version']}]

# Measured on the two real hosts 2026-08-20: the workstation and leo-laptop
# resolve DIFFERENT unpinned pyright builds through bare `npx pyright`.
_LOCAL_PROBE_OUTPUT = {'npx pyright --version': 'pyright 1.1.403\n'}
_REMOTE_PROBE_OUTPUT_MATCHING = dict(_LOCAL_PROBE_OUTPUT)
_REMOTE_PROBE_OUTPUT_SKEWED = {'npx pyright --version': 'pyright 1.1.377\n'}


def _make_env_probe_seam(outputs):
    """async (argv, *, cwd=None) probe seam driven by a joined-argv → stdout map.

    Records every argv it is handed on ``.issued`` so a test can assert that
    the OPERATOR-declared probe reached the host, rather than some hardcoded
    set.  An unmapped command returns rc=127 — the 'command not found' rc
    capture_env_fingerprint normalises a local ENOENT to — so the Rust probes
    read as uniformly-absent on both sides instead of raising.
    """
    issued: list[list[str]] = []

    async def run(argv, *, cwd=None):
        issued.append(list(argv))
        joined = ' '.join(argv)
        if joined in outputs:
            return (0, outputs[joined], '')
        return (127, '', f'{argv[0]}: command not found')

    recording: Any = run
    recording.issued = issued
    return recording


async def _unscoped_seam_tripwire(argv, *, cwd=None):
    """Stand-in for ``_default_subprocess_run`` that must never be called.

    ``check_env`` routes its LOCAL capture through
    ``verify_runner.env_probe_local_run`` (the ``_target_subprocess_env``
    scrub), NOT through ``capture_env_fingerprint``'s own
    ``_default_subprocess_run`` default, which passes no ``env=`` and so
    inherits the orchestrator daemon's ``uv run`` venv activation.  Patching
    the fallback with this keeps the wiring tests off the real machine either
    way, and turns a routing regression into a legible failure instead of a
    surprise `npx pyright --version` against the npm registry.
    """
    raise AssertionError(
        'the local env probe was issued through _default_subprocess_run — the '
        "unscoped seam that inherits the daemon's venv activation, under which "
        f'`python3` resolves .venv/bin/python3 — for argv={argv!r}'
    )


class _RecordingEventStore(EventStore):
    """Records (event_type, data) pairs — the drift path's None-safe sink.

    Subclasses EventStore (skipping its __init__, so no sqlite file is opened)
    rather than duck-typing it: the drift check's ``event_store`` port
    answers ``EventStore | None``, and pyright over ``tests`` is
    clause 2 of this repo's merge-verify type gate.  Same shape as the
    pre-existing ``_FakeEventStore`` stand-ins in this file.
    """

    def __init__(self) -> None:
        object.__init__(self)
        self.emitted: list[tuple] = []

    def emit(
        self,
        event_type: EventType,
        *,
        task_id: str | None = None,
        phase: str | None = None,
        role: str | None = None,
        data: dict | None = None,
        cost_usd: float | None = None,
        duration_ms: int | None = None,
    ) -> None:
        self.emitted.append((event_type, data or {}))

    def types(self) -> list:
        return [t for t, _ in self.emitted]

    def data_for(self, event_type) -> list[dict]:
        return [d for t, d in self.emitted if t == event_type]


class _RecordingEscalationQueue:
    """EscalationQueue stand-in with faithful has_open_l1 dedup semantics."""

    def __init__(self) -> None:
        self.submitted: list = []
        self._seq = 0

    def make_id(self, task_id):
        self._seq += 1
        return f'esc-{task_id}-{self._seq}'

    def submit(self, esc):
        self.submitted.append(esc)

    def has_open_l1(self, task_id, *, category=None):
        return any(
            e.task_id == task_id
            and e.level == 1
            and e.status == 'pending'
            and (category is None or e.category == category)
            for e in self.submitted
        )


# ---------------------------------------------------------------------------
# task 11001: the drift check is owed by the cadence, sampled from a remote
# verdict on main, and runs each owed leg on its host's next free slot
#
# Slot state is read ONLY through HostAllocator.host_states(), the read the
# heartbeat publishes as hosts[...].slot_state.  The local leg is driven
# through the injected VerifyPort (FakeVerifier + hangs_until), so no module
# name is patched.
# ---------------------------------------------------------------------------

_WAIT_SECS = 5.0
_PASS = VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok')


async def _until(predicate: Callable[[], bool]) -> None:
    """Poll *predicate* until it holds, bounded so a RED run fails instead of hanging."""
    async def _poll() -> None:
        while not predicate():
            await asyncio.sleep(0.01)
    await asyncio.wait_for(_poll(), _WAIT_SECS)


async def _settle() -> None:
    """Run the loop until every ready callback has had its turn."""
    for _ in range(5):
        await asyncio.sleep(0)


def _laptop_verdict(sha: str = 'drift-sha', request_id: str = 'req-laptop') -> VouchingVerdict:
    return VouchingVerdict(request_id=request_id, merge_sha=sha, host='laptop')


def _local_verdict(sha: str = 'local-sha', request_id: str = 'req-local') -> VouchingVerdict:
    return VouchingVerdict(request_id=request_id, merge_sha=sha, host='local')


def _remote_double(name: str, verify: AsyncMock) -> MagicMock:
    remote = MagicMock()
    remote.name = name
    remote.is_local = False
    remote.run_merge_verify = verify
    return remote


@dataclasses.dataclass
class _ManualWindow:
    """The drift check's sleep port: it records each window asked for, sets *asked*, and ends when *elapse* is set."""

    requested: list[float] = dataclasses.field(default_factory=list)
    asked: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    elapse: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)

    async def __call__(self, secs: float) -> None:
        self.requested.append(secs)
        self.asked.set()
        await self.elapse.wait()


@dataclasses.dataclass
class _DriftScene:
    """A :class:`DriftCheck` over a git_ops double and a REAL allocator with a 'laptop' double.

    Every check counts each landing (``verify_drift_check_every_n_lands=1``)
    and accepts the laptop's verdict as its leg (``merge_verify_breadth='full'``)
    unless the test says otherwise.
    """

    config: OrchestratorConfig
    git_ops: Any
    remote: MagicMock
    allocator: HostAllocator
    quarantine: set[str]
    store: DriftStateStore
    throwaway_worktree: Path
    event_store: _RecordingEventStore = dataclasses.field(default_factory=_RecordingEventStore)
    escalations: _RecordingEscalationQueue = dataclasses.field(
        default_factory=_RecordingEscalationQueue,
    )
    halt: bool = False
    benched: list[str] = dataclasses.field(default_factory=list)
    slot_when_benched: list[str] = dataclasses.field(default_factory=list)
    window: _ManualWindow = dataclasses.field(default_factory=_ManualWindow)
    promote_decisions: list[tuple[PromoteDecision | None, str]] = dataclasses.field(default_factory=list)

    @classmethod
    def build(
        cls,
        tmp_path: Path,
        *,
        remote_verify: AsyncMock | None = None,
        registry: Iterable[ModuleConfig] = (),
        state_path: Path | None = None,
        git_ops: Any = None,
        project_root: Path | None = None,
        **config: Any,
    ) -> _DriftScene:
        throwaway_worktree = tmp_path / '_throwaway'
        config.setdefault('merge_verify_breadth', 'full')
        config.setdefault('verify_drift_check_every_n_lands', 1)
        config.setdefault('verify_env_probes', _LEVER_C_OFF)
        remote = _remote_double('laptop', remote_verify or AsyncMock(return_value=_PASS))
        quarantine: set[str] = set()
        return cls(
            config=registry_config(
                registry,
                project_root=project_root or tmp_path,
                verify_runners=[
                    VerifyRunnerConfig(
                        name='laptop', ssh_host='laptop.local', git_remote='origin',
                        df_checkout_path='/df',
                    ),
                ],
                **config,
            ),
            git_ops=git_ops if git_ops is not None else _no_pool_git_ops(throwaway_worktree),
            remote=remote,
            allocator=HostAllocator([remote], quarantine=quarantine),
            quarantine=quarantine,
            store=DriftStateStore(state_path),
            throwaway_worktree=throwaway_worktree,
        )

    def check(
        self, verifier: FakeVerifier | None = None, *, allocator: HostAllocator | None = None,
    ) -> DriftCheck:
        hosts = allocator or self.allocator
        local = verifier or FakeVerifier()
        return DriftCheck(self.store, DriftCheckPorts(
            git_ops=lambda: self.git_ops,
            allocator=lambda _config: hosts,
            verifier=lambda: local,
            event_store=lambda: self.event_store,
            escalation_queue=lambda: self.escalations,
            on_unavailable=lambda name, _exc: self._bench(name),
            halted=lambda: self.halt,
            on_promote_decision=self._record_promote,
            sleep=self.window,
        ))

    async def _record_promote(self, decision: PromoteDecision | None, built: str) -> None:
        self.promote_decisions.append((decision, built))

    def add_remote(self, name: str, verify: AsyncMock) -> MagicMock:
        """A second remote *name* beside the laptop; build checks after adding it."""
        remote = _remote_double(name, verify)
        self.allocator = HostAllocator([self.remote, remote], quarantine=self.quarantine)
        return remote

    def _bench(self, name: str) -> None:
        """The lane's sink as the scene's allocator sees it: *name* is quarantined; its slot state then is noted."""
        self.benched.append(name)
        self.slot_when_benched.append(self.slot(name))
        self.quarantine.add(name)

    async def land(
        self,
        check: DriftCheck,
        verdict: VouchingVerdict | None,
        *,
        task_id: str = 'task-11001',
        counted: bool = True,
    ) -> asyncio.Task[None] | None:
        return await check.note_landing(self.config, verdict, task_id=task_id, counted=counted)

    def slot(self, name: str) -> str:
        return next(h['slot_state'] for h in self.allocator.host_states() if h['name'] == name)

    def parity_events(self) -> int:
        return self.event_store.types().count(EventType.verdict_parity_ok)

    def sampled(self) -> list[dict]:
        return self.event_store.data_for(EventType.drift_check_sampled)

    def owed(self) -> list[dict]:
        return self.event_store.data_for(EventType.drift_check_owed)


async def _finished(legs: asyncio.Task[None] | None) -> None:
    """Wait for the drift legs to conclude, reading no clock (task 13411).

    A leg's progress can be child git work, which a starved host stretches
    without bound; a leg that raises surfaces at once, and a real hang is the
    per-test timeout's to report.
    """
    assert legs is not None, 'expected the landing to start the drift legs'
    await legs


_FAR_PAST_ANY_TEST_DEADLINE = 24 * 3600.0


@virtual_clock_test
async def test_the_legs_wait_outlasts_any_wall_clock_bound_and_never_cancels_the_leg() -> None:
    """A correct leg still running a virtual day later is awaited to its end (task 13411).

    A day of loop time is past any deadline a test would set, so no bound in
    _finished survives this, and the virtual clock makes it cost no wall time.
    """
    released = asyncio.Event()

    async def leg() -> None:
        await released.wait()

    legs = asyncio.create_task(leg())
    waiting = asyncio.create_task(_finished(legs))
    await asyncio.sleep(_FAR_PAST_ANY_TEST_DEADLINE)
    assert not waiting.done(), 'the wait gave up on a drift leg that was still running'
    assert not legs.done()
    released.set()
    await waiting
    assert legs.done() and not legs.cancelled()


def _outcomes(scene: _DriftScene) -> list[EventType]:
    """Every outcome event the drift check emitted, in order."""
    outcome_types = {
        EventType.verdict_parity_ok, EventType.drift_check_flaked,
        EventType.drift_check_diverged, EventType.drift_check_fixed_since,
        EventType.drift_check_no_result,
    }
    return [t for t in scene.event_store.types() if t in outcome_types]


def _laptop_takes_the_next_merge(allocator: HostAllocator, scene: _DriftScene) -> bool:
    lease = allocator.acquire_remote()
    return lease is not None and lease.runner is scene.remote


_LOCAL_LINT_RED = VerifyResult(
    passed=False, test_output='', lint_output='E501 line too long\n', type_output='',
    summary='Failures: lint failed', category='lint_error',
    failing_leg_categories=['lint_error'],
)


def _local_runs(*results: VerifyResult) -> FakeVerifier:
    """The local leg's runs in order: the first leg, then any re-runs."""
    return FakeVerifier(sequence=[VerifyScript(result=result) for result in results])


def _run_summary(run: dict) -> tuple:
    return run['leg'], run['host'], run['sha'], run['passed'], run['category']


@pytest.mark.asyncio
class TestDriftCheckSamplesARemoteVerdict:
    """note_landing: one owed check, sampled from a remote verdict on main, legs on claimed slots."""

    async def test_a_check_owed_at_a_local_landing_samples_the_next_laptop_verdict(
        self, tmp_path: Path,
    ) -> None:
        scene = _DriftScene.build(tmp_path)
        gate, entered = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(default=hangs_until(gate, entered=entered))
        check = scene.check(verifier)
        merge = scene.allocator.acquire_local(lambda: None)
        assert merge is not None

        assert await scene.land(check, _local_verdict()) is None
        assert scene.owed() == [{'merge_sha': 'local-sha', 'land_count': 1}]
        assert scene.sampled() == []
        assert scene.store.load() == DriftCheckState(land_count=1, owed=True)

        legs = await scene.land(check, _laptop_verdict(), task_id='task-laptop')
        assert legs is not None
        assert scene.sampled() == [{
            'merge_sha': 'drift-sha',
            'vouching_request_id': 'req-laptop',
            'first_leg_host': 'laptop',
            'first_leg_accepted': True,
            'legs_to_run': ['local'],
        }]
        await _settle()
        assert verifier.entered_count == 0, 'the local leg waits for the merge holding the local slot'
        assert scene.slot('local') == 'busy' and not legs.done(), 'the merge still holds the slot the leg waits for'

        await scene.allocator.release(merge)
        queued = await scene.allocator.acquire(lambda: None, policy='prefer_local')
        assert queued is not None and queued.name == 'laptop', (
            'the released local slot must go to the waiting drift leg, not to the merge queued behind it'
        )
        await wait_responsive(entered.wait(), timeout=_WAIT_SECS, label='drift local leg entered')
        gate.set()
        await _finished(legs)

        assert _outcomes(scene) == [EventType.verdict_parity_ok]
        assert scene.store.load() == DriftCheckState(land_count=2)
        scene.remote.run_merge_verify.assert_not_awaited()
        assert scene.slot('local') == 'free'

    async def test_a_chain_head_is_sampled_only_once_its_tip_is_on_main(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path)
        scene.git_ops.get_main_sha.return_value = 'head-sha'
        check = scene.check()
        tip = _laptop_verdict('tip-sha', 'req-tip')

        assert await scene.land(check, tip, task_id='task-head') is None
        assert scene.sampled() == []

        scene.git_ops.get_main_sha.return_value = 'tip-sha'
        await _finished(await scene.land(check, tip, task_id='task-tip', counted=False))

        (sampled,) = scene.sampled()
        assert (sampled['merge_sha'], sampled['vouching_request_id']) == ('tip-sha', 'req-tip')
        assert scene.store.load().land_count == 1, 'a link landing does not tick the cadence'
        assert _outcomes(scene) == [EventType.verdict_parity_ok]

    async def test_a_walk_that_never_puts_the_tip_on_main_leaves_the_check_owed(
        self, tmp_path: Path,
    ) -> None:
        scene = _DriftScene.build(tmp_path)
        scene.git_ops.get_main_sha.return_value = 'head-sha'
        check = scene.check()

        assert await scene.land(check, _laptop_verdict('tip-sha', 'req-tip')) is None

        assert scene.sampled() == []
        assert scene.store.load() == DriftCheckState(land_count=1, owed=True)

    async def test_a_busy_laptop_does_not_stop_the_check(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path)
        holder = scene.allocator.acquire_remote(name='laptop')
        assert holder is not None

        await _finished(await scene.land(scene.check(), _laptop_verdict()))

        assert _outcomes(scene) == [EventType.verdict_parity_ok]
        assert scene.slot('laptop') == 'busy' and scene.allocator.acquire_remote() is None, (
            'the laptop must still be held by its original holder'
        )
        await scene.allocator.release(holder)
        assert scene.slot('laptop') == 'free'

    async def test_due_landings_owe_one_check_and_one_run(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path)
        gate, entered = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(default=hangs_until(gate, entered=entered))
        check = scene.check(verifier)

        for sha in ('l1', 'l2', 'l3'):
            assert await scene.land(check, _local_verdict(sha)) is None
        legs = await scene.land(check, _laptop_verdict())
        assert legs is not None
        await wait_responsive(entered.wait(), timeout=_WAIT_SECS, label='drift local leg entered')

        again = await scene.land(check, _laptop_verdict(request_id='req-later'))
        assert again is legs, 'a landing while the legs run is served by them'
        assert verifier.entered_count == 1
        gate.set()
        await _finished(legs)

        assert len(scene.owed()) == 1
        assert len(scene.sampled()) == 1
        assert verifier.entered_count == 1
        assert _outcomes(scene) == [EventType.verdict_parity_ok]
        assert scene.store.load() == DriftCheckState(land_count=5)

    async def test_a_laptop_verdict_whose_commit_is_not_on_main_is_not_sampled(
        self, tmp_path: Path,
    ) -> None:
        scene = _DriftScene.build(tmp_path)

        assert await scene.land(scene.check(), _laptop_verdict('rebased-sha')) is None

        assert scene.sampled() == []
        assert scene.store.load() == DriftCheckState(land_count=1, owed=True)
        scene.git_ops.is_ancestor_checked.assert_awaited_with('rebased-sha', 'drift-sha')

    async def test_a_landing_with_no_verdict_owes_but_samples_nothing(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path)

        assert await scene.land(scene.check(), None) is None

        assert scene.owed() == [{'merge_sha': None, 'land_count': 1}]
        assert scene.store.load() == DriftCheckState(land_count=1, owed=True)

    @pytest.mark.parametrize('disabled', ['no-runners', 'zero-cadence', 'negative-cadence'])
    async def test_lever_c_off_or_a_non_positive_cadence_ticks_and_spawns_nothing(
        self, tmp_path: Path, disabled: str,
    ) -> None:
        scene = _DriftScene.build(tmp_path)
        verifier = FakeVerifier()
        check = scene.check(verifier)
        config = {
            'no-runners': registry_config((), project_root=tmp_path, verify_env_probes=_LEVER_C_OFF),
            'zero-cadence': scene.config.model_copy(update={'verify_drift_check_every_n_lands': 0}),
            'negative-cadence': scene.config.model_copy(update={'verify_drift_check_every_n_lands': -1}),
        }[disabled]

        legs = await check.note_landing(config, _laptop_verdict(), task_id='t', counted=True)

        assert legs is None
        assert scene.store.load() == DriftCheckState()
        assert scene.event_store.emitted == []
        assert verifier.entered_count == 0


# ---------------------------------------------------------------------------
# task 2886 fix 1b: the check runs the FULL gate, never a derived task scope
# ---------------------------------------------------------------------------

_ORCH_MC = ModuleConfig(prefix='orchestrator', test_command='uv run --directory orchestrator pytest tests/')
_ESCALATION_MC = ModuleConfig(prefix='escalation', test_command='uv run --directory escalation pytest tests/')
_DRIFT_REGISTRY = [_ESCALATION_MC, _ORCH_MC]
_REGISTRY_PREFIXES = frozenset(mc.prefix for mc in _DRIFT_REGISTRY)


@pytest.mark.asyncio
class TestDriftCheckRunsTheFullGateOnBothLegs:
    """Both legs run the full gate: no leg narrows it to a diff of its host's main."""

    async def test_neither_leg_derives_a_scope_from_its_host(self, tmp_path: Path) -> None:
        """Fix 1b (task 2886, PRD §8δ): a leg scoped to a diff could never see an
        environment difference elsewhere in the gate.  The local leg is handed no
        files and the remote leg's spec carries None, both the full gate (task 7466).
        """
        scene = _DriftScene.build(tmp_path, registry=_DRIFT_REGISTRY, merge_verify_breadth='scoped')
        local_scopes: list[Any] = []

        async def record(_wt: Path, _config: Any, _modules: Any, task_files: Any, **_options: Any) -> VerifyResult:
            local_scopes.append(task_files)
            return _PASS

        verifier = FakeVerifier(delegates_to(record))

        await _finished(await scene.land(scene.check(verifier), _laptop_verdict()))

        assert local_scopes == [()]
        assert scene.remote.run_merge_verify.await_args.args[1].task_files is None


# ---------------------------------------------------------------------------
# task 9922: both drift legs and the local flake gate share the effective
# merge module set
#
# The local leg's run executes every registered module, so a red in any of
# them must map to its subproject for the isolated re-run to confirm it as a
# flake.
# ---------------------------------------------------------------------------

# Module-relative, as pytest prints it from the orchestrator module dir.
_OBSERVED_FLAKE_FILE = 'tests/test_merge_gate_rerun_end_to_end.py'
_OBSERVED_FLAKE_ID = (
    f'{_OBSERVED_FLAKE_FILE}::test_merge_gate_reruns_xdist_loadgroup_failures_by_their_plain_node_ids'
)


def _failing_local_result(node_id: str) -> VerifyResult:
    """A local-leg merge-verify red naming exactly *node_id*, in the
    ``FAILED <nodeid>`` shape the flake gate recovers ids from.
    """
    return VerifyResult(
        passed=False,
        test_output=f'FAILED {node_id}\n',
        lint_output='',
        type_output='',
        summary='Failures: tests failed',
        category='test_failure',
        cause_hint='AssertionError: boom',
        failing_leg_categories=['test_failure'],
    )


_GENUINE_RERUN_RED = VerifyResult(
    passed=False, test_output='FAILED again\n', lint_output='', type_output='',
    summary='Failures: tests failed', category='test_failure',
)


def _registry_scene(tmp_path: Path, **config: Any) -> _DriftScene:
    """A drift scene over the two-module registry.

    The observed test file is materialized in the orchestrator module of the
    throwaway worktree, because the flake gate maps an id to its subproject by
    probing the file on disk.
    """
    scene = _DriftScene.build(tmp_path, registry=_DRIFT_REGISTRY, **config)
    flake_file = scene.throwaway_worktree / 'orchestrator' / _OBSERVED_FLAKE_FILE
    flake_file.parent.mkdir(parents=True, exist_ok=True)
    flake_file.write_text('def test_x():\n    pass\n')
    return scene


async def _check_with_isolated_rerun(scene: _DriftScene, rerun: VerifyResult) -> AsyncMock:
    """Run the drift check with a local red naming the observed id, re-run as *rerun*.

    Returns the isolated re-run engine, so a caller can see which module it ran.
    """
    verifier = FakeVerifier(VerifyScript(result=_failing_local_result(_OBSERVED_FLAKE_ID)))
    rerun_engine = AsyncMock(return_value=rerun)
    with patch.object(verify, 'run_verification', new=rerun_engine):
        await _finished(await scene.land(scene.check(verifier), _laptop_verdict()))
    return rerun_engine


@pytest.mark.asyncio
class TestDriftLegsMapFlakesAgainstTheEffectiveModuleSet:
    """The drift check's local flake gate maps ids against every module the run covered."""

    async def test_a_flake_in_a_registered_module_is_suppressed_and_the_legs_agree(
        self, tmp_path: Path,
    ) -> None:
        scene = _registry_scene(tmp_path)
        await _check_with_isolated_rerun(scene, _PASS)

        parity = scene.event_store.data_for(EventType.verdict_parity_ok)
        assert len(parity) == 1, (
            f'a re-run-green red in the orchestrator module must be suppressed so '
            f'the legs agree; events: {scene.event_store.types()}'
        )
        assert parity[0]['passed'] is True
        assert parity[0]['local_category'] == 'merge_flake_suppressed'

    async def test_both_legs_run_the_whole_registry(self, tmp_path: Path) -> None:
        scene = _registry_scene(tmp_path, merge_verify_breadth='scoped')
        verifier = FakeVerifier()

        await _finished(await scene.land(scene.check(verifier), _laptop_verdict()))

        spec = scene.remote.run_merge_verify.await_args.args[1]
        assert {vc.prefix for vc in spec.verify_commands} == _REGISTRY_PREFIXES
        assert {mc.prefix for mc in verifier.verify_calls[0].module_configs} == _REGISTRY_PREFIXES

    async def test_genuine_red_still_diverges_and_keeps_the_laptop_in_the_pool(
        self, tmp_path: Path,
    ) -> None:
        scene = _registry_scene(tmp_path)
        rerun_engine = await _check_with_isolated_rerun(scene, _GENUINE_RERUN_RED)

        rerun_modules = [awaited.args[2].prefix for awaited in rerun_engine.await_args_list]
        assert rerun_modules == ['orchestrator', 'orchestrator'], (
            'the isolated re-run must decide the verdict of the first local leg '
            'and of its same-commit drift re-run alike'
        )
        assert scene.parity_events() == 0
        assert _outcomes(scene) == [EventType.drift_check_diverged]
        assert _laptop_takes_the_next_merge(scene.allocator, scene), (
            'a drift divergence must leave the laptop to take the next merge verify'
        )


# ---------------------------------------------------------------------------
# task 3018: a LIVE drift-check throwaway worktree must survive a concurrent
# periodic reap.
#
# The drift check's cold local lane is a throwaway `_merge-<uuid>` worktree
# made through `create_ephemeral_verify_worktree`; the per-lane merge-verify
# flock consulted by `remove_merge_worktree_guarded` is its only liveness
# protection.  A REAL git repo and REAL throwaway worktree, so
# `lane_lock_path(wt)` names a real file and the flock contention is genuine.
# ---------------------------------------------------------------------------


@pytest.fixture
def drift_git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def drift_git_ops(drift_git_repo: Path) -> GitOps:
    git_config = GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
    )
    return GitOps(git_config, drift_git_repo)


@pytest.mark.asyncio
class TestDriftCheckHoldsLaneLease:
    """The local leg holds merge_verify_lease(lane_dir=wt) while it verifies (task 3018)."""

    async def test_live_drift_check_worktree_survives_concurrent_reap(
        self, tmp_path: Path, drift_git_ops: GitOps, drift_git_repo: Path,
    ) -> None:
        """A periodic reap firing mid drift-check must be REFUSED, and the tree
        must still be cleaned up once the leg ends.

        (a) the simulated sweep's outcome is ``'skipped_lease_held'``; (b) the
        worktree still existed at that moment, so the skip is real; (c) once
        the leg ends the worktree is GONE, pinning that the lease is released
        before the lane's cleanup, which would otherwise skip on our own lease
        and leak the tree.
        """
        head = await drift_git_ops.get_main_sha()
        recorded: list[tuple[str, bool, Path]] = []

        async def _reaping_scoped(worktree: Path, *_args: Any, **_kwargs: Any) -> VerifyResult:
            outcome = await drift_git_ops.remove_merge_worktree_guarded(
                worktree, reason='periodic-reap-sim',
            )
            recorded.append((outcome, worktree.exists(), worktree))
            return _PASS

        scene = _DriftScene.build(tmp_path, git_ops=drift_git_ops, project_root=drift_git_repo)
        verifier = FakeVerifier(default=delegates_to(_reaping_scoped))

        await _finished(await scene.land(scene.check(verifier), _laptop_verdict(head)))

        assert recorded, 'the local leg never verified, so the concurrent reap was never simulated'
        outcome, existed_mid_verify, wt = recorded[0]
        assert outcome == 'skipped_lease_held', (
            f'a periodic reap firing during a LIVE drift check must be refused '
            f'by the lane flock, got {outcome!r} — the throwaway worktree at '
            f'{wt} would have been deleted out from under the running verify'
        )
        assert existed_mid_verify is True
        assert not wt.exists(), f'the lane must remove its tree once the leg ends; leaked {wt}'


# ---------------------------------------------------------------------------
# task 11479: the local leg runs warm wherever a pool is configured
#
# Real git plus the reify seed-script stubs, a real HostAllocator with a
# 'laptop' double, and the local leg observed through the injected VerifyPort.
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class _WarmLegs:
    """The (worktree, seeded) pair each local leg verified in."""

    seen: list[tuple[Path, bool]] = dataclasses.field(default_factory=list)

    def verifier(self) -> FakeVerifier:
        async def _record_leg(worktree: Path, *_args: Any, **_options: Any) -> VerifyResult:
            self.seen.append((worktree, (worktree / 'target' / 'seeded.bin').exists()))
            return _PASS
        return FakeVerifier(default=delegates_to(_record_leg))


async def _warm_scene(tmp_path: Path, *, warm_base: bool) -> tuple[_DriftScene, str]:
    """A drift scene over a REAL GitOps with a spec warm-lane pool, and main's head."""
    repo = make_seed_test_repo(tmp_path, warm_base=warm_base)
    await commit_seed_script(repo, CURRENT_LOCKING_SEED_SCRIPT)
    git_ops = GitOps(warm_pool_git_config(), repo, merge_spec_warm_lane_pool_size=1)
    scene = _DriftScene.build(
        tmp_path, git_ops=git_ops, project_root=repo,
        state_path=tmp_path / 'drift_check_state.json',
    )
    return scene, await git_ops.get_main_sha()


@pytest.mark.asyncio
class TestDriftCheckLocalLegRunsWarm:
    """With a pool configured the local leg verifies in a CoW-seeded
    ``_driftcheck-<hex>`` tree; it never builds cold."""

    async def test_seedable_local_leg_verifies_in_a_seeded_drift_lane(
        self, tmp_path: Path,
    ) -> None:
        scene, head = await _warm_scene(tmp_path, warm_base=True)
        legs = _WarmLegs()

        await _finished(await scene.land(scene.check(legs.verifier()), _laptop_verdict(head)))

        ((wt, seeded),) = legs.seen
        assert wt.name.startswith(WorktreeKind.DRIFT_CHECK.value)
        assert seeded, 'the local leg must verify a CoW-seeded target/'
        assert scene.parity_events() == 1
        assert scene.store.load() == DriftCheckState(land_count=1)
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'free'}
        assert not wt.exists()
        assert _built_at(scene.git_ops.project_root) is None, 'a seeded lane offers nothing to the warm base'


# ---------------------------------------------------------------------------
# task 13703: a passing local run in the persistent _merge-verify lane offers
# its build to the warm base, after its result is recorded, while it still
# holds its slot and the lane lease, and never on the landing path
# ---------------------------------------------------------------------------

_RECORDING_REFRESH_SCRIPT = """#!/usr/bin/env bash
lane="$(dirname "$1")"
flock -n -E 75 "${lane}.lock" true
rc=$?
case $rc in 0) word=free;; 75) word=held;; *) word="error-$rc";; esac
echo "$word $*" >> "${lane}.refresh-calls"
"""


def _built_at(repo: Path) -> str | None:
    """The commit the warm-base built-at ref names, or None when it is absent."""
    out = subprocess.run(
        ['git', 'rev-parse', '--verify', '--quiet', MERGE_VERIFY_BUILT_AT_REF],
        cwd=repo, capture_output=True, text=True,
    )
    return out.stdout.strip() or None


def _refresh_calls(lane: Path) -> list[str]:
    calls = lane.with_name(lane.name + '.refresh-calls')
    return calls.read_text().splitlines() if calls.exists() else []


async def _persistent_lane_drift_scene(tmp_path: Path, verifier_results: list[VerifyResult]) -> tuple[
    _DriftScene, str, list[Path], FakeVerifier,
]:
    """A drift scene over a REAL GitOps whose merge verifies run in the persistent lane.

    The refresh script records each call beside the lane, with whether the
    lane lock was held. It is committed before any worktree exists, so the
    lane checks it out. The rolling base is a separate, absent directory, so
    its stamp is unreadable and a promote is due.
    """
    repo = make_seed_test_repo(tmp_path, warm_base=False)
    script = repo / 'scripts' / 'refresh-warm-base.sh'
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(_RECORDING_REFRESH_SCRIPT)
    script.chmod(0o755)
    subprocess.run(['git', 'add', 'scripts/refresh-warm-base.sh'], cwd=repo, check=True)
    subprocess.run(['git', 'commit', '-q', '-m', 'add recording refresh script'], cwd=repo, check=True)
    await commit_seed_script(repo, CURRENT_LOCKING_SEED_SCRIPT)
    git_ops = GitOps(
        persistent_lane_pool_git_config(base_target_dir=tmp_path / 'base'), repo,
        warm_lane_pool_size=1, merge_spec_warm_lane_pool_size=1,
    )
    scene = _DriftScene.build(
        tmp_path, git_ops=git_ops, project_root=repo,
        state_path=tmp_path / 'drift_check_state.json',
    )
    seen: list[Path] = []
    results = iter(verifier_results)

    async def _verify(worktree: Path, *_args: Any, **_options: Any) -> VerifyResult:
        seen.append(worktree)
        return next(results)

    return scene, await git_ops.get_main_sha(), seen, FakeVerifier(default=delegates_to(_verify))


@dataclasses.dataclass
class _GatedPromote:
    """A promote that sets *entered* and then waits for *gate*."""

    entered: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    gate: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)

    async def promote(self, *_args: Any) -> None:
        self.entered.set()
        await self.gate.wait()


@pytest.mark.asyncio
class TestAPassingLocalLegPromotesTheWarmBase:
    """A local run that passes in the persistent lane offers the commit it built
    to the warm base (task 13703); a failing or replayed leg offers nothing."""

    async def test_a_passing_leg_pins_its_sample_and_refreshes_under_the_lane_lease(
        self, tmp_path: Path,
    ) -> None:
        scene, head, seen, verifier = await _persistent_lane_drift_scene(tmp_path, [_PASS])
        git_ops = scene.git_ops

        await _finished(await scene.land(scene.check(verifier), _laptop_verdict(head)))

        lane = git_ops.persistent_merge_worktree_path
        assert seen == [lane]
        assert _built_at(git_ops.project_root) == head
        (refresh,) = _refresh_calls(lane)
        assert refresh.startswith('held '), 'the refresh runs while the leg holds the lane lease'
        assert f'--landed-commit {head}' in refresh
        assert scene.parity_events() == 1
        assert scene.store.load() == DriftCheckState(land_count=1)

    async def test_a_leg_that_diverged_offers_nothing(self, tmp_path: Path) -> None:
        scene, head, seen, verifier = await _persistent_lane_drift_scene(
            tmp_path, [_LOCAL_LINT_RED, _LOCAL_LINT_RED],
        )
        git_ops = scene.git_ops

        await _finished(await scene.land(scene.check(verifier), _laptop_verdict(head)))

        lane = git_ops.persistent_merge_worktree_path
        assert seen == [lane, lane]
        assert _outcomes(scene) == [EventType.drift_check_diverged]
        assert _refresh_calls(lane) == []
        assert _built_at(git_ops.project_root) is None
        assert scene.promote_decisions == []

    async def test_a_passing_leg_hands_its_promote_decision_to_the_lane(self, tmp_path: Path) -> None:
        lane = tmp_path / '_merge-verify'
        git_ops = _persistent_lane_git_ops(lane)
        git_ops.promote_warm_base_if_due = AsyncMock(return_value=PromoteDecision(PromoteReason.PIN_FAILED, None))
        scene = _DriftScene.build(tmp_path, git_ops=git_ops)

        await _finished(await scene.land(scene.check(FakeVerifier()), _laptop_verdict()))

        assert scene.promote_decisions == [(PromoteDecision(PromoteReason.PIN_FAILED, None), 'drift-sha')]

    async def test_the_promote_runs_off_the_landing_path_after_the_record_under_the_held_slot(
        self, tmp_path: Path,
    ) -> None:
        lane = tmp_path / '_merge-verify'
        promote = _GatedPromote()
        git_ops = _persistent_lane_git_ops(lane)
        git_ops.promote_warm_base_if_due = AsyncMock(side_effect=promote.promote)
        scene = _DriftScene.build(tmp_path, git_ops=git_ops)

        legs = await scene.land(scene.check(FakeVerifier()), _laptop_verdict())
        assert legs is not None
        await wait_responsive(promote.entered.wait(), timeout=_WAIT_SECS, label='the promote entered')

        assert not legs.done()
        assert scene.slot('local') == 'busy'
        sample = scene.store.load().sample
        assert sample is not None and sample.local is not None, 'the leg is recorded before it promotes'

        promote.gate.set()
        await _finished(legs)

        git_ops.promote_warm_base_if_due.assert_awaited_once_with(lane, 'drift-sha')
        assert scene.slot('local') == 'free'

    async def test_a_descendant_tip_run_that_passes_offers_the_tip_it_built(self, tmp_path: Path) -> None:
        lane = tmp_path / '_merge-verify'
        git_ops = _persistent_lane_git_ops(lane, main_tip='tip-sha')
        git_ops.is_ancestor_checked.return_value = True
        scene = _DriftScene.build(tmp_path, git_ops=git_ops)

        await _finished(await scene.land(
            scene.check(_local_runs(_LOCAL_LINT_RED, _LOCAL_LINT_RED, _PASS)), _laptop_verdict(),
        ))

        assert _outcomes(scene) == [EventType.drift_check_fixed_since]
        git_ops.promote_warm_base_if_due.assert_awaited_once_with(lane, 'tip-sha')

    async def test_a_replayed_leg_runs_nothing_and_offers_nothing(self, tmp_path: Path) -> None:
        lane = tmp_path / '_merge-verify'
        git_ops = _persistent_lane_git_ops(lane)
        scene = _DriftScene.build(tmp_path, git_ops=git_ops, merge_verify_breadth='scoped')
        scene.store.save(_owed_sample(local=_PASS, remote=None))
        verifier = FakeVerifier()

        await _finished(scene.check(verifier).resume(scene.config))

        assert verifier.entered_count == 0
        scene.remote.run_merge_verify.assert_awaited_once()
        git_ops.promote_warm_base_if_due.assert_not_awaited()
        git_ops.reset_persistent_merge_worktree.assert_not_awaited()
        assert scene.promote_decisions == []


# ---------------------------------------------------------------------------
# task 11000: a divergence re-runs the failing leg on its own host, then at a
# descendant main tip, before it escalates; every outcome is one event; and
# nothing is benched
#
# A local red is a failing LINT leg, which the in-leg flake confirm cannot
# clear (a test re-run is no evidence about lint: verify.py's
# other_leg_failed), so it reaches the drift conclusion as a red.
# ---------------------------------------------------------------------------


class _LaneHosts:
    """One lane process's host bookkeeping over the scene's laptop; a restart builds another."""

    def __init__(self, scene: _DriftScene) -> None:
        self.allocator: HostAllocator | None = None
        self.quarantine = HostQuarantine(
            clock=FakeClock(),
            allocator=lambda: self.allocator,
            event_store=lambda: scene.event_store,
            escalation_queue=lambda: scene.escalations,
            deployed_sha=TEST_DEPLOYED_SHA,
            verify_hosts=('laptop',),
        )
        self.allocator = self.quarantine.allocator_over([scene.remote])

    def eligibility(self) -> dict[str, tuple]:
        """Per host, (slot, quarantined, class) as the worker's snapshot reports them."""
        return {
            row['name']: (row['slot_state'], row['quarantined'], row['quarantine_class'])
            for row in self.quarantine.host_states(0.0)
        }


@pytest.mark.asyncio
class TestDriftDivergenceIsConfirmedOnTheFailingHost:
    """A drift check end to end: the outcome of each task-11000 scenario."""

    async def test_a_local_red_that_passes_its_rerun_flaked(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path)
        verifier = _local_runs(_LOCAL_LINT_RED, _PASS)

        await _finished(await scene.land(scene.check(verifier), _laptop_verdict()))

        assert _outcomes(scene) == [EventType.drift_check_flaked]
        (flaked,) = scene.event_store.data_for(EventType.drift_check_flaked)
        assert [_run_summary(flaked[run]) for run in ('local', 'rerun')] == [
            ('local', 'local', 'drift-sha', False, 'lint_error'),
            ('local', 'local', 'drift-sha', True, ''),
        ]
        assert scene.escalations.submitted == []
        assert scene.git_ops.create_ephemeral_verify_worktree.await_args_list == [
            call('drift-sha'), call('drift-sha'),
        ], 'the local re-run must verify in its own lane at the checked sha'
        assert verifier.entered_count == 2
        scene.remote.run_merge_verify.assert_not_awaited()
        assert _laptop_takes_the_next_merge(scene.allocator, scene)

    async def test_a_local_red_that_fails_its_rerun_escalates_once_and_benches_nothing(
        self, tmp_path: Path,
    ) -> None:
        """The re-run claims the local slot afresh: a merge that took it after the
        first leg is waited out, with no poll or settle window."""
        scene = _DriftScene.build(tmp_path)
        merge_claim: asyncio.Future[asyncio.Task[Any]] = asyncio.get_running_loop().create_future()

        async def _first_leg_red(*_args: Any, **_options: Any) -> VerifyResult:
            merge_claim.set_result(asyncio.create_task(
                scene.allocator.acquire_local_when_free(lambda: None),
            ))
            await asyncio.sleep(0)
            return _LOCAL_LINT_RED

        verifier = FakeVerifier(sequence=[
            VerifyScript(result=_LOCAL_LINT_RED, delegate=_first_leg_red),
            VerifyScript(result=_LOCAL_LINT_RED),
        ])
        legs = await scene.land(scene.check(verifier), _laptop_verdict())
        assert legs is not None
        claim = await wait_responsive(merge_claim, timeout=_WAIT_SECS, label='merge claims the local slot')
        merge = await wait_responsive(claim, timeout=_WAIT_SECS, label='merge holds the local slot')
        await _settle()
        assert verifier.entered_count == 1, 'the re-run must wait for the merge holding the local slot'
        assert scene.slot('local') == 'busy' and not legs.done()

        await scene.allocator.release(merge)
        await _finished(legs)

        assert verifier.entered_count == 2
        assert _outcomes(scene) == [EventType.drift_check_diverged]
        (diverged,) = scene.event_store.data_for(EventType.drift_check_diverged)
        assert diverged['escalated'] is True
        assert diverged['tip_run'] is None
        (escalation,) = scene.escalations.submitted
        assert escalation.task_id == '__drift__'
        for run in (diverged['local'], diverged['rerun']):
            assert _run_summary(run) == ('local', 'local', 'drift-sha', False, 'lint_error')
            for fact in (run['host'], run['sha'], run['category']):
                assert fact in escalation.detail
        assert scene.benched == []
        assert scene.store.load() == DriftCheckState(land_count=1)
        assert _laptop_takes_the_next_merge(scene.allocator, scene), (
            'a drift divergence must leave the laptop to take the next merge verify'
        )

    async def test_a_local_red_that_passes_at_the_descendant_main_tip_is_fixed_since(
        self, tmp_path: Path,
    ) -> None:
        scene = _DriftScene.build(tmp_path)
        scene.git_ops.get_main_sha.return_value = 'tip-sha'
        scene.git_ops.is_ancestor_checked.return_value = True
        verifier = _local_runs(_LOCAL_LINT_RED, _LOCAL_LINT_RED, _PASS)

        await _finished(await scene.land(scene.check(verifier), _laptop_verdict()))

        assert _outcomes(scene) == [EventType.drift_check_fixed_since]
        (fixed,) = scene.event_store.data_for(EventType.drift_check_fixed_since)
        assert fixed['tip_run']['sha'] == 'tip-sha'
        assert fixed['tip_run']['host'] == 'local'
        assert fixed['tip_run']['passed'] is True
        assert scene.escalations.submitted == []
        scene.git_ops.is_ancestor_checked.assert_awaited_with('drift-sha', 'tip-sha')
        assert scene.git_ops.create_ephemeral_verify_worktree.await_args_list == [
            call('drift-sha'), call('drift-sha'), call('tip-sha'),
        ]
        scene.remote.run_merge_verify.assert_not_awaited()

    async def test_an_open_divergence_escalation_benches_no_host_before_or_after_a_restart(
        self, tmp_path: Path,
    ) -> None:
        scene = _DriftScene.build(tmp_path)
        before = _LaneHosts(scene)
        check = scene.check(_local_runs(_LOCAL_LINT_RED, _LOCAL_LINT_RED), allocator=before.allocator)

        await _finished(await scene.land(check, _laptop_verdict()))
        assert len(scene.escalations.submitted) == 1
        assert scene.escalations.has_open_l1('__drift__')

        after = _LaneHosts(scene)
        clean = {'local': ('free', False, None), 'laptop': ('free', False, None)}
        assert before.eligibility() == after.eligibility() == clean
        for hosts in (before, after):
            assert hosts.allocator is not None
            assert _laptop_takes_the_next_merge(hosts.allocator, scene)


# ---------------------------------------------------------------------------
# task 11001: a restart resumes the owed legs on the same commit
# ---------------------------------------------------------------------------

_LAPTOP_RED = VerifyResult(
    passed=False, test_output='FAILED tests/test_x.py::test_x\n', lint_output='',
    type_output='', summary='Failures: tests failed', category='test_failure',
    failing_leg_categories=['test_failure'],
)
_LOCAL_KILLED = VerifyResult(
    passed=False, test_output='', lint_output='', type_output='',
    summary='Verification killed', category='infra_kill',
    failing_leg_categories=['infra_kill'], incomplete_causes=['killed'],
)
_ACCEPTED = VerifyResult(
    passed=True, test_output='', lint_output='', type_output='',
    summary='accepted: request req-laptop passed its merge verify on laptop',
    failing_leg_categories=[], incomplete_causes=[],
)


def _laptop_runs(*results: VerifyResult) -> AsyncMock:
    """The laptop's runs in order: the first leg, then any re-runs."""
    return AsyncMock(side_effect=list(results))


def _laptop_hangs_then(gate: asyncio.Event, entered: asyncio.Event, *then: VerifyResult) -> AsyncMock:
    """The laptop's first run waits on *gate* and passes; later runs return *then* in order."""
    later = iter(then)
    calls = iter(range(1_000))

    async def _body(*_args: Any, **_kwargs: Any) -> VerifyResult:
        if next(calls) == 0:
            entered.set()
            await gate.wait()
            return _PASS
        return next(later)
    return AsyncMock(side_effect=_body)


def _owed_sample(
    *, remote: VerifyResult | None = _ACCEPTED, local: VerifyResult | None = None, first_host: str = 'laptop',
) -> DriftCheckState:
    return DriftCheckState(land_count=1, owed=True, sample=DriftSample(
        merge_sha='drift-sha', task_id='task-sampled', request_id='req-laptop',
        first_host=first_host, local=local, remote=remote,
    ))


@pytest.mark.asyncio
class TestDriftCheckResumesAfterARestart:
    """resume(config) runs the legs a persisted sample still owes, and only those."""

    async def test_a_leg_killed_by_a_restart_runs_again_on_the_same_commit(self, tmp_path: Path) -> None:
        state_path = tmp_path / 'data' / 'drift_check_state.json'
        scene = _DriftScene.build(tmp_path, state_path=state_path)
        DriftStateStore(state_path).save(_owed_sample())
        gate, entered = asyncio.Event(), asyncio.Event()
        before = scene.check(FakeVerifier(default=hangs_until(gate, entered=entered)))

        assert before.resume(scene.config) is not None
        await wait_responsive(entered.wait(), timeout=_WAIT_SECS, label='drift local leg entered')
        await before.stop(timeout_secs=_WAIT_SECS)

        assert DriftStateStore(state_path).load() == _owed_sample()
        assert scene.slot('local') == 'free'

        scene.store = DriftStateStore(state_path)
        verifier = FakeVerifier()
        after = scene.check(verifier)
        await _finished(after.resume(scene.config))

        assert verifier.entered_count == 1
        assert scene.parity_events() == 1
        assert DriftStateStore(state_path).load() == DriftCheckState(land_count=1)
        scene.remote.run_merge_verify.assert_not_awaited()

    async def test_a_leg_that_ended_before_the_restart_is_not_run_again(self, tmp_path: Path) -> None:
        state_path = tmp_path / 'drift_check_state.json'
        gate, entered = asyncio.Event(), asyncio.Event()
        scene = _DriftScene.build(
            tmp_path, state_path=state_path, merge_verify_breadth='scoped',
            remote_verify=_laptop_hangs_then(gate, entered, _PASS),
        )
        scene.store.save(_owed_sample(remote=None))
        local_before = FakeVerifier()
        before = scene.check(local_before)

        assert before.resume(scene.config) is not None
        await wait_responsive(entered.wait(), timeout=_WAIT_SECS, label='laptop leg entered')
        await _until(lambda: scene.store.load() != _owed_sample(remote=None))
        await before.stop(timeout_secs=_WAIT_SECS)
        assert local_before.entered_count == 1
        persisted = DriftStateStore(state_path).load().sample
        assert persisted is not None and persisted.pending_legs == (DriftLeg.REMOTE,)

        local_after = FakeVerifier()
        await _finished(scene.check(local_after).resume(scene.config))

        assert local_after.entered_count == 0, 'the local leg ended before the restart'
        assert scene.remote.run_merge_verify.await_count == 2
        assert scene.parity_events() == 1

    async def test_resume_with_nothing_owed_starts_nothing(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path)
        verifier = FakeVerifier()

        assert scene.check(verifier).resume(scene.config) is None
        scene.store.save(DriftCheckState(land_count=3, owed=True))
        assert scene.check(verifier).resume(scene.config) is None
        assert verifier.entered_count == 0


# ---------------------------------------------------------------------------
# task 11001: a narrower first leg runs too, each leg when its own host frees
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestANarrowerFirstLegRunsOnItsOwnHost:
    """At a scoped gate breadth the remote verdict is not accepted: both legs run."""

    async def test_each_leg_starts_when_its_own_host_frees(self, tmp_path: Path) -> None:
        laptop_gate, laptop_entered = asyncio.Event(), asyncio.Event()
        scene = _DriftScene.build(
            tmp_path, merge_verify_breadth='scoped',
            remote_verify=_laptop_hangs_then(laptop_gate, laptop_entered),
        )
        verifier = FakeVerifier()
        local_merge = scene.allocator.acquire_local(lambda: None)
        laptop_merge = scene.allocator.acquire_remote(name='laptop')
        assert local_merge is not None and laptop_merge is not None

        legs = await scene.land(scene.check(verifier), _laptop_verdict())
        assert legs is not None
        (sampled,) = scene.sampled()
        assert (sampled['first_leg_accepted'], sampled['legs_to_run']) == (False, ['local', 'remote'])
        await _settle()
        assert verifier.entered_count == 0
        scene.remote.run_merge_verify.assert_not_awaited()
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'busy'} and not legs.done(), (
            'both merges still hold the slots the legs wait for'
        )

        await scene.allocator.release(laptop_merge)
        await wait_responsive(laptop_entered.wait(), timeout=_WAIT_SECS, label='laptop leg entered')
        assert verifier.entered_count == 0, 'the local leg waits for its own host'

        await scene.allocator.release(local_merge)
        await _until(lambda: verifier.entered_count == 1)
        laptop_gate.set()
        await _finished(legs)

        assert _outcomes(scene) == [EventType.verdict_parity_ok]
        assert scene.store.load() == DriftCheckState(land_count=1)
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'free'}

    @pytest.mark.parametrize(('rerun', 'outcome', 'escalations'), [
        (_PASS, EventType.drift_check_flaked, 0),
        (_LAPTOP_RED, EventType.drift_check_diverged, 1),
    ], ids=['rerun-passes', 'rerun-fails'])
    async def test_a_laptop_red_is_rerun_on_the_laptop_at_the_same_sha_and_spec(
        self, tmp_path: Path, rerun: VerifyResult, outcome: EventType, escalations: int,
    ) -> None:
        scene = _DriftScene.build(
            tmp_path, merge_verify_breadth='scoped', remote_verify=_laptop_runs(_LAPTOP_RED, rerun),
        )
        verifier = FakeVerifier()

        await _finished(await scene.land(scene.check(verifier), _laptop_verdict()))

        first, again = scene.remote.run_merge_verify.await_args_list
        assert first.args[0] == 'drift-sha'
        assert again.args == first.args, 'the re-run must verify the same sha and spec'
        assert verifier.entered_count == 1, 'the passing local leg runs once'
        assert _outcomes(scene) == [outcome]
        assert len(scene.escalations.submitted) == escalations
        assert scene.benched == []

    async def test_a_laptop_rerun_waits_for_the_slot_a_merge_took(self, tmp_path: Path) -> None:
        local_gate, local_entered = asyncio.Event(), asyncio.Event()
        scene = _DriftScene.build(
            tmp_path, merge_verify_breadth='scoped', remote_verify=_laptop_runs(_LAPTOP_RED, _PASS),
        )
        verifier = FakeVerifier(default=hangs_until(local_gate, entered=local_entered))
        legs = await scene.land(scene.check(verifier), _laptop_verdict())
        assert legs is not None
        await wait_responsive(local_entered.wait(), timeout=_WAIT_SECS, label='drift local leg entered')
        await _until(lambda: scene.slot('laptop') == 'free')
        merge = scene.allocator.acquire_remote()
        assert merge is not None

        local_gate.set()
        await _settle()
        assert scene.remote.run_merge_verify.await_count == 1, 'the re-run waits for the merge on the laptop'
        assert scene.slot('laptop') == 'busy' and not legs.done(), 'the merge still holds the laptop'

        await scene.allocator.release(merge)
        await _finished(legs)

        assert _outcomes(scene) == [EventType.drift_check_flaked]
        assert scene.remote.run_merge_verify.await_count == 2
        assert scene.slot('laptop') == 'free'

    async def test_an_unavailable_laptop_is_benched_while_its_leg_still_holds_the_slot(
        self, tmp_path: Path,
    ) -> None:
        scene = _DriftScene.build(
            tmp_path, merge_verify_breadth='scoped',
            remote_verify=AsyncMock(side_effect=RunnerUnavailable('ssh: connection refused')),
        )

        await _finished(await scene.land(scene.check(), _laptop_verdict()))

        assert scene.benched == ['laptop'], 'the leg benches its host, once'
        assert scene.slot_when_benched == ['busy'], (
            'the laptop must be benched before its slot is released, so no merge can take it in between'
        )
        assert scene.slot('laptop') == 'free' and scene.allocator.acquire_remote() is None
        assert _outcomes(scene) == [EventType.drift_check_no_result]
        assert scene.store.load() == DriftCheckState(land_count=1, owed=True)

    async def test_a_quarantined_laptop_holds_its_leg_until_it_is_readmitted(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        scene.quarantine.add('laptop')
        verifier = FakeVerifier()
        check = scene.check(verifier)

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            await _finished(await scene.land(check, _laptop_verdict()))

        scene.remote.run_merge_verify.assert_not_awaited()
        assert verifier.entered_count == 1, 'the local leg runs and is recorded'
        sample = scene.store.load().sample
        assert sample is not None and sample.pending_legs == (DriftLeg.REMOTE,)
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'free'}
        assert _outcomes(scene) == []
        assert any('remote laptop is quarantined' in r.getMessage() for r in caplog.records), (
            'a leg held by a quarantined host must say so'
        )

        scene.allocator.clear_quarantine('laptop')
        await _finished(await scene.land(check, _local_verdict(), counted=False))

        assert scene.remote.run_merge_verify.await_count == 1
        assert verifier.entered_count == 1, 'the recorded local leg is not run again'
        assert scene.parity_events() == 1
        assert scene.store.load() == DriftCheckState(land_count=1)


# ---------------------------------------------------------------------------
# task 7316: a remote leg moves off a host it cannot claim to an eligible remote
# ---------------------------------------------------------------------------


def _parity_remote_runners(scene: _DriftScene) -> list[str]:
    return [d['remote_runner'] for d in scene.event_store.data_for(EventType.verdict_parity_ok)]


@pytest.mark.asyncio
class TestARemoteLegMovesOffAnUnclaimableHost:
    """A quarantined or retired first host hands its owed leg to an eligible remote, persisted."""

    async def test_a_quarantined_first_host_moves_the_leg_to_an_eligible_remote(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        scene.quarantine.add('laptop')
        desktop = scene.add_remote('desktop', AsyncMock(return_value=_PASS))

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            await _finished(await scene.land(scene.check(), _laptop_verdict()))

        desktop.run_merge_verify.assert_awaited_once()
        assert desktop.run_merge_verify.await_args.args[0] == 'drift-sha'
        scene.remote.run_merge_verify.assert_not_awaited()
        assert _parity_remote_runners(scene) == ['desktop']
        assert any(
            r.levelno == logging.INFO and 'from laptop' in r.getMessage()
            and 'quarantined' in r.getMessage() and 'to desktop' in r.getMessage()
            for r in caplog.records
        ), 'the move must say from where, why and to where'
        assert scene.store.load() == DriftCheckState(land_count=1)
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'free'}

    async def test_a_busy_first_host_is_claimable_so_nothing_moves(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        desktop = scene.add_remote('desktop', AsyncMock(return_value=_PASS))
        merge = scene.allocator.acquire_remote(name='laptop')
        assert merge is not None

        legs = await scene.land(scene.check(), _laptop_verdict())
        assert legs is not None
        await _settle()
        desktop.run_merge_verify.assert_not_awaited()
        assert not legs.done()

        await scene.allocator.release(merge)
        await _finished(legs)

        scene.remote.run_merge_verify.assert_awaited_once()
        desktop.run_merge_verify.assert_not_awaited()
        assert _parity_remote_runners(scene) == ['laptop']

    async def test_the_move_persists_across_a_restart(self, tmp_path: Path) -> None:
        state_path = tmp_path / 'drift_check_state.json'
        scene = _DriftScene.build(tmp_path, state_path=state_path, merge_verify_breadth='scoped')
        scene.quarantine.add('laptop')
        gate, entered = asyncio.Event(), asyncio.Event()
        desktop = scene.add_remote('desktop', _laptop_hangs_then(gate, entered, _PASS))
        before = scene.check()

        assert await scene.land(before, _laptop_verdict()) is not None
        await wait_responsive(entered.wait(), timeout=_WAIT_SECS, label='desktop leg entered')
        await before.stop(timeout_secs=_WAIT_SECS)

        persisted = DriftStateStore(state_path).load().sample
        assert persisted is not None and persisted.remote_moved_to == 'desktop'

        scene.allocator.clear_quarantine('laptop')
        scene.store = DriftStateStore(state_path)
        await _finished(scene.check().resume(scene.config))

        assert desktop.run_merge_verify.await_count == 2
        scene.remote.run_merge_verify.assert_not_awaited()
        assert _parity_remote_runners(scene) == ['desktop']

    async def test_a_moved_legs_red_reruns_on_the_moved_host(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        scene.quarantine.add('laptop')
        desktop = scene.add_remote('desktop', _laptop_runs(_LAPTOP_RED, _PASS))

        await _finished(await scene.land(scene.check(), _laptop_verdict()))

        assert _outcomes(scene) == [EventType.drift_check_flaked]
        first, again = desktop.run_merge_verify.await_args_list
        assert again == first
        scene.remote.run_merge_verify.assert_not_awaited()
        assert scene.benched == []

    async def test_a_first_host_no_longer_a_verify_host_moves_to_the_eligible_remote(
        self, tmp_path: Path,
    ) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        scene.store.save(_owed_sample(first_host='retired', remote=None, local=_PASS))

        await _finished(scene.check().resume(scene.config))

        scene.remote.run_merge_verify.assert_awaited_once()
        assert _parity_remote_runners(scene) == ['laptop']

    async def test_with_no_eligible_remote_a_retired_host_holds_the_leg_with_a_reason(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        scene.quarantine.add('laptop')
        scene.store.save(_owed_sample(first_host='retired', remote=None, local=_PASS))

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            await _finished(scene.check().resume(scene.config))

        assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []
        assert any(
            r.levelno == logging.INFO and 'retired is no longer a verify host' in r.getMessage()
            for r in caplog.records
        )
        scene.remote.run_merge_verify.assert_not_awaited()
        sample = scene.store.load().sample
        assert sample is not None
        assert (sample.pending_legs, sample.remote_moved_to) == ((DriftLeg.REMOTE,), None)
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'free'}


# ---------------------------------------------------------------------------
# task 11735: a host a config reload retires is never claimed by a drift leg
# ---------------------------------------------------------------------------


def _held_because(caplog: pytest.LogCaptureFixture, reason: str) -> bool:
    return any(
        r.levelno == logging.INFO and 'held a leg' in r.getMessage() and reason in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.asyncio
class TestARetiringHostIsNeverClaimed:
    """A draining host takes no drift leg; a leg already waiting on it when it leaves is held."""

    async def test_a_draining_host_holds_its_owed_leg_naming_retiring(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        merge = scene.allocator.acquire_remote(name='laptop')
        assert merge is not None
        assert scene.allocator.retire('laptop') == 'draining'

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            legs = await scene.land(scene.check(), _laptop_verdict())
            assert legs is not None
            await _until(legs.done)
            await legs

        assert _held_because(caplog, 'remote laptop is retiring'), caplog.text
        scene.remote.run_merge_verify.assert_not_awaited()
        sample = scene.store.load().sample
        assert sample is not None and sample.pending_legs == (DriftLeg.REMOTE,)
        assert scene.allocator.is_draining('laptop') and scene.slot('laptop') == 'busy'

    async def test_a_draining_first_host_moves_the_leg_to_an_eligible_remote(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        desktop = scene.add_remote('desktop', AsyncMock(return_value=_PASS))
        merge = scene.allocator.acquire_remote(name='laptop')
        assert merge is not None
        assert scene.allocator.retire('laptop') == 'draining'

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            legs = await scene.land(scene.check(), _laptop_verdict())
            assert legs is not None
            await _until(legs.done)
            await legs

        desktop.run_merge_verify.assert_awaited_once()
        scene.remote.run_merge_verify.assert_not_awaited()
        assert _parity_remote_runners(scene) == ['desktop']
        assert any(
            'from laptop' in r.getMessage() and 'retiring' in r.getMessage() and 'to desktop' in r.getMessage()
            for r in caplog.records
        ), caplog.text

    async def test_a_leg_waiting_on_a_host_that_leaves_is_held_and_holds_no_slot(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        merge = scene.allocator.acquire_remote(name='laptop')
        assert merge is not None

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            legs = await scene.land(scene.check(), _laptop_verdict())
            assert legs is not None
            await _settle()
            assert not legs.done(), 'the leg waits for the merge on the laptop'

            assert scene.allocator.retire('laptop') == 'draining'
            await scene.allocator.release(merge)
            await _until(legs.done)
            await legs

        assert _held_because(caplog, 'remote laptop retired while the leg waited'), caplog.text
        assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []
        scene.remote.run_merge_verify.assert_not_awaited()
        sample = scene.store.load().sample
        assert sample is not None and sample.pending_legs == (DriftLeg.REMOTE,)
        assert [h['name'] for h in scene.allocator.host_states()] == ['local']
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'free'}


# ---------------------------------------------------------------------------
# task 11001: a held leg (halt, unseedable lane) stays owed; no result resamples
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestAHeldLegStaysOwed:
    """A halted or unseedable leg runs nothing and holds nothing; it is re-armed later."""

    async def test_a_halt_records_the_sample_but_claims_no_slot(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path)
        verifier = FakeVerifier()
        check = scene.check(verifier)
        scene.halt = True

        legs = await scene.land(check, _laptop_verdict())
        if legs is not None:
            await _finished(legs)

        assert len(scene.sampled()) == 1
        assert verifier.entered_count == 0
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'free'}
        state = scene.store.load()
        assert state.owed and state.sample is not None
        assert state.sample.pending_legs == (DriftLeg.LOCAL,)

        scene.halt = False
        await _finished(await scene.land(check, _local_verdict()))

        assert verifier.entered_count == 1
        assert scene.parity_events() == 1
        assert scene.store.load() == DriftCheckState(land_count=2)

    async def test_a_halt_while_the_claim_waits_gives_the_slot_straight_back(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path)
        verifier = FakeVerifier()
        merge = scene.allocator.acquire_local(lambda: None)
        assert merge is not None
        legs = await scene.land(scene.check(verifier), _laptop_verdict())
        assert legs is not None
        await _settle()

        scene.halt = True
        await scene.allocator.release(merge)
        await _finished(legs)

        assert verifier.entered_count == 0
        assert scene.slot('local') == 'free'
        sample = scene.store.load().sample
        assert sample is not None and sample.pending_legs == (DriftLeg.LOCAL,)
        assert _outcomes(scene) == []

    async def test_an_unseedable_warm_lane_holds_the_leg_until_a_seed_is_available(
        self, tmp_path: Path,
    ) -> None:
        scene, head = await _warm_scene(tmp_path, warm_base=False)
        legs = _WarmLegs()
        check = scene.check(legs.verifier())

        await _finished(await scene.land(check, _laptop_verdict(head)))

        assert legs.seen == [], 'no local leg may run, warm or cold'
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'free'}
        sample = scene.store.load().sample
        assert sample is not None and sample.pending_legs == (DriftLeg.LOCAL,)
        assert registered_drift_lanes(scene.git_ops.project_root) == [], 'no residue left'
        assert _outcomes(scene) == []

        seed_default_warm_base(scene.git_ops.project_root)
        await _finished(await scene.land(check, _local_verdict()))

        ((_wt, seeded),) = legs.seen
        assert seeded
        assert scene.parity_events() == 1
        assert scene.store.load() == DriftCheckState(land_count=2)

    @pytest.mark.parametrize('busy', ['contended', 'held_by_another_process'])
    async def test_a_busy_persistent_lane_holds_the_leg_until_the_lane_frees(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, busy: str,
    ) -> None:
        lane = tmp_path / '_merge-verify'
        refusal = (
            MergeVerifyLeaseContended(lane_lock_path(lane), 30.0) if busy == 'contended'
            else MergeVerifyLeaseHeld(lane, 4242)
        )
        git_ops = _persistent_lane_git_ops(lane)
        git_ops.reset_persistent_merge_worktree = AsyncMock(side_effect=[refusal, lane])
        scene = _DriftScene.build(tmp_path, git_ops=git_ops)
        verifier = FakeVerifier()
        check = scene.check(verifier)

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            await _finished(await scene.land(check, _laptop_verdict()))

        assert verifier.entered_count == 0
        assert {h['slot_state'] for h in scene.allocator.host_states()} == {'free'}
        sample = scene.store.load().sample
        assert sample is not None and sample.pending_legs == (DriftLeg.LOCAL,)
        assert _outcomes(scene) == []
        git_ops.promote_warm_base_if_due.assert_not_awaited()
        assert _lane_warnings(caplog) == [], 'a busy lane holds the leg at INFO, not as a failure'

        await _finished(await scene.land(check, _local_verdict()))

        assert verifier.entered_count == 1
        assert scene.parity_events() == 1
        assert scene.store.load() == DriftCheckState(land_count=2)
        git_ops.promote_warm_base_if_due.assert_awaited_once_with(lane, 'drift-sha')

    async def test_a_leg_without_a_verdict_drops_the_sample_and_stays_owed(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path)
        verifier = _local_runs(_LOCAL_KILLED, _PASS)
        check = scene.check(verifier)

        await _finished(await scene.land(check, _laptop_verdict()))

        assert _outcomes(scene) == [EventType.drift_check_no_result]
        (no_result,) = scene.event_store.data_for(EventType.drift_check_no_result)
        assert no_result['reason'] == 'leg_incomplete'
        assert no_result['local']['incomplete_causes'] == ['killed']
        assert no_result['rerun'] is None, 'an incomplete first leg is never re-run'
        assert scene.escalations.submitted == []
        assert scene.store.load() == DriftCheckState(land_count=1, owed=True)

        await _finished(await scene.land(check, _laptop_verdict(request_id='req-next'), counted=False))

        assert [s['vouching_request_id'] for s in scene.sampled()] == ['req-laptop', 'req-next']
        assert scene.parity_events() == 1
        assert verifier.entered_count == 2
        assert scene.store.load() == DriftCheckState(land_count=1)


# ---------------------------------------------------------------------------
# task 7316: a check that stays owed for another whole cadence is reported
# ---------------------------------------------------------------------------


def _lane_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.name == 'orchestrator.merge_lane' and r.levelno == logging.WARNING
    ]


async def _land_and_finish(scene: _DriftScene, check: DriftCheck, verdict: VouchingVerdict, **kw: Any) -> None:
    legs = await scene.land(check, verdict, **kw)
    if legs is not None:
        await _finished(legs)


@pytest.mark.asyncio
class TestAStarvedCheckWarns:
    """Each whole cadence an owed check misses is one WARNING naming what it waits on."""

    async def test_an_unsampled_check_warns_at_each_whole_cadence_it_stays_owed(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, verify_drift_check_every_n_lands=2)
        check = scene.check()

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            owed_landings = []
            for n in range(1, 6):
                await _land_and_finish(scene, check, _local_verdict(f'l{n}'))
                owed_landings.append(scene.store.load().owed_landings)
            assert owed_landings == [0, 0, 1, 2, 3]
            (starved,) = _lane_warnings(caplog)
            assert 'owed for 2 counted landings' in starved
            assert 'cadence 2' in starved
            assert "no landing has rested on a remote host's verdict on main" in starved
            assert 'hosts: local (free); laptop (free)' in starved

            await _land_and_finish(scene, check, _local_verdict('l6'))

        assert scene.store.load().owed_landings == 4
        assert len(_lane_warnings(caplog)) == 2
        assert 'owed for 4 counted landings' in _lane_warnings(caplog)[1]

    async def test_a_held_sampled_check_warns_naming_its_commit_legs_and_host(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, verify_drift_check_every_n_lands=2)
        verifier = FakeVerifier()
        check = scene.check(verifier)
        scene.halt = True

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            await _land_and_finish(scene, check, _local_verdict('l1'))
            await _land_and_finish(scene, check, _local_verdict('l2'))
            await _land_and_finish(scene, check, _laptop_verdict())
            assert _lane_warnings(caplog) == []
            await _land_and_finish(scene, check, _local_verdict('l3'))

            (starved,) = _lane_warnings(caplog)
            assert 'owed for 2 counted landings' in starved
            assert 'drift-sha' in starved
            assert "['local']" in starved
            assert 'laptop' in starved
            assert 'no leg holds a slot' in starved
            assert verifier.entered_count == 0

            scene.halt = False
            await _land_and_finish(scene, check, _local_verdict('l4'), counted=False)

            assert scene.parity_events() == 1
            assert scene.store.load() == DriftCheckState(land_count=4, owed=False, owed_landings=0)

            await _land_and_finish(scene, check, _local_verdict('l5'))
            await _land_and_finish(scene, check, _local_verdict('l6'))

        assert scene.store.load() == DriftCheckState(land_count=6, owed=True, owed_landings=0)
        assert len(_lane_warnings(caplog)) == 1, 'a new owed check starts a new episode'

    async def test_a_starved_check_whose_leg_is_verifying_says_where_it_runs(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path)
        gate, entered = asyncio.Event(), asyncio.Event()
        check = scene.check(FakeVerifier(default=hangs_until(gate, entered=entered)))

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            legs = await scene.land(check, _laptop_verdict())
            await wait_responsive(entered.wait(), timeout=_WAIT_SECS, label='drift local leg entered')
            await scene.land(check, _local_verdict('l1'))

            (starved,) = _lane_warnings(caplog)
            assert "a leg is running on ['local']" in starved
            assert 'local (busy' in starved

            gate.set()
            await _finished(legs)

        assert _outcomes(scene) == [EventType.verdict_parity_ok]

    async def test_an_uncounted_landing_never_advances_the_count(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, verify_drift_check_every_n_lands=2)
        check = scene.check()

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            for n in range(1, 4):
                await _land_and_finish(scene, check, _local_verdict(f'l{n}'))
            assert scene.store.load().owed_landings == 1
            for n in range(4, 8):
                await _land_and_finish(scene, check, _local_verdict(f'l{n}'), counted=False)

        assert scene.store.load().owed_landings == 1
        assert _lane_warnings(caplog) == []


# ---------------------------------------------------------------------------
# task 7316: a leg's slot claim that outlasts one merge verify's budget is reported
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestAnOverdueSlotWaitWarns:
    """A leg still waiting for its slot after one merge verify's budget gets one WARNING."""

    @pytest.mark.defect('review:7316:8f74bf0a0c17')
    async def test_the_window_is_the_merge_verify_cold_budget_not_the_warm_fallback(
        self, tmp_path: Path,
    ) -> None:
        scene = _DriftScene.build(
            tmp_path, merge_verify_cold_command_timeout_secs=5400, verify_command_timeout_secs=1800,
        )
        merge = scene.allocator.acquire_local(lambda: None)
        assert merge is not None

        legs = await scene.land(scene.check(), _laptop_verdict())
        await scene.window.asked.wait()

        assert scene.window.requested == [5400]
        await scene.allocator.release(merge)
        await _finished(legs)

    async def test_an_overdue_local_wait_warns_once_and_the_leg_still_runs(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path)
        merge = scene.allocator.acquire_local(lambda: None)
        assert merge is not None

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            legs = await scene.land(scene.check(), _laptop_verdict())
            assert legs is not None
            await scene.window.asked.wait()
            scene.window.elapse.set()
            await _settle()

            (overdue,) = _lane_warnings(caplog)
            assert 'drift-sha' in overdue
            assert 'local leg' in overdue
            assert 'local (busy)' in overdue
            assert f'{scene.window.requested[0]:.0f}s' in overdue
            assert not legs.done() and scene.slot('local') == 'busy'

            await scene.allocator.release(merge)
            await _finished(legs)

        assert _outcomes(scene) == [EventType.verdict_parity_ok]
        assert len(_lane_warnings(caplog)) == 1

    async def test_a_claim_granted_in_time_warns_nothing(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path)
        merge = scene.allocator.acquire_local(lambda: None)
        assert merge is not None

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            legs = await scene.land(scene.check(), _laptop_verdict())
            await scene.window.asked.wait()
            await scene.allocator.release(merge)
            await _finished(legs)
            scene.window.elapse.set()
            await _settle()

        assert _outcomes(scene) == [EventType.verdict_parity_ok]
        assert _lane_warnings(caplog) == []

    async def test_a_free_slot_warns_nothing(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path)

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            await _finished(await scene.land(scene.check(), _laptop_verdict()))
            scene.window.elapse.set()
            await _settle()

        assert _outcomes(scene) == [EventType.verdict_parity_ok]
        assert _lane_warnings(caplog) == []

    async def test_an_overdue_remote_wait_warns_naming_the_remote_host(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        merge = scene.allocator.acquire_remote(name='laptop')
        assert merge is not None

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            legs = await scene.land(scene.check(), _laptop_verdict())
            assert legs is not None
            await scene.window.asked.wait()
            scene.window.elapse.set()
            await _settle()

            (overdue,) = _lane_warnings(caplog)
            assert 'remote leg' in overdue
            assert 'laptop (busy)' in overdue

            await scene.allocator.release(merge)
            await _finished(legs)

        assert _outcomes(scene) == [EventType.verdict_parity_ok]
        assert len(_lane_warnings(caplog)) == 1


# ---------------------------------------------------------------------------
# task 4537 / 11001: the env probes run at the owed tick and take no slot
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class _EnvScene:
    """A drift scene whose laptop answers the env probes with *remote_output*."""

    scene: _DriftScene
    local_seam: Any
    remote_seam: Any

    @classmethod
    def build(cls, tmp_path: Path, *, remote_output: dict, probes: Any = _ENV_PROBE_CONFIG) -> _EnvScene:
        scene = _DriftScene.build(tmp_path, verify_env_probes=probes)
        remote_seam = _make_env_probe_seam(remote_output)
        scene.remote.env_probe_run = AsyncMock(return_value=EnvProbeSeam(remote_seam, home=None))
        return cls(scene, _make_env_probe_seam(_LOCAL_PROBE_OUTPUT), remote_seam)

    def seams(self) -> Any:
        """The LOCAL probe seam patched, and the unscoped fallback as a tripwire."""
        return _patched_env_seams(self.local_seam)

    async def env_outcome(self) -> None:
        await _until(lambda: any(
            t in self.scene.event_store.types()
            for t in (EventType.verify_env_parity_ok, EventType.verify_env_divergence)
        ))


class _patched_env_seams:
    """Patch the local env-probe seam with *local_seam* and the unscoped fallback with a tripwire."""

    def __init__(self, local_seam: Any) -> None:
        self._patches = (
            patch('orchestrator.verify_runner.env_probe_local_run', local_seam),
            patch('orchestrator.verify_runner._default_subprocess_run', _unscoped_seam_tripwire),
        )

    def __enter__(self) -> None:
        for active in self._patches:
            active.start()

    def __exit__(self, *_exc: object) -> None:
        for active in self._patches:
            active.stop()


@pytest.mark.asyncio
class TestDriftCheckEnvDivergenceWiring:
    """The tick that owes a check runs the env check, holding no slot (tasks 4537, 11001).

    Both arms are asserted: a matching pair emits the faithful outcome and
    files nothing, a perturbed pair emits divergence naming the dimension and
    the probe and files exactly one escalation.
    """

    async def test_matching_hosts_emit_env_parity_while_both_slots_stay_with_their_merges(
        self, tmp_path: Path,
    ) -> None:
        env = _EnvScene.build(tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING)
        scene = env.scene
        assert scene.allocator.acquire_local(lambda: None) is not None
        assert scene.allocator.acquire_remote(name='laptop') is not None
        before = scene.allocator.host_states()

        with env.seams():
            assert await scene.land(scene.check(), _local_verdict()) is None
            await env.env_outcome()

        assert EventType.verify_env_parity_ok in scene.event_store.types()
        assert EventType.verify_env_divergence not in scene.event_store.types()
        assert scene.escalations.submitted == []
        assert scene.allocator.host_states() == before

    async def test_matching_hosts_still_run_the_verdict_drift_check(self, tmp_path: Path) -> None:
        env = _EnvScene.build(tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING)
        scene = env.scene

        with env.seams():
            await _finished(await scene.land(scene.check(), _laptop_verdict()))
            await env.env_outcome()

        assert EventType.verify_env_parity_ok in scene.event_store.types()
        assert scene.parity_events() == 1

    async def test_skewed_probe_emits_divergence_and_files_one_escalation(self, tmp_path: Path) -> None:
        env = _EnvScene.build(tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_SKEWED)
        scene = env.scene

        with env.seams():
            assert await scene.land(scene.check(), _local_verdict()) is None
            await env.env_outcome()

        (data,) = scene.event_store.data_for(EventType.verify_env_divergence)
        assert tuple(data['drift_dimensions']) == ('extra_probes',)
        assert data['diverging_probes'] == {
            'pyright': {'local': 'pyright 1.1.403', 'remote': 'pyright 1.1.377'}
        }
        assert EventType.verify_env_parity_ok not in scene.event_store.types()
        (esc,) = scene.escalations.submitted
        assert esc.category == 'verify_env_divergence'
        assert esc.level == 1
        blob = esc.summary + esc.detail
        for fact in ('pyright', 'pyright 1.1.403', 'pyright 1.1.377'):
            assert fact in blob

    async def test_skewed_probe_does_not_quarantine_the_remote(self, tmp_path: Path) -> None:
        env = _EnvScene.build(tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_SKEWED)
        scene = env.scene

        with env.seams():
            await _finished(await scene.land(scene.check(), _laptop_verdict()))
            await env.env_outcome()

        assert EventType.verify_env_divergence in scene.event_store.types()
        assert not scene.allocator.is_quarantined('laptop')
        assert scene.parity_events() == 1
        assert _laptop_takes_the_next_merge(scene.allocator, scene)

    async def test_operator_declared_argv_is_what_reaches_both_hosts(self, tmp_path: Path) -> None:
        env = _EnvScene.build(
            tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING,
            probes=[{'key': 'uv', 'argv': ['uv', '--version']}],
        )
        scene = env.scene

        with env.seams():
            assert await scene.land(scene.check(), _local_verdict()) is None
            await env.env_outcome()

        assert ['uv', '--version'] in env.local_seam.issued
        assert ['uv', '--version'] in env.remote_seam.issued
        assert ['npx', 'pyright', '--version'] not in env.remote_seam.issued

    async def test_empty_probe_list_emits_no_env_event_and_probes_nothing(self, tmp_path: Path) -> None:
        env = _EnvScene.build(tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING, probes=[])
        scene = env.scene

        with env.seams():
            await _finished(await scene.land(scene.check(), _laptop_verdict()))
            await _settle()

        assert EventType.verify_env_parity_ok not in scene.event_store.types()
        assert EventType.verify_env_divergence not in scene.event_store.types()
        assert env.local_seam.issued == [] and env.remote_seam.issued == []
        assert scene.parity_events() == 1

    async def test_the_env_check_runs_only_at_the_tick_that_owes_a_check(self, tmp_path: Path) -> None:
        env = _EnvScene.build(tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING)
        scene = env.scene
        check = scene.check()

        with env.seams():
            assert await scene.land(check, _local_verdict()) is None
            await env.env_outcome()
            assert await scene.land(check, _local_verdict('again')) is None
            await _settle()

        assert scene.event_store.types().count(EventType.verify_env_parity_ok) == 1

    async def test_unprobeable_remote_spawns_no_local_subprocess(self, tmp_path: Path) -> None:
        """A remote whose probe seam is unusable must cost ZERO local spawns: check_env
        probes the remote first, so a comparison that cannot complete never
        spends unpinned, untimed local binaries."""
        env = _EnvScene.build(tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING)
        scene = env.scene
        scene.remote.env_probe_run = MagicMock()

        with env.seams():
            assert await scene.land(scene.check(), _local_verdict()) is None
            await _until(lambda: scene.remote.env_probe_run.called)
            await _settle()

        assert env.local_seam.issued == []


@pytest.mark.asyncio
class TestEnvCheckCannotBreakVerdictDriftCheck:
    """A broken env probe must not take the verdict alarm with it.

    The verdict drift check catches a remote PASS against a local trust-anchor
    FAIL, the split that lands unverified code on main; the env check is a
    separate detective and its failure is logged, never propagated.
    """

    async def test_env_check_exception_still_runs_the_verdict_check_and_warns(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        env = _EnvScene.build(tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING)
        scene = env.scene

        async def _explode(*_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError('env probe seam blew up')

        def _env_warnings() -> list[logging.LogRecord]:
            return [
                r for r in caplog.records
                if r.name == 'orchestrator.verify_runner' and r.levelno == logging.WARNING
                and 'Env drift check failed' in r.getMessage()
            ]

        with (
            env.seams(),
            patch.object(DriftDetector, 'check_env', _explode),
            caplog.at_level(logging.WARNING, logger='orchestrator.verify_runner'),
        ):
            await _finished(await scene.land(scene.check(), _laptop_verdict(), task_id='task-env-check'))
            await _until(lambda: bool(_env_warnings()))

        assert scene.parity_events() == 1, (
            'an exception from the env check swallowed the verdict drift check; '
            f'emitted: {scene.event_store.types()!r}'
        )
        (warning,) = _env_warnings()
        assert warning.exc_info is not None, 'the warning must carry the traceback'
        assert 'task-env-check' in warning.getMessage()


# ---------------------------------------------------------------------------
# task 11001: the lane owns the check -- it resumes an owed leg at startup, and
# a slot a leg holds shows in occupancy as a drift_check lease
# ---------------------------------------------------------------------------

_LANE_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees',
    push_after_advance=False,
)
_DRIFT_LEASE = {
    'host': 'local', 'task_id': 'task-sampled', 'request_id': 'req-laptop',
    'activity': 'drift_check', 'host_quarantined': False,
}


def _laptop_double() -> MagicMock:
    laptop = MagicMock()
    laptop.name = 'laptop'
    laptop.is_local = False
    laptop.run_merge_verify = AsyncMock(return_value=_PASS)
    laptop.cancel_verify = AsyncMock(return_value=0)
    laptop.probe_clean = AsyncMock(return_value=True)
    return laptop


@dataclasses.dataclass(frozen=True)
class _LaneScene:
    """A running lane over a real repo at tmp_path, Lever C on with a 'laptop'
    double, and an owed sample of main's tip persisted where the lane reads it."""

    lane: MergeLane
    queue: asyncio.Queue
    config: OrchestratorConfig
    store: DriftStateStore
    owed: DriftCheckState
    events: _RecordingEventStore
    laptop: MagicMock
    git_ops: GitOps

    def local_slot(self) -> str:
        return next(h['slot_state'] for h in self.lane.snapshot()['hosts'] if h['name'] == 'local')


@contextlib.asynccontextmanager
async def _running_drift_lane(
    tmp_path: Path, verifier: FakeVerifier, *, escalation_queue: EscalationQueue | None = None,
) -> AsyncIterator[_LaneScene]:
    repo = seed_repo(tmp_path)
    config = lane_scene_config(
        repo, _LANE_GIT,
        verify_runners=[
            VerifyRunnerConfig(
                name='laptop', ssh_host='laptop.local', git_remote='origin', df_checkout_path='/df',
            ),
        ],
        verify_drift_check_every_n_lands=1,
        verify_env_probes=_LEVER_C_OFF,
        merge_verify_breadth='full',
    )
    git_ops = GitOps(_LANE_GIT, repo)
    store = DriftStateStore(tmp_path / 'data' / 'orchestrator' / 'drift_check_state.json')
    owed = DriftCheckState(land_count=1, owed=True, sample=DriftSample(
        merge_sha=await git_ops.get_main_sha(), task_id='task-sampled', request_id='req-laptop',
        first_host='laptop', remote=_ACCEPTED,
    ))
    store.save(owed)
    queue: asyncio.Queue = asyncio.Queue()
    events = _RecordingEventStore()
    laptop = _laptop_double()
    lane = MergeLane(
        git_ops, queue, verifier=verifier, event_store=events,
        remote_runners=[laptop], clock=FakeClock(), escalation_queue=escalation_queue,
    )
    running = asyncio.ensure_future(lane.run())
    try:
        yield _LaneScene(lane, queue, config, store, owed, events, laptop, git_ops)
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(lane.stop(), timeout=_WAIT_SECS)
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


async def _land_without_a_drift_sample(scene: _LaneScene, task_id: str) -> None:
    """Land *task_id* through the running lane on a config whose zero cadence samples no drift check."""
    config = scene.config.model_copy(update={'verify_drift_check_every_n_lands': 0})
    request = await branch_merge_request(scene.git_ops, config, task_id, filename=f'{task_id}.txt')
    await intake.enqueue_merge_request(scene.queue, request, scene.events)
    outcome = await wait_responsive(request.result, label=f'{task_id}: MergeOutcome')
    assert outcome.status == 'done', outcome


def _pin_alarms(esc_queue: EscalationQueue) -> list:
    return esc_queue.get_by_task(WARM_BASE_PIN_FAILED_SENTINEL, status='pending', level=1)


_PIN_FAILED = PromoteDecision(PromoteReason.PIN_FAILED, None)


def _hosts_busy_without_a_lease(snapshot: dict) -> list[str]:
    leased = {row['host'] for row in snapshot['occupancy']['leases']}
    return [
        host['name'] for host in snapshot['hosts']
        if host['slot_state'] == 'busy' and host['name'] not in leased
    ]


def _heartbeat_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.getMessage().startswith('merge queue heartbeat')]


_LaneHalt = Callable[[MergeLane], None]
_LANE_HALTS: dict[str, tuple[_LaneHalt, _LaneHalt]] = {
    'restart-drain': (
        lambda lane: lane.halt_admission('restart drain'),
        lambda lane: lane.resume_admission(),
    ),
    'operator': (
        lambda lane: lane.operator_halt('operator halt'),
        lambda lane: lane.unhalt_all_lanes('operator unhalt'),
    ),
}


@pytest.mark.asyncio
class TestTheLaneOwnsTheDriftCheck:
    """MergeLane.resume_drift_check runs an owed leg at startup, and the slot it holds is a lease."""

    async def test_a_resumed_leg_holds_local_as_a_drift_check_lease_until_it_concludes(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        gate, entered = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(default=hangs_until(gate, entered=entered))
        async with _running_drift_lane(tmp_path, verifier) as scene:
            legs = scene.lane.resume_drift_check(scene.config)
            await wait_responsive(entered.wait(), timeout=_WAIT_SECS, label='resumed local leg entered')

            snapshot = scene.lane.snapshot()
            occupancy = snapshot['occupancy']
            assert occupancy['leases'] == [_DRIFT_LEASE]
            assert occupancy['inflight_by_host'] == {'local': ['task-sampled']}
            assert occupancy['hosts_busy'] == 1
            assert occupancy['verifying_by_host'] == {}, 'a drift leg holds the host but is not a merge verify'
            assert scene.local_slot() == 'busy'
            assert _hosts_busy_without_a_lease(snapshot) == []

            scene.lane.halt_admission('hold one request in its buffer so the heartbeat emits')
            await intake.enqueue_merge_request(
                scene.queue,
                make_merge_request('task-queued', 'task/task-queued', scene.config.project_root, scene.config),
                scene.events,
            )
            with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
                await _until(lambda: bool(scene.events.data_for(EventType.merge_heartbeat)))
            beat = scene.events.data_for(EventType.merge_heartbeat)[0]
            assert beat['occupancy']['leases'] == [_DRIFT_LEASE]
            assert any('local=task-sampled(drift_check)' in line for line in _heartbeat_lines(caplog)), (
                _heartbeat_lines(caplog)
            )

            gate.set()
            await _finished(legs)
            assert scene.store.load() == DriftCheckState(land_count=1)
            assert scene.lane.snapshot()['occupancy']['leases'] == []
            assert scene.local_slot() == 'free'

        assert scene.events.types().count(EventType.verdict_parity_ok) == 1
        assert verifier.entered_count == 1
        scene.laptop.run_merge_verify.assert_not_awaited()

    async def test_stopping_the_lane_cancels_a_running_leg_and_leaves_it_owed(
        self, tmp_path: Path,
    ) -> None:
        gate, entered = asyncio.Event(), asyncio.Event()
        async with _running_drift_lane(
            tmp_path, FakeVerifier(default=hangs_until(gate, entered=entered)),
        ) as scene:
            legs = scene.lane.resume_drift_check(scene.config)
            await wait_responsive(entered.wait(), timeout=_WAIT_SECS, label='resumed local leg entered')

            await asyncio.wait_for(scene.lane.stop(), timeout=_WAIT_SECS)

            assert legs is not None and legs.cancelled()
            assert scene.store.load() == scene.owed
            assert scene.local_slot() == 'free'
            assert scene.lane.snapshot()['occupancy']['leases'] == []

        assert EventType.verdict_parity_ok not in scene.events.types()

    @pytest.mark.timing(reason='stop() must return within its bounded detached-task drain')
    async def test_stopping_the_lane_ends_a_leg_that_survives_one_cancel_within_its_budget(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A leg cancelled mid-spawn absorbs one cancel; stop() cancels it again and returns (task 5817).

        stop() is bounded with ``asyncio.wait``, which never cancels it, so an
        unbounded drift stop really does not return. Whether the leg's unwind
        (its throwaway worktree removal) also ends inside the second window is
        not pinned: under load it may not.
        """
        entered = asyncio.Event()

        async def _survives_one_cancel(*_args: object, **_kwargs: object) -> VerifyResult:
            entered.set()
            await survives_one_cancel()
            return passes().result

        verifier = FakeVerifier(default=delegates_to(_survives_one_cancel))
        async with _running_drift_lane(tmp_path, verifier) as scene:
            scene.lane.DETACHED_TASK_DRAIN_SECS = 1.5
            legs = scene.lane.resume_drift_check(scene.config)
            assert legs is not None
            # Clockless: the leg reaches its verify behind a chain of git children.
            entering = asyncio.create_task(entered.wait())
            await asyncio.wait({entering, legs}, return_when=asyncio.FIRST_COMPLETED)
            entering.cancel()
            assert entered.is_set(), 'the leg ended before reaching its verify'

            with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
                stopping = asyncio.create_task(scene.lane.stop())
                try:
                    done, _ = await asyncio.wait({stopping}, timeout=_WAIT_SECS)
                finally:
                    if not stopping.done():
                        stopping.cancel()
                        await asyncio.wait({stopping})

            assert stopping in done, f'stop() did not return within {_WAIT_SECS}s of a leg that survives one cancel'
            assert any(
                record.levelno == logging.WARNING
                and record.name == 'orchestrator.merge_lane'
                and legs.get_name() in record.getMessage()
                for record in caplog.records
            ), [record.getMessage() for record in caplog.records]

    @pytest.mark.parametrize('halt', sorted(_LANE_HALTS))
    async def test_a_halted_lane_claims_no_slot_for_an_owed_leg_until_the_halt_lifts(
        self, tmp_path: Path, halt: str,
    ) -> None:
        impose, lift = _LANE_HALTS[halt]
        verifier = FakeVerifier()
        async with _running_drift_lane(tmp_path, verifier) as scene:
            impose(scene.lane)
            await _finished(scene.lane.resume_drift_check(scene.config))

            assert verifier.entered_count == 0
            assert scene.local_slot() == 'free'
            assert scene.store.load() == scene.owed, 'the held leg stays owed on the same sample'

            lift(scene.lane)
            await _finished(scene.lane.resume_drift_check(scene.config))

            assert verifier.entered_count == 1
            assert scene.store.load() == DriftCheckState(land_count=1)
        assert scene.events.types().count(EventType.verdict_parity_ok) == 1

    async def test_resumed_legs_whose_pin_keeps_failing_file_one_l1(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        esc_queue = EscalationQueue(tmp_path / 'data' / 'escalations')
        async with _running_drift_lane(tmp_path, FakeVerifier(), escalation_queue=esc_queue) as scene:
            promote = AsyncMock(return_value=_PIN_FAILED)
            monkeypatch.setattr(scene.git_ops, 'promote_warm_base_if_due', promote)
            for _ in range(WarmBasePinAlarm.CONSECUTIVE_FAILURES_TO_ESCALATE):
                scene.store.save(scene.owed)
                await _finished(scene.lane.resume_drift_check(scene.config))

        assert promote.await_count == WarmBasePinAlarm.CONSECUTIVE_FAILURES_TO_ESCALATE
        [alarm] = _pin_alarms(esc_queue)
        assert alarm.category == EscalationCategory.WARM_BASE_PIN_FAILED

    async def test_a_failing_landing_and_a_failing_leg_count_toward_one_l1(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The landing and the drift leg feed one pin streak: neither reaches the threshold alone."""
        assert WarmBasePinAlarm.CONSECUTIVE_FAILURES_TO_ESCALATE == 2
        esc_queue = EscalationQueue(tmp_path / 'data' / 'escalations')
        async with _running_drift_lane(tmp_path, FakeVerifier(), escalation_queue=esc_queue) as scene:
            promote = AsyncMock(return_value=_PIN_FAILED)
            monkeypatch.setattr(scene.git_ops, 'promote_warm_base_if_due', promote)
            await _land_without_a_drift_sample(scene, 'task-landed')
            assert _pin_alarms(esc_queue) == []
            await _finished(scene.lane.resume_drift_check(scene.config))

        assert promote.await_count == 2
        [alarm] = _pin_alarms(esc_queue)
        assert alarm.category == EscalationCategory.WARM_BASE_PIN_FAILED

    async def test_a_leg_that_pins_resets_the_landings_pin_streak(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        assert WarmBasePinAlarm.CONSECUTIVE_FAILURES_TO_ESCALATE == 2
        esc_queue = EscalationQueue(tmp_path / 'data' / 'escalations')
        async with _running_drift_lane(tmp_path, FakeVerifier(), escalation_queue=esc_queue) as scene:
            promote = AsyncMock(side_effect=[
                _PIN_FAILED, PromoteDecision(PromoteReason.WITHIN_LAG, None), _PIN_FAILED,
            ])
            monkeypatch.setattr(scene.git_ops, 'promote_warm_base_if_due', promote)
            await _land_without_a_drift_sample(scene, 'task-first')
            await _finished(scene.lane.resume_drift_check(scene.config))
            await _land_without_a_drift_sample(scene, 'task-second')

        assert promote.await_count == 3
        assert _pin_alarms(esc_queue) == []


# ---------------------------------------------------------------------------
# task 8927: each drift leg archives under data/verify-logs/<task_id>/drift/
# as a drift_check run, and the divergence escalation names the failing tests
# and the archived logs
# ---------------------------------------------------------------------------

_DRIFT_PROBE_BOOM = 'tests/test_drift_probe.py::test_boom'
_REMOTE_DRIFT_RED = VerifyResult(
    passed=False, test_output=f'FAILED {_DRIFT_PROBE_BOOM} - AssertionError', lint_output='',
    type_output='', summary='Failures: tests failed', category='test_failure',
    failing_leg_categories=['test_failure'],
)


def _laptop_runner_answering(
    tmp_path: Path, verdict: VerifyResult, ssh_stderr: str, *, outcomes_db: Path | None = None,
) -> RemoteRunner:
    """A REAL RemoteRunner named 'laptop' whose transport answers every git call, and every ssh verify with *verdict*.

    Given *outcomes_db*, the runner records the per-test outcomes *verdict* ships there.
    """

    async def transport(argv: list[str], *, cwd: Any = None) -> tuple[int, str, str]:
        if argv[0] == 'git':
            return (0, '', '')
        return (0, result_to_json(verdict), ssh_stderr)

    return gated_remote_runner('laptop', 'laptop.local', 'origin', tmp_path, outcomes_db=outcomes_db, run=transport)


@pytest.mark.asyncio
class TestDriftLegsArchiveAndNameTheirFailures:
    """A drift leg archives where a reader can find it, and a divergence names what failed."""

    async def test_the_local_leg_archives_under_the_drift_subdirectory_as_a_drift_check_run(
        self, tmp_path: Path,
    ) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        handed: list[dict[str, Any]] = []

        async def record(_wt: Path, _config: Any, _modules: Any, _task_files: Any, **options: Any) -> VerifyResult:
            handed.append(options)
            return _PASS

        await _finished(await scene.land(scene.check(FakeVerifier(delegates_to(record))), _laptop_verdict()))

        (options,) = handed
        assert options['task_id'] == 'task-11001'
        assert options['archive_root'] == verify_logs_dir(tmp_path) == tmp_path / 'data' / 'verify-logs'
        assert options['archive_subdir'] == 'drift'
        assert options['dispatch_reason'] == RunnerReason.DRIFT_CHECK

    async def test_a_remote_divergence_names_its_failing_test_and_its_archived_logs(self, tmp_path: Path) -> None:
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        laptop = _laptop_runner_answering(tmp_path, _REMOTE_DRIFT_RED, f'remote stderr: FAILED {_DRIFT_PROBE_BOOM}')
        scene.allocator = HostAllocator([laptop], quarantine=scene.quarantine)

        await _finished(await scene.land(scene.check(), _laptop_verdict()))

        assert _outcomes(scene) == [EventType.drift_check_diverged]
        (escalation,) = scene.escalations.submitted
        assert _DRIFT_PROBE_BOOM in escalation.detail
        drift_dir = tmp_path / 'data' / 'verify-logs' / 'task-11001' / 'drift'
        archived = sorted(path for path in drift_dir.rglob('*') if path.is_file()) if drift_dir.exists() else []
        named = [path for path in archived if str(path) in escalation.detail]
        assert named, f'the escalation names no archived log under {drift_dir}: {escalation.detail}'
        (diverged,) = scene.event_store.data_for(EventType.drift_check_diverged)
        assert diverged['remote']['failing_names'] == [_DRIFT_PROBE_BOOM]
        assert diverged['remote']['archive_paths'], 'the remote run must name its archived logs'

    async def test_each_remote_leg_run_records_its_outcomes_as_a_drift_check_of_the_sampled_task(
        self, tmp_path: Path,
    ) -> None:
        db = verify_outcomes_db(tmp_path)
        boom = NodeExecution(_DRIFT_PROBE_BOOM, Outcome.FAIL, 0.5, 'AssertionError', 'AssertionError: boom')
        red = dataclasses.replace(
            _REMOTE_DRIFT_RED, leg_outcomes=(LegOutcomes.of('orchestrator', None, [boom]),),
        )
        scene = _DriftScene.build(tmp_path, merge_verify_breadth='scoped')
        laptop = _laptop_runner_answering(tmp_path, red, '', outcomes_db=db)
        scene.allocator = HostAllocator([laptop], quarantine=scene.quarantine)

        await _finished(await scene.land(scene.check(), _laptop_verdict()))

        assert _outcomes(scene) == [EventType.drift_check_diverged]
        now = datetime.now(UTC)
        recorded = non_passing(db, since=now - timedelta(hours=1), until=now + timedelta(hours=1))
        assert recorded is not None
        run_keys = sorted({row.run_key for row in recorded})
        # The first remote leg and its same-commit re-run: a re-run records as a drift check too.
        assert len(run_keys) == 2
        identities = [run_identity(db, run_key) for run_key in run_keys]
        assert [
            None if run is None else (run.stage, run.runner, run.task_id, run.dispatch_reason)
            for run in identities
        ] == [(Stage.MERGE, 'laptop', 'task-11001', 'drift_check')] * 2
