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
import dataclasses
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest
from _gate_fixtures import TEST_DEPLOYED_SHA
from _git_fixtures import seed_repo
from _lane_test_helpers import get_head
from _merge_lane_fakes import FakeClock, FakeVerifier, VerifyScript, delegates_to, hangs_until
from _orch_helpers import wait_responsive
from _seed_script_stubs import (
    CURRENT_LOCKING_SEED_SCRIPT,
    commit_seed_script,
    make_seed_test_repo,
    warm_pool_git_config,
)
from _verify_artifact_fixtures import registry_config

from orchestrator import verify
from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig, VerifyRunnerConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps, WorktreeKind
from orchestrator.merge_lane.drift import DriftCheck, DriftCheckPorts
from orchestrator.merge_lane.drift_state import DriftCheckState, DriftStateStore
from orchestrator.merge_lane.host_quarantine import HostQuarantine
from orchestrator.merge_lane.vouching_verdict import VouchingVerdict
from orchestrator.merge_lane.worker import PRODUCTION_VERIFIER
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import HostAllocator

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
    rather than duck-typing it: ``_run_drift_check``'s ``event_store``
    parameter is declared ``EventStore | None``, and pyright over ``tests`` is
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


@pytest.mark.asyncio
class TestDriftCheckEnvDivergenceWiring:
    """_run_drift_check actually RUNS the env check — the wiring 4537 exists for.

    EnvFingerprint / capture_env_fingerprint / compare_env_fingerprints were
    tested for months with zero production callers.  These tests assert BOTH
    arms through the live path: a matching pair emits the faithful outcome and
    files nothing, a perturbed pair emits divergence naming the dimension and
    the probe and files exactly one escalation.  A test of the matching arm
    alone would be passed by a detector that never fires.
    """

    async def _run(self, tmp_path, *, remote_output, probes=_ENV_PROBE_CONFIG):
        """Drive _run_drift_check with a 2-host pool and controllable probes.

        Returns (event_store, escalation_queue, local_seam, remote_seam).
        """
        from orchestrator.merge_lane.drift import _run_drift_check
        from orchestrator.verify_runner import HostAllocator

        git_ops = _no_pool_git_ops(Path('/repo/_throwaway'))

        req = MagicMock()
        req.task_id = 'task-env-drift'
        req.task_files = None
        req.module_configs = []
        req.config = OrchestratorConfig(
            project_root=tmp_path, verify_env_probes=probes,
        )

        pass_result = VerifyResult(
            passed=True, test_output='', lint_output='', type_output='', summary='ok',
        )
        remote_seam = _make_env_probe_seam(remote_output)
        fake_remote = MagicMock()
        fake_remote.name = 'laptop'
        fake_remote.is_local = False
        fake_remote.run_merge_verify = AsyncMock(return_value=pass_result)
        fake_remote.env_probe_run = AsyncMock(return_value=remote_seam)
        allocator = HostAllocator([fake_remote], quarantine=set())

        local_seam = _make_env_probe_seam(_LOCAL_PROBE_OUTPUT)
        event_store = _RecordingEventStore()
        escalation_queue = _RecordingEscalationQueue()

        with (
            patch(
                'orchestrator.merge_lane.worker.run_scoped_verification',
                AsyncMock(return_value=pass_result),
            ),
            # The LOCAL host is probed through check_env's scoped seam
            # (_target_subprocess_env + cwd=$HOME); patching it keeps the test
            # off the real machine.  The unscoped fallback is patched with a
            # tripwire so a routing regression fails loudly rather than
            # silently spawning the probes for real.
            patch('orchestrator.verify_runner.env_probe_local_run', local_seam),
            patch(
                'orchestrator.verify_runner._default_subprocess_run',
                _unscoped_seam_tripwire,
            ),
        ):
            await _run_drift_check(
                git_ops, req, 'commit-sha', escalation_queue, event_store,
                allocator=allocator, verifier=PRODUCTION_VERIFIER,
            )
        return event_store, escalation_queue, local_seam, remote_seam

    async def test_matching_hosts_emit_env_parity_and_file_nothing(
        self, tmp_path: Path,
    ) -> None:
        from orchestrator.event_store import EventType

        event_store, queue, _, _ = await self._run(
            tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING,
        )
        assert EventType.verify_env_parity_ok in event_store.types()
        assert EventType.verify_env_divergence not in event_store.types()
        assert queue.submitted == []

    async def test_matching_hosts_still_run_the_verdict_drift_check(
        self, tmp_path: Path,
    ) -> None:
        """The pre-existing alarm keeps firing alongside the new one."""
        from orchestrator.event_store import EventType

        event_store, _, _, _ = await self._run(
            tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING,
        )
        assert EventType.verdict_parity_ok in event_store.types()

    async def test_skewed_probe_emits_divergence_naming_dimension_and_probe(
        self, tmp_path: Path,
    ) -> None:
        from orchestrator.event_store import EventType

        event_store, _, _, _ = await self._run(
            tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_SKEWED,
        )
        payloads = event_store.data_for(EventType.verify_env_divergence)
        assert len(payloads) == 1
        data = payloads[0]
        assert tuple(data['drift_dimensions']) == ('extra_probes',)
        assert data['diverging_probes'] == {
            'pyright': {'local': 'pyright 1.1.403', 'remote': 'pyright 1.1.377'}
        }
        assert EventType.verify_env_parity_ok not in event_store.types()

    async def test_skewed_probe_files_exactly_one_escalation(
        self, tmp_path: Path,
    ) -> None:
        _, queue, _, _ = await self._run(
            tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_SKEWED,
        )
        assert len(queue.submitted) == 1
        esc = queue.submitted[0]
        assert esc.category == 'verify_env_divergence'
        assert esc.level == 1
        blob = esc.summary + esc.detail
        assert 'pyright' in blob
        assert 'pyright 1.1.403' in blob
        assert 'pyright 1.1.377' in blob

    async def test_skewed_probe_does_not_quarantine_the_remote(
        self, tmp_path: Path,
    ) -> None:
        """Fail-safe: env drift must not bench a verify host.

        The load-bearing assertion is that verdict_parity_ok is STILL emitted,
        which is only possible if the remote was still eligible when check()
        ran.
        """
        from orchestrator.merge_lane.drift import _run_drift_check
        from orchestrator.verify_runner import HostAllocator

        git_ops = _no_pool_git_ops(Path('/repo/_throwaway'))
        req = MagicMock()
        req.task_id = 'task-env-drift-noquarantine'
        req.task_files = None
        req.module_configs = []
        req.config = OrchestratorConfig(
            project_root=tmp_path,
            verify_env_probes=_ENV_PROBE_CONFIG,
        )
        pass_result = VerifyResult(
            passed=True, test_output='', lint_output='', type_output='', summary='ok',
        )
        fake_remote = MagicMock()
        fake_remote.name = 'laptop'
        fake_remote.is_local = False
        fake_remote.run_merge_verify = AsyncMock(return_value=pass_result)
        fake_remote.env_probe_run = AsyncMock(
            return_value=_make_env_probe_seam(_REMOTE_PROBE_OUTPUT_SKEWED)
        )
        allocator = HostAllocator([fake_remote], quarantine=set())
        event_store = _RecordingEventStore()
        with (
            patch(
                'orchestrator.merge_lane.worker.run_scoped_verification',
                AsyncMock(return_value=pass_result),
            ),
            patch(
                'orchestrator.verify_runner.env_probe_local_run',
                _make_env_probe_seam(_LOCAL_PROBE_OUTPUT),
            ),
            patch(
                'orchestrator.verify_runner._default_subprocess_run',
                _unscoped_seam_tripwire,
            ),
        ):
            await _run_drift_check(
                git_ops, req, 'commit-sha', _RecordingEscalationQueue(),
                event_store, allocator=allocator, verifier=PRODUCTION_VERIFIER,
            )
        from orchestrator.event_store import EventType
        assert EventType.verify_env_divergence in event_store.types(), (
            'the env check must actually have fired, or the no-quarantine '
            'assertion below is vacuous'
        )
        assert EventType.verdict_parity_ok in event_store.types(), (
            'the remote was benched by the env check: the verdict drift check '
            f'found no eligible remote.  emitted: {event_store.types()!r}'
        )

    async def test_operator_declared_argv_is_what_reaches_both_hosts(
        self, tmp_path: Path,
    ) -> None:
        """The probe set comes from config, not from a hardcoded Rust list."""
        _, _, local_seam, remote_seam = await self._run(
            tmp_path,
            remote_output=_REMOTE_PROBE_OUTPUT_MATCHING,
            probes=[{'key': 'uv', 'argv': ['uv', '--version']}],
        )
        assert ['uv', '--version'] in local_seam.issued
        assert ['uv', '--version'] in remote_seam.issued
        assert ['npx', 'pyright', '--version'] not in remote_seam.issued

    async def test_empty_probe_list_emits_no_env_event_and_probes_nothing(
        self, tmp_path: Path,
    ) -> None:
        """The shipped default is inert: no env event, no host touched."""
        from orchestrator.event_store import EventType

        event_store, queue, local_seam, remote_seam = await self._run(
            tmp_path, remote_output=_REMOTE_PROBE_OUTPUT_MATCHING, probes=[],
        )
        assert EventType.verify_env_parity_ok not in event_store.types()
        assert EventType.verify_env_divergence not in event_store.types()
        assert queue.submitted == []
        assert local_seam.issued == []
        assert remote_seam.issued == []
        # ...and the pre-existing verdict check is untouched by all of that.
        assert EventType.verdict_parity_ok in event_store.types()

    async def test_unprobeable_remote_spawns_no_local_subprocess(
        self, tmp_path: Path,
    ) -> None:
        """A remote whose probe seam is unusable must cost ZERO local spawns.

        merge_drift's ``_run_drift_check`` calls ``check_env`` with NO
        ``local_run``, so the local fingerprint is captured through
        ``verify_runner.env_probe_local_run`` — real
        ``create_subprocess_exec`` calls against whatever is on PATH (rustc,
        cargo, sccache, plus every declared probe; ``npx`` reaches the npm
        registry on a cold cache, and nothing applies a timeout).

        That has to be reached only when a comparison is actually possible.
        The remote here is a bare MagicMock — the shape every drift test that
        predates Lever C uses — so its auto-mocked ``env_probe_run()`` returns
        a non-awaitable and the remote capture cannot succeed.  Probing the
        remote FIRST makes that discovery free; probing the local host first
        spends seven unpinned external commands to build a fingerprint that is
        then thrown away.
        """
        from orchestrator.merge_lane.drift import _run_drift_check
        from orchestrator.verify_runner import HostAllocator

        git_ops = _no_pool_git_ops(Path('/repo/_throwaway'))

        req = MagicMock()
        req.task_id = 'task-env-drift-no-local-spawn'
        req.task_files = None
        req.module_configs = []
        req.config = OrchestratorConfig(
            project_root=tmp_path,
            verify_env_probes=_ENV_PROBE_CONFIG,
        )

        pass_result = VerifyResult(
            passed=True, test_output='', lint_output='', type_output='', summary='ok',
        )
        fake_remote = MagicMock()
        fake_remote.name = 'laptop'
        fake_remote.is_local = False
        fake_remote.run_merge_verify = AsyncMock(return_value=pass_result)
        allocator = HostAllocator([fake_remote], quarantine=set())

        local_seam = _make_env_probe_seam(_LOCAL_PROBE_OUTPUT)
        event_store = _RecordingEventStore()

        with (
            patch(
                'orchestrator.merge_lane.worker.run_scoped_verification',
                AsyncMock(return_value=pass_result),
            ),
            patch('orchestrator.verify_runner.env_probe_local_run', local_seam),
            # Both local seams are stubbed: the assertion below is "no local
            # spawn happened", and a stub on only ONE of them would let a
            # regression satisfy it by spawning through the other for real.
            patch(
                'orchestrator.verify_runner._default_subprocess_run',
                _unscoped_seam_tripwire,
            ),
        ):
            await _run_drift_check(
                git_ops, req, 'commit-sha', _RecordingEscalationQueue(), event_store,
                allocator=allocator, verifier=PRODUCTION_VERIFIER,
            )

        assert local_seam.issued == [], (
            f'the local host was probed {len(local_seam.issued)} time(s) for a '
            f'comparison that could never complete: {local_seam.issued!r} — on '
            f'the production path these are unpinned, untimed external binaries'
        )


# ---------------------------------------------------------------------------
# task 4537 step-17: the NEW env check must never break the OLD verdict check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestEnvCheckCannotBreakVerdictDriftCheck:
    """A broken env probe must not take the pre-existing verdict alarm with it.

    The verdict drift check is load-bearing: it is what catches a remote PASS
    against a local trust-anchor FAIL, the split that lands unverified code on
    main.  The env check is a brand-new detective bolted in front of it.  If
    the two shared one try block, any failure in the new code — an ssh probe
    hanging up, a malformed probe argv, a bug in check_env itself — would skip
    detector.check() entirely and silently disarm the older alarm.

    So the env check gets its OWN try/except, and this test is the proof.
    """

    async def test_env_check_exception_still_runs_the_verdict_check(
        self, tmp_path: Path, caplog,
    ) -> None:
        import logging

        from orchestrator.event_store import EventType
        from orchestrator.merge_lane.drift import _run_drift_check
        from orchestrator.verify_runner import DriftDetector, HostAllocator

        git_ops = _no_pool_git_ops(Path('/repo/_throwaway'))

        req = MagicMock()
        req.task_id = 'task-env-check-blast-radius'
        req.task_files = None
        req.module_configs = []
        req.config = OrchestratorConfig(
            project_root=tmp_path,
            verify_env_probes=_ENV_PROBE_CONFIG,
        )

        pass_result = VerifyResult(
            passed=True, test_output='', lint_output='', type_output='', summary='ok',
        )
        fake_remote = MagicMock()
        fake_remote.name = 'laptop'
        fake_remote.is_local = False
        fake_remote.run_merge_verify = AsyncMock(return_value=pass_result)
        fake_remote.env_probe_run = AsyncMock(
            return_value=_make_env_probe_seam(_REMOTE_PROBE_OUTPUT_MATCHING)
        )
        allocator = HostAllocator([fake_remote], quarantine=set())
        event_store = _RecordingEventStore()

        async def _explode(*args, **kwargs):
            raise RuntimeError('env probe seam blew up')

        with (
            patch(
                'orchestrator.merge_lane.worker.run_scoped_verification',
                AsyncMock(return_value=pass_result),
            ),
            patch.object(DriftDetector, 'check_env', _explode),
            caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'),
        ):
            await _run_drift_check(
                git_ops, req, 'commit-sha', _RecordingEscalationQueue(),
                event_store, allocator=allocator, verifier=PRODUCTION_VERIFIER,
            )

        assert EventType.verdict_parity_ok in event_store.types(), (
            'an exception from the NEW env check swallowed the PRE-EXISTING '
            f'verdict drift check; emitted: {event_store.types()!r}'
        )

    async def test_env_check_exception_is_logged_at_warning(
        self, tmp_path: Path, caplog,
    ) -> None:
        """Swallowed must not mean silent — a broken probe has to be visible."""
        import logging

        from orchestrator.merge_lane.drift import _run_drift_check
        from orchestrator.verify_runner import DriftDetector, HostAllocator

        git_ops = _no_pool_git_ops(Path('/repo/_throwaway'))

        req = MagicMock()
        req.task_id = 'task-env-check-logged'
        req.task_files = None
        req.module_configs = []
        req.config = OrchestratorConfig(
            project_root=tmp_path,
            verify_env_probes=_ENV_PROBE_CONFIG,
        )

        pass_result = VerifyResult(
            passed=True, test_output='', lint_output='', type_output='', summary='ok',
        )
        fake_remote = MagicMock()
        fake_remote.name = 'laptop'
        fake_remote.is_local = False
        fake_remote.run_merge_verify = AsyncMock(return_value=pass_result)
        fake_remote.env_probe_run = AsyncMock(
            return_value=_make_env_probe_seam(_REMOTE_PROBE_OUTPUT_MATCHING)
        )
        allocator = HostAllocator([fake_remote], quarantine=set())

        async def _explode(*args, **kwargs):
            raise RuntimeError('env probe seam blew up')

        with (
            patch(
                'orchestrator.merge_lane.worker.run_scoped_verification',
                AsyncMock(return_value=pass_result),
            ),
            patch.object(DriftDetector, 'check_env', _explode),
            caplog.at_level(logging.WARNING, logger='orchestrator.verify_runner'),
        ):
            await _run_drift_check(
                git_ops, req, 'commit-sha', _RecordingEscalationQueue(),
                _RecordingEventStore(), allocator=allocator, verifier=PRODUCTION_VERIFIER,
            )

        env_warnings = [
            r for r in caplog.records
            if r.name == 'orchestrator.verify_runner'
            and r.levelno == logging.WARNING
            and 'Env drift check failed' in r.getMessage()
        ]
        assert len(env_warnings) == 1, (
            'expected exactly one env-specific WARNING naming the env check; '
            f'saw: {[r.getMessage() for r in caplog.records]!r}'
        )
        assert env_warnings[0].exc_info is not None, (
            'the warning must carry the traceback (exc_info=True) or a broken '
            'probe is undiagnosable from the journal'
        )
        assert req.task_id in env_warnings[0].getMessage()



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
    store: DriftStateStore
    throwaway_worktree: Path
    event_store: _RecordingEventStore = dataclasses.field(default_factory=_RecordingEventStore)
    escalations: _RecordingEscalationQueue = dataclasses.field(
        default_factory=_RecordingEscalationQueue,
    )
    halt: bool = False
    benched: list[str] = dataclasses.field(default_factory=list)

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
        remote = MagicMock()
        remote.name = 'laptop'
        remote.is_local = False
        remote.run_merge_verify = remote_verify or AsyncMock(return_value=_PASS)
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
            allocator=HostAllocator([remote], quarantine=set()),
            store=DriftStateStore(state_path),
            throwaway_worktree=throwaway_worktree,
        )

    def check(
        self, verifier: FakeVerifier | None = None, *, allocator: HostAllocator | None = None,
    ) -> DriftCheck:
        hosts = allocator or self.allocator
        return DriftCheck(self.store, DriftCheckPorts(
            git_ops=lambda: self.git_ops,
            allocator=lambda _config: hosts,
            verifier=verifier or FakeVerifier(),
            event_store=lambda: self.event_store,
            escalation_queue=lambda: self.escalations,
            on_unavailable=lambda name, _exc: self.benched.append(name),
            halted=lambda: self.halt,
        ))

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
    assert legs is not None, 'expected the landing to start the drift legs'
    await asyncio.wait_for(legs, _WAIT_SECS)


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
class TestDriftCheckFullGateSpecNoDerivation:
    """The check's spec is the full gate over the config's registry, task_files None."""

    async def test_the_check_runs_the_full_gate_over_the_registry(self, tmp_path: Path) -> None:
        """Fix 1b (task 2886, PRD §8δ): re-dispatching a scoped spec that produced a
        trivial pass would trivially pass on both hosts and could never catch the
        trivial-pass divergence class.  The spec is built from config alone, so
        no landing's task scope can narrow it and nothing derives task files.
        """
        import orchestrator.verify_runner as _vr

        scene = _DriftScene.build(tmp_path, registry=_DRIFT_REGISTRY)
        spec_calls: list[tuple[Any, frozenset[str]]] = []
        orig_build_spec = _vr.build_merge_verify_spec

        def spy_build_spec(config, module_configs, task_files, **kw):
            spec_calls.append((task_files, frozenset(mc.prefix for mc in module_configs)))
            return orig_build_spec(config, module_configs, task_files, **kw)

        derive_spy = AsyncMock(return_value=['derived/from/mq.py'])
        with (
            patch('orchestrator.merge_lane.drift.build_merge_verify_spec', side_effect=spy_build_spec),
            patch('orchestrator.merge_lane.post_merge_verify._derive_task_files_from_git', derive_spy),
        ):
            await _finished(await scene.land(scene.check(), _laptop_verdict()))

        assert spec_calls == [(None, _REGISTRY_PREFIXES)]
        derive_spy.assert_not_awaited()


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
        head = await get_head(drift_git_ops.project_root)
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
    return scene, await get_head(repo)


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
        merge_claims: list[asyncio.Task[Any]] = []

        async def _first_leg_red(*_args: Any, **_options: Any) -> VerifyResult:
            merge_claims.append(asyncio.create_task(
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
        await _until(lambda: bool(merge_claims) and merge_claims[0].done())
        merge = merge_claims[0].result()
        await _settle()
        assert verifier.entered_count == 1, 'the re-run must wait for the merge holding the local slot'
        assert not legs.done()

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
