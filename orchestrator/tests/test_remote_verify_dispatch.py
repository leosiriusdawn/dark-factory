"""Transport tests for ``RemoteRunner._dispatch``, reached only through the
public ``run_merge_verify`` / ``run_task_verify`` / ``probe_clean``.

PRD: plans/remote-task-leg-verify-prd.md §4.3, §5.2, §6 rows 3/4/19.

The no-verdict results these tests feed the transport are PRODUCED by
executing the public ``verify.run_verification`` against real subprocesses,
so a drift in the producer's summary wording fails here, at the boundary,
rather than passing against a hand-typed marker string.
"""

import asyncio
import dataclasses
import errno
import json
import logging
import os
import shlex
import shutil
import subprocess
import uuid
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path

import pytest
from _gate_fixtures import (
    TEST_CODE_CHECKOUT,
    TEST_DEPLOYED_SHA,
    TEST_DF_REMOTE,
    TEST_GATE_BIN,
    TEST_GATE_ROOT,
    RecordingEvents,
    Run,
    ensure_reply,
    gate_argv,
    gated_remote_runner,
    is_ensure,
    is_gate_publish,
    is_tag_listing,
    is_tag_push,
    tag_refspec,
)
from _narrow_remote_host import evidenced_verdict
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _outsized_specs import MAX_ARG_STRLEN, outsized_narrow_spec, outsized_task_spec
from _remote_verify_sleepers import sleeper, stop, stopped_on_exit, verify_sleeper
from _task_verify_fixtures import seed_verify_repo
from _verify_boundary_harness import apply_dispatcher_env, git_push_succeeds, loopback_ssh_run
from _xdist_crash_fixtures import XDIST_IN_FLIGHT_NODEID, XDIST_SESSION_ABORTED_OUTPUT
from shared.junit_cases import CaseOutcome, CaseTimingTable, JunitCase
from shared.testing_own_time import run_on_own_time

from orchestrator import verify
from orchestrator.attempt_summary import AttemptSummary
from orchestrator.config import ModuleConfig, OrchestratorConfig, VerifyCacheConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.host_disk import HostDiskReading
from orchestrator.leg_timings import LegCaseTimings
from orchestrator.narrow_gate_class import GateClassification, MergeGateResolution
from orchestrator.narrow_gate_plan import NarrowGateDecision
from orchestrator.narrow_gate_wire import NarrowGateWire
from orchestrator.task_verify_spec import TaskVerifySpec, task_spec_from_json, task_spec_to_json
from orchestrator.verify import (
    SIGNAL_KILL_SUMMARY_MARKER,
    WORKER_DEATH_SUMMARY_MARKER,
    VerifyResult,
)
from orchestrator.verify_cache.modes import CacheMode
from orchestrator.verify_cache.registry import Registry
from orchestrator.verify_cache.remote_view import RemoteCache, RemoteSettlement
from orchestrator.verify_cmd import parse_config_command
from orchestrator.verify_command_resources import Capture, CommandResources
from orchestrator.verify_evidence import Leg, module_leg_name
from orchestrator.verify_plan import PlannedRun, ScopeKind, VerifyPlan
from orchestrator.verify_runner import (
    REMOTE_VERIFY_PROCESS_PATTERN,
    ConcurrentDispatchError,
    HostAllocator,
    MergeVerifySpec,
    RemoteRunner,
    RunnerUnavailable,
    RunnerUnavailableKind,
    UnscopedTypecheckSpec,
    VerifyCancelledByDispatcher,
    VerifyCommandTooLarge,
    host_disk_refusal_result,
    remote_verify_process_pattern,
    result_from_json,
    result_to_json,
    spec_to_json,
)
from orchestrator.verify_spec_shared import VerifyCommand
from orchestrator.verify_spec_stdin import SPEC_ON_STDIN, spec_line

pytestmark = pytest.mark.medium


async def _executed_result(worktree: Path, test_command: str) -> VerifyResult:
    config = OrchestratorConfig(
        project_root=worktree,
        test_command=test_command,
        lint_command='true',
        type_check_command='true',
        verify_timeout_retries=0,
    )
    return await verify.run_verification(worktree, config, max_retries=0)


async def _signal_killed_result(worktree: Path) -> VerifyResult:
    return await _executed_result(worktree, 'kill -9 $$')


async def _xdist_worker_death_result(worktree: Path) -> VerifyResult:
    output = worktree / 'xdist.out'
    output.write_text(XDIST_SESSION_ABORTED_OUTPUT)
    return await _executed_result(worktree, f'cat {shlex.quote(str(output))}; exit 1')


async def _genuine_red_result(worktree: Path) -> VerifyResult:
    return await _executed_result(worktree, 'echo plain failure; exit 1')


class TestIsNoVerdictSummary:
    @pytest.mark.asyncio
    async def test_executed_signal_kill_is_no_verdict(self, tmp_path: Path):
        result = await _signal_killed_result(tmp_path)

        assert not result.passed
        assert SIGNAL_KILL_SUMMARY_MARKER in result.summary
        assert verify.is_no_verdict_summary(result.summary) is True

    @pytest.mark.asyncio
    async def test_executed_xdist_worker_death_is_no_verdict(self, tmp_path: Path):
        result = await _xdist_worker_death_result(tmp_path)

        assert not result.passed
        assert WORKER_DEATH_SUMMARY_MARKER in result.summary
        assert verify.is_no_verdict_summary(result.summary) is True

    @pytest.mark.asyncio
    async def test_executed_genuine_red_is_a_verdict(self, tmp_path: Path):
        result = await _genuine_red_result(tmp_path)

        assert not result.passed
        assert result.summary == 'Failures: tests failed'
        assert verify.is_no_verdict_summary(result.summary) is False

    def test_green_summary_is_a_verdict(self):
        assert verify.is_no_verdict_summary('All checks passed') is False

    def test_empty_summary_is_a_verdict(self):
        assert verify.is_no_verdict_summary('') is False


class _FakeTransport:
    """Records every (argv, cwd) the runner issues and answers it.

    Git pushes answer *push_rc* (or raise *push_error*); ref deletes always
    succeed; the ssh dispatch answers (*ssh_rc*, *ssh_stdout*, *ssh_stderr*)
    or raises *ssh_error*.  When *hold_ssh* is set, every ssh first signals
    ``ssh_entered`` and then waits for ``ssh_release``.  Every verify ssh's
    stdin head is kept in ``stdin_heads``.
    """

    def __init__(
        self,
        *,
        ssh_stdout: str = '',
        ssh_rc: int = 0,
        ssh_stderr: str = '',
        push_rc: int = 0,
        push_stderr: str = 'push rejected',
        push_error: OSError | None = None,
        ssh_error: OSError | None = None,
        hold_ssh: bool = False,
    ) -> None:
        self.calls: list[tuple[list[str], object]] = []
        self.stdin_heads: list[bytes] = []
        self.ssh_stdout = ssh_stdout
        self.ssh_rc = ssh_rc
        self.ssh_stderr = ssh_stderr
        self.push_rc = push_rc
        self.push_stderr = push_stderr
        self.push_error = push_error
        self.ssh_error = ssh_error
        self.hold_ssh = hold_ssh
        self.ssh_entered = asyncio.Event()
        self.ssh_release = asyncio.Event()

    async def run(self, argv: list[str], *, cwd: object = None) -> tuple[int, str, str]:
        self.calls.append((list(argv), cwd))
        if argv[0] == 'git':
            if '--delete' in argv:
                return 0, '', ''
            if self.push_error is not None:
                raise self.push_error
            return self.push_rc, '', self.push_stderr if self.push_rc else ''
        if self.ssh_error is not None:
            raise self.ssh_error
        if self.hold_ssh:
            self.ssh_entered.set()
            await self.ssh_release.wait()
        return self.ssh_rc, self.ssh_stdout, self.ssh_stderr

    async def ssh_run(self, argv: list[str], *, stdin_head: bytes) -> tuple[int, str, str]:
        self.stdin_heads.append(stdin_head)
        return await self.run(argv)

    def pushed_refspecs(self) -> list[str]:
        return [
            argv[3] for argv, _ in self.calls
            if argv[:2] == ['git', 'push'] and '--delete' not in argv
        ]

    def deleted_refs(self) -> list[str]:
        return [argv[-1] for argv, _ in self.calls if '--delete' in argv]

    def ssh_calls(self) -> list[list[str]]:
        return [argv for argv, _ in self.calls if argv[0] == 'ssh']


def _ids(*request_ids: str) -> Callable[[], str]:
    remaining: Iterator[str] = iter(request_ids)
    return lambda: next(remaining)


def _remote_runner(
    transport: _FakeTransport,
    *,
    id_factory: Callable[[], str] | None = None,
    main_branch: str | None = None,
    config_path: str | None = None,
    watchdog_heartbeat_timeout_secs: float | None = None,
) -> RemoteRunner:
    return gated_remote_runner(
        name='laptop',
        ssh_host='laptop.local',
        git_remote='origin',
        cwd='/repo',
        config_path=config_path,
        main_branch=main_branch,
        run=transport.run,
        ssh_run=transport.ssh_run,
        id_factory=id_factory or (lambda: 'fixed-id'),
        watchdog_heartbeat_timeout_secs=watchdog_heartbeat_timeout_secs,
    )


def _merge_spec() -> MergeVerifySpec:
    return MergeVerifySpec(
        verify_commands=(VerifyCommand(prefix='m', test_command='pytest'),),
        unscoped_typecheck=UnscopedTypecheckSpec(commands=()),
        task_files=('m/a.py',),
        verify_env={},
        cold_timeout_secs=60.0,
    )


def _green() -> VerifyResult:
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='',
        summary='All checks passed', category='passed',
    )


_GREEN_WITH_NULL_SUMMARY = json.dumps({**json.loads(result_to_json(_green())), 'summary': None})


class TestRunnerUnavailableKind:
    def test_default_kind_is_transport_and_message_is_kept(self):
        exc = RunnerUnavailable('host down')

        assert exc.kind == 'transport'
        assert str(exc) == 'host down'

    def test_bare_construction_is_transport(self):
        assert RunnerUnavailable().kind == 'transport'

    @pytest.mark.parametrize(
        'kind',
        ['transport', 'gate', 'unparseable', 'no_verdict', 'wire_shape', 'host_disk_pressure'],
    )
    def test_every_vocabulary_kind_is_accepted(self, kind: RunnerUnavailableKind):
        assert RunnerUnavailable('x', kind=kind).kind == kind

    def test_unknown_kind_is_rejected_naming_it_and_the_vocabulary(self):
        excinfo = pytest.raises(ValueError, RunnerUnavailable, 'x', kind='bogus')

        message = str(excinfo.value)
        assert 'bogus' in message
        assert 'no_verdict' in message
        assert 'wire_shape' in message


class TestDispatchFailureKinds:
    async def _kind_of(self, transport: _FakeTransport) -> str:
        with pytest.raises(RunnerUnavailable) as excinfo:
            await _remote_runner(transport).run_merge_verify('abc123', _merge_spec())
        return excinfo.value.kind

    @pytest.mark.asyncio
    async def test_push_rejection_is_gate_and_no_verify_ssh_is_issued(self):
        """A host that refuses the verify ref is reached: 'gate' (task 6565, Q1 ruling)."""
        transport = _FakeTransport(push_rc=1)

        assert await self._kind_of(transport) == 'gate'
        assert transport.ssh_calls() == []

    @pytest.mark.asyncio
    async def test_push_connect_failure_is_transport(self):
        transport = _FakeTransport(
            push_rc=128,
            push_stderr='ssh: connect to host laptop.local port 22: Connection timed out\n'
                        'fatal: Could not read from remote repository.',
        )

        assert await self._kind_of(transport) == 'transport'

    @pytest.mark.asyncio
    async def test_push_spawn_failure_is_transport(self):
        assert await self._kind_of(_FakeTransport(push_error=OSError('no git'))) == 'transport'

    @pytest.mark.asyncio
    async def test_ssh_exit_255_is_transport(self):
        assert await self._kind_of(_FakeTransport(ssh_rc=255, ssh_stderr='refused')) == 'transport'

    @pytest.mark.asyncio
    async def test_ssh_exit_other_than_255_is_gate(self):
        """The host was reached and the verify command failed there (design D5)."""
        assert await self._kind_of(_FakeTransport(ssh_rc=1, ssh_stderr='Error: x')) == 'gate'

    @pytest.mark.asyncio
    async def test_ssh_spawn_failure_is_transport(self):
        missing = OSError(errno.ENOENT, 'No such file or directory', 'ssh')

        assert await self._kind_of(_FakeTransport(ssh_error=missing)) == 'transport'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('subcommand', ['verify-merge', 'verify-task'])
    async def test_a_command_too_large_to_spawn_says_nothing_about_the_host(self, subcommand: str):
        """Every sink benches the host on RunnerUnavailable, so this dispatcher's own fault must not be one."""
        transport = _FakeTransport(
            ssh_stdout=result_to_json(_green()),
            ssh_error=OSError(errno.E2BIG, 'Argument list too long', 'ssh'),
        )
        runner = _remote_runner(transport)

        with pytest.raises(VerifyCommandTooLarge) as raised:
            await _VERIFY_DISPATCHES[subcommand](runner)

        assert not isinstance(raised.value, RunnerUnavailable)
        [ssh_argv] = transport.ssh_calls()
        assert 'laptop.local' in str(raised.value)
        assert f'{len(ssh_argv[-1].encode())} bytes' in str(raised.value)
        assert transport.deleted_refs() == ['refs/merge-verify/fixed-id']
        assert runner.dispatch_in_flight is False
        transport.ssh_error = None
        assert (await _VERIFY_DISPATCHES[subcommand](runner)).passed

    @pytest.mark.asyncio
    @pytest.mark.parametrize('stdout', ['', 'not json!!!'])
    async def test_non_json_stdout_is_unparseable(self, stdout: str):
        assert await self._kind_of(_FakeTransport(ssh_stdout=stdout)) == 'unparseable'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('stdout', ['{"unexpected": 1}', '[1, 2]', _GREEN_WITH_NULL_SUMMARY])
    async def test_json_of_the_wrong_shape_is_wire_shape(self, stdout: str):
        assert await self._kind_of(_FakeTransport(ssh_stdout=stdout)) == 'wire_shape'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('produce', [_signal_killed_result, _xdist_worker_death_result])
    async def test_executed_no_verdict_result_is_unavailable(
        self, tmp_path: Path, produce: Callable[[Path], Awaitable[VerifyResult]],
    ):
        executed = await produce(tmp_path)
        transport = _FakeTransport(ssh_stdout=result_to_json(executed))
        runner = _remote_runner(transport)

        with pytest.raises(RunnerUnavailable) as excinfo:
            await runner.run_merge_verify('abc123', _merge_spec())

        assert excinfo.value.kind == 'no_verdict'
        assert executed.summary in str(excinfo.value)
        assert transport.deleted_refs() == ['refs/merge-verify/fixed-id']
        assert runner.dispatch_in_flight is False

    @pytest.mark.asyncio
    async def test_executed_genuine_red_is_returned_not_raised(self, tmp_path: Path):
        wire = result_to_json(await _genuine_red_result(tmp_path))

        result = await _remote_runner(_FakeTransport(ssh_stdout=wire)).run_merge_verify(
            'abc123', _merge_spec(),
        )

        assert result == result_from_json(wire)
        assert result.summary == 'Failures: tests failed'


class TestExclusiveDispatch:
    @pytest.mark.asyncio
    async def test_second_dispatch_on_a_busy_runner_is_refused(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()), hold_ssh=True)
        runner = _remote_runner(transport, id_factory=_ids('id-a', 'id-b', 'id-c'))
        first = asyncio.create_task(runner.run_merge_verify('abc123', _merge_spec()))
        await transport.ssh_entered.wait()

        with pytest.raises(ConcurrentDispatchError) as excinfo:
            await runner.run_merge_verify('def456', _merge_spec())

        message = str(excinfo.value)
        assert 'id-a' in message
        assert 'id-b' in message
        assert 'laptop' in message
        assert 'def456:refs/merge-verify/id-b' not in transport.pushed_refspecs()
        assert runner.dispatch_in_flight is True

        transport.ssh_release.set()
        assert await first == _green()
        assert 'refs/merge-verify/id-a' in transport.deleted_refs()
        assert runner.dispatch_in_flight is False

        assert await runner.run_merge_verify('fed789', _merge_spec()) == _green()
        assert 'fed789:refs/merge-verify/id-c' in transport.pushed_refspecs()

    def test_a_broken_invariant_is_never_read_as_an_outage(self):
        assert not issubclass(ConcurrentDispatchError, RunnerUnavailable)


_TIP = 'c' * 40


def _task_spec(**overrides) -> TaskVerifySpec:
    fields = {
        'verify_commands': (VerifyCommand(prefix='orchestrator', test_command='pytest'),),
        'global_verify_command': None,
        'task_files': ('orchestrator/src/orchestrator/x.py',),
        'force_workspace': False,
        'verify_env': {'A': '1'},
        'scope_cargo': True,
        'verify_cold_preprovision_command': 'uv sync',
        'attempt_id': 4,
        'task_id': '6667',
        'tip_sha': _TIP,
    }
    return TaskVerifySpec(**{**fields, **overrides})


def _red() -> VerifyResult:
    return VerifyResult(
        passed=False,
        test_output='FAILED TEST',
        lint_output='',
        type_output='TYPE ERRORS',
        summary='Failures: tests failed, type errors',
        category='test_failure',
        worktree_log_paths=['/laptop/wt/.task/verify/attempt-4.test.log'],
    )


def _one(directory: Path, pattern: str) -> Path:
    matches = list(directory.glob(pattern))
    assert len(matches) == 1, f'{pattern}: {matches}'
    return matches[0]


class TestRunTaskVerifyTransport:
    @pytest.mark.asyncio
    async def test_happy_path_ships_the_task_spec_and_deletes_the_ref(self):
        spec = _task_spec()
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))
        runner = _remote_runner(transport, main_branch='main', config_path='/etc/orch.yaml')

        result = await runner.run_task_verify(spec, task_id='6667', archive_root=None)

        assert result == _green()
        assert transport.calls[0] == (
            ['git', 'push', 'origin', f'{_TIP}:refs/merge-verify/fixed-id'], '/repo',
        )
        [ssh_argv] = transport.ssh_calls()
        assert ssh_argv[-2] == 'laptop.local'
        parsed = gate_argv(ssh_argv[-1])
        assert parsed == [
            'verify-task', '--sha', _TIP,
            '--request-id', 'fixed-id',
            '--spec', SPEC_ON_STDIN,
            '--config', '/etc/orch.yaml',
        ]
        [stdin_head] = transport.stdin_heads
        assert task_spec_from_json(stdin_head.decode()) == spec
        assert transport.deleted_refs() == ['refs/merge-verify/fixed-id']

    @pytest.mark.asyncio
    async def test_no_main_mirror_push_for_a_task_verify(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))

        await _remote_runner(transport, main_branch='main').run_task_verify(
            _task_spec(), task_id='6667', archive_root=None,
        )

        assert transport.pushed_refspecs() == [f'{_TIP}:refs/merge-verify/fixed-id']
        assert not any('refs/heads/main' in ' '.join(argv) for argv, _ in transport.calls)

    @pytest.mark.asyncio
    async def test_dispatch_is_in_flight_only_while_the_ssh_runs(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()), hold_ssh=True)
        runner = _remote_runner(transport)
        verifying = asyncio.create_task(
            runner.run_task_verify(_task_spec(), task_id='6667', archive_root=None),
        )
        await transport.ssh_entered.wait()

        assert runner.dispatch_in_flight is True

        transport.ssh_release.set()
        await verifying
        assert runner.dispatch_in_flight is False

    async def _kind_of(self, transport: _FakeTransport, archive_root: Path | None = None) -> str:
        with pytest.raises(RunnerUnavailable) as excinfo:
            await _remote_runner(transport).run_task_verify(
                _task_spec(), task_id='6667', archive_root=archive_root,
            )
        return excinfo.value.kind

    @pytest.mark.asyncio
    async def test_ssh_exit_255_is_transport(self):
        assert await self._kind_of(_FakeTransport(ssh_rc=255, ssh_stderr='refused')) == 'transport'

    @pytest.mark.asyncio
    async def test_push_rejection_is_gate_and_no_verify_ssh_is_issued(self):
        """A host that refuses the verify ref is reached: 'gate' (task 6565, Q1 ruling)."""
        transport = _FakeTransport(push_rc=1)

        assert await self._kind_of(transport) == 'gate'
        assert transport.ssh_calls() == []

    @pytest.mark.asyncio
    async def test_push_connect_failure_is_transport(self):
        transport = _FakeTransport(
            push_rc=128,
            push_stderr='ssh: connect to host laptop.local port 22: Connection timed out\n'
                        'fatal: Could not read from remote repository.',
        )

        assert await self._kind_of(transport) == 'transport'

    @pytest.mark.asyncio
    async def test_non_json_stdout_is_unparseable(self):
        assert await self._kind_of(_FakeTransport(ssh_stdout='not json!!!')) == 'unparseable'

    @pytest.mark.asyncio
    async def test_json_of_the_wrong_shape_is_wire_shape(self):
        assert await self._kind_of(_FakeTransport(ssh_stdout='{"unexpected": 1}')) == 'wire_shape'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('produce', [_signal_killed_result, _xdist_worker_death_result])
    async def test_executed_no_verdict_result_is_unavailable_and_archived(
        self, tmp_path: Path, produce: Callable[[Path], Awaitable[VerifyResult]],
    ):
        worktree = tmp_path / 'worktree'
        worktree.mkdir()
        archive_root = tmp_path / 'archive'
        transport = _FakeTransport(ssh_stdout=result_to_json(await produce(worktree)))

        assert await self._kind_of(transport, archive_root) == 'no_verdict'

        task_dir = archive_root / '6667'
        record = json.loads(_one(task_dir, 'attempt-4.remote-laptop.no-verdict-*.json').read_text())
        assert record['sha'] == _TIP
        assert record['attempt_id'] == 4
        assert record['role'] == 'task'
        assert list(task_dir.glob('*pass-summary*')) == []

    @pytest.mark.asyncio
    async def test_task_id_disagreeing_with_the_spec_is_refused_before_any_push(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))

        with pytest.raises(ValueError) as excinfo:
            await _remote_runner(transport).run_task_verify(
                _task_spec(task_id='6667'), task_id='other', archive_root=None,
            )

        assert 'other' in str(excinfo.value)
        assert '6667' in str(excinfo.value)
        assert transport.calls == []


class TestASpecOfAnySizeIsDispatched:
    """Task 15705: the spec crosses ssh on stdin, so no spec makes the command too large to spawn."""

    @pytest.mark.asyncio
    @pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
    async def test_a_spec_no_argv_word_can_hold_reaches_a_real_verify_task(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        repo, head_sha = seed_verify_repo(tmp_path)
        cfg_file = tmp_path / 'config.yaml'
        cfg_file.write_text(f"project_root: {repo}\nverify_cold_preprovision_command: ''\n")
        apply_dispatcher_env(monkeypatch)
        spec = outsized_task_spec(head_sha, 'true')
        assert len(task_spec_to_json(spec).encode()) > MAX_ARG_STRLEN
        runner = gated_remote_runner(
            'laptop', 'laptop.local', 'origin', str(repo), config_path=str(cfg_file),
            run=git_push_succeeds, ssh_run=loopback_ssh_run(heartbeat_interval=0.2),
        )

        result = await runner.run_task_verify(spec, task_id=spec.task_id, archive_root=None)

        assert result.passed, result.summary

    @staticmethod
    async def _sent(spec: MergeVerifySpec | TaskVerifySpec) -> tuple[str, bytes]:
        """The remote command and the stdin head a dispatch of *spec* gives its ssh."""
        if isinstance(spec, TaskVerifySpec):
            transport = _FakeTransport(ssh_stdout=result_to_json(_green()))
            await _remote_runner(transport).run_task_verify(spec, task_id=spec.task_id, archive_root=None)
        else:
            verdict = _green() if spec.narrow_gate is None else evidenced_verdict(spec.narrow_gate)
            transport = _FakeTransport(ssh_stdout=result_to_json(verdict))
            await _remote_runner(transport).run_merge_verify(_TIP, spec)
        [ssh_argv], [stdin_head] = transport.ssh_calls(), transport.stdin_heads
        return ssh_argv[-1], stdin_head

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('small', 'outsized', 'to_json'), [
        pytest.param(_merge_spec, outsized_narrow_spec, spec_to_json, id='verify-merge'),
        pytest.param(
            _task_spec, lambda: outsized_task_spec(_TIP, 'pytest'), task_spec_to_json, id='verify-task',
        ),
    ])
    async def test_the_command_is_the_same_whatever_the_specs_size(self, small, outsized, to_json):
        large = outsized()
        assert len(to_json(large).encode()) > MAX_ARG_STRLEN

        small_command, _ = await self._sent(small())
        large_command, large_head = await self._sent(large)

        assert large_command == small_command
        words = gate_argv(large_command)
        assert words[words.index('--spec') + 1] == SPEC_ON_STDIN
        assert large_head == spec_line(to_json(large))


_LOW_DISK = HostDiskReading('/w', 5 * 2**30, 66 * 2**30)


class TestHostDiskPressureReply:
    """A host below its disk floor answers with a refusal, never a red verdict."""

    async def _verify(self, runner: RemoteRunner, path: str) -> VerifyResult:
        if path == 'merge':
            return await runner.run_merge_verify('abc123', _merge_spec())
        return await runner.run_task_verify(_task_spec(), task_id='6667', archive_root=None)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', ['merge', 'task'])
    async def test_a_refusal_is_unavailable_with_the_reading(self, path: str):
        wire = result_to_json(host_disk_refusal_result(_LOW_DISK))
        transport = _FakeTransport(ssh_stdout=wire)
        runner = _remote_runner(transport)

        with pytest.raises(RunnerUnavailable) as excinfo:
            await self._verify(runner, path)

        assert excinfo.value.kind == 'host_disk_pressure'
        assert _LOW_DISK.describe() in str(excinfo.value)
        assert transport.deleted_refs() == ['refs/merge-verify/fixed-id']
        assert runner.dispatch_in_flight is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', ['merge', 'task'])
    async def test_a_malformed_reading_is_wire_shape_never_a_red(self, path: str):
        refusal = json.loads(result_to_json(host_disk_refusal_result(_LOW_DISK)))
        wire = json.dumps({**refusal, 'host_disk_pressure': {'path': '/w'}})

        with pytest.raises(RunnerUnavailable) as excinfo:
            await self._verify(_remote_runner(_FakeTransport(ssh_stdout=wire)), path)

        assert excinfo.value.kind == 'wire_shape'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', ['merge', 'task'])
    async def test_an_old_shape_green_without_the_key_is_returned(self, path: str):
        old_shape = json.loads(result_to_json(_green()))
        del old_shape['host_disk_pressure']

        result = await self._verify(
            _remote_runner(_FakeTransport(ssh_stdout=json.dumps(old_shape))), path,
        )

        assert result == _green()
        assert result.host_disk_pressure is None


class TestRunTaskVerifyArchive:
    @pytest.mark.asyncio
    async def test_red_archives_streams_summary_and_stderr_under_the_spec_attempt(
        self, tmp_path: Path,
    ):
        transport = _FakeTransport(ssh_stdout=result_to_json(_red()), ssh_stderr='LAPTOP LOG')

        result = await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        task_dir = tmp_path / '6667'
        expected = {
            _one(task_dir, 'attempt-4.remote-laptop.test-*.log'),
            _one(task_dir, 'attempt-4.remote-laptop.type-*.log'),
            _one(task_dir, 'attempt-4.remote-laptop.summary-*.json'),
            _one(task_dir, 'attempt-4.remote-laptop-*.stderr.log'),
        }
        assert set(task_dir.iterdir()) == expected
        summary = json.loads(_one(task_dir, 'attempt-4.remote-laptop.summary-*.json').read_text())
        assert summary['role'] == 'task'
        assert summary['category'] == 'test_failure'
        assert _one(task_dir, 'attempt-4.remote-laptop-*.stderr.log').read_text() == 'LAPTOP LOG'
        assert set(result.archive_log_paths) == {str(path) for path in expected}
        assert len(result.archive_log_paths) == len(expected)
        assert result.worktree_log_paths == []
        assert result == dataclasses.replace(
            _red(), worktree_log_paths=[], archive_log_paths=result.archive_log_paths,
        )

    @pytest.mark.asyncio
    async def test_a_red_summary_names_the_tip_it_dispatched(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=result_to_json(_red()))

        await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        summary = json.loads(_one(tmp_path / '6667', 'attempt-4.remote-laptop.summary-*.json').read_text())
        assert summary['tested_commit'] == _TIP

    @pytest.mark.asyncio
    async def test_green_archives_one_pass_summary(self, tmp_path: Path):
        spec = _task_spec()
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))

        result = await _remote_runner(transport).run_task_verify(
            spec, task_id='6667', archive_root=tmp_path,
        )

        task_dir = tmp_path / '6667'
        pass_summary = _one(task_dir, 'attempt-4.remote-laptop.pass-summary-*.json')
        assert list(task_dir.iterdir()) == [pass_summary]
        payload = json.loads(pass_summary.read_text())
        duration_ms = payload.pop('duration_ms')
        assert isinstance(duration_ms, int)
        assert duration_ms >= 0
        assert payload == {
            'tested_commit': _TIP,
            'tip_sha': _TIP,
            'task_id': '6667',
            'attempt_id': 4,
            'runner': 'laptop',
            'passed': True,
            'category': 'passed',
            'command_resources': None,
            'scope': {
                'task_files': ['orchestrator/src/orchestrator/x.py'],
                'force_workspace': False,
                'scope_cargo': True,
                'modules': ['orchestrator'],
            },
        }
        assert result.archive_log_paths == [str(pass_summary)]

    @pytest.mark.asyncio
    async def test_no_archive_root_writes_nothing_and_drops_laptop_paths(self, tmp_path: Path):
        laptop_red = dataclasses.replace(_red(), archive_log_paths=['/laptop/archive/x.log'])
        transport = _FakeTransport(ssh_stdout=result_to_json(laptop_red), ssh_stderr='LAPTOP LOG')

        result = await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=None,
        )

        assert list(tmp_path.rglob('*')) == []
        assert result.archive_log_paths == []
        assert result.worktree_log_paths == []

    @pytest.mark.asyncio
    async def test_merge_red_keeps_attempt_one_and_role_merge(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=result_to_json(_red()), ssh_stderr='LAPTOP LOG')

        await _remote_runner(transport).run_merge_verify(
            'abc123', _merge_spec(), task_id='6667', archive_root=tmp_path,
        )

        task_dir = tmp_path / '6667'
        _one(task_dir, 'attempt-1.remote-laptop-*.stderr.log')
        summary = json.loads(_one(task_dir, 'attempt-1.remote-laptop.summary-*.json').read_text())
        assert summary['role'] == 'merge'
        assert list(task_dir.glob('attempt-4.*')) == []

    @pytest.mark.asyncio
    async def test_green_archives_each_shipped_attempt_summary_beside_its_pass_summary(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=result_to_json(_with_attempt_summaries(_green())))

        result = await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        task_dir = tmp_path / '6667'
        pass_summary = _one(task_dir, 'attempt-4.remote-laptop.pass-summary-*.json')
        orchestrator_record = _one(task_dir, 'attempt-4.remote-laptop.orchestrator.summary-*.json')
        scripts_record = _one(task_dir, 'attempt-4.remote-laptop.tests_scripts.summary-*.json')
        assert set(task_dir.iterdir()) == {pass_summary, orchestrator_record, scripts_record}
        assert json.loads(orchestrator_record.read_text()) == _ATTEMPT_RECORDS['orchestrator']
        assert json.loads(scripts_record.read_text()) == _ATTEMPT_RECORDS['tests/scripts']
        assert result.archive_log_paths == [str(pass_summary)]

    @pytest.mark.asyncio
    async def test_red_archives_no_shipped_attempt_summary(self, tmp_path: Path):
        transport = _FakeTransport(
            ssh_stdout=result_to_json(_with_attempt_summaries(_red())), ssh_stderr='LAPTOP LOG',
        )

        await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        task_dir = tmp_path / '6667'
        assert set(task_dir.iterdir()) == {
            _one(task_dir, 'attempt-4.remote-laptop.test-*.log'),
            _one(task_dir, 'attempt-4.remote-laptop.type-*.log'),
            _one(task_dir, 'attempt-4.remote-laptop.summary-*.json'),
            _one(task_dir, 'attempt-4.remote-laptop-*.stderr.log'),
        }

    @pytest.mark.asyncio
    async def test_a_dotted_module_prefix_costs_only_its_own_attempt_summary(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        shipped = _with_attempt_summaries(_green())
        assert shipped.attempt_summaries is not None
        green = dataclasses.replace(
            shipped, attempt_summaries=(*shipped.attempt_summaries, AttemptSummary('a.b', {'role': 'task'})),
        )
        transport = _FakeTransport(ssh_stdout=result_to_json(green))

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify_runner'):
            result = await _remote_runner(transport).run_task_verify(
                _task_spec(), task_id='6667', archive_root=tmp_path,
            )

        task_dir = tmp_path / '6667'
        pass_summary = _one(task_dir, 'attempt-4.remote-laptop.pass-summary-*.json')
        orchestrator_record = _one(task_dir, 'attempt-4.remote-laptop.orchestrator.summary-*.json')
        scripts_record = _one(task_dir, 'attempt-4.remote-laptop.tests_scripts.summary-*.json')
        assert set(task_dir.iterdir()) == {pass_summary, orchestrator_record, scripts_record}
        assert json.loads(orchestrator_record.read_text()) == _ATTEMPT_RECORDS['orchestrator']
        (warning,) = (r for r in caplog.records if 'attempt summary' in r.getMessage())
        assert repr('a.b') in warning.getMessage()
        assert result == dataclasses.replace(_green(), archive_log_paths=[str(pass_summary)])


def _attempt_record(prefix: str) -> dict:
    """An opaque attempt summary record for *prefix*: the dispatcher archives it unread."""
    command = {
        'label': 'test', 'cmd': f'pytest {prefix}', 'rc': 0, 'timed_out': False,
        'started_at': '2026-12-15T13:00:00+00:00', 'duration_secs': 12.5, 'category': 'passed',
    }
    return {'role': 'task', 'category': 'passed', 'commands': [command]}


_ATTEMPT_RECORDS = {prefix: _attempt_record(prefix) for prefix in ('orchestrator', 'tests/scripts')}


def _with_attempt_summaries(result: VerifyResult) -> VerifyResult:
    return dataclasses.replace(
        result,
        attempt_summaries=tuple(AttemptSummary(prefix, record) for prefix, record in _ATTEMPT_RECORDS.items()),
    )


class TestNoVerdictArchive:
    @pytest.mark.asyncio
    async def test_merge_no_verdict_archives_the_worker_death_line(self, tmp_path: Path):
        worktree = tmp_path / 'worktree'
        worktree.mkdir()
        executed = await _xdist_worker_death_result(worktree)
        transport = _FakeTransport(ssh_stdout=result_to_json(executed), ssh_stderr='LAPTOP LOG')

        with pytest.raises(RunnerUnavailable) as excinfo:
            await _remote_runner(transport).run_merge_verify(
                'abc123', _merge_spec(), task_id='6667', archive_root=tmp_path / 'archive',
            )

        assert excinfo.value.kind == 'no_verdict'
        task_dir = tmp_path / 'archive' / '6667'
        test_log = _one(task_dir, 'attempt-1.remote-laptop.test-*.log').read_text()
        assert f"crashed while running '{XDIST_IN_FLIGHT_NODEID}'" in test_log
        assert _one(task_dir, 'attempt-1.remote-laptop-*.stderr.log').read_text() == 'LAPTOP LOG'
        summary = json.loads(_one(task_dir, 'attempt-1.remote-laptop.summary-*.json').read_text())
        assert summary['role'] == 'merge'
        record = json.loads(_one(task_dir, 'attempt-1.remote-laptop.no-verdict-*.json').read_text())
        assert {key: record[key] for key in (
            'sha', 'runner', 'ssh_host', 'task_id', 'attempt_id', 'role', 'summary',
        )} == {
            'sha': 'abc123',
            'runner': 'laptop',
            'ssh_host': 'laptop.local',
            'task_id': '6667',
            'attempt_id': 1,
            'role': 'merge',
            'summary': executed.summary,
        }
        assert list(task_dir.glob('*pass-summary*')) == []
        assert transport.deleted_refs() == ['refs/merge-verify/fixed-id']
        message = str(excinfo.value)
        for path in task_dir.iterdir():
            assert str(path) in message

    @pytest.mark.asyncio
    async def test_task_no_verdict_archives_the_worker_death_line(self, tmp_path: Path):
        worktree = tmp_path / 'worktree'
        worktree.mkdir()
        executed = await _xdist_worker_death_result(worktree)
        transport = _FakeTransport(ssh_stdout=result_to_json(executed), ssh_stderr='LAPTOP LOG')

        with pytest.raises(RunnerUnavailable) as excinfo:
            await _remote_runner(transport).run_task_verify(
                _task_spec(), task_id='6667', archive_root=tmp_path / 'archive',
            )

        assert excinfo.value.kind == 'no_verdict'
        task_dir = tmp_path / 'archive' / '6667'
        test_log = _one(task_dir, 'attempt-4.remote-laptop.test-*.log').read_text()
        assert f"crashed while running '{XDIST_IN_FLIGHT_NODEID}'" in test_log
        assert _one(task_dir, 'attempt-4.remote-laptop-*.stderr.log').read_text() == 'LAPTOP LOG'
        summary = json.loads(_one(task_dir, 'attempt-4.remote-laptop.summary-*.json').read_text())
        assert summary['role'] == 'task'
        message = str(excinfo.value)
        for path in task_dir.iterdir():
            assert str(path) in message

    @pytest.mark.asyncio
    async def test_unwritable_archive_root_still_raises_no_verdict(self, tmp_path: Path):
        worktree = tmp_path / 'worktree'
        worktree.mkdir()
        archive_root = tmp_path / 'archive'
        archive_root.write_text('a file, so no archive directory can be made under it')
        executed = await _xdist_worker_death_result(worktree)
        transport = _FakeTransport(ssh_stdout=result_to_json(executed), ssh_stderr='LAPTOP LOG')
        runner = _remote_runner(transport)

        with pytest.raises(RunnerUnavailable) as excinfo:
            await runner.run_merge_verify(
                'abc123', _merge_spec(), task_id='6667', archive_root=archive_root,
            )

        assert excinfo.value.kind == 'no_verdict'
        assert 'archived at' not in str(excinfo.value)
        assert runner.dispatch_in_flight is False


_TEST_RECORD = CommandResources(
    capture=Capture.EXIT,
    capture_reason='read by the scope script after the command exited',
    cpu_usec=4_200_000,
    memory_peak_bytes=209_715_200,
    scope_unit='df-verify-test.scope',
    host='leo-laptop',
    role='task',
    task_id='6667',
    attempt=4,
    module='orchestrator',
    leg='test',
    started_at='2026-12-17T13:00:00+00:00',
    ended_at='2026-12-17T13:01:00+00:00',
)
_LINT_RECORD = CommandResources(
    capture=Capture.UNAVAILABLE,
    capture_reason='no cgroup scope',
    host='leo-laptop',
    role='task',
    task_id='6667',
    attempt=4,
    module='orchestrator',
    leg='lint',
)
_RECORDS = (_TEST_RECORD, _LINT_RECORD)


def _with_records(result: VerifyResult) -> VerifyResult:
    return dataclasses.replace(result, command_resources=_RECORDS)


def _resource_rows(store: EventStore) -> list[dict]:
    return store.fetch_events_by_type(EventType.verify_command_resources)


class TestRemoteCommandResources:
    """The C4 records a remote verdict carries are stored as runs.db events and copied to its archive (task 10459)."""

    @pytest.mark.asyncio
    async def test_a_green_task_verify_records_each_command_and_copies_them_to_its_pass_summary(
        self, tmp_path: Path,
    ):
        store = EventStore(tmp_path / 'runs.db', run_id='r')
        transport = _FakeTransport(ssh_stdout=result_to_json(_with_records(_green())))

        result = await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path / 'archive', event_store=store,
        )

        rows = _resource_rows(store)
        assert [row['task_id'] for row in rows] == ['6667', '6667']
        assert [row['data'] for row in rows] == [
            {
                'runner': 'laptop',
                'task_id': '6667',
                'merge_sha': None,
                'request_id': 'fixed-id',
                'record': record.to_dict(),
            }
            for record in _RECORDS
        ]
        assert result.command_resources == _RECORDS
        pass_summary = _one(tmp_path / 'archive' / '6667', 'attempt-4.remote-laptop.pass-summary-*.json')
        payload = json.loads(pass_summary.read_text())
        assert payload['command_resources'] == [row['data']['record'] for row in rows]

    @pytest.mark.asyncio
    async def test_a_green_merge_verify_records_its_merge_sha(self, tmp_path: Path):
        store = EventStore(tmp_path / 'runs.db', run_id='r')
        transport = _FakeTransport(ssh_stdout=result_to_json(_with_records(_green())))

        await _remote_runner(transport).run_merge_verify(
            'abc123', _merge_spec(), task_id='6667', archive_root=tmp_path / 'archive', event_store=store,
        )

        rows = _resource_rows(store)
        assert [row['data'] for row in rows] == [
            {
                'runner': 'laptop',
                'task_id': '6667',
                'merge_sha': 'abc123',
                'request_id': 'fixed-id',
                'record': record.to_dict(),
            }
            for record in _RECORDS
        ]
        assert [row['role'] for row in rows] == ['task', 'task']
        pass_summary = _one(tmp_path / 'archive' / '6667', 'attempt-1.remote-laptop.pass-summary-*.json')
        assert json.loads(pass_summary.read_text())['command_resources'] == [
            record.to_dict() for record in _RECORDS
        ]

    @pytest.mark.asyncio
    async def test_a_green_carrying_no_records_records_nothing_and_says_so(self, tmp_path: Path):
        store = EventStore(tmp_path / 'runs.db', run_id='r')
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))

        await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path / 'archive', event_store=store,
        )

        assert _resource_rows(store) == []
        pass_summary = _one(tmp_path / 'archive' / '6667', 'attempt-4.remote-laptop.pass-summary-*.json')
        payload = json.loads(pass_summary.read_text())
        assert 'command_resources' in payload
        assert payload['command_resources'] is None

    @pytest.mark.asyncio
    async def test_a_no_verdict_records_its_commands_before_it_raises(self, tmp_path: Path):
        worktree = tmp_path / 'worktree'
        worktree.mkdir()
        store = EventStore(tmp_path / 'runs.db', run_id='r')
        executed = _with_records(await _xdist_worker_death_result(worktree))
        transport = _FakeTransport(ssh_stdout=result_to_json(executed), ssh_stderr='LAPTOP LOG')

        with pytest.raises(RunnerUnavailable) as excinfo:
            await _remote_runner(transport).run_task_verify(
                _task_spec(), task_id='6667', archive_root=tmp_path / 'archive', event_store=store,
            )

        assert excinfo.value.kind == 'no_verdict'
        assert [row['data']['record'] for row in _resource_rows(store)] == [
            record.to_dict() for record in _RECORDS
        ]

    @pytest.mark.asyncio
    async def test_a_red_task_verify_stream_summary_lists_each_legs_records(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=result_to_json(_with_records(_red())), ssh_stderr='LAPTOP LOG')

        await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        summary = json.loads(_one(tmp_path / '6667', 'attempt-4.remote-laptop.summary-*.json').read_text())
        leg_resources = {entry['label']: entry['leg_resources'] for entry in summary['commands']}
        # The green lint leg printed nothing, so it has no entry and _LINT_RECORD is
        # in no copy here: the verify_command_resources events are the complete one.
        assert leg_resources == {'test': [_TEST_RECORD.to_dict()], 'type': []}
        assert all(entry['resources'] is None for entry in summary['commands'])

    @pytest.mark.asyncio
    async def test_a_red_carrying_no_records_lists_none_on_each_stream(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=result_to_json(_red()), ssh_stderr='LAPTOP LOG')

        await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        summary = json.loads(_one(tmp_path / '6667', 'attempt-4.remote-laptop.summary-*.json').read_text())
        assert [entry['leg_resources'] for entry in summary['commands']] == [None, None]


_CASE_TIMINGS = (
    LegCaseTimings('orchestrator', None, CaseTimingTable(
        floor_secs=45.48,
        rows_below_floor=3,
        cases=(JunitCase('tests.test_slow', 'test_long', 60.0, CaseOutcome.PASSED),),
    )),
    LegCaseTimings('tests/scripts', 'seg1', CaseTimingTable(
        floor_secs=45.48,
        rows_below_floor=7,
        cases=(JunitCase('tests.scripts.test_x', 'test_hangs', 0.1, CaseOutcome.TIMED_OUT),),
    )),
)

_TIMINGS_NAMES = {
    'orchestrator.timings-*.json': _CASE_TIMINGS[0].table,
    'tests_scripts.seg1.timings-*.json': _CASE_TIMINGS[1].table,
}


def _timed(result: VerifyResult) -> str:
    return result_to_json(dataclasses.replace(result, case_timings=_CASE_TIMINGS))


def _assert_timings_archived(task_dir: Path, attempt_id: int) -> set[Path]:
    archived = set()
    for tail, table in _TIMINGS_NAMES.items():
        path = _one(task_dir, f'attempt-{attempt_id}.remote-laptop.{tail}')
        assert CaseTimingTable.from_wire(json.loads(path.read_text())) == table
        archived.add(path)
    assert set(task_dir.glob('*.timings-*')) == archived
    return archived


def _stamp(path: Path) -> str:
    return path.name.rsplit('-', 1)[1].removesuffix('.json')


class TestRemoteCaseTimingsArchive:
    """Every parsed remote verdict leaves its test legs' timings tables in the archive."""

    @pytest.mark.asyncio
    async def test_a_green_task_verify_archives_each_table_beside_its_pass_summary(
        self, tmp_path: Path,
    ):
        transport = _FakeTransport(ssh_stdout=_timed(_green()))

        result = await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        task_dir = tmp_path / '6667'
        timings = _assert_timings_archived(task_dir, attempt_id=4)
        pass_summary = _one(task_dir, 'attempt-4.remote-laptop.pass-summary-*.json')
        assert set(task_dir.iterdir()) == timings | {pass_summary}
        assert result.archive_log_paths == [str(pass_summary)]
        assert result.passed

    @pytest.mark.asyncio
    async def test_a_red_task_verify_archives_each_table_beside_its_streams(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=_timed(_red()), ssh_stderr='LAPTOP LOG')

        result = await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        task_dir = tmp_path / '6667'
        timings = _assert_timings_archived(task_dir, attempt_id=4)
        logs = {
            _one(task_dir, 'attempt-4.remote-laptop.test-*.log'),
            _one(task_dir, 'attempt-4.remote-laptop.type-*.log'),
            _one(task_dir, 'attempt-4.remote-laptop.summary-*.json'),
            _one(task_dir, 'attempt-4.remote-laptop-*.stderr.log'),
        }
        assert set(task_dir.iterdir()) == timings | logs
        assert sorted(result.archive_log_paths) == sorted(str(path) for path in logs)

    @pytest.mark.asyncio
    async def test_a_merge_verify_archives_each_table_under_attempt_one(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=_timed(_green()))

        await _remote_runner(transport).run_merge_verify(
            'abc123', _merge_spec(), task_id='6667', archive_root=tmp_path,
        )

        task_dir = tmp_path / '6667'
        _assert_timings_archived(task_dir, attempt_id=1)
        _one(task_dir, 'attempt-1.remote-laptop.pass-summary-*.json')
        assert list(task_dir.glob('attempt-4.*')) == []

    @pytest.mark.asyncio
    async def test_a_no_verdict_archives_each_table_before_it_raises(self, tmp_path: Path):
        worktree = tmp_path / 'worktree'
        worktree.mkdir()
        transport = _FakeTransport(
            ssh_stdout=_timed(await _xdist_worker_death_result(worktree)), ssh_stderr='LAPTOP LOG',
        )

        with pytest.raises(RunnerUnavailable) as excinfo:
            await _remote_runner(transport).run_task_verify(
                _task_spec(), task_id='6667', archive_root=tmp_path / 'archive',
            )

        assert excinfo.value.kind == 'no_verdict'
        task_dir = tmp_path / 'archive' / '6667'
        _assert_timings_archived(task_dir, attempt_id=4)
        _one(task_dir, 'attempt-4.remote-laptop.no-verdict-*.json')

    @pytest.mark.asyncio
    async def test_no_archive_root_writes_nothing(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=_timed(_green()))

        result = await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=None,
        )

        assert list(tmp_path.rglob('*')) == []
        assert result.case_timings == _CASE_TIMINGS

    @pytest.mark.asyncio
    async def test_a_verdict_without_timings_archives_no_timings_file(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))

        await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        assert list((tmp_path / '6667').glob('*.timings-*')) == []

    @pytest.mark.asyncio
    async def test_an_unwritable_archive_leaves_the_verdict_unchanged(self, tmp_path: Path):
        archive_root = tmp_path / 'archive'
        archive_root.write_text('a file, so no archive directory can be made under it')
        transport = _FakeTransport(ssh_stdout=_timed(_red()), ssh_stderr='LAPTOP LOG')

        result = await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=archive_root,
        )

        assert result == dataclasses.replace(_red(), worktree_log_paths=[], archive_log_paths=[])
        assert result.case_timings == _CASE_TIMINGS

    @pytest.mark.asyncio
    async def test_the_tables_are_stamped_no_later_than_the_pass_summary(self, tmp_path: Path):
        transport = _FakeTransport(ssh_stdout=_timed(_green()))

        await _remote_runner(transport).run_task_verify(
            _task_spec(), task_id='6667', archive_root=tmp_path,
        )

        task_dir = tmp_path / '6667'
        pass_summary = _one(task_dir, 'attempt-4.remote-laptop.pass-summary-*.json')
        timings = _assert_timings_archived(task_dir, attempt_id=4)
        assert max(_stamp(path) for path in timings) <= _stamp(pass_summary)


    @pytest.mark.parametrize(
        ('module_prefix', 'segment_label'), [('a.b', None), ('orchestrator', 'seg.1')],
        ids=['dotted-module', 'dotted-segment'],
    )
    @pytest.mark.asyncio
    async def test_a_leg_whose_name_component_holds_a_dot_is_not_archived_and_warns(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, module_prefix: str, segment_label: str | None,
    ):
        dotted = LegCaseTimings(module_prefix, segment_label, _CASE_TIMINGS[0].table)
        result = dataclasses.replace(_green(), case_timings=(*_CASE_TIMINGS, dotted))
        transport = _FakeTransport(ssh_stdout=result_to_json(result))

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify_runner'):
            await _remote_runner(transport).run_task_verify(
                _task_spec(), task_id='6667', archive_root=tmp_path,
            )

        _assert_timings_archived(tmp_path / '6667', attempt_id=4)
        (warning,) = (record for record in caplog.records if 'timings' in record.getMessage())
        assert repr(module_prefix if '.' in module_prefix else segment_label) in warning.getMessage()


def test_a_runner_name_holding_a_dot_is_refused_at_construction():
    with pytest.raises(ValueError, match="runner name 'leo-laptop.lan'"):
        gated_remote_runner(name='leo-laptop.lan', ssh_host='laptop.local', git_remote='origin', cwd='/repo')


_WATCHDOG_VARIABLE = 'ORCH_WATCHDOG_HEARTBEAT_TIMEOUT_SECS'

_VERIFY_DISPATCHES: dict[str, Callable[[RemoteRunner], Awaitable[VerifyResult]]] = {
    'verify-merge': lambda runner: runner.run_merge_verify('abc123', _merge_spec()),
    'verify-task': lambda runner: runner.run_task_verify(_task_spec(), task_id='6667', archive_root=None),
}


async def _dispatched_verify_command(subcommand: str, watchdog_heartbeat_timeout_secs: float | None) -> str:
    """The remote command one verify *subcommand* sends over ssh from a runner with that window."""
    transport = _FakeTransport(ssh_stdout=result_to_json(_green()))
    runner = _remote_runner(transport, watchdog_heartbeat_timeout_secs=watchdog_heartbeat_timeout_secs)
    await _VERIFY_DISPATCHES[subcommand](runner)
    [ssh_argv] = transport.ssh_calls()
    return ssh_argv[-1]


def _window_seen_by_the_hosts_orchestrator(remote_cmd: str, tmp_path: Path) -> str:
    """What the process a host resolves as ``orchestrator`` reads as the watchdog window."""
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    stub = bin_dir / 'orchestrator'
    stub.write_text(f'#!/bin/sh\nprintf %s "${{{_WATCHDOG_VARIABLE}-unset}}"\n')
    stub.chmod(0o755)
    completed = run_on_own_time(
        ['bash', '-c', remote_cmd],
        budget=30,
        env={'PATH': f'{bin_dir}:' + os.environ['PATH']},
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout


class TestWatchdogHeartbeatTimeoutDispatch:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('subcommand', sorted(_VERIFY_DISPATCHES))
    async def test_a_runner_window_rides_the_env_prefix_of_every_verify(self, subcommand):
        words = shlex.split(await _dispatched_verify_command(subcommand, 90.0))

        assert words[:5] == [
            'env', f'ORCH_GATE_BIN={TEST_GATE_BIN}', f'{_WATCHDOG_VARIABLE}=90.0', 'orchestrator', subcommand,
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('subcommand', sorted(_VERIFY_DISPATCHES))
    async def test_a_runner_without_a_window_sends_none(self, subcommand):
        remote_cmd = await _dispatched_verify_command(subcommand, None)

        assert gate_argv(remote_cmd)[0] == subcommand
        assert not any(word.startswith(f'{_WATCHDOG_VARIABLE}=') for word in shlex.split(remote_cmd))

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('window', 'seen'), [(90.0, '90.0'), (None, 'unset')])
    async def test_the_window_reaches_the_process_the_host_runs_as_orchestrator(self, window, seen, tmp_path):
        remote_cmd = await _dispatched_verify_command('verify-merge', window)

        assert _window_seen_by_the_hosts_orchestrator(remote_cmd, tmp_path) == seen

    def test_a_window_narrower_than_two_beats_is_refused_at_construction(self):
        with pytest.raises(ValueError, match="RemoteRunner 'laptop'"):
            gated_remote_runner(
                name='laptop', ssh_host='laptop.local', git_remote='origin', cwd='/repo',
                watchdog_heartbeat_timeout_secs=5.0,
            )

    @pytest.mark.parametrize('window', [90.0, None])
    def test_the_runner_exposes_its_window(self, window):
        runner = _remote_runner(_FakeTransport(), watchdog_heartbeat_timeout_secs=window)

        assert runner.watchdog_heartbeat_timeout_secs == window


def _floored_runner(transport: _FakeTransport, floor: int) -> RemoteRunner:
    return gated_remote_runner(
        name='laptop', ssh_host='laptop.local', git_remote='origin', cwd='/repo',
        config_path='/etc/orch.yaml', run=transport.run, id_factory=lambda: 'fixed-id',
        min_free_disk_bytes=floor,
    )


async def _verify_command_of(runner: RemoteRunner, transport: _FakeTransport, subcommand: str) -> str:
    await _VERIFY_DISPATCHES[subcommand](runner)
    [ssh_argv] = transport.ssh_calls()
    return ssh_argv[-1]


_FLOOR = 66 * 2**30


class TestDiskFloorDispatch:
    """Task 7038: a runner's disk floor rides its verify command and its disk probe."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('subcommand', sorted(_VERIFY_DISPATCHES))
    async def test_floor_zero_sends_todays_command_byte_for_byte(self, subcommand):
        floored = _FakeTransport(ssh_stdout=result_to_json(_green()))
        plain = _FakeTransport(ssh_stdout=result_to_json(_green()))

        sent = await _verify_command_of(_floored_runner(floored, 0), floored, subcommand)
        today = await _verify_command_of(
            _remote_runner(plain, config_path='/etc/orch.yaml'), plain, subcommand,
        )

        assert '--min-free-disk-bytes' not in gate_argv(sent)
        assert sent == today

    @pytest.mark.asyncio
    @pytest.mark.parametrize('subcommand', sorted(_VERIFY_DISPATCHES))
    async def test_a_floor_rides_every_verify_command(self, subcommand):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))

        argv = gate_argv(await _verify_command_of(_floored_runner(transport, _FLOOR), transport, subcommand))

        index = argv.index('--min-free-disk-bytes')
        assert argv[index + 1] == str(_FLOOR)

    def test_a_negative_floor_is_refused_naming_the_runner(self):
        with pytest.raises(ValueError, match="'laptop'"):
            _floored_runner(_FakeTransport(), -1)

    def test_the_runner_exposes_its_floor(self):
        assert _floored_runner(_FakeTransport(), _FLOOR).min_free_disk_bytes == _FLOOR

    @pytest.mark.asyncio
    async def test_disk_reading_runs_host_disk_through_the_gate(self):
        reading = HostDiskReading('/w', 70 * 2**30, _FLOOR)
        transport = _FakeTransport(ssh_stdout=json.dumps(reading.to_wire()) + '\n')

        assert await _floored_runner(transport, _FLOOR).disk_reading() == reading

        [ssh_argv] = transport.ssh_calls()
        assert ssh_argv[-2] == 'laptop.local'
        assert gate_argv(ssh_argv[-1]) == [
            'host-disk', '--min-free-disk-bytes', str(_FLOOR), '--config', '/etc/orch.yaml',
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'transport',
        [
            pytest.param(_FakeTransport(ssh_rc=1, ssh_stderr='boom'), id='nonzero-exit'),
            pytest.param(_FakeTransport(ssh_error=OSError('no ssh')), id='spawn-error'),
            pytest.param(_FakeTransport(ssh_stdout='not json'), id='unparseable'),
            pytest.param(_FakeTransport(ssh_stdout='{"path": "/w"}'), id='wrong-shape'),
        ],
    )
    async def test_disk_reading_is_none_and_never_raises_on_a_failed_probe(self, transport):
        assert await _floored_runner(transport, _FLOOR).disk_reading() is None


class TestExclusiveDispatchAcrossPaths:
    @pytest.mark.asyncio
    async def test_task_dispatch_is_refused_while_a_merge_is_in_flight(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()), hold_ssh=True)
        runner = _remote_runner(transport, id_factory=_ids('id-a', 'id-b'))
        merging = asyncio.create_task(runner.run_merge_verify('abc123', _merge_spec()))
        await transport.ssh_entered.wait()

        with pytest.raises(ConcurrentDispatchError):
            await runner.run_task_verify(_task_spec(), task_id='6667', archive_root=None)

        assert f'{_TIP}:refs/merge-verify/id-b' not in transport.pushed_refspecs()
        transport.ssh_release.set()
        assert await merging == _green()

    @pytest.mark.asyncio
    async def test_merge_dispatch_is_refused_while_a_task_is_in_flight(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()), hold_ssh=True)
        runner = _remote_runner(transport, id_factory=_ids('id-a', 'id-b'))
        verifying = asyncio.create_task(
            runner.run_task_verify(_task_spec(), task_id='6667', archive_root=None),
        )
        await transport.ssh_entered.wait()

        with pytest.raises(ConcurrentDispatchError):
            await runner.run_merge_verify('abc123', _merge_spec())

        assert 'abc123:refs/merge-verify/id-b' not in transport.pushed_refspecs()
        transport.ssh_release.set()
        assert await verifying == _green()


def _pgrep(pattern: str) -> list[str]:
    return subprocess.run(
        ['pgrep', '-f', pattern], capture_output=True, text=True, check=False,
    ).stdout.split()


async def _cancelled_runner(transport: _FakeTransport, request_id: str) -> RemoteRunner:
    """A runner whose dispatch of *request_id* was cancelled after its verify ssh
    started; the dispatch has unwound (raised) before this returns."""
    transport.hold_ssh, transport.ssh_rc = True, 137
    runner = _remote_runner(transport, id_factory=_ids(request_id))
    dispatch = asyncio.create_task(runner.run_merge_verify('abc123', _merge_spec()))
    await transport.ssh_entered.wait()
    cancel = asyncio.create_task(runner.cancel_verify())
    await asyncio.sleep(0)
    transport.ssh_release.set()
    await cancel
    with pytest.raises(VerifyCancelledByDispatcher):
        await dispatch
    assert dispatch.done() and runner.dispatch_in_flight is False
    transport.hold_ssh = False
    transport.calls.clear()
    return runner


class TestRemoteVerifyProcessPattern:
    def test_pgrep_finds_one_requests_verify_of_either_subcommand_and_nothing_else(self):
        if shutil.which('pgrep') is None:
            pytest.skip('pgrep is not installed')
        request_id, other_id = uuid.uuid4().hex, uuid.uuid4().hex
        with stopped_on_exit() as adopt:
            task = adopt(verify_sleeper('verify-task', request_id))
            merge = adopt(verify_sleeper('verify-merge', request_id))
            at_the_end = adopt(sleeper('orchestrator', 'verify-merge', '--request-id', request_id))
            others = [
                adopt(verify_sleeper('verify-task', other_id)),
                adopt(verify_sleeper('verify-task', f'{request_id}0')),
                adopt(verify_sleeper('verify-other', request_id)),
                adopt(sleeper('orchestrator', 'cancel-verify', '--request-id', request_id)),
            ]
            listed = _pgrep(remote_verify_process_pattern(request_id))

            assert {str(task.pid), str(merge.pid), str(at_the_end.pid)} <= set(listed)
            assert not {str(child.pid) for child in others} & set(listed)

    def test_the_pattern_keeps_the_subcommand_alternation(self):
        assert remote_verify_process_pattern('r1') == (
            f'({REMOTE_VERIFY_PROCESS_PATTERN}) .*--request-id r1( |$)'
        )

    @pytest.mark.asyncio
    async def test_a_runner_that_cancelled_nothing_is_clean_without_any_call(self):
        transport = _FakeTransport(ssh_rc=0)

        assert await _remote_runner(transport).probe_clean() is True
        assert transport.calls == []

    @pytest.mark.asyncio
    async def test_the_probe_greps_only_the_cancelled_request(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))
        runner = await _cancelled_runner(transport, 'req-7')
        transport.ssh_rc = 1

        assert await runner.probe_clean() is True

        [ssh_argv] = transport.ssh_calls()
        assert (ssh_argv[0], ssh_argv[-2]) == ('ssh', 'laptop.local')
        assert shlex.split(ssh_argv[-1]) == ['pgrep', '-f', remote_verify_process_pattern('req-7')]
        assert len(transport.calls) == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('ssh_rc', 'clean'), [(1, True), (0, False), (2, False)])
    async def test_the_probe_is_clean_only_when_pgrep_finds_nothing(self, ssh_rc: int, clean: bool):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))
        runner = await _cancelled_runner(transport, 'req-7')
        transport.ssh_rc = ssh_rc

        assert await runner.probe_clean() is clean

    @pytest.mark.asyncio
    async def test_a_probe_transport_failure_is_not_clean(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))
        runner = await _cancelled_runner(transport, 'req-7')
        transport.ssh_error = OSError('no ssh')

        assert await runner.probe_clean() is False


class _LocalHostRun:
    """A RemoteRunner ``run`` whose host is this machine: the probe's remote
    command runs through ``bash -c``, a cancel-verify answers rc 1, and the
    verify ssh is held until released, then dies as a cancelled verify does."""

    def __init__(self) -> None:
        self.verify_entered = asyncio.Event()
        self.verify_release = asyncio.Event()

    async def run(self, argv: list[str], *, cwd: object = None) -> tuple[int, str, str]:
        if argv[0] == 'git':
            return 0, '', ''
        remote_cmd = argv[-1]
        if remote_cmd.startswith('pgrep '):
            proc = await asyncio.create_subprocess_exec(
                'bash', '-c', remote_cmd,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            return await proc.wait(), '', ''
        if 'cancel-verify' in remote_cmd:
            return 1, '', 'cancel-verify failed'
        self.verify_entered.set()
        await self.verify_release.wait()
        return 137, '', 'Killed'


@pytest.mark.asyncio
class TestParkedMergeSlotProbesItsOwnRequest:
    """Row 46: a PARKED merge slot clears while a sibling verify runs on the host."""

    async def _park_and_probe(self, request_id: str) -> tuple[HostAllocator, asyncio.Task]:
        host = _LocalHostRun()
        runner = gated_remote_runner(
            name='laptop', ssh_host='laptop.local', git_remote='origin', cwd='/repo',
            run=host.run, id_factory=_ids(request_id),
        )
        allocator = HostAllocator([runner])
        lease = allocator.acquire_remote()
        assert lease is not None
        dispatch = asyncio.create_task(lease.runner.run_merge_verify('abc123', _merge_spec()))
        await host.verify_entered.wait()

        async def _no_sleep(_secs: float) -> None:
            return None

        cleared = await allocator.cancel_and_release(lease, sleep=_no_sleep, max_attempts=2)
        assert cleared is False
        host.verify_release.set()
        return allocator, dispatch

    @staticmethod
    async def _unwind(dispatch: asyncio.Task) -> None:
        with pytest.raises(VerifyCancelledByDispatcher):
            await dispatch

    async def test_a_parked_slot_clears_while_other_requests_still_run(self):
        if shutil.which('pgrep') is None:
            pytest.skip('pgrep is not installed')
        request_id = uuid.uuid4().hex
        stop(verify_sleeper('verify-merge', request_id))
        with stopped_on_exit() as adopt:
            adopt(verify_sleeper('verify-task', uuid.uuid4().hex))
            adopt(verify_sleeper('verify-merge', uuid.uuid4().hex))
            allocator, dispatch = await self._park_and_probe(request_id)
            await self._unwind(dispatch)

            assert allocator.is_parked('laptop') is False
            assert allocator.is_busy('laptop') is False

    async def test_a_parked_slot_stays_parked_while_its_own_request_runs(self):
        if shutil.which('pgrep') is None:
            pytest.skip('pgrep is not installed')
        request_id = uuid.uuid4().hex
        own = verify_sleeper('verify-merge', request_id)
        try:
            allocator, dispatch = await self._park_and_probe(request_id)
            await self._unwind(dispatch)

            assert allocator.is_parked('laptop') is True
        finally:
            stop(own)


# ---------------------------------------------------------------------------
# RemoteRunner tag mirror (task 11840)
# ---------------------------------------------------------------------------

_TAG = 'v0.2-alpha'


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(repo), *args], capture_output=True, text=True, check=True,
    ).stdout.strip()


def _commit(repo: Path, name: str) -> str:
    (repo / name).write_text(name)
    _git(repo, 'add', '-A')
    _git(repo, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '-m', name)
    return _git(repo, 'rev-parse', 'HEAD')


def _annotated_tag(repo: Path, name: str) -> None:
    _git(repo, '-c', 'user.name=t', '-c', 'user.email=t@t', 'tag', '-a', name, '-m', 'rel')


class _TagScene:
    """A dispatcher checkout and a bare project repo standing in for the laptop's.

    The runner pushes with real git from the dispatcher to the bare repo; only
    the gate publish and ensure are answered.  Its verify ssh records whether
    ``watched_tag`` resolves on the bare repo at the moment the verify starts.
    """

    def __init__(self, root: Path) -> None:
        self.dispatcher = root / 'dispatcher'
        self.dispatcher.mkdir()
        _git(self.dispatcher, 'init', '-q')
        self.first = _commit(self.dispatcher, 'first')
        self.remote = root / 'project.git'
        _git(root, 'init', '-q', '--bare', str(self.remote))
        self.watched_tag = _TAG
        self.argvs: list[list[str]] = []
        self.seen: list[tuple[int, str]] = []

    @property
    def head(self) -> str:
        return _git(self.dispatcher, 'rev-parse', 'HEAD')

    def seed_remote_main(self) -> None:
        """The remote holds the dispatcher's main and none of its tags."""
        _git(self.dispatcher, 'push', '-q', str(self.remote), 'HEAD:refs/heads/main')

    def tag_object(self, repo: Path, tag: str) -> str:
        return _git(repo, 'rev-parse', f'refs/tags/{tag}')

    def tag_pushes(self) -> list[str]:
        return [spec for spec in map(tag_refspec, self.argvs) if spec is not None]

    @property
    def _pre_receive(self) -> Path:
        return self.remote / 'hooks' / 'pre-receive'

    def refuse_tags(self) -> None:
        """The remote's pre-receive hook rejects every tag ref, as a host refusing tags would."""
        self._pre_receive.write_text(
            '#!/bin/sh\n'
            'while read old new ref; do\n'
            '  case "$ref" in refs/tags/*) echo "tags refused" >&2; exit 1;; esac\n'
            'done\n'
        )
        self._pre_receive.chmod(0o755)

    def accept_tags(self) -> None:
        self._pre_receive.unlink()

    async def run(self, argv: list[str], *, cwd: str | None = None) -> tuple[int, str, str]:
        self.argvs.append(list(argv))
        if is_gate_publish(argv):
            return (0, '', '')
        if is_ensure(argv):
            return (0, ensure_reply(), '')
        assert argv[0] == 'git', argv
        done = await asyncio.to_thread(subprocess.run, argv, cwd=cwd, capture_output=True, text=True)
        return done.returncode, done.stdout.strip(), done.stderr.strip()

    async def ssh_run(self, argv: list[str], *, stdin_head: bytes) -> tuple[int, str, str]:
        done = subprocess.run(
            ['git', '-C', str(self.remote), 'rev-parse', '-q', '--verify',
             f'refs/tags/{self.watched_tag}^{{commit}}'],
            capture_output=True, text=True,
        )
        self.seen.append((done.returncode, done.stdout.strip()))
        return (0, result_to_json(_green()), '')

    def runner(
        self, *, run: Run | None = None, id_factory: Callable[[], str] | None = None,
    ) -> RemoteRunner:
        return RemoteRunner(
            'laptop', 'laptop.local', str(self.remote), str(self.dispatcher),
            df_remote_checkout=TEST_DF_REMOTE,
            gate_checkouts_path=TEST_GATE_ROOT,
            deployed_sha=TEST_DEPLOYED_SHA,
            code_checkout=TEST_CODE_CHECKOUT,
            run=run or self.run,
            ssh_run=self.ssh_run,
            id_factory=id_factory or (lambda: 'fixed-id'),
        )


@pytest.fixture
def tag_scene(tmp_path: Path) -> _TagScene:
    return _TagScene(tmp_path)


async def _verify_as(
    role: str, runner: RemoteRunner, sha: str, *, event_store: RecordingEvents,
) -> VerifyResult:
    if role == 'merge':
        return await runner.run_merge_verify(sha, _merge_spec(), event_store=event_store)
    return await runner.run_task_verify(
        _task_spec(tip_sha=sha, task_id='6667'), task_id='6667', archive_root=None,
        event_store=event_store,
    )


def _tag_mirror_events(store: RecordingEvents) -> list[dict[str, object]]:
    return [data for data in store.of(EventType.runner_synced) if data['kind'] == 'project_tag_mirror']


_PLAIN = 'refs/tags/*:refs/tags/*'
_FORCED = '+refs/tags/*:refs/tags/*'


@pytest.mark.asyncio
class TestTagMirror:
    @pytest.mark.parametrize('role', ['merge', 'task'])
    async def test_a_local_tag_absent_on_the_remote_is_there_when_the_verify_starts(
        self, tag_scene: _TagScene, role: str,
    ):
        """esc-9646-6: a test gating on a release tag saw it locally and not on the laptop."""
        _annotated_tag(tag_scene.dispatcher, _TAG)
        tag_scene.seed_remote_main()
        store = RecordingEvents()

        result = await _verify_as(role, tag_scene.runner(), tag_scene.head, event_store=store)

        assert result == _green()
        assert tag_scene.seen == [(0, _git(tag_scene.dispatcher, 'rev-parse', f'{_TAG}^{{commit}}'))]
        assert tag_scene.tag_object(tag_scene.remote, _TAG) == tag_scene.tag_object(
            tag_scene.dispatcher, _TAG,
        )
        assert tag_scene.tag_pushes() == [_PLAIN]
        assert _tag_mirror_events(store) == [], 'a healthy remote never sees a force'

    async def test_a_dispatcher_with_no_tags_dispatches_and_pushes_no_tags(
        self, tag_scene: _TagScene,
    ):
        """A tag glob matching nothing makes git push exit 1, so none may be issued."""
        tag_scene.seed_remote_main()

        result = await tag_scene.runner().run_merge_verify(tag_scene.head, _merge_spec())

        assert result == _green()
        assert tag_scene.tag_pushes() == []

    async def test_an_unreadable_local_tag_listing_is_skipped_not_fatal(
        self, tag_scene: _TagScene, caplog: pytest.LogCaptureFixture,
    ):
        argvs: list[list[str]] = []

        async def run(argv: list[str], *, cwd: object = None) -> tuple[int, str, str]:
            argvs.append(list(argv))
            if is_gate_publish(argv):
                return (0, '', '')
            if is_ensure(argv):
                return (0, ensure_reply(), '')
            if is_tag_listing(argv):
                return (128, '', 'fatal: not a git repository')
            return (0, '', '')

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify_runner'):
            result = await tag_scene.runner(run=run).run_merge_verify('abc123', _merge_spec())

        assert result == _green()
        assert [spec for spec in map(tag_refspec, argvs) if spec is not None] == []
        warnings = [
            record.getMessage() for record in caplog.records
            if record.name == 'orchestrator.verify_runner' and record.levelno == logging.WARNING
        ]
        assert len(warnings) == 1, warnings
        assert "'laptop'" in warnings[0]
        assert 'tag set was not mirrored' in warnings[0]

    async def test_a_remote_tag_pointing_elsewhere_is_force_mirrored_and_announced(
        self, tag_scene: _TagScene,
    ):
        """INV-2 mirror semantics: the dispatcher's tag set is the source of truth."""
        second = _commit(tag_scene.dispatcher, 'second')
        _annotated_tag(tag_scene.dispatcher, _TAG)
        tag_scene.seed_remote_main()
        _git(tag_scene.remote, 'update-ref', f'refs/tags/{_TAG}', tag_scene.first)
        store = RecordingEvents()

        result = await tag_scene.runner().run_merge_verify(
            tag_scene.head, _merge_spec(), event_store=store,
        )

        assert result == _green()
        assert tag_scene.seen == [(0, second)]
        assert tag_scene.tag_object(tag_scene.remote, _TAG) == tag_scene.tag_object(
            tag_scene.dispatcher, _TAG,
        )
        assert tag_scene.tag_pushes() == [_PLAIN, _PLAIN, _FORCED]
        assert _tag_mirror_events(store) == [{
            'runner': 'laptop', 'kind': 'project_tag_mirror',
            'from_head': None, 'to_head': None, 'forced': True,
        }]

    async def test_a_remote_that_refuses_tags_benches_the_runner_before_any_verify(
        self, tag_scene: _TagScene,
    ):
        """Synced before dispatch, or the runner is benched: no verify on a lagging tag set."""
        _annotated_tag(tag_scene.dispatcher, _TAG)
        tag_scene.seed_remote_main()
        tag_scene.refuse_tags()

        with pytest.raises(RunnerUnavailable) as excinfo:
            await tag_scene.runner().run_merge_verify(tag_scene.head, _merge_spec())

        assert excinfo.value.kind == 'gate'
        assert tag_scene.seen == []
        assert _git(tag_scene.remote, 'for-each-ref', 'refs/merge-verify') == ''

    async def test_a_tag_push_transport_failure_is_transport_with_no_force_retry(
        self, tag_scene: _TagScene,
    ):
        """The host was not reached, so forcing cannot help (publish_sha's rule)."""
        argvs: list[list[str]] = []

        async def run(argv: list[str], *, cwd: object = None) -> tuple[int, str, str]:
            argvs.append(list(argv))
            if is_gate_publish(argv):
                return (0, '', '')
            if is_ensure(argv):
                return (0, ensure_reply(), '')
            if is_tag_listing(argv):
                return (0, f'{"a" * 40} refs/tags/v1', '')
            if is_tag_push(argv):
                return (
                    128, '',
                    'ssh: connect to host laptop.local port 22: Connection timed out\n'
                    'fatal: Could not read from remote repository.',
                )
            return (0, '', '')

        with pytest.raises(RunnerUnavailable) as excinfo:
            await tag_scene.runner(run=run).run_merge_verify('abc123', _merge_spec())

        assert excinfo.value.kind == 'transport'
        assert [spec for spec in map(tag_refspec, argvs) if spec is not None] == [_PLAIN]
        assert not any(':refs/merge-verify/' in ' '.join(argv) for argv in argvs)
        assert tag_scene.seen == []

    async def test_a_tag_the_remote_lost_after_a_mirror_is_restored_by_the_next_dispatch(
        self, tag_scene: _TagScene,
    ):
        """The merge worker caches its runners; an unchanged LOCAL tag set says nothing of the remote's.

        A re-cloned laptop checkout, a ``git tag -d`` or a ``fetch --prune-tags``
        drops a tag the last mirror delivered, and the next verify must not run
        without it.
        """
        _annotated_tag(tag_scene.dispatcher, _TAG)
        tag_scene.seed_remote_main()
        tagged = _git(tag_scene.dispatcher, 'rev-parse', f'{_TAG}^{{commit}}')
        runner = tag_scene.runner(id_factory=iter(('rid-1', 'rid-2')).__next__)

        await runner.run_merge_verify(tag_scene.head, _merge_spec())
        _git(tag_scene.remote, 'update-ref', '-d', f'refs/tags/{_TAG}')
        await runner.run_merge_verify(tag_scene.head, _merge_spec())

        assert tag_scene.tag_pushes() == [_PLAIN, _PLAIN]
        assert tag_scene.seen == [(0, tagged), (0, tagged)]

    async def test_a_refused_mirror_is_pushed_again_once_the_host_accepts_tags(
        self, tag_scene: _TagScene,
    ):
        """A refused mirror benches the host; the same runner, re-admitted, must not verify on the lagging set."""
        _annotated_tag(tag_scene.dispatcher, _TAG)
        tag_scene.seed_remote_main()
        tagged = _git(tag_scene.dispatcher, 'rev-parse', f'{_TAG}^{{commit}}')
        runner = tag_scene.runner(id_factory=iter(('rid-1', 'rid-2')).__next__)
        tag_scene.refuse_tags()

        with pytest.raises(RunnerUnavailable):
            await runner.run_merge_verify(tag_scene.head, _merge_spec())
        tag_scene.accept_tags()
        refused = tag_scene.tag_pushes()
        result = await runner.run_merge_verify(tag_scene.head, _merge_spec())

        assert result == _green()
        assert tag_scene.tag_pushes()[len(refused):] == [_PLAIN]
        assert tag_scene.seen == [(0, tagged)]

    async def test_a_plain_tag_push_losing_a_ref_lock_is_retried_plain_and_not_announced(
        self, tag_scene: _TagScene,
    ):
        """Two roles creating one new tag collide on its ref lock; nothing diverged, so nothing is forced."""
        _annotated_tag(tag_scene.dispatcher, _TAG)
        tag_scene.seed_remote_main()
        lock = tag_scene.remote / 'refs' / 'tags' / f'{_TAG}.lock'
        lock.write_text('')
        store = RecordingEvents()

        async def run(argv: list[str], *, cwd: str | None = None) -> tuple[int, str, str]:
            reply = await tag_scene.run(argv, cwd=cwd)
            if is_tag_push(argv) and lock.exists():
                assert reply[0] != 0 and 'failed to update ref' in reply[2], reply
                lock.unlink()
            return reply

        result = await tag_scene.runner(run=run).run_merge_verify(
            tag_scene.head, _merge_spec(), event_store=store,
        )

        assert result == _green()
        assert tag_scene.tag_pushes() == [_PLAIN, _PLAIN]
        assert _tag_mirror_events(store) == []
        assert tag_scene.seen == [(0, _git(tag_scene.dispatcher, 'rev-parse', f'{_TAG}^{{commit}}'))]


# ---------------------------------------------------------------------------
# Task 14033: a remote narrow verdict counts only with its per-command evidence
# ---------------------------------------------------------------------------


def _narrow_wire() -> NarrowGateWire:
    plan = VerifyPlan(runs=(
        PlannedRun(
            'm', parse_config_command('pytest m/tests/test_guard.py'), ScopeKind.FILE_SCOPED,
            'pytest: docs_gate: the 1-module whole-tree guard family', scoped_targets=('m/tests/test_guard.py',),
        ),
    ))
    decision = NarrowGateDecision(GateClassification(MergeGateResolution.DOCS), plan, ('docs/x.md',))
    return NarrowGateWire.of(decision, [ModuleConfig(prefix='m', test_command='pytest')])


def _narrow_spec(wire: NarrowGateWire) -> MergeVerifySpec:
    return dataclasses.replace(_merge_spec(), verify_commands=(), task_files=('docs/x.md',), narrow_gate=wire)


@dataclasses.dataclass(frozen=True)
class _SettleRecordingCache(RemoteCache):
    """A real RemoteCache that records each settlement it is asked for."""

    settled: list[str | None] = dataclasses.field(default_factory=list)
    shipped: list[tuple[str, ...]] = dataclasses.field(default_factory=list)
    never_cache: list[frozenset[str]] = dataclasses.field(default_factory=list)

    async def ship(self, role, unit_ids):
        self.shipped.append(tuple(unit_ids))
        return await super().ship(role, unit_ids)

    async def settle(self, *args, landing_sha: str | None, never_cache: frozenset[str], **kwargs) -> RemoteSettlement:
        self.settled.append(landing_sha)
        self.never_cache.append(never_cache)
        return await super().settle(*args, landing_sha=landing_sha, never_cache=never_cache, **kwargs)


def _settle_recording_cache(tmp_path: Path) -> _SettleRecordingCache:
    on = VerifyCacheConfig(task_mode=CacheMode.ON, merge_mode=CacheMode.ON)
    return _SettleRecordingCache(Registry(tmp_path / 'registry.db'), on)


class TestANarrowVerdictNeedsItsEvidence:
    @pytest.mark.asyncio
    async def test_an_unevidenced_pass_is_no_verdict_naming_the_miss(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))

        with pytest.raises(RunnerUnavailable) as refused:
            await _remote_runner(transport).run_merge_verify('abc123', _narrow_spec(_narrow_wire()))

        assert refused.value.kind == 'no_verdict'
        assert 'docs_gate' in str(refused.value) and 'full_gate' in str(refused.value)

    @pytest.mark.asyncio
    async def test_an_unevidenced_pass_reaches_no_settlement(self, tmp_path: Path):
        cache = _settle_recording_cache(tmp_path)
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))

        with pytest.raises(RunnerUnavailable):
            await _remote_runner(transport).run_merge_verify(
                'abc123', _narrow_spec(_narrow_wire()), verify_cache=cache,
            )

        assert cache.settled == []

    @pytest.mark.asyncio
    async def test_an_evidenced_pass_is_returned_and_settled(self, tmp_path: Path):
        wire = _narrow_wire()
        cache = _settle_recording_cache(tmp_path)
        transport = _FakeTransport(ssh_stdout=result_to_json(evidenced_verdict(wire)))

        result = await _remote_runner(transport).run_merge_verify('abc123', _narrow_spec(wire), verify_cache=cache)

        assert result.passed and result.narrow_gate is MergeGateResolution.DOCS
        assert cache.settled == ['abc123']

    @pytest.mark.asyncio
    async def test_a_spec_without_a_narrow_gate_is_unaffected(self):
        transport = _FakeTransport(ssh_stdout=result_to_json(_green()))

        assert await _remote_runner(transport).run_merge_verify('abc123', _merge_spec()) == _green()

    @pytest.mark.asyncio
    async def test_the_view_and_the_never_cache_refusal_cover_the_wire_modules(self, tmp_path: Path):
        # A docs-only spec has no verify_commands of its own: the remote runs the wire's modules.
        plan = _narrow_wire().plan
        decision = NarrowGateDecision(GateClassification(MergeGateResolution.DOCS), plan, ('docs/x.md',))
        wire = NarrowGateWire.of(decision, [ModuleConfig(prefix='m', test_command='pytest', verify_cache='never')])
        cache = _settle_recording_cache(tmp_path)
        transport = _FakeTransport(ssh_stdout=result_to_json(evidenced_verdict(wire)))

        await _remote_runner(transport).run_merge_verify('abc123', _narrow_spec(wire), verify_cache=cache)

        [shipped] = cache.shipped
        assert module_leg_name('m', Leg.TEST) in shipped
        [never] = cache.never_cache
        assert module_leg_name('m', Leg.TEST) in never
