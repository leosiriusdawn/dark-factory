"""Tests for scripts/verify_cache_env_census_remote.py: one full verify of a commit on one remote verify host,
admitted by the running orchestrator's pool (plans/verify-result-cache-prd-a7-per-test.md A7.7, A7.20 leaf C2)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Mapping
from pathlib import Path

import pytest
import verify_cache_env_census_remote as remote
from env_census_tree import Project
from orchestrator.config import OrchestratorConfig, VerifyRunnerConfig
from orchestrator.deployed_sha import DeployedSha
from orchestrator.flake_ledger import FlakeCallSite, FlakeSuppression, FlakeVerdict
from orchestrator.remote_gate import EnsureReport, GateIdentity, RunnerUnavailableKind
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import MergeVerifySpec, RunnerUnavailable
from shared.mcp_session import McpCallError, McpFailureKind

Cause = remote.UnreachedCause
Slot = remote.SlotState


def _host(name: str, *, slot_state: str | None = 'free', quarantined: bool = False, quarantine_class: str | None = None) -> dict[str, object]:
    return {
        'name': name,
        'is_local': False,
        'slot_state': slot_state,
        'quarantined': quarantined,
        'quarantine_class': quarantine_class,
        'streak': None,
        'reason': None,
    }


def _tool_body(payload: object, *, is_error: bool = False) -> dict[str, object]:
    """A JSON-RPC body carrying *payload* as an MCP tool result's text block, as the escalation server answers."""
    text = payload if isinstance(payload, str) else json.dumps(payload)
    return {
        'jsonrpc': '2.0',
        'id': 1,
        'result': {'content': [{'type': 'text', 'text': text}], 'isError': is_error},
    }


class _FakeCallTool:
    def __init__(self, answer: dict[str, object] | None = None, raises: Exception | None = None) -> None:
        self.answer = answer
        self.raises = raises
        self.calls: list[tuple[str, Mapping[str, object]]] = []

    async def __call__(self, name: str, arguments: Mapping[str, object]) -> dict:
        self.calls.append((name, arguments))
        if self.raises is not None:
            raise self.raises
        assert self.answer is not None
        return self.answer


def _read(call_tool: _FakeCallTool) -> remote.PoolReading:
    return asyncio.run(remote.EscalationPool(call_tool=call_tool).read())


def _reading(*hosts: tuple[str, remote.HostState]) -> Mapping[str, remote.HostState]:
    return dict(hosts)


FREE = remote.HostState(quarantined=False, quarantine_class=None, slot_state=Slot.FREE)


class TestAdmission:
    @pytest.mark.parametrize('slot_state', [Slot.FREE, Slot.BUSY])
    def test_a_listed_host_not_quarantined_is_admitted_free_or_busy(self, slot_state: remote.SlotState) -> None:
        state = remote.HostState(quarantined=False, quarantine_class=None, slot_state=slot_state)
        assert remote.admission(_reading(('box', state)), 'box') is None

    def test_a_quarantined_host_is_refused_naming_its_class(self) -> None:
        state = remote.HostState(quarantined=True, quarantine_class='ru', slot_state=Slot.FREE)
        refused = remote.admission(_reading(('box', state)), 'box')
        assert isinstance(refused, remote.Unreached)
        assert refused.cause is Cause.QUARANTINED
        assert 'ru' in refused.reason

    def test_a_parked_slot_is_refused(self) -> None:
        state = remote.HostState(quarantined=False, quarantine_class=None, slot_state=Slot.PARKED)
        refused = remote.admission(_reading(('box', state)), 'box')
        assert isinstance(refused, remote.Unreached)
        assert refused.cause is Cause.PARKED

    def test_a_listed_host_the_allocator_does_not_manage_is_refused(self) -> None:
        state = remote.HostState(quarantined=False, quarantine_class=None, slot_state=Slot.UNMANAGED)
        refused = remote.admission(_reading(('box', state)), 'box')
        assert isinstance(refused, remote.Unreached)
        assert refused.cause is Cause.NOT_IN_POOL
        assert 'box' in refused.reason

    def test_a_host_the_pool_does_not_list_is_refused(self) -> None:
        refused = remote.admission(_reading(('spare', FREE)), 'box')
        assert isinstance(refused, remote.Unreached)
        assert refused.cause is Cause.NOT_IN_POOL
        assert 'box' in refused.reason

    def test_a_pool_listing_no_host_says_the_allocator_is_not_built(self) -> None:
        refused = remote.admission(_reading(), 'box')
        assert isinstance(refused, remote.Unreached)
        assert refused.cause is Cause.NOT_IN_POOL
        assert 'no host' in refused.reason
        assert 'allocator' in refused.reason

    def test_an_unreadable_pool_is_refused_with_its_reason(self) -> None:
        refused = remote.admission(remote.PoolUnreadable('the merge worker is not available'), 'box')
        assert refused == remote.Unreached(Cause.POOL_UNREADABLE, 'the merge worker is not available')


class TestEscalationPool:
    def test_it_asks_get_merge_queue_once_with_no_arguments(self) -> None:
        call_tool = _FakeCallTool(_tool_body({'hosts': []}))
        _read(call_tool)
        assert call_tool.calls == [('get_merge_queue', {})]

    def test_a_snapshot_becomes_one_host_state_per_listed_host(self) -> None:
        call_tool = _FakeCallTool(_tool_body({
            'entries': [],
            'hosts': [
                _host('box', slot_state='busy'),
                _host('spare', slot_state=None, quarantined=True, quarantine_class='skew'),
            ],
        }))
        assert _read(call_tool) == {
            'box': remote.HostState(quarantined=False, quarantine_class=None, slot_state=Slot.BUSY),
            'spare': remote.HostState(quarantined=True, quarantine_class='skew', slot_state=Slot.UNMANAGED),
        }

    def test_an_error_snapshot_is_unreadable_carrying_its_text(self) -> None:
        call_tool = _FakeCallTool(_tool_body({'error': 'Merge queue not available — orchestrator not running'}))
        reading = _read(call_tool)
        assert isinstance(reading, remote.PoolUnreadable)
        assert 'orchestrator not running' in reading.reason

    def test_an_is_error_envelope_is_unreadable_carrying_its_text(self) -> None:
        call_tool = _FakeCallTool(_tool_body('tool get_merge_queue raised: boom', is_error=True))
        reading = _read(call_tool)
        assert isinstance(reading, remote.PoolUnreadable)
        assert 'boom' in reading.reason

    def test_a_call_that_raises_is_unreadable_carrying_its_text(self) -> None:
        call_tool = _FakeCallTool(raises=McpCallError(McpFailureKind.TRANSPORT, 'connection refused'))
        reading = _read(call_tool)
        assert isinstance(reading, remote.PoolUnreadable)
        assert 'connection refused' in reading.reason

    def test_a_body_with_no_tool_result_is_unreadable(self) -> None:
        reading = _read(_FakeCallTool(_tool_body('not json at all')))
        assert isinstance(reading, remote.PoolUnreadable)

    @pytest.mark.parametrize(
        ('entry', 'field'),
        [
            ({k: v for k, v in _host('box').items() if k != 'quarantined'}, 'quarantined'),
            ({**_host('box'), 'quarantined': 'no'}, 'quarantined'),
            ({**_host('box'), 'name': 7}, 'name'),
            ({**_host('box'), 'slot_state': 3}, 'slot_state'),
            ({**_host('box'), 'quarantine_class': ['ru']}, 'quarantine_class'),
            ({k: v for k, v in _host('box').items() if k != 'slot_state'}, 'slot_state'),
        ],
    )
    def test_a_malformed_hosts_entry_is_unreadable_naming_the_field(self, entry: dict[str, object], field: str) -> None:
        reading = _read(_FakeCallTool(_tool_body({'hosts': [_host('spare'), entry]})))
        assert isinstance(reading, remote.PoolUnreadable)
        assert field in reading.reason

    @pytest.mark.parametrize('value', ['draining', 'unmanaged'])
    def test_an_unknown_slot_state_is_unreadable_naming_the_field_and_value(self, value: str) -> None:
        reading = _read(_FakeCallTool(_tool_body({'hosts': [_host('spare'), _host('box', slot_state=value)]})))
        assert isinstance(reading, remote.PoolUnreadable)
        assert 'slot_state' in reading.reason
        assert value in reading.reason

    @pytest.mark.parametrize('snapshot', [{}, {'hosts': 'box'}, {'hosts': ['box']}])
    def test_a_snapshot_with_no_hosts_list_is_unreadable(self, snapshot: dict[str, object]) -> None:
        reading = _read(_FakeCallTool(_tool_body(snapshot)))
        assert isinstance(reading, remote.PoolUnreadable)
        assert 'hosts' in reading.reason


class _Session:
    def __init__(self, call_tool: _FakeCallTool) -> None:
        self._call_tool = call_tool

    async def call_tool(self, name: str, arguments: Mapping[str, object]) -> dict:
        return await self._call_tool(name, arguments)


class _Sessions:
    """Opens a new session on each call, recording the base URL it was given; every session answers through *call_tool*."""

    def __init__(self, call_tool: _FakeCallTool) -> None:
        self.call_tool = call_tool
        self.opened: list[str] = []

    def __call__(self, base_url: str) -> remote.ToolSession:
        self.opened.append(base_url)
        return _Session(self.call_tool)


class TestEscalationPoolOf:
    def test_each_read_opens_its_own_session_at_the_configured_escalation_server(self, tmp_path: Path) -> None:
        config = Project(tmp_path, {'alpha': 'pytest a'}, [], escalation={'host': 'orch.test', 'port': 8123}).config()
        call_tool = _FakeCallTool(_tool_body({'hosts': [_host('box')]}))
        sessions = _Sessions(call_tool)
        pool = remote.EscalationPool.of(config, open_session=sessions)
        assert asyncio.run(pool.read()) == {'box': FREE}
        assert asyncio.run(pool.read()) == {'box': FREE}
        assert sessions.opened == ['http://orch.test:8123'] * 2
        assert call_tool.calls == [('get_merge_queue', {})] * 2


SHA = 'b' * 40
GATE = DeployedSha(sha='d' * 40, indeterminate=False, dirty_wire_path=False)
SWITCHES = {'DF_SWITCH_A': '1', 'DF_SWITCH_B': '1'}


def _runner(name: str, **fields: object) -> dict[str, object]:
    return {'name': name, 'ssh_host': name, 'git_remote': name, 'enabled': True, 'df_checkout_path': '/srv/df', **fields}


def _config(root: Path, *, persistent_merge_worktree: bool = False) -> OrchestratorConfig:
    spare = {k: v for k, v in _runner('spare', enabled=False).items() if k != 'df_checkout_path'}
    return Project(
        root,
        {'alpha': 'pytest alpha-tests', 'beta': 'pytest beta-tests'},
        [],
        merge_verify_breadth='scoped',
        verify_env={'KEEP': '1'},
        verify_runners=[_runner('box'), spare],
        **({'git': {'offline_lane_commands': [], 'persistent_merge_worktree': True}} if persistent_merge_worktree else {}),
    ).config()


def _declared(config: OrchestratorConfig, name: str) -> VerifyRunnerConfig:
    return next(runner for runner in config.verify_runners if runner.name == name)


def _verify_result(passed: bool, **fields: object) -> VerifyResult:
    result = VerifyResult(
        passed=passed, test_output='', lint_output='', type_output='', summary='all green' if passed else 'tests failed',
        failing_test_ids_by_module={'alpha': [], 'beta': []}, failing_test_ids=[],
    )
    return dataclasses.replace(result, **fields)


class _FakeHost:
    """A verify host at the preflight's dispatch seam: records every call in *log* and answers as scripted."""

    def __init__(
        self, log: list[str], result: VerifyResult | None = None, *,
        gate_raises: RunnerUnavailable | None = None, verify_raises: RunnerUnavailable | None = None,
    ) -> None:
        self.log = log
        self.result = result or _verify_result(True)
        self.gate_raises = gate_raises
        self.verify_raises = verify_raises
        self.verifies: list[tuple[str, MergeVerifySpec, str, Path]] = []

    async def ensure_gate(self) -> EnsureReport:
        self.log.append('ensure_gate')
        if self.gate_raises is not None:
            raise self.gate_raises
        return EnsureReport(built=True, identity=GateIdentity(code_sha=GATE.sha, wire_fingerprint='wire'))

    async def run_merge_verify(self, merge_sha: str, spec: MergeVerifySpec, *, task_id: str, archive_root: Path) -> VerifyResult:
        self.log.append('run_merge_verify')
        self.verifies.append((merge_sha, spec, task_id, archive_root))
        if self.verify_raises is not None:
            raise self.verify_raises
        return self.result


class _FakePool:
    def __init__(self, log: list[str], reading: remote.PoolReading | None = None) -> None:
        self.log = log
        self.reading = reading if reading is not None else {'box': FREE}

    @property
    def reads(self) -> int:
        return self.log.count('read')

    async def read(self) -> remote.PoolReading:
        self.log.append('read')
        return self.reading


class _Remote:
    """RemoteHosts over a fake pool and a fake host, sharing one call log."""

    def __init__(
        self, tmp_path: Path, *, config: OrchestratorConfig | None = None, reading: remote.PoolReading | None = None,
        host: _FakeHost | None = None,
    ) -> None:
        self.log: list[str] = []
        self.config = config or _config(tmp_path / 'project')
        self.pool = _FakePool(self.log, reading)
        self.host = host or _FakeHost(self.log)
        self.host.log = self.log
        self.built_for: list[str] = []
        self.archive_root = tmp_path / 'verify-logs'
        self.hosts = remote.RemoteHosts(
            config=self.config, pool=self.pool, build_runner=self._build, gate=GATE, archive_root=self.archive_root,
        )

    def _build(self, target: VerifyRunnerConfig) -> _FakeHost:
        self.built_for.append(target.name)
        return self.host

    def verify(self, name: str = 'box', env: Mapping[str, str] = SWITCHES) -> remote.HostVerdict:
        return asyncio.run(self.hosts.verify(_declared(self.config, name), SHA, env))

    @property
    def dispatched(self) -> bool:
        return 'ensure_gate' in self.log or 'run_merge_verify' in self.log


def _nothing_failing() -> remote.Verified:
    return remote.Verified(failing={}, unsettled=None, flakes=())


class TestRemoteHostsDispatch:
    def test_one_full_unscoped_verify_of_the_sha_with_the_env_added(self, tmp_path: Path) -> None:
        census = _Remote(tmp_path)
        assert census.verify() == _nothing_failing()
        assert census.log == ['read', 'ensure_gate', 'run_merge_verify']
        assert census.built_for == ['box']
        [(merge_sha, spec, task_id, archive_root)] = census.host.verifies
        assert merge_sha == SHA
        assert spec.merge_verify_breadth == 'full'
        assert spec.task_files is None
        assert spec.verify_cache is None
        assert spec.verify_env['KEEP'] == '1'
        assert {key: spec.verify_env[key] for key in SWITCHES} == SWITCHES
        assert [command.prefix for command in spec.verify_commands] == ['alpha', 'beta']
        assert task_id == remote.CENSUS_ARCHIVE_KEY == 'env-census'
        assert archive_root == census.archive_root

    def test_the_given_env_wins_over_the_projects_verify_env(self, tmp_path: Path) -> None:
        census = _Remote(tmp_path)
        census.verify(env={'KEEP': '0'})
        [(_, spec, _, _)] = census.host.verifies
        assert spec.verify_env['KEEP'] == '0'

    @pytest.mark.parametrize(
        ('reading', 'cause'),
        [
            ({'box': remote.HostState(quarantined=True, quarantine_class='ru', slot_state=Slot.FREE)}, Cause.QUARANTINED),
            ({'box': remote.HostState(quarantined=False, quarantine_class=None, slot_state=Slot.PARKED)}, Cause.PARKED),
            ({'box': remote.HostState(quarantined=False, quarantine_class=None, slot_state=Slot.UNMANAGED)}, Cause.NOT_IN_POOL),
            ({'spare': FREE}, Cause.NOT_IN_POOL),
            (remote.PoolUnreadable('the merge worker is not available'), Cause.POOL_UNREADABLE),
        ],
    )
    def test_a_host_the_pool_does_not_admit_is_not_dispatched(self, tmp_path: Path, reading, cause: Cause) -> None:
        census = _Remote(tmp_path, reading=reading)
        verdict = census.verify()
        assert isinstance(verdict, remote.Unreached)
        assert verdict.cause is cause
        assert census.log == ['read']

    def test_a_busy_host_is_dispatched(self, tmp_path: Path) -> None:
        busy = remote.HostState(quarantined=False, quarantine_class=None, slot_state=Slot.BUSY)
        census = _Remote(tmp_path, reading={'box': busy})
        assert census.verify() == _nothing_failing()
        assert census.dispatched

    def test_the_pool_is_read_before_each_verify(self, tmp_path: Path) -> None:
        census = _Remote(tmp_path)
        census.verify()
        census.verify()
        assert census.log == ['read', 'ensure_gate', 'run_merge_verify'] * 2

    @pytest.mark.parametrize('where', ['gate', 'verify'])
    @pytest.mark.parametrize('kind', ['transport', 'gate', 'no_verdict'])
    def test_a_runner_unavailable_is_no_verdict_naming_its_kind_and_message(
        self, tmp_path: Path, where: str, kind: RunnerUnavailableKind,
    ) -> None:
        raised = RunnerUnavailable('the host went away', kind=kind)
        host = _FakeHost([], gate_raises=raised) if where == 'gate' else _FakeHost([], verify_raises=raised)
        verdict = _Remote(tmp_path, host=host).verify()
        assert isinstance(verdict, remote.Unreached)
        assert verdict.cause is Cause.NO_VERDICT
        assert kind in verdict.reason
        assert 'the host went away' in verdict.reason

    def test_a_runner_with_no_gate_paths_is_refused_before_the_pool_is_read(self, tmp_path: Path) -> None:
        census = _Remote(tmp_path)
        verdict = census.verify('spare')
        assert isinstance(verdict, remote.Unreached)
        assert verdict.cause is Cause.REFUSED
        assert 'spare' in verdict.reason
        assert census.log == []

    def test_a_persistent_merge_worktree_is_refused_before_the_pool_is_read(self, tmp_path: Path) -> None:
        census = _Remote(tmp_path, config=_config(tmp_path / 'project', persistent_merge_worktree=True))
        verdict = census.verify()
        assert isinstance(verdict, remote.Unreached)
        assert verdict.cause is Cause.REFUSED
        assert 'persistent_merge_worktree' in verdict.reason
        assert census.log == []


class _FirstUse:
    """FirstUseHosts over a fake gate capture, a fake pool and a fake host, recording what each was built from."""

    def __init__(self, tmp_path: Path, gate: DeployedSha | None = GATE) -> None:
        self.log: list[str] = []
        self.gate = gate
        self.config = _config(tmp_path / 'project')
        self.main_checkout = tmp_path / 'main'
        self.host = _FakeHost(self.log)
        self.pools_for: list[OrchestratorConfig] = []
        self.runners_for: list[tuple[OrchestratorConfig, DeployedSha]] = []
        self.hosts = remote.FirstUseHosts(
            self.config, self.main_checkout,
            capture_gate=self._capture, open_pool=self._open_pool, runner_builder=self._runner_builder,
        )

    def _capture(self) -> DeployedSha | None:
        self.log.append('capture')
        return self.gate

    def _open_pool(self, config: OrchestratorConfig) -> _FakePool:
        self.pools_for.append(config)
        return _FakePool(self.log)

    def _runner_builder(self, config: OrchestratorConfig, gate: DeployedSha):
        self.runners_for.append((config, gate))
        return lambda target: self.host

    def verify(self) -> remote.HostVerdict:
        return asyncio.run(self.hosts.verify(_declared(self.config, 'box'), SHA, SWITCHES))


class TestFirstUseHosts:
    def test_nothing_is_captured_or_opened_before_the_first_verify(self, tmp_path: Path) -> None:
        first_use = _FirstUse(tmp_path)
        assert first_use.log == []
        assert first_use.pools_for == []
        assert first_use.runners_for == []

    def test_the_gate_is_captured_once_and_every_host_runs_from_it_archiving_under_the_main_checkout(self, tmp_path: Path) -> None:
        first_use = _FirstUse(tmp_path)
        assert first_use.verify() == _nothing_failing()
        assert first_use.verify() == _nothing_failing()
        assert first_use.log == ['capture', *['read', 'ensure_gate', 'run_merge_verify'] * 2]
        assert first_use.pools_for == [first_use.config]
        assert first_use.runners_for == [(first_use.config, GATE)]
        assert [archive_root for _, _, _, archive_root in first_use.host.verifies] == [
            first_use.main_checkout / 'data' / 'verify-logs',
        ] * 2

    def test_no_gate_dispatches_no_host_and_is_captured_once(self, tmp_path: Path) -> None:
        first_use = _FirstUse(tmp_path, gate=None)
        for _ in range(2):
            verdict = first_use.verify()
            assert isinstance(verdict, remote.Unreached)
            assert verdict.cause is Cause.NO_GATE
        assert first_use.log == ['capture']
        assert first_use.pools_for == []
        assert first_use.runners_for == []


def _flake_suppression(*test_ids: str) -> FlakeSuppression:
    return FlakeSuppression(
        verdict=FlakeVerdict.passes_in_isolation,
        test_ids=test_ids,
        observed_at='2026-12-10T06:00:00+00:00',
        call_site=FlakeCallSite.merge_gate,
        runner='box',
        psi_cpu_some10=None,
        unconfirmable_reason=None,
    )


class TestVerdictConversion:
    def _verdict(self, tmp_path: Path, result: VerifyResult) -> remote.HostVerdict:
        return _Remote(tmp_path, host=_FakeHost([], result)).verify()

    def test_a_green_verify_fails_nothing(self, tmp_path: Path) -> None:
        assert self._verdict(tmp_path, _verify_result(True)) == _nothing_failing()

    def test_a_red_verify_names_its_failing_tests_by_module(self, tmp_path: Path) -> None:
        result = _verify_result(
            False,
            failing_test_ids_by_module={'alpha': ['tests.test_a::test_x'], 'beta': []},
            failing_test_ids=['tests.test_a::test_x'],
        )
        assert self._verdict(tmp_path, result) == remote.Verified(
            failing={'alpha': ('tests.test_a::test_x',)}, unsettled=None, flakes=(),
        )

    def test_a_failing_test_in_no_module_is_named_under_the_whole_verify_site(self, tmp_path: Path) -> None:
        result = _verify_result(
            False,
            failing_test_ids_by_module={'alpha': ['tests.test_a::test_x'], 'beta': []},
            failing_test_ids=['tests.test_a::test_x', 'tests.test_q::test_y'],
        )
        assert self._verdict(tmp_path, result) == remote.Verified(
            failing={'alpha': ('tests.test_a::test_x',), remote.GATE_SITE: ('tests.test_q::test_y',)},
            unsettled=None,
            flakes=(),
        )

    def test_a_red_verify_names_a_module_that_collected_no_junit_beside_the_named_failures(self, tmp_path: Path) -> None:
        result = _verify_result(
            False, failing_test_ids_by_module={'alpha': ['tests.test_a::test_x']}, failing_test_ids=['tests.test_a::test_x'],
        )
        verdict = self._verdict(tmp_path, result)
        assert isinstance(verdict, remote.Verified)
        assert verdict.failing == {'alpha': ('tests.test_a::test_x',)}
        assert verdict.unsettled is not None
        assert 'beta' in verdict.unsettled
        assert 'alpha' not in verdict.unsettled
        assert 'junit' in verdict.unsettled

    def test_a_green_verify_with_a_module_that_collected_no_junit_is_settled(self, tmp_path: Path) -> None:
        result = _verify_result(True, failing_test_ids_by_module={'alpha': []})
        assert self._verdict(tmp_path, result) == _nothing_failing()

    @pytest.mark.parametrize('by_module', [None, {'alpha': [], 'beta': []}])
    def test_a_red_verify_naming_no_test_is_unsettled_with_its_category_and_summary(self, tmp_path: Path, by_module) -> None:
        result = _verify_result(
            False, failing_test_ids_by_module=by_module, failing_test_ids=None, category='lint', summary='ruff found 3 errors',
        )
        verdict = self._verdict(tmp_path, result)
        assert isinstance(verdict, remote.Verified)
        assert verdict.failing == {}
        assert verdict.unsettled is not None
        assert 'lint' in verdict.unsettled
        assert 'ruff found 3 errors' in verdict.unsettled

    def test_a_trivial_pass_is_unsettled(self, tmp_path: Path) -> None:
        verdict = self._verdict(tmp_path, _verify_result(True, trivial=True))
        assert isinstance(verdict, remote.Verified)
        assert verdict.failing == {}
        assert verdict.unsettled is not None
        assert 'the host ran nothing' in verdict.unsettled

    def test_a_flake_suppressed_pass_names_its_flakes(self, tmp_path: Path) -> None:
        result = _verify_result(True, flake_suppression=_flake_suppression('tests.test_f::test_flaky', 'tests.test_g::test_shaky'))
        assert self._verdict(tmp_path, result) == dataclasses.replace(
            _nothing_failing(), flakes=('tests.test_f::test_flaky', 'tests.test_g::test_shaky'),
        )
