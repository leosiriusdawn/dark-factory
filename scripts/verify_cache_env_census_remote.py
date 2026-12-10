"""One full verify of a commit on one remote verify host, with extra environment, through the production
remote path (plans/verify-result-cache-prd-a7-per-test.md A7.7, A7.20, leaf C2).

The host pool (the allocator and its quarantine set) lives inside the running orchestrator, so a
host is admitted by reading that orchestrator's escalation MCP get_merge_queue snapshot just before
its dispatch: it must be listed and managed by the allocator, not quarantined, with its slot free or
busy. A busy slot is admitted.

The verify holds no allocator slot and does not queue. Like verify-host-preflight
(docs/verify-host-preflight.md) it runs on the host beside the merge lane, in its own ephemeral merge
worktree, so a merge verify on that host runs beside it, slower. Its gate is this process's own
deployed sha, and its archives land under the main checkout's data/verify-logs/env-census/.
"""

from __future__ import annotations

import asyncio
import importlib
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from enum import Enum, StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, assert_never

from orchestrator.deployed_sha import DeployedSha, capture_deployed_sha, resolve_code_checkout
from orchestrator.flake_ledger import FlakeVerdict
from orchestrator.verify_cache.wire import optional_field, typed_field
from orchestrator.verify_host_preflight import (
    BuildRunner,
    GateDispatch,
    PreflightRefused,
    RunnerVerdict,
    full_gate_spec,
    preflight_targets,
    production_runner_builder,
    refuse_persistent_merge_worktree,
)
from shared.mcp_envelope import parse_tool_result, tool_error_text
from shared.mcp_session import McpCallError, McpSession
from shared.project_layout import verify_logs_dir

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig, VerifyRunnerConfig

#: The escalation MCP tool whose snapshot lists the orchestrator's verify hosts.
POOL_TOOL = 'get_merge_queue'
#: The archive key a census verify runs under, so its archives land apart from the preflight's.
CENSUS_ARCHIVE_KEY = 'env-census'
#: The site a host's failure is named under when no module claims it: the whole verify.
GATE_SITE = 'gate'
_CLIENT_NAME = 'verify-cache-env-census'


class UnreachedCause(StrEnum):
    """Why a host was not verified."""

    POOL_UNREADABLE = 'pool-unreadable'
    NOT_IN_POOL = 'not-in-pool'
    QUARANTINED = 'quarantined'
    PARKED = 'parked'
    REFUSED = 'refused'
    NO_GATE = 'no-gate'
    NO_VERDICT = 'no-verdict'
    CRASHED = 'crashed'


@dataclass(frozen=True)
class Unreached:
    cause: UnreachedCause
    reason: str


class SlotState(Enum):
    """A host's slot as orchestrator/src/orchestrator/merge_lane/host_quarantine.py::HostQuarantine.host_states
    reports it; UNMANAGED is an orphan the pool tracks but its allocator does not manage."""

    FREE = 'free'
    BUSY = 'busy'
    PARKED = 'parked'
    UNMANAGED = None


@dataclass(frozen=True)
class HostState:
    """One verify host as the orchestrator's pool reports it."""

    quarantined: bool
    quarantine_class: str | None
    slot_state: SlotState


@dataclass(frozen=True)
class PoolUnreadable:
    reason: str


PoolReading = Mapping[str, HostState] | PoolUnreadable


def admission(reading: PoolReading, host: str) -> Unreached | None:
    """Why *host* may not be verified now, by *reading*; None when it may."""
    if isinstance(reading, PoolUnreadable):
        return Unreached(UnreachedCause.POOL_UNREADABLE, reading.reason)
    state = reading.get(host)
    if state is None:
        listed = ', '.join(sorted(reading)) or 'no host, so its allocator is not built yet'
        return Unreached(UnreachedCause.NOT_IN_POOL, f'the orchestrator pool does not list {host}; it lists {listed}')
    if state.quarantined:
        return Unreached(UnreachedCause.QUARANTINED, f'the orchestrator holds {host} in quarantine ({state.quarantine_class})')
    match state.slot_state:
        case SlotState.FREE | SlotState.BUSY:
            return None
        case SlotState.PARKED:
            return Unreached(UnreachedCause.PARKED, f"{host}'s merge slot is parked")
        case SlotState.UNMANAGED:
            return Unreached(UnreachedCause.NOT_IN_POOL, f'the orchestrator tracks {host} but its allocator does not manage it')
        case _:
            assert_never(state.slot_state)


class PoolReader(Protocol):
    async def read(self) -> PoolReading: ...


CallTool = Callable[[str, Mapping[str, object]], Awaitable[dict]]


@dataclass(frozen=True)
class EscalationPool:
    """The running orchestrator's host pool, read through its escalation MCP server."""

    call_tool: CallTool

    @classmethod
    def of(cls, config: OrchestratorConfig) -> EscalationPool:
        base_url = f'http://{config.escalation.host}:{config.escalation.port}'
        return cls(McpSession(base_url, client_name=_CLIENT_NAME).call_tool)

    async def read(self) -> PoolReading:
        try:
            body = await self.call_tool(POOL_TOOL, {})
        except McpCallError as exc:
            return PoolUnreadable(f'{POOL_TOOL} could not be called: {exc}')
        return _pool_of(body)


def _pool_of(body: dict) -> PoolReading:
    reply = body.get('result')
    error = tool_error_text(reply) if isinstance(reply, dict) else None
    if error is not None:
        return PoolUnreadable(f'{POOL_TOOL} answered an error: {error}')
    snapshot, failure = parse_tool_result(body, None, dict)
    if not isinstance(snapshot, dict):
        why = '' if failure is None else f' ({failure.shape}): {failure.payload_prefix}'
        return PoolUnreadable(f'{POOL_TOOL} answered no snapshot{why}')
    if 'error' in snapshot:
        return PoolUnreadable(f'{POOL_TOOL} answered: {snapshot["error"]}')
    hosts = snapshot.get('hosts')
    if not isinstance(hosts, list):
        return PoolUnreadable(f'the {POOL_TOOL} snapshot has no hosts list: {hosts!r}')
    try:
        return dict(_host_entry(entry, f'hosts[{index}]') for index, entry in enumerate(hosts))
    except (TypeError, ValueError) as exc:
        return PoolUnreadable(f'the {POOL_TOOL} snapshot is malformed: {exc}')


_HOST_KEYS = ('name', 'quarantined', 'quarantine_class', 'slot_state')


def _host_entry(entry: object, where: str) -> tuple[str, HostState]:
    if not isinstance(entry, dict):
        raise TypeError(f'{where} must be a mapping, got {type(entry).__name__} {entry!r}')
    missing = [key for key in _HOST_KEYS if key not in entry]
    if missing:
        raise ValueError(f'{where} has no {", ".join(missing)}')
    state = HostState(
        quarantined=typed_field(entry, 'quarantined', bool, where),
        quarantine_class=optional_field(entry, 'quarantine_class', str, where),
        slot_state=_slot_state(entry, where),
    )
    return typed_field(entry, 'name', str, where), state


def _slot_state(entry: Mapping[str, object], where: str) -> SlotState:
    value = entry['slot_state']
    try:
        return SlotState(value)
    except (TypeError, ValueError):
        raise ValueError(f"{where}.slot_state must be one of 'free', 'busy', 'parked' or null, got {value!r}") from None


@dataclass(frozen=True)
class Verified:
    """What a host's verify answered: its failing tests by site (a module prefix, or GATE_SITE), why it
    settled nothing when it did not, and the tests it passed only on an isolated re-run."""

    failing: Mapping[str, tuple[str, ...]]
    unsettled: str | None
    flakes: tuple[str, ...]


HostVerdict = Verified | Unreached


def verdict_of(verdict: RunnerVerdict) -> HostVerdict:
    """*verdict* as the census reads it; a passing verify fails nothing."""
    if verdict.no_verdict is not None:
        return Unreached(UnreachedCause.NO_VERDICT, f'{verdict.no_verdict.kind}: {verdict.no_verdict.message}')
    failing = {} if verdict.passed else _failing_by_site(verdict)
    return Verified(failing=failing, unsettled=_unsettled(verdict, failing), flakes=_flakes(verdict))


def _failing_by_site(verdict: RunnerVerdict) -> dict[str, tuple[str, ...]]:
    failing = {
        prefix: outcome.failing_test_ids for prefix, outcome in verdict.modules.items() if outcome.failing_test_ids
    }
    attributed = {test for tests in failing.values() for test in tests}
    unattributed = tuple(test for test in verdict.failing_test_ids or () if test not in attributed)
    return {**failing, GATE_SITE: unattributed} if unattributed else failing


def _unsettled(verdict: RunnerVerdict, failing: Mapping[str, tuple[str, ...]]) -> str | None:
    if verdict.trivial:
        return 'the host ran nothing, so its pass is not a pass'
    if not verdict.passed and not failing:
        return f'the host verify is red naming no failing test ({verdict.category}): {verdict.summary}'
    return None


def _flakes(verdict: RunnerVerdict) -> tuple[str, ...]:
    suppression = verdict.flake_suppression
    if suppression is None or suppression.verdict is not FlakeVerdict.passes_in_isolation:
        return ()
    return tuple(suppression.test_ids)


@dataclass(frozen=True)
class RemoteHosts:
    """Full verifies on remote verify hosts, each through verify-host-preflight's full-gate dispatch.

    *gate* is None when this process cannot read the commit it runs, and then no host is dispatched.
    """

    config: OrchestratorConfig
    pool: PoolReader
    build_runner: BuildRunner | None
    gate: DeployedSha | None
    archive_root: Path
    clock: Callable[[], float] = time.monotonic

    @classmethod
    def of(cls, config: OrchestratorConfig, main_checkout: Path) -> _FirstUseHosts:
        """The production hosts; nothing reads git, or reaches a host or a server, before the first verify."""
        return _FirstUseHosts(config, main_checkout)

    async def verify(self, host: VerifyRunnerConfig, sha: str, env: Mapping[str, str]) -> HostVerdict:
        """*host*'s verdict on one full verify of *sha* with *env* added over the project's verify_env."""
        try:
            refuse_persistent_merge_worktree(self.config)
            target, _ = preflight_targets(self.config, host.name, None)
        except PreflightRefused as exc:
            return Unreached(UnreachedCause.REFUSED, str(exc))
        if self.gate is None or self.build_runner is None:
            return Unreached(
                UnreachedCause.NO_GATE,
                'this process cannot read the commit it runs, and the remote gate is built from that sha',
            )
        refused = admission(await self.pool.read(), target.name)
        if refused is not None:
            return refused
        spec = full_gate_spec(self.config)
        dispatch = GateDispatch(
            sha=sha, spec=replace(spec, verify_env={**spec.verify_env, **env}), archive_root=self.archive_root,
            gate=self.gate, clock=self.clock, archive_key=CENSUS_ARCHIVE_KEY,
        )
        return verdict_of(await dispatch.on(target.name, self.build_runner(target)))


@dataclass
class _FirstUseHosts:
    """The production RemoteHosts, built at the first verify: its gate is this process's own deployed sha."""

    config: OrchestratorConfig
    main_checkout: Path
    _hosts: RemoteHosts | None = None

    async def verify(self, host: VerifyRunnerConfig, sha: str, env: Mapping[str, str]) -> HostVerdict:
        if self._hosts is None:
            gate = await asyncio.to_thread(_own_deployed_sha)
            self._hosts = RemoteHosts(
                config=self.config,
                pool=EscalationPool.of(self.config),
                build_runner=None if gate is None else production_runner_builder(self.config, gate),
                gate=gate,
                archive_root=verify_logs_dir(self.main_checkout),
            )
        return await self._hosts.verify(host, sha, env)


def _own_deployed_sha() -> DeployedSha | None:
    """The commit this process's verify wire path came from, as cli.py::verify_host_preflight reads it."""
    return capture_deployed_sha(
        resolve_code_checkout(), lambda: importlib.import_module('orchestrator.verify_host_preflight'),
    )
