"""One full verify of a commit on one remote verify host, with extra environment, through the production
remote path (plans/verify-result-cache-prd-a7-per-test.md A7.7, A7.20, leaf C2).

The host pool (the allocator and its quarantine set) lives inside the running orchestrator, so a
host is admitted by reading that orchestrator's escalation MCP get_merge_queue snapshot just before
its dispatch: it must be listed, not quarantined, and its slot not parked. A busy slot is admitted.

The verify holds no allocator slot and does not queue. Like verify-host-preflight
(docs/verify-host-preflight.md) it runs on the host beside the merge lane, in its own ephemeral merge
worktree, so a merge verify on that host runs beside it, slower.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Protocol

from orchestrator.verify_cache.wire import optional_field, typed_field
from shared.mcp_envelope import parse_tool_result, tool_error_text
from shared.mcp_session import McpCallError, McpSession

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

#: The escalation MCP tool whose snapshot lists the orchestrator's verify hosts.
POOL_TOOL = 'get_merge_queue'
#: The slot state that snapshot reports for a parked slot (verify_runner.py::_SLOT_WIRE).
PARKED_SLOT = 'parked'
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


@dataclass(frozen=True)
class HostState:
    """One verify host as the orchestrator's pool reports it."""

    quarantined: bool
    quarantine_class: str | None
    slot_state: str | None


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
    if state.slot_state == PARKED_SLOT:
        return Unreached(UnreachedCause.PARKED, f"{host}'s merge slot is parked")
    return None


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
        slot_state=optional_field(entry, 'slot_state', str, where),
    )
    return typed_field(entry, 'name', str, where), state
