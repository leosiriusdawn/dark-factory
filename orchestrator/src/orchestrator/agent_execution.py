"""One provider attempt of a task session: what it asks for, and how it is run.

The retry loop (``shared/src/shared/cli_invoke.py::invoke_with_cap_retry``)
launches each attempt with the arguments of ``agents/invoke.py::invoke_agent``.
``AttemptLauncher`` splits those arguments in two and gives both halves to an
``AttemptExecutor``:

- ``LaunchInputs`` means the same on any machine. It travels inside the frozen
  ``AgentAttemptSpec``, which another machine can be sent
  (``agent_protocol.py``).
- ``AttemptContext`` names this machine, its processes or its secrets, and
  never leaves it.

A field of either half is named after the ``invoke_agent`` parameter it
becomes, so an argument that is in neither half fails the launch: whoever adds
one has to say which half it belongs to.

Contract: ``plans/remote-agent-workers-prd.md`` §3.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Final, Protocol

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    PlainSerializer,
    StringConstraints,
    field_validator,
)
from pydantic_core import to_jsonable_python
from shared.backends import Backend
from shared.billing_mode import BillingMode
from shared.cli_result import AgentResult

from orchestrator.agents.codex_login import CodexAuth
from orchestrator.mcp_connect_limit import MCP_TIMEOUT_ENV_VAR

if TYPE_CHECKING:
    from shared.cgroup_placement import CgroupPlacement

__all__ = [
    'PORTABLE_ENV',
    'AgentAttemptSpec',
    'AttemptContext',
    'AttemptExecutor',
    'AttemptIdentity',
    'AttemptInterrupted',
    'AttemptLauncher',
    'AttemptRefused',
    'AttemptUnresolved',
    'CommitSha',
    'ContractRecord',
    'FencedExecutor',
    'LaunchInputs',
    'LocalExecutor',
    'NonBlank',
    'ProtocolIdentity',
    'RemotePins',
    'Sha256Hex',
]

NonBlank = Annotated[str, StringConstraints(pattern=r'\S')]
CommitSha = Annotated[str, StringConstraints(pattern=r'^[0-9a-f]{40}$')]
Sha256Hex = Annotated[str, StringConstraints(pattern=r'^[0-9a-f]{64}$')]

#: The only environment variables a spec may carry: a session's spawn identity,
#: which ``session_registry.py::parse_spawn_identity`` reads on the machine it runs on,
#: and settings of the CLI. A setting is portable when it names no path, no endpoint
#: and no secret, so that it means the same on every machine.
PORTABLE_ENV: Final = frozenset({
    'CLAUDE_SPAWN_ROLE', 'CLAUDE_SPAWN_PROJECT', 'CLAUDE_SPAWN_TASK_ID', 'CLAUDE_SPAWN_PARENT_ID',
    MCP_TIMEOUT_ENV_VAR, 'CLAUDE_CODE_MESSAGES_PROMPT_CACHE_TTL',
})


class ContractRecord(BaseModel):
    """A record two machines agree on: frozen, strictly typed, and closed to unknown fields.

    It copies what it is built from, and its validation errors name fields, never values.
    """

    model_config = ConfigDict(
        frozen=True, strict=True, extra='forbid', allow_inf_nan=False,
        hide_input_in_errors=True, revalidate_instances='always',
    )

    def canonical_json(self) -> bytes:
        """This record's one spelling: equal records are the same bytes on every machine."""
        return json.dumps(
            self.model_dump(mode='python'), default=_canonical, sort_keys=True, separators=(',', ':'),
        ).encode()

    def content_digest(self) -> str:
        """sha256 of ``canonical_json``."""
        return hashlib.sha256(self.canonical_json()).hexdigest()


def _canonical(value: object) -> object:
    return sorted(value) if isinstance(value, frozenset) else to_jsonable_python(value)


class ProtocolIdentity(ContractRecord):
    """The protocol a peer speaks: its version, and the fingerprint of its schema."""

    version: int = Field(ge=1)
    fingerprint: Sha256Hex


class AttemptIdentity(ContractRecord):
    """Which attempt this is; ``request_id`` is new for every attempt, even one that keeps its session."""

    request_id: uuid.UUID
    project_id: NonBlank
    task_id: NonBlank
    claimant: NonBlank
    """The task claim it runs under (``workflow.py::TaskWorkflow.claimant_run_id``)."""
    role: NonBlank


class LaunchInputs(ContractRecord):
    """The portable half of ``invoke_agent``'s arguments, each field named after its parameter."""

    prompt: str = Field(repr=False)
    system_prompt: str = Field(repr=False)
    output_schema: dict[str, JsonValue] | None = Field(repr=False)
    claude_md_in_system_prompt: bool

    backend: Annotated[Backend, Field(strict=False)]
    model: str
    effort: str | None
    codex_auth: CodexAuth

    max_turns: int
    max_budget_usd: float
    timeout_seconds: float | None
    startup_grace_secs: float
    server_error_startup_grace_secs: float | None
    working_idle_secs: float | None
    absolute_cap_secs: float | None

    session_id: str | None = None
    resume_session_id: str | None = None
    resume_prior_total_cost_usd: float | None = None

    allowed_tools: Annotated[tuple[str, ...], Field(strict=False)] | None
    disallowed_tools: Annotated[tuple[str, ...], Field(strict=False)] | None
    strict_mcp_config: bool
    required_mcp_servers: Annotated[frozenset[str], PlainSerializer(sorted, return_type=list[str])]
    spawn_env: dict[str, str]

    @field_validator('spawn_env')
    @classmethod
    def _only_portable_variables(cls, value: dict[str, str]) -> dict[str, str]:
        if unknown := sorted(value.keys() - PORTABLE_ENV):
            raise ValueError(f'{unknown} not in the portable set {sorted(PORTABLE_ENV)}')
        return value

    def arguments(self) -> dict[str, Any]:
        """The arguments this half was given, by name; one it was not given is left out."""
        given = {name: getattr(self, name) for name in self.model_fields_set}
        return {name: list(value) if isinstance(value, tuple) else value for name, value in given.items()}


class RemotePins(ContractRecord):
    """What another machine must hold before it may run an attempt."""

    protocol: ProtocolIdentity
    profile: NonBlank
    """The worker profile: what the role may read, call and return there."""
    generation: int = Field(ge=1)
    """The lease this attempt holds on its task; a lower one is fenced out."""
    factory_sha: CommitSha
    """The factory commit the worker runs, distinct from the task's commits."""
    base_sha: CommitSha
    tip_sha: CommitSha
    input_digest: Sha256Hex
    """Digest of the manifest of the files the attempt starts from."""


class AgentAttemptSpec(ContractRecord):
    """Everything one attempt asks for that is true on any machine."""

    identity: AttemptIdentity
    launch: LaunchInputs
    sandboxed: bool
    """Whether the agent may run only inside an OS sandbox."""
    billing: BillingMode | None
    """Whom the provider bills (``invocation_billing_mode``); None for a non-claude backend."""
    pins: RemotePins | None = None
    """None for an attempt that runs where it was prepared."""


@dataclass(frozen=True, kw_only=True)
class AttemptContext:
    """The other half of ``invoke_agent``'s arguments: what only this machine can name."""

    cwd: Path
    config_dir: Path | None
    mcp_config: dict | None = field(repr=False)
    sandbox_modules: list[str] | None
    sandbox_extras: list[str] | None
    canon_root: str
    env_overrides: Mapping[str, str] | None = field(repr=False)
    prices: Mapping[str, Any] | None
    pytest_record_dir: Path | None
    oauth_token: str | None = field(default=None, repr=False)
    placement: CgroupPlacement | None = None

    def arguments(self) -> dict[str, Any]:
        """These arguments by name; the retry loop leaves out an absent credential or placement."""
        named = {f.name: getattr(self, f.name) for f in dataclasses.fields(self)}
        return {
            name: value for name, value in named.items()
            if value is not None or name not in ('oauth_token', 'placement')
        }


_CONTEXT_NAMES: Final = frozenset(f.name for f in dataclasses.fields(AttemptContext))


class AttemptRefused(Exception):
    """The attempt was not launched, because its spec and this machine's preparation disagree."""


class AttemptUnresolved(Exception):
    """Whether this attempt ran, or still runs, is unknown.

    It is not a result: another attempt could run beside this one, so the
    retry loop lets it through and launches nothing more.
    """

    def __init__(self, request_id: uuid.UUID, reason: str) -> None:
        super().__init__(f'attempt {request_id} is unresolved: {reason}')
        self.request_id = request_id
        self.reason = reason


class AttemptInterrupted(Exception):
    """The provider was stopped before it returned a result, and nothing of it runs any more.

    What it spent is unknown and is recorded as that. Another attempt may
    follow at once, as after any failed run.
    """

    def __init__(self, request_id: uuid.UUID, reason: str) -> None:
        super().__init__(f'attempt {request_id} was interrupted: {reason}')
        self.request_id = request_id
        self.reason = reason


class AttemptExecutor(Protocol):
    """Runs one attempt to its end, on whichever machine it chooses."""

    async def execute(self, spec: AgentAttemptSpec, context: AttemptContext) -> AgentResult:
        """The provider's result. Raises ``AttemptRefused`` when nothing was
        launched, ``AttemptUnresolved`` when nobody can say what happened,
        and ``AttemptInterrupted`` when it ended without a result."""
        ...


@dataclass(frozen=True)
class LocalExecutor:
    """Runs an attempt on this machine, through ``agents/invoke.py::invoke_agent`` or a stand-in."""

    invoke_agent: Callable[..., Awaitable[AgentResult]]

    async def execute(self, spec: AgentAttemptSpec, context: AttemptContext) -> AgentResult:
        prepared = context.sandbox_modules is not None
        if spec.sandboxed != prepared:
            raise AttemptRefused(
                f'attempt {spec.identity.request_id} asks for sandboxed={spec.sandboxed}, '
                f'but this machine prepared sandboxed={prepared}'
            )
        return await self.invoke_agent(**spec.launch.arguments(), **context.arguments())


@dataclass(frozen=True)
class FencedExecutor:
    """Runs an attempt through *inner* unless *refusal* says why an earlier one may still act on its task.

    A *refusal* that cannot answer refuses too: launched wrongly, the attempt
    would be a second writer.
    """

    inner: AttemptExecutor
    refusal: Callable[[str], Awaitable[str | None]]

    async def execute(self, spec: AgentAttemptSpec, context: AttemptContext) -> AgentResult:
        try:
            reason = await self.refusal(spec.identity.task_id)
        except Exception as error:
            reason = f'nobody can say whether an earlier attempt still runs: {type(error).__name__}: {error}'
        if reason is not None:
            raise AttemptUnresolved(spec.identity.request_id, reason)
        return await self.inner.execute(spec, context)


@dataclass(frozen=True, kw_only=True)
class AttemptLauncher:
    """The retry loop's ``invoke_fn``: each call is one attempt, under a request id of its own."""

    executor: AttemptExecutor
    project_id: str
    task_id: str
    claimant: str
    role: str
    billing: BillingMode | None

    async def __call__(self, **arguments: Any) -> AgentResult:
        context = AttemptContext(
            **{name: arguments.pop(name) for name in _CONTEXT_NAMES & arguments.keys()},
        )
        spec = AgentAttemptSpec(
            identity=AttemptIdentity(
                request_id=uuid.uuid4(), project_id=self.project_id, task_id=self.task_id,
                claimant=self.claimant, role=self.role,
            ),
            launch=LaunchInputs(**arguments),
            sandboxed=context.sandbox_modules is not None,
            billing=self.billing,
        )
        return await self.executor.execute(spec, context)
