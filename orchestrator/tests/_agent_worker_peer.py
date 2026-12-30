"""The controller's half of a conversation with an agent worker, for the worker's tests."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import uuid
from collections.abc import AsyncIterator
from typing import Any

from shared.backends import Backend
from shared.billing_mode import BillingMode

from orchestrator.agent_execution import AgentAttemptSpec, AttemptIdentity, LaunchInputs, RemotePins
from orchestrator.agent_frame_stream import FrameStream
from orchestrator.agent_protocol import InputManifest, Side, TransportPolicy, protocol_identity
from orchestrator.agents.codex_login import CodexAuth
from orchestrator.agents.roles import REVIEWER_COMPREHENSIVE
from orchestrator.session_mcp_registration import required_session_servers

__all__ = ['NO_INPUTS', 'connected_streams', 'review_spec']

NO_INPUTS = InputManifest(entries=())


def review_spec(
    *,
    request_id: uuid.UUID | None = None,
    generation: int = 1,
    task_id: str = '42',
    role: str = REVIEWER_COMPREHENSIVE.name,
    profile: str = 'reviewer',
    factory_sha: str = 'a' * 40,
    base_sha: str = 'b' * 40,
    tip_sha: str = 'c' * 40,
    inputs: InputManifest = NO_INPUTS,
    sandboxed: bool = True,
    billing: BillingMode | None = BillingMode.POOL,
    **launch: Any,
) -> AgentAttemptSpec:
    """The pinned spec of one review, as ``TaskWorkflow._invoke_session`` launches ``REVIEWER_COMPREHENSIVE``."""
    role_policy = REVIEWER_COMPREHENSIVE
    return AgentAttemptSpec(
        identity=AttemptIdentity(
            request_id=request_id or uuid.uuid4(), project_id='dark_factory', task_id=task_id,
            claimant=f'run-1/{task_id}-abcd1234/pid=7', role=role,
        ),
        launch=LaunchInputs(**{
            'prompt': 'Review this diff.', 'system_prompt': role_policy.system_prompt, 'output_schema': None,
            'claude_md_in_system_prompt': False, 'backend': Backend.CLAUDE, 'model': role_policy.default_model,
            'effort': 'high', 'codex_auth': CodexAuth.ANY, 'max_turns': role_policy.default_max_turns,
            'max_budget_usd': role_policy.default_budget, 'timeout_seconds': 600.0, 'startup_grace_secs': 120.0,
            'server_error_startup_grace_secs': 600.0, 'working_idle_secs': 900.0, 'absolute_cap_secs': 3600.0,
            'session_id': str(uuid.uuid4()), 'resume_session_id': None,
            'allowed_tools': tuple(role_policy.allowed_tools),
            'disallowed_tools': tuple(role_policy.disallowed_tools),
            'strict_mcp_config': role_policy.strict_mcp_scope,
            'required_mcp_servers': required_session_servers(role_policy),
            'spawn_env': {'CLAUDE_SPAWN_ROLE': role_policy.name, 'CLAUDE_SPAWN_TASK_ID': task_id},
            **launch,
        }),
        sandboxed=sandboxed, billing=billing,
        pins=RemotePins(
            protocol=protocol_identity(), profile=profile, generation=generation, factory_sha=factory_sha,
            base_sha=base_sha, tip_sha=tip_sha, input_digest=inputs.content_digest(),
        ),
    )


@contextlib.asynccontextmanager
async def connected_streams(policy: TransportPolicy | None = None) -> AsyncIterator[tuple[FrameStream, FrameStream]]:
    """A controller's stream and a worker's stream, each the other's peer."""
    policy = policy or TransportPolicy()
    ours, theirs = socket.socketpair()
    controller = FrameStream(*await asyncio.open_connection(sock=ours), side=Side.CONTROLLER, policy=policy)
    worker = FrameStream(*await asyncio.open_connection(sock=theirs), side=Side.WORKER, policy=policy)
    try:
        yield controller, worker
    finally:
        await controller.close()
        await worker.close()
