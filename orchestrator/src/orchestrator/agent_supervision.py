"""Run one attempt on this machine to its seal, with proof that nothing of it is left running.

``AttemptSupervisor`` launches the attempt through the same local executor and
watchdog the workstation uses. It decides three things the executor does not:
whether the provider process was ever started, that every process the attempt
started is gone, and what is kept of it.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import os
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Final

from pydantic import TypeAdapter
from shared.cgroup_placement import CgroupPlacement
from shared.claude_runner import run_cli_subprocess
from shared.secret_env import AGENT_CREDENTIAL_VAR, secret_env_values
from shared.secret_redaction import redact_json, redaction_needles

from orchestrator.agent_execution import AttemptContext, AttemptUnresolved, LocalExecutor
from orchestrator.agent_outputs import capture_outputs
from orchestrator.agent_protocol import (
    AttemptOutcome,
    Completed,
    ExitEvidence,
    ExitProof,
    Interrupted,
    NotLaunched,
    Phase,
    SealedManifest,
    TransportPolicy,
    pins_of,
)
from orchestrator.agent_worker_store import StoredAttempt
from orchestrator.agent_workspace import AgentWorkspace, WorkspaceRefused
from orchestrator.agents.invoke import invoke_agent
from orchestrator.descendant_processes import adopt_orphans, stop_descendants

__all__ = ['AttemptSupervisor', 'seal_unlaunched']

logger = logging.getLogger(__name__)

#: How long what a finished attempt left behind has to end itself, and to be gone.
_STOP_GRACE_SECS: Final = 5.0
_STOP_DEADLINE_SECS: Final = 60.0

_OUTCOMES: Final[TypeAdapter[AttemptOutcome]] = TypeAdapter(AttemptOutcome)


@dataclass(frozen=True, kw_only=True)
class AttemptSupervisor:
    """The one process that runs *attempt*, in *workspace*, from its start intent to its seal."""

    attempt: StoredAttempt
    workspace: AgentWorkspace
    policy: TransportPolicy
    placement: CgroupPlacement
    boot_id: str

    async def run(self, credential: str, *, on_started: Callable[[], Awaitable[None]]) -> None:
        """Launch the ready attempt with *credential* and seal what becomes of it.

        *on_started* is awaited just before the provider process is spawned,
        once that is on record. Raises ``AttemptUnresolved``, and seals
        nothing, if a process of the attempt could not be ended.
        """
        adopt_orphans()
        with self.attempt.supervision():
            if (reason := (await asyncio.to_thread(self.attempt.record)).cancel_reason) is not None:
                return await self._seal_unlaunched(reason)
            try:
                context = await self.workspace.prepare_launch(credential)
            except WorkspaceRefused as refused:
                return await self._seal_unlaunched(str(refused))
            await asyncio.to_thread(self.attempt.advance, Phase.STARTING)
            outcome = await self._launch(replace(context, placement=self.placement), on_started)
            await self._stop_what_is_left()
            if isinstance(outcome, NotLaunched):
                return await self._seal_unlaunched(outcome.reason)
            secrets = {**secret_env_values(os.environ), AGENT_CREDENTIAL_VAR: credential}
            await asyncio.to_thread(
                _seal_finished, self.attempt, self.workspace, outcome, ExitEvidence.DESCENDANTS_GONE,
                policy=self.policy, secrets=secrets, boot_id=self.boot_id,
            )

    async def _launch(self, context: AttemptContext, on_started: Callable[[], Awaitable[None]]) -> AttemptOutcome:
        """What came of the launch. Only a failure before the runner is reached proves that nothing was started."""
        launched = False

        async def run_recorded(*args: Any, **kwargs: Any) -> Any:
            nonlocal launched
            await asyncio.to_thread(self.attempt.advance, Phase.RUNNING)
            launched = True
            await on_started()
            return await run_cli_subprocess(*args, **kwargs)

        executor = LocalExecutor(functools.partial(invoke_agent, runner=run_recorded))
        try:
            return Completed(result=await executor.execute(self.workspace.spec, context))
        except Exception as failure:
            reason = f'{type(failure).__name__}: {failure}'
            logger.warning('attempt %s ended without a result: %s', self.attempt.request.request_id, reason)
            return Interrupted(reason=reason) if launched else NotLaunched(reason=reason)

    async def _stop_what_is_left(self) -> None:
        survivors = await asyncio.to_thread(
            stop_descendants, grace_secs=_STOP_GRACE_SECS, deadline_secs=_STOP_DEADLINE_SECS)
        if survivors:
            raise AttemptUnresolved(
                self.attempt.request.request_id, f'processes {sorted(survivors)} did not end')

    async def _seal_unlaunched(self, reason: str) -> None:
        await asyncio.to_thread(seal_unlaunched, self.attempt, reason, boot_id=self.boot_id)


def seal_unlaunched(attempt: StoredAttempt, reason: str, *, boot_id: str) -> None:
    """Seal *attempt* as one that never started a provider process, so it may safely be run elsewhere."""
    pins = pins_of(attempt.spec())
    attempt.seal(SealedManifest(
        request=attempt.request, input_digest=pins.input_digest, base_sha=pins.base_sha, head_sha=pins.tip_sha,
        outcome=NotLaunched(reason=reason), outputs=(), covered=(), omissions=(),
        exit_proof=_proof(ExitEvidence.NEVER_STARTED, boot_id),
    ))


def _seal_finished(
    attempt: StoredAttempt,
    workspace: AgentWorkspace,
    outcome: Completed | Interrupted,
    evidence: ExitEvidence,
    *,
    policy: TransportPolicy,
    secrets: Mapping[str, str],
    boot_id: str,
) -> None:
    """Take what *attempt* left and seal it with *outcome*, holding none of *secrets*. Its processes must be gone."""
    proof = _proof(evidence, boot_id)
    pins = pins_of(workspace.spec)
    captured = capture_outputs(workspace, attempt.outputs_dir, policy=policy, secrets=secrets)
    attempt.seal(SealedManifest(
        request=attempt.request, input_digest=pins.input_digest, base_sha=pins.base_sha,
        head_sha=captured.head_sha, outcome=_without_secrets(outcome, secrets), outputs=captured.entries,
        covered=captured.covered, omissions=captured.omissions, exit_proof=proof,
    ))


def _proof(evidence: ExitEvidence, boot_id: str) -> ExitProof:
    return ExitProof(evidence=evidence, observed_at=datetime.now(UTC), boot_id=boot_id)


def _without_secrets(outcome: AttemptOutcome, secrets: Mapping[str, str]) -> AttemptOutcome:
    """*outcome* with each secret replaced as it is in the captured files; it is never written out with one."""
    return _OUTCOMES.validate_json(redact_json(_OUTCOMES.dump_json(outcome), redaction_needles(secrets)))
