"""Run one attempt on this machine to its seal, with proof that nothing of it is left running.

``AttemptSupervisor`` launches the attempt through the same local executor and
watchdog the workstation uses. It decides what the executor does not: when the
attempt must be stopped, whether the provider process was ever started, that
every process the attempt started is gone, and what is kept of it.

An attempt lives on the lease of the connection that started it. If that
connection is lost, no other one takes the attempt over: it ends by itself or
when the lease does, and is then collected.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import os
import time
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final, TypeAlias

from pydantic import TypeAdapter
from shared.cgroup_placement import CgroupPlacement
from shared.claude_runner import run_cli_subprocess
from shared.proc_group import reap_process_groups, scan_process_groups_under_path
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
from orchestrator.agent_worker_store import SpoolUnreadable, StoredAttempt, WrongPhase
from orchestrator.agent_workspace import AgentWorkspace, WorkspaceRefused
from orchestrator.agents.invoke import invoke_agent
from orchestrator.descendant_processes import adopt_orphans, stop_descendants

__all__ = ['AttemptSupervisor', 'HostProcesses', 'ServeTools', 'seal_unlaunched', 'settle_abandoned']

logger = logging.getLogger(__name__)

#: How long what a finished attempt left behind has to end itself, and to be gone.
_STOP_GRACE_SECS: Final = 5.0
_STOP_DEADLINE_SECS: Final = 60.0
#: How soon a cancel that another process wrote into the spool is seen here.
_CANCEL_POLL_SECS: Final = 1.0

ServeTools: TypeAlias = Callable[[Path], contextlib.AbstractAsyncContextManager[None]]
"""Answers, while it is entered, the central tool calls that an attempt's tool servers make through a directory."""

_OUTCOMES: Final[TypeAdapter[AttemptOutcome]] = TypeAdapter(AttemptOutcome)


@dataclass(frozen=True, kw_only=True)
class HostProcesses:
    """How this process learns what an attempt left running, and ends it: what every proof of exit rests on."""

    adopt: Callable[[], None] = adopt_orphans
    """Make this process answerable for all it starts from now on."""
    end_adopted: Callable[[], Collection[int]] = functools.partial(
        stop_descendants, grace_secs=_STOP_GRACE_SECS, deadline_secs=_STOP_DEADLINE_SECS)
    """End all of that, and return the pids that could not be ended."""
    groups_using: Callable[[Path], set[int]] = scan_process_groups_under_path
    """The process groups with a working directory or an open file in a directory, this process's own included."""


class AttemptSupervisor:
    """Runs one attempt from its start intent to its seal, for as long as somebody still wants it."""

    def __init__(
        self, attempt: StoredAttempt, workspace: AgentWorkspace, *, policy: TransportPolicy,
        placement: CgroupPlacement, boot_id: str, processes: HostProcesses, serve_tools: ServeTools,
    ) -> None:
        self._attempt = attempt
        self._workspace = workspace
        self._policy = policy
        self._placement = placement
        self._boot_id = boot_id
        self._processes = processes
        self._serve_tools = serve_tools
        self._renewed_at = time.monotonic()
        self._stop_reason: str | None = None
        self._told_to_stop = asyncio.Event()

    def stop(self, reason: str) -> None:
        """End the attempt, whatever it is doing. The first reason stands."""
        self._stop_reason = self._stop_reason or reason
        self._told_to_stop.set()

    def renew_lease(self) -> None:
        """The controller was heard from: the attempt may live another ``lease_secs``."""
        self._renewed_at = time.monotonic()

    async def run(self, credential: str, *, on_started: Callable[[], Awaitable[None]]) -> None:
        """Launch the ready attempt with *credential* and seal what becomes of it.

        *on_started* is awaited just before the provider process is spawned,
        once that is on record. Raises ``AttemptUnresolved``, and seals
        nothing, if a process of the attempt could not be ended, and
        ``WrongPhase`` or ``SupervisedElsewhere`` if another start came first.
        """
        self._processes.adopt()
        with self._attempt.supervision():
            record = await asyncio.to_thread(self._attempt.record)
            # An earlier start counts even if its worker is dead by now: only a ready attempt was never launched.
            if record.phase is not Phase.READY:
                raise WrongPhase(record.phase, Phase.STARTING)
            if record.cancel_reason is not None:
                return await self._seal_unlaunched(record.cancel_reason)
            try:
                context = await self._workspace.prepare_launch(credential)
            except WorkspaceRefused as refused:
                return await self._seal_unlaunched(str(refused))
            async with contextlib.AsyncExitStack() as held:
                if self._workspace.profile.relayed:
                    try:
                        await held.enter_async_context(self._serve_tools(self._workspace.tool_link_dir))
                    except OSError as failure:
                        return await self._seal_unlaunched(f'its tool servers cannot be reached: {failure}')
                await self._run_to_the_seal(replace(context, placement=self._placement), credential, on_started)

    async def _run_to_the_seal(
        self, context: AttemptContext, credential: str, on_started: Callable[[], Awaitable[None]],
    ) -> None:
        await asyncio.to_thread(self._attempt.advance, Phase.STARTING)
        outcome = await self._launch(context, on_started)
        await self._stop_what_is_left()
        secrets = {**secret_env_values(os.environ), AGENT_CREDENTIAL_VAR: credential}
        outcome = _without_secrets(outcome, secrets)
        if not isinstance(outcome, Completed):
            logger.warning(
                'attempt %s ended without a result: %s', self._attempt.request.request_id, outcome.reason)
        if isinstance(outcome, NotLaunched):
            return await self._seal_unlaunched(outcome.reason)
        await asyncio.to_thread(
            _seal_finished, self._attempt, self._workspace, outcome, ExitEvidence.DESCENDANTS_GONE,
            policy=self._policy, secrets=secrets, boot_id=self._boot_id,
        )

    async def _launch(self, context: AttemptContext, on_started: Callable[[], Awaitable[None]]) -> AttemptOutcome:
        """What came of the launch, stopped as soon as it must be. Its reason may still hold a secret.

        A result is a result, even one that came while it was being stopped.
        Only a launch that never reached the runner proves that nothing was started.
        """
        launched = False

        async def run_recorded(*args: Any, **kwargs: Any) -> Any:
            nonlocal launched
            await asyncio.to_thread(self._attempt.advance, Phase.RUNNING)
            launched = True
            await on_started()
            return await run_cli_subprocess(*args, **kwargs)

        executor = LocalExecutor(functools.partial(invoke_agent, runner=run_recorded))
        executing = asyncio.create_task(executor.execute(self._workspace.spec, context))
        stopping = asyncio.create_task(self._reason_to_stop())
        try:
            await asyncio.wait({executing, stopping}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            # The cancelled executor ends the provider's process group before it gives up.
            executing.cancel()
            await asyncio.wait({executing})
            stopping.cancel()
            await asyncio.wait({stopping})
        try:
            return Completed(result=executing.result())
        except asyncio.CancelledError:
            reason = 'the launch was cancelled' if stopping.cancelled() else stopping.result()
        except Exception as failure:
            reason = f'{type(failure).__name__}: {failure}'
        return Interrupted(reason=reason) if launched else NotLaunched(reason=reason)

    async def _reason_to_stop(self) -> str:
        """Return once the attempt must end, with why: it was told to, it was cancelled, or its lease ran out."""
        lease_secs = self._policy.lease_secs
        while True:
            if self._stop_reason is not None:
                return self._stop_reason
            try:
                record = await asyncio.to_thread(self._attempt.record)
            except SpoolUnreadable as unreadable:
                return str(unreadable)
            if record.cancel_reason is not None:
                return record.cancel_reason
            left = self._renewed_at + lease_secs - time.monotonic()
            if left <= 0:
                return f'nothing was heard from the controller for a whole lease of {lease_secs} seconds'
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._told_to_stop.wait(), min(left, _CANCEL_POLL_SECS))

    async def _stop_what_is_left(self) -> None:
        if survivors := await asyncio.to_thread(self._processes.end_adopted):
            raise AttemptUnresolved(
                self._attempt.request.request_id, f'processes {sorted(survivors)} did not end')

    async def _seal_unlaunched(self, reason: str) -> None:
        await asyncio.to_thread(seal_unlaunched, self._attempt, reason, boot_id=self._boot_id)


async def settle_abandoned(
    attempt: StoredAttempt, workspace: AgentWorkspace, *, policy: TransportPolicy, boot_id: str,
    processes: HostProcesses,
) -> None:
    """End and seal an *attempt* that was started, and whose supervisor died before it could seal it.

    What the dead supervisor left has other parents now, so it is found by what
    it uses: every process group with its working directory or an open file in
    the workspace. Raises ``AttemptUnresolved``, and seals nothing, if one of
    them could not be ended, and ``SupervisedElsewhere`` if somebody runs it after all.
    """
    with attempt.supervision():
        if (await asyncio.to_thread(attempt.record)).phase not in (Phase.STARTING, Phase.RUNNING):
            return
        await asyncio.to_thread(_end_whatever_uses, attempt, processes)
        # The credential died with its supervisor; the controller's own archive redacts what is kept once more.
        await asyncio.to_thread(
            _seal_finished, attempt, workspace, Interrupted(reason='the worker that ran it died'),
            ExitEvidence.PROCESS_GROUP_EMPTY, policy=policy, secrets=secret_env_values(os.environ), boot_id=boot_id,
        )


def _end_whatever_uses(attempt: StoredAttempt, processes: HostProcesses) -> None:
    reap_process_groups(_groups_using(attempt, processes), grace_secs=_STOP_GRACE_SECS)
    if survivors := _groups_using(attempt, processes):
        raise AttemptUnresolved(
            attempt.request.request_id, f'process groups {sorted(survivors)} still use {attempt.workspace_dir}')


def _groups_using(attempt: StoredAttempt, processes: HostProcesses) -> set[int]:
    """Every process group but this one that uses *attempt*'s workspace.

    The scan answers "none" when it fails, so this process uses the workspace
    while it looks: an answer that misses it is no answer.
    """
    own = os.getpgrp()
    held = os.open(attempt.workspace_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        found = processes.groups_using(attempt.workspace_dir)
    finally:
        os.close(held)
    if own not in found:
        raise AttemptUnresolved(
            attempt.request.request_id, f'cannot see which processes use {attempt.workspace_dir}')
    return found - {own}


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
    """Seal *attempt* with *outcome* and what it left, whose copies hold none of *secrets*. Its processes must be gone."""
    proof = _proof(evidence, boot_id)
    pins = pins_of(workspace.spec)
    captured = capture_outputs(workspace, attempt.outputs_dir, policy=policy, secrets=secrets)
    attempt.seal(SealedManifest(
        request=attempt.request, input_digest=pins.input_digest, base_sha=pins.base_sha,
        head_sha=captured.head_sha, outcome=outcome, outputs=captured.entries,
        covered=captured.covered, omissions=captured.omissions, exit_proof=proof,
    ))


def _proof(evidence: ExitEvidence, boot_id: str) -> ExitProof:
    return ExitProof(evidence=evidence, observed_at=datetime.now(UTC), boot_id=boot_id)


def _without_secrets(outcome: AttemptOutcome, secrets: Mapping[str, str]) -> AttemptOutcome:
    """*outcome* with each secret replaced as it is in the captured files; it is never written out with one."""
    return _OUTCOMES.validate_json(redact_json(_OUTCOMES.dump_json(outcome), redaction_needles(secrets)))
