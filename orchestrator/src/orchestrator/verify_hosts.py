"""Remote verify-host construction and the task path's per-host admission gates.

PRD ``plans/remote-task-leg-verify-prd.md`` decisions 14 and 16, §5.4, and the
task-side half of the live roster (plans/verify-host-roster-and-rented-trial-prd.md
§6.3).  This module sits below both the merge lane and the task workflow: it
must never import ``orchestrator.merge_lane`` or ``orchestrator.workflow``.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
from collections.abc import Awaitable, Callable, Iterator, Sequence, Set
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, Protocol

from shared.project_layout import verify_outcomes_db

from orchestrator.deployed_sha import DeployedSha, resolve_code_checkout
from orchestrator.env_probe_seam import ProjectRoots
from orchestrator.host_disk import floor_bytes_from_gib
from orchestrator.verify import admission_policy
from orchestrator.verify_admission_gate import AdmissionGate, AdmissionPolicy
from orchestrator.verify_runner import (
    CANCEL_PROBE_ATTEMPTS,
    RemoteRunner,
    RunnerUnavailable,
    RunnerUnavailableSink,
    poll_until_clean,
)

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig, VerifyRunnerConfig
    from orchestrator.verify_host_roster import HostChange, HostPlan

logger = logging.getLogger(__name__)

Unwind = Callable[[], Awaitable[object]]


class CancellableRunner(Protocol):
    """What the cancel path calls on a runner whose verify is still in flight."""

    async def cancel_verify(self) -> int: ...

    async def probe_clean(self) -> bool: ...


def build_remote_runners(
    config: OrchestratorConfig,
    cwd: str | Path,
    *,
    deployed_sha: DeployedSha,
    quarantine: set[str] | None = None,
) -> list[RemoteRunner]:
    """Build the list of RemoteRunner instances from operator config (Lever C).

    Returns REMOTES ONLY — the LocalRunner trust anchor is prepended by callers
    since it needs call-specific arguments (worktree path, module configs, etc.).

    Filters out disabled runners (enabled=False) and any runner whose name is in
    the quarantine set: the lane's in-memory set of RunnerUnavailable benches
    and land-time cross-check divergences, which nothing persists across a
    process restart.  The drift check benches no host.
    quarantine=None is treated as an empty set (no quarantine).

    _build_verify_runners passes main_branch=config.git.main_branch so the
    remote host receives a freshness push before the merge-sha transport.

    Each runner gates its verifies on *deployed_sha* (task 6565, the commit
    this process's wire path was imported from) through the runner's
    :meth:`~orchestrator.config.VerifyRunnerConfig.gate_paths`, publishing the
    sha from this process's own code checkout, resolved once here.
    """
    code_checkout = resolve_code_checkout()
    return [
        remote_runner_for(config, r, cwd, deployed_sha=deployed_sha, code_checkout=code_checkout)
        for r in config.enabled_verify_runners
        if quarantine is None or r.name not in quarantine
    ]


def task_verify_hosts(
    config: OrchestratorConfig, *, deployed_sha: DeployedSha | None,
) -> tuple[VerifyRunnerConfig, ...]:
    """The runner entries a task verify may queue on: every enabled runner, in config order.

    With no deployed sha there are none, and every task verify stays local: a
    remote verify never runs outside the deployed gate (task 6565 D2).
    """
    entries = tuple(config.enabled_verify_runners)
    if entries and deployed_sha is None:
        logger.warning(
            'Remote task verifies are off: verify runners %s are enabled but this '
            'process has no deployed sha to gate them on (task 6565)',
            [entry.name for entry in entries],
        )
        return ()
    return entries


def remote_runner_factory(
    config: OrchestratorConfig, cwd: str | Path, *, deployed_sha: DeployedSha | None,
) -> Callable[[VerifyRunnerConfig], RemoteRunner]:
    """A builder of one fresh RemoteRunner per call, for :class:`HostPool`'s ``runner_for``.

    It builds the entry it is handed, never one looked up in *config*'s runner
    list, so a reload that edits the list cannot change an admitted host's
    runner.  It never filters by quarantine: the pool benches a host through its
    gate's slots, and still builds a runner for the turn that probes it.
    """
    code_checkout = resolve_code_checkout()

    def build(entry: VerifyRunnerConfig) -> RemoteRunner:
        if deployed_sha is None:
            raise RuntimeError(
                f'cannot build a remote verify runner for {entry.name!r}: this process has '
                'no deployed sha to gate it on (task 6565)'
            )
        return remote_runner_for(
            config, entry, cwd, deployed_sha=deployed_sha, code_checkout=code_checkout,
        )

    return build


def remote_runner_for(
    config: OrchestratorConfig,
    runner_config: VerifyRunnerConfig,
    cwd: str | Path,
    *,
    deployed_sha: DeployedSha,
    code_checkout: str | Path | None = None,
) -> RemoteRunner:
    """The RemoteRunner for one declared runner, enabled or not; the one place config maps to one.

    Raises ValueError, naming the runner, when it has no usable gate paths.
    """
    gate = runner_config.gate_paths()
    checkout = runner_config.project_checkout_path
    project_roots = (
        ProjectRoots(local=str(config.project_root), remote=checkout) if checkout is not None else None
    )
    return RemoteRunner(
        name=runner_config.name,
        ssh_host=runner_config.ssh_host,
        git_remote=runner_config.git_remote,
        cwd=cwd,
        config_path=runner_config.config_path,
        main_branch=config.git.main_branch,
        df_remote_checkout=gate.source,
        gate_checkouts_path=gate.root,
        deployed_sha=deployed_sha,
        code_checkout=code_checkout,
        watchdog_heartbeat_timeout_secs=runner_config.watchdog_heartbeat_timeout_secs,
        outcomes_db=verify_outcomes_db(config.project_root),
        project_roots=project_roots,
        min_free_disk_bytes=floor_bytes_from_gib(runner_config.min_free_disk_gib),
    )


class HostPool:
    """One admission gate per remote host, the same class the local verify queue uses.

    Invariants: the pool holds no HostAllocator and reads no merge state; a hold
    record exists only while a remote attempt holds that gate's turn, and an
    attempt just granted its turn has none yet; the pool, for its whole life,
    keeps one gate per host name it has admitted; a retired host's gate is
    offered no slots, and is given out only while an attempt holds or waits on
    it; the pool never writes the quarantine set, which it reads by reference.
    Each member is the runner entry captured when it was admitted.
    """

    local_name: ClassVar[str] = 'local'

    def __init__(
        self,
        members: Sequence[VerifyRunnerConfig],
        *,
        runner_for: Callable[[VerifyRunnerConfig], RemoteRunner],
        quarantine: Set[str],
        on_unavailable: RunnerUnavailableSink,
        probe_sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        probe_attempts: int = CANCEL_PROBE_ATTEMPTS,
    ) -> None:
        if probe_attempts < 1:
            raise ValueError(f'probe_attempts must be >= 1, got {probe_attempts!r}')
        self._members = _validated_members(members, local_name=self.local_name)
        self._gates = {host: AdmissionGate() for host in self._members}
        self._runner_for = runner_for
        self._quarantine = quarantine
        self._on_unavailable = on_unavailable
        self._probe_sleep = probe_sleep
        self._probe_attempts = probe_attempts
        self._holds: dict[str, list[str]] = {}

    @property
    def hosts(self) -> tuple[str, ...]:
        """The member hosts; empty means every eligible verify runs local."""
        return tuple(self._members)

    def is_member(self, host: str) -> bool:
        return host in self._members

    def gate(self, host: str) -> AdmissionGate:
        """*host*'s gate: a member's, or a retired host's while an attempt holds or waits on it."""
        self._known(host)
        return self._gates[host]

    def policy(self, host: str, config: OrchestratorConfig) -> AdmissionPolicy:
        """The local admission policy at *host*'s declared task slots; no slots while it is benched.

        Never raises: a host that is not a member reads no slots, since a
        retired host's gate still asks as its last waiters leave.
        """
        policy = admission_policy(config)
        entry = self._members.get(host)
        if entry is None or host in self._quarantine:
            return dataclasses.replace(policy, slots=0)
        return dataclasses.replace(policy, slots=_declared_slots(entry, policy))

    def declared_task_slots(self, config: OrchestratorConfig) -> dict[str, int]:
        """``{member: task slots}`` as declared, whether or not the member is benched."""
        policy = admission_policy(config)
        return {host: _declared_slots(entry, policy) for host, entry in self._members.items()}

    def runner_for_turn(self, host: str) -> RemoteRunner:
        """A fresh runner for one turn on member *host*, built from the entry it was admitted with."""
        entry = self._members.get(host)
        if entry is None:
            raise ValueError(f'{host!r} is not a member verify host; members: {list(self._members)!r}')
        runner = self._runner_for(entry)
        if runner.name != host:
            raise ValueError(f'the runner built for host {host!r} is named {runner.name!r}')
        return runner

    def note_readmitted(self, host: str, config: OrchestratorConfig) -> None:
        """Re-offer member *host*'s free turns; a host that is not a member has none."""
        if host in self._members:
            self._gates[host].redispatch(self.policy(host, config))

    def redispatch_all(self, config: OrchestratorConfig) -> None:
        """Re-offer every gate's free turns under *config*'s current policy, a retired host's included."""
        for host, gate in tuple(self._gates.items()):
            gate.redispatch(self.policy(host, config))

    def apply_host_plan(self, plan: HostPlan) -> None:
        """Apply a config reload's host *plan*: admit, undrain, retire, retune.

        The task-side half of plans/verify-host-roster-and-rented-trial-prd.md
        §6.3.  A host admitted again gets its gate back, with the attempts still
        queued on it.  A retune replaces only a member's entry.  Refused and
        unchanged names are not touched.
        """
        for change in plan.changes:
            self._apply_host_change(change)

    def _apply_host_change(self, change: HostChange) -> None:
        match change.action:
            case 'admit' | 'undrain':
                assert change.entry is not None, 'an admit change always carries the entry it admits'
                self._members[change.name] = change.entry
                self._gates.setdefault(change.name, AdmissionGate())
            case 'retune' if change.name in self._members:
                assert change.entry is not None, 'a retune change always carries the retuned entry'
                self._members[change.name] = change.entry
            case 'retire':
                self._members.pop(change.name, None)

    def mark_unavailable(self, host: str, exc: RunnerUnavailable) -> None:
        self._on_unavailable(host, exc)

    @contextlib.contextmanager
    def holding(self, host: str, task_id: str) -> Iterator[None]:
        """The hold record of *task_id* on *host* for the life of the body."""
        self._known(host)
        holds = self._holds.setdefault(host, [])
        holds.append(task_id)
        try:
            yield
        finally:
            holds.remove(task_id)
            if not holds:
                del self._holds[host]

    def holders(self) -> dict[str, str]:
        """A fresh ``{host: 'task:<id>[,task:<id>]'}`` map of the holds now recorded, a retired host's included."""
        return {
            host: ','.join(f'task:{task_id}' for task_id in holds)
            for host, holds in self._holds.items()
        }

    async def cancel_in_flight(
        self, host: str, runner: CancellableRunner, *, unwind: Unwind,
    ) -> bool:
        """Cancel *runner*'s verify on *host*, then *unwind* the dispatch using it.

        A failed cancel probes the cancelled request; a request never probed
        clean benches the host (kind ``transport``) and returns False.  The
        caller still holds its turn throughout, so a bench precedes the release.
        """
        try:
            rc = await self._cancel(host, runner)
        finally:
            await unwind()
        if rc == 0 or await poll_until_clean(
            runner.probe_clean, attempts=self._probe_attempts, sleep=self._probe_sleep,
        ):
            return True
        self.mark_unavailable(host, RunnerUnavailable(
            f'cancel-verify on {host!r} exited rc={rc} and the cancelled request '
            f'still runs or cannot be probed',
            kind='transport',
        ))
        return False

    async def _cancel(self, host: str, runner: CancellableRunner) -> int:
        try:
            return await runner.cancel_verify()
        except Exception:
            logger.warning(
                'cancel-verify on %s raised; treating it as a failed cancel', host, exc_info=True,
            )
            return 1

    def _known(self, host: str) -> None:
        if host not in self._members and not self._in_use(host):
            raise ValueError(f'unknown verify host {host!r}; known hosts: {list(self._members)!r}')

    def _in_use(self, host: str) -> bool:
        if host in self._holds:
            return True
        gate = self._gates.get(host)
        if gate is None:
            return False
        attempts = gate.snapshot()
        return bool(attempts.waiters or attempts.holders)


def _declared_slots(entry: VerifyRunnerConfig, policy: AdmissionPolicy) -> int:
    return policy.slots if entry.task_slots is None else entry.task_slots


def _validated_members(
    members: Sequence[VerifyRunnerConfig], *, local_name: str,
) -> dict[str, VerifyRunnerConfig]:
    names = [entry.name for entry in members]
    if local_name in names:
        raise ValueError(f'{local_name!r} names the local host, not a remote verify host')
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise ValueError(f'duplicate remote verify hosts: {duplicates!r}')
    return {entry.name: entry for entry in members}
