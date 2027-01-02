"""The merge lane's collaborator ports, and the adapters that satisfy them in production.

PRD ``plans/merge-lane-quality-prd.md`` tasks ζ1 and β. A port is the
Protocol the worker calls; a production adapter is what satisfies it in the
running orchestrator; a test injects its own implementation
(``orchestrator/tests/_merge_lane_fakes.py``) in the adapter's place.

The verify and clock adapters are built from zero-argument RESOLVERS rather
than from the collaborator functions themselves. A resolver is evaluated on
every call, so the function used is whatever ``orchestrator.merge_lane.worker``
binds at that moment: the test suite still patches those module names (PRD
phase γ migrates it onto injected fakes), and a function captured at
construction would go inert under such a patch. γ retires the resolvers.
"""
from __future__ import annotations

import asyncio
import dataclasses
import enum
import logging
import time
from collections.abc import Awaitable, Callable, Collection, Coroutine, Mapping
from pathlib import Path
from typing import Any, Literal, Protocol, TypeVar

from escalation.models import Escalation
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_read import TaskFound

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.gate_measurement import GateMeasurement, GateSettler
from orchestrator.merge_lane.types import (
    DiskGuardOutcome,
    EscalationRecord,
    MergeRequest,
    PostMergePyrightResult,
)
from orchestrator.unblock_types import BlockClass
from orchestrator.verify import VerifyResult
from orchestrator.verify_cache.replay import CacheAccess

logger = logging.getLogger('orchestrator.merge_lane')

_T = TypeVar('_T')

Resolver = Callable[[], _T]


class VerifyPort(Protocol):
    """Everything the worker asks of verification.

    Each method takes what the module-level function behind it takes today
    (``run_scoped_verification``, ``_run_unscoped_typechecks``,
    ``_check_post_merge_pyright``, ``_check_post_merge_equivalence``,
    ``_ensure_verify_disk_space``, ``_run_cold_shadow_verify``,
    ``run_dry_run_unblock``), so the wiring is a rename, not a translation.
    """

    @property
    def verify_cache(self) -> CacheAccess | None:
        """The dispatcher's verify-result cache that a LOCAL merge gate through this port joins; None keeps every verify outside it."""
        ...

    async def run_scoped(
        self,
        worktree: Path,
        config: OrchestratorConfig,
        module_configs: list[ModuleConfig],
        task_files: list[str] | None = None,
        *,
        max_retries: int | None = None,
        is_merge_verify: bool = False,
        attempt_id: int | None = None,
        task_id: str | None = None,
        archive_root: Path | None = None,
        force_workspace: bool = False,
        role: Literal['merge', 'task'] = 'task',
        event_store: EventStore | None = None,
        verify_cache: CacheAccess | None = None,
    ) -> VerifyResult: ...

    async def run_unscoped_typechecks(
        self,
        worktree: Path,
        config: OrchestratorConfig,
        module_configs: list[ModuleConfig],
        *,
        block_on_timeout: bool,
        task_id: str | None = None,
        executed: VerifyResult | None = None,
    ) -> PostMergePyrightResult: ...

    async def check_post_merge_pyright(
        self,
        advanced_sha: str,
        git_ops: GitOps,
        config: OrchestratorConfig,
        module_configs: list[ModuleConfig],
        *,
        task_id: str | None = None,
    ) -> GateMeasurement[PostMergePyrightResult]: ...

    async def check_post_merge_equivalence(
        self,
        task_worktree: Path,
        advanced_sha: str,
        git_ops: GitOps,
        main_sha: str,
        *,
        settler: GateSettler,
        task_id: str | None = None,
        merged_tip: str | None = None,
        allow_worktree_head_fallback: bool = True,
    ) -> GateMeasurement[list[str]]: ...

    async def ensure_disk_space(
        self,
        git_ops: GitOps,
        merge_wt: Path,
        min_free_bytes: int,
        task_id: str,
        keep_worktrees: Collection[Path] | None = None,
    ) -> DiskGuardOutcome: ...

    async def cold_shadow(
        self,
        git_ops: GitOps,
        req: MergeRequest,
        merge_commit: str,
        event_store: EventStore | None,
    ) -> dict[str, str]: ...

    def dry_run_unblock(
        self,
        *,
        task_id: str,
        worktree: str,
        reason: str,
        detail: str,
        scheduler: Any,
        mcp: Any,
        config: Any,
        event_store: Any = None,
        usage_gate: Any = None,
        cost_store: Any = None,
        escalation_queue: Any = None,
        block_class: BlockClass | None = None,
    ) -> Coroutine[Any, Any, None]:
        """Build the investigation coroutine; the worker schedules it fire-and-forget."""
        ...


class ClockPort(Protocol):
    """The worker's clocks, its sleep, bounded wait and deadlines, and its merge-worktree progress probes.

    The progress probes (``newest_content_mtime``, ``verify_cpu_ticks``) are awaited on the
    lane's event loop, so an implementation must not block it: any host I/O they do runs off
    the loop thread.
    """

    def now(self) -> float: ...

    def monotonic(self) -> float: ...

    async def newest_content_mtime(self, root: Path) -> float | None: ...

    async def verify_cpu_ticks(self, root: Path) -> int | None: ...

    async def sleep(self, secs: float) -> None: ...

    async def wait_for_any(
        self, aws: Collection[asyncio.Future[Any]], timeout: float,
    ) -> set[asyncio.Future[Any]]:
        """Wait up to *timeout* for any of *aws* to finish; the DONE set, never a raise.

        A lane wait belongs on this port iff it sits in a REPEATING loop
        whose elapsed time is measured against this same clock -- that
        pairing is what makes the loop's budget reachable under an injected
        clock. A one-shot join or a race for an event edge does not qualify,
        however much it looks like this one to a grep.

        *aws* must be non-empty (``asyncio.wait`` rejects an empty set).
        Only the done half is returned because no caller uses the pending
        half.
        """
        ...

    def deadline(self, secs: float) -> asyncio.Timeout:
        """An ``async with`` deadline *secs* from now on this clock.

        Its OWN expiry surfaces as ``TimeoutError`` at the context's exit,
        as ``asyncio.timeout``'s does; a cancel from outside stays
        ``CancelledError``. ``SpeculativeMergeWorker._build_deep_chain``'s
        narrow ``except TimeoutError`` depends on exactly that split.
        """
        ...


class EscalationPort(Protocol):
    """Where the worker files an escalation of its own."""

    def file(self, record: EscalationRecord) -> str | None:
        """File *record*; returns the escalation id, or ``None`` when nothing was filed."""
        ...

    def has_open_l1(self, task_id: str, *, category: str) -> bool:
        """Whether a level-1 escalation of *category* is still pending under *task_id*."""
        ...


class TaskMetadataPort(Protocol):
    """Where the worker reads a task's metadata at decision time (task 4324)."""

    async def read(self, task_id: str, /) -> dict[str, Any]:
        """A task's metadata as the task store holds it; ``{}`` whenever it cannot be read."""
        ...


class MergeFinalizedSink(Protocol):
    """Who hears how every request this lane merges settled (task 5388): the shadow coordinator.

    The payload is ``{'task_id': ..., **TerminalOutcomeRecord.merge_finalized_data(...)}``
    (``merge_lane/intake.py::notify_merge_finalized``). It is called from the
    request future's done-callback, so an implementation never raises and never blocks.
    """

    def notify_merge_finalized(self, payload: Mapping[str, Any]) -> None: ...


class _NullFinalizedSink:
    def notify_merge_finalized(self, payload: Mapping[str, Any]) -> None:
        """Hear nothing: the lane of a process that runs no shadow evaluation."""


NULL_FINALIZED_SINK: MergeFinalizedSink = _NullFinalizedSink()


class UnawaitedLandingKind(enum.StrEnum):
    """How a single request no workflow awaits reached main (task 13019)."""

    LANDED = 'landed'
    """The request settled ``done``: this lane advanced main to ``merge_sha``."""
    ALREADY_ON_MAIN = 'already_on_main'
    """The request settled ``already_merged``: its work was found on main, and
    this lane merged nothing, so it names no commit."""


@dataclasses.dataclass(frozen=True)
class UnawaitedLanding:
    """One single request that reached main with no workflow awaiting its result."""

    task_id: str
    request_id: str
    branch: str
    """The full branch name, e.g. ``'task/4778'``."""
    kind: UnawaitedLandingKind
    merge_sha: str | None
    """The commit main advanced to; set exactly when *kind* is ``LANDED``."""

    def __post_init__(self) -> None:
        if (self.kind is UnawaitedLandingKind.LANDED) != (self.merge_sha is not None):
            raise ValueError(
                f'an UnawaitedLanding names a merge_sha exactly when it LANDED; got '
                f'kind={self.kind.value!r} with merge_sha={self.merge_sha!r}',
            )


class UnawaitedLandingSink(Protocol):
    """Who hears that a single request no workflow awaits reached main (task 13019):
    the harness's carrier-landing closer, which marks a parked carrier done.

    Called from the request future's done-callback
    (``merge_lane/intake_buffers.py::_tell_unawaited_landing``), so an
    implementation never raises and never blocks.
    """

    def note_unawaited_landing(self, landing: UnawaitedLanding) -> None: ...


class _NullUnawaitedLandingSink:
    def note_unawaited_landing(self, landing: UnawaitedLanding) -> None:
        """Hear nothing: the lane of a process with no task rows to settle."""


NULL_UNAWAITED_LANDING_SINK: UnawaitedLandingSink = _NullUnawaitedLandingSink()


class ContainmentPredicate(Protocol):
    """Whether every commit of *head* is already in *upstream* by patch-id.

    False whenever that cannot be established, so a guard that skips only on
    True fails open into a merge. Production implementation:
    ``orchestrator/src/orchestrator/merge_lane/landing_evidence.py::patch_content_contained``.
    """

    async def __call__(self, head: str, upstream: str, git_ops: GitOps, /) -> bool: ...


class FreeSpaceProbe(Protocol):
    """Bytes free to a non-root writer on the volume holding *path*.

    ``OSError`` when the volume cannot be read, which makes the pre-verify disk
    guard fail open. Production implementation:
    ``orchestrator/src/orchestrator/host_disk.py::volume_free_bytes``.
    """

    def __call__(self, path: Path, /) -> int: ...


@dataclasses.dataclass(frozen=True)
class ProductionVerifier:
    """``VerifyPort`` as the running orchestrator wires it.

    Every method resolves its function and forwards the call exactly as
    received -- positional arguments positionally, keywords by keyword -- so
    the function sees the same call it saw before the port existed. There are
    two additions. ``cold_shadow`` adds ``verifier=self``: the cold leg verifies
    through the port it was asked through, whichever instance that is.
    ``ensure_disk_space`` adds ``free_space_probe=self.free_space_probe``: the
    guard reads the host's free space through this port's probe. The probe is
    held directly rather than resolved, because nothing patches it by name.
    ``verify_cache`` is held for the callers that opt into it and is never
    injected into a forwarded call.
    """

    scoped: Resolver[Callable[..., Awaitable[VerifyResult]]]
    unscoped: Resolver[Callable[..., Awaitable[PostMergePyrightResult]]]
    post_merge_pyright: Resolver[Callable[..., Awaitable[GateMeasurement[PostMergePyrightResult]]]]
    post_merge_equivalence: Resolver[Callable[..., Awaitable[GateMeasurement[list[str]]]]]
    disk_guard: Resolver[Callable[..., Awaitable[str | None]]]
    cold_shadow_verify: Resolver[Callable[..., Awaitable[dict[str, str]]]]
    dry_run: Resolver[Callable[..., Coroutine[Any, Any, None]]]
    free_space_probe: FreeSpaceProbe
    verify_cache: CacheAccess | None = None

    def joined_to(self, access: CacheAccess | None) -> ProductionVerifier:
        return dataclasses.replace(self, verify_cache=access)

    async def run_scoped(self, *args: Any, **options: Any) -> VerifyResult:
        return await self.scoped()(*args, **options)

    async def run_unscoped_typechecks(self, *args: Any, **options: Any) -> PostMergePyrightResult:
        return await self.unscoped()(*args, **options)

    async def check_post_merge_pyright(
        self, *args: Any, **options: Any,
    ) -> GateMeasurement[PostMergePyrightResult]:
        return await self.post_merge_pyright()(*args, **options)

    async def check_post_merge_equivalence(
        self, *args: Any, **options: Any,
    ) -> GateMeasurement[list[str]]:
        return await self.post_merge_equivalence()(*args, **options)

    async def ensure_disk_space(self, *args: Any, **options: Any) -> DiskGuardOutcome:
        return DiskGuardOutcome(reason=await self.disk_guard()(
            *args, free_space_probe=self.free_space_probe, **options,
        ))

    async def cold_shadow(self, *args: Any, **options: Any) -> dict[str, str]:
        return await self.cold_shadow_verify()(*args, verifier=self, **options)

    def dry_run_unblock(self, **investigation: Any) -> Coroutine[Any, Any, None]:
        return self.dry_run()(**investigation)


@dataclasses.dataclass(frozen=True)
class ProductionClock:
    """``ClockPort`` on the real clocks.

    ``content_mtime`` and ``cpu_ticks`` resolve ``liveness.newest_content_mtime`` and
    ``liveness.verify_tree_cpu_ticks`` as the verify resolvers do, for the same reason;
    both are blocking host I/O (a ``/proc`` walk, a worktree walk), so they run off the loop thread.
    """

    content_mtime: Resolver[Callable[[Path], float | None]]
    cpu_ticks: Resolver[Callable[[Path], int | None]]

    def now(self) -> float:
        return time.time()

    def monotonic(self) -> float:
        return time.monotonic()

    async def newest_content_mtime(self, root: Path) -> float | None:
        return await asyncio.to_thread(self.content_mtime(), root)

    async def verify_cpu_ticks(self, root: Path) -> int | None:
        return await asyncio.to_thread(self.cpu_ticks(), root)

    async def sleep(self, secs: float) -> None:
        await asyncio.sleep(secs)

    async def wait_for_any(
        self, aws: Collection[asyncio.Future[Any]], timeout: float,
    ) -> set[asyncio.Future[Any]]:
        done, _ = await asyncio.wait(aws, timeout=timeout)
        return done

    def deadline(self, secs: float) -> asyncio.Timeout:
        return asyncio.timeout(secs)


@dataclasses.dataclass(frozen=True)
class ProductionEscalations:
    """``EscalationPort`` on the orchestrator's escalation queue.

    The queue mints the id and receives the ``Escalation``.
    """

    queue: Any

    def file(self, record: EscalationRecord) -> str:
        escalation = Escalation(
            id=self.queue.make_id(record.task_id),
            task_id=record.task_id,
            agent_role=record.agent_role,
            severity=record.severity,
            level=record.level,
            category=record.category,
            summary=record.summary,
            detail=record.detail,
            suggested_action=record.suggested_action,
        )
        self.queue.submit(escalation)
        return escalation.id

    def has_open_l1(self, task_id: str, *, category: str) -> bool:
        return self.queue.has_open_l1(task_id, category=category)


class DiscardingEscalations:
    """``EscalationPort`` for a worker wired without an escalation queue.

    Nothing is filed, which is what such a worker did before the port
    existed.
    """

    def file(self, record: EscalationRecord) -> None:
        return None

    def has_open_l1(self, task_id: str, *, category: str) -> bool:
        return False


def escalation_port(queue: Any) -> EscalationPort:
    """The sink for a worker constructed with *queue*, which may be ``None``."""
    return DiscardingEscalations() if queue is None else ProductionEscalations(queue)


@dataclasses.dataclass(frozen=True)
class SchedulerTaskMetadata:
    """``TaskMetadataPort`` on the harness scheduler's ``read_task``.

    Fails open to ``{}`` exactly as
    ``escalation/src/escalation/git_authority.py::task_metadata`` does, so a
    task-store fault reads as "no metadata" and never as a confident answer.
    """

    scheduler: Any

    async def read(self, task_id: str, /) -> dict[str, Any]:
        try:
            read = await self.scheduler.read_task(task_id)
        except Exception as exc:
            logger.warning('task metadata read for %s raised %s: %s', task_id, type(exc).__name__, exc)
            return {}
        if not isinstance(read, TaskFound):
            return {}
        return coerce_task_metadata(read.task.get('metadata')) or {}


class NoTaskMetadata:
    """``TaskMetadataPort`` for a worker wired without a scheduler: every task reads ``{}``."""

    async def read(self, task_id: str, /) -> dict[str, Any]:
        return {}


def task_metadata_port(scheduler: Any) -> TaskMetadataPort:
    """The metadata reader for a worker constructed with *scheduler*, which may be ``None``."""
    return NoTaskMetadata() if scheduler is None else SchedulerTaskMetadata(scheduler)
