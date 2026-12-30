"""Per-attempt agent cgroups: the daemon's one owner of them inside its service, and a remote worker's.

PRD plans/per-consumer-resource-recording-prd.md D9, D10 and C5; the contract
is docs/cgroup-slice-topology.md §Agent cgroups.
"""

from __future__ import annotations

import asyncio
import fcntl
import logging
import os
import re
import secrets
import threading
import time
import weakref
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, TypedDict

from shared.cgroup_placement import (
    AttemptResources,
    CgroupCapture,
    CgroupPlacement,
    SpawnPlacement,
    read_attempt_resources,
)
from shared.cgroup_slice import AGENT_CHILD_PREFIX, DAEMON_SUBGROUP, project_slice_name
from shared.cgroup_stats import parse_keyed_counters

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

logger = logging.getLogger(__name__)

CGROUP_FS = Path('/sys/fs/cgroup')

_CONTROLLERS = 'cgroup.controllers'
_EVENTS = 'cgroup.events'
_SUBTREE_CONTROL = 'cgroup.subtree_control'
_SERVICE_PREFIX = 'orchestrator-'
_SERVICE_SUFFIX = '.service'
_ENABLE_MEMORY = '+memory'


@dataclass(frozen=True)
class SplitService:
    """The service whose children may now each hold one agent attempt."""

    service_dir: Path


@dataclass(frozen=True)
class SplitRefusal:
    """Why the service was not split; its agents stay in daemon/."""

    reason: str

    def __post_init__(self) -> None:
        if not self.reason:
            raise ValueError('a split refusal needs a reason')


class _Refused(Exception):
    pass


def prepare_service_split(
    project_id: str, own_cgroup_path: str, *, cgroup_root: Path = CGROUP_FS
) -> SplitService | SplitRefusal:
    """Enable the memory controller, and only it, for the children of the daemon's service; never raises."""
    try:
        return SplitService(_split(_project_service_of(project_id, own_cgroup_path), cgroup_root))
    except _Refused as refused:
        return SplitRefusal(str(refused))


def _split(unit: PurePosixPath, cgroup_root: Path) -> Path:
    """Let *unit*'s children each be measured; returns its directory."""
    unit_dir = cgroup_root / unit.relative_to('/')
    _require_memory_controller(unit_dir)
    _enable_memory(unit_dir / _SUBTREE_CONTROL)
    return unit_dir


def _project_service_of(project_id: str, own_cgroup_path: str) -> PurePosixPath:
    try:
        slice_name = project_slice_name(project_id)
    except ValueError as exc:
        raise _Refused(str(exc)) from exc
    service = _delegating_unit_of(own_cgroup_path)
    is_the_projects = (
        service.name.startswith(_SERVICE_PREFIX)
        and service.name.endswith(_SERVICE_SUFFIX)
        and service.parent.name == slice_name
    )
    if not is_the_projects:
        raise _Refused(
            f'own cgroup {own_cgroup_path!r} is not '
            f'{slice_name}/{_SERVICE_PREFIX}*{_SERVICE_SUFFIX}/{DAEMON_SUBGROUP}'
        )
    return service


def _delegating_unit_of(own_cgroup_path: str) -> PurePosixPath:
    """The unit that keeps this process in its ``daemon`` subgroup, which is how a unit delegates its children."""
    own = PurePosixPath(own_cgroup_path)
    if not own.is_absolute() or own.name != DAEMON_SUBGROUP:
        raise _Refused(f'own cgroup {own_cgroup_path!r} is not the {DAEMON_SUBGROUP} subgroup of a unit')
    return own.parent


def _require_memory_controller(service_dir: Path) -> None:
    controllers = service_dir / _CONTROLLERS
    try:
        offered = controllers.read_text().split()
    except OSError as exc:
        raise _Refused(f'cannot read {controllers}: {type(exc).__name__}: {exc}') from exc
    if 'memory' not in offered:
        raise _Refused(f'{controllers} offers no memory controller: {offered!r}')
    if not os.access(service_dir / _SUBTREE_CONTROL, os.W_OK):
        raise _Refused(f'{service_dir / _SUBTREE_CONTROL} is not writable by this process')


def _enable_memory(subtree_control: Path) -> None:
    try:
        subtree_control.write_text(_ENABLE_MEMORY)
    except OSError as exc:
        raise _Refused(
            f'writing {_ENABLE_MEMORY} to {subtree_control} failed: {type(exc).__name__}: {exc}'
        ) from exc


def _claim_service(service_dir: Path) -> int:
    """Lock *service_dir* for this manager alone, so no second manager sweeps its children; returns the lock's fd."""
    try:
        fd = os.open(service_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except OSError as exc:
        raise _Refused(f'cannot open {service_dir} to claim it: {type(exc).__name__}: {exc}') from exc
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        os.close(fd)
        raise _Refused(f'another manager already owns the agent cgroups of {service_dir}') from exc
    except OSError as exc:
        os.close(fd)
        raise _Refused(f'cannot lock {service_dir}: {type(exc).__name__}: {exc}') from exc
    return fd


class PlacementKwargs(TypedDict, total=False):
    """``placement=`` only when there is one, so a spawn seam's fixed-signature fakes stay valid."""

    placement: CgroupPlacement


def placement_kwargs(placement: CgroupPlacement | None) -> PlacementKwargs:
    return {} if placement is None else {'placement': placement}


class AgentCgroupUnavailable(Exception):
    """An attempt could not be given its own cgroup; the shared runner records it as unavailable."""


_NAME_PART_LIMIT = 64
_OUTSIDE_NAME_ALPHABET = re.compile('[^a-z0-9]+')


def _name_part(raw: str) -> str:
    return _OUTSIDE_NAME_ALPHABET.sub('-', raw.lower()).strip('-')[:_NAME_PART_LIMIT].rstrip('-')


def agent_child_name(task_id: str, role: str, attempt: int, short_id: str) -> str:
    """``agent-<task>-<role>-<attempt>-<id>``, each part in [a-z0-9-], an empty part left out."""
    parts = (_name_part(str(part)) for part in (task_id, role, attempt, short_id))
    return AGENT_CHILD_PREFIX + '-'.join(part for part in parts if part)


@dataclass(frozen=True)
class SweepOutcome:
    removed: int
    lingering: int
    failed: int


class _LiveChildren:
    """Children between their creation and the end of their reading: the sweep never touches them."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._paths: set[Path] = set()

    def admit(self, child: Path) -> None:
        with self._lock:
            self._paths.add(child)

    def release(self, child: Path) -> None:
        with self._lock:
            self._paths.discard(child)

    def not_live(self, children: Iterable[Path]) -> list[Path]:
        with self._lock:
            return [child for child in children if child not in self._paths]


def _kernel_reports_empty(child: Path) -> bool:
    """True only when the child's ``cgroup.events`` reads ``populated 0``; unreadable is not empty."""
    try:
        events = parse_keyed_counters((child / _EVENTS).read_text())
    except (OSError, ValueError):
        return False
    return events.get('populated') == 0


#: How long an attempt's child may take to report ``populated 0`` after the runner
#: returns: tool servers the CLI signalled as it exited can still be exiting.
EXIT_SETTLE_SECS = 1.0
_SETTLE_POLL_SECS = 0.02


def _settles_empty(child: Path, settle_secs: float) -> bool:
    """Wait at most *settle_secs* for the kernel to report *child* empty; never signals a process."""
    deadline = time.monotonic() + settle_secs
    while not _kernel_reports_empty(child):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(_SETTLE_POLL_SECS, remaining))
    return True


def _removed(remove_child: Callable[[Path], None], child: Path) -> bool:
    try:
        remove_child(child)
    except OSError as exc:
        logger.warning('agent cgroups: could not remove %s, left for the sweep: %s', child, exc)
        return False
    return True


class AgentChildPlacement:
    """One invoke call's placement: each spawn gets its own ``agent-*`` child of the service."""

    def __init__(
        self,
        service_dir: Path,
        live: _LiveChildren,
        remove_child: Callable[[Path], None],
        *,
        task_id: str,
        role: str,
        exit_settle_secs: float,
    ) -> None:
        self._service_dir = service_dir
        self._live = live
        self._remove_child = remove_child
        self._task_id = task_id
        self._role = role
        self._exit_settle_secs = exit_settle_secs
        self._attempt = 0

    def before_spawn(self) -> SpawnPlacement:
        self._attempt += 1
        name = agent_child_name(self._task_id, self._role, self._attempt, secrets.token_hex(4))
        child = self._service_dir / name
        self._live.admit(child)
        try:
            child.mkdir()
        except OSError as exc:
            self._live.release(child)
            raise AgentCgroupUnavailable(
                f'cannot make agent cgroup {child}: {type(exc).__name__}: {exc}'
            ) from exc
        return SpawnPlacement(cgroup_dir=child)

    def after_attempt(self, placed: SpawnPlacement) -> AttemptResources:
        child = placed.cgroup_dir
        try:
            empty = _settles_empty(child, self._exit_settle_secs)
            capture = CgroupCapture.EXIT if empty else CgroupCapture.LINGERING
            reading = read_attempt_resources(child, capture=capture)
            if empty:
                _removed(self._remove_child, child)
            return reading
        finally:
            self._live.release(child)


class _RefusedPlacement:
    """The placement of a service whose split was refused: every spawn reports the refusal."""

    def __init__(self, reason: str) -> None:
        self._reason = reason

    def before_spawn(self) -> SpawnPlacement:
        raise AgentCgroupUnavailable(f'agent cgroup split refused at startup: {self._reason}')

    def after_attempt(self, placed: SpawnPlacement) -> AttemptResources:
        raise AgentCgroupUnavailable(f'a refused split placed no attempt, yet {placed.cgroup_dir} was read')


def worker_placement(
    own_cgroup_path: str,
    *,
    task_id: str,
    role: str,
    cgroup_root: Path = CGROUP_FS,
    remove_child: Callable[[Path], None] = os.rmdir,
    exit_settle_secs: float = EXIT_SETTLE_SECS,
) -> CgroupPlacement:
    """Measure one remote attempt in a child of the worker's own delegated unit, whatever the unit is called.

    A worker that has no such unit gets a placement that names the reason at
    every spawn, so its attempt is recorded as unavailable, never as unmeasured
    without a word.
    """
    try:
        unit_dir = _split(_delegating_unit_of(own_cgroup_path), cgroup_root)
    except _Refused as refused:
        return _RefusedPlacement(str(refused))
    return AgentChildPlacement(
        unit_dir, _LiveChildren(), remove_child, task_id=task_id, role=role, exit_settle_secs=exit_settle_secs,
    )


class AgentCgroups:
    """Splits the daemon's service at startup, places each agent spawn, and sweeps the empty children."""

    def __init__(
        self,
        config: OrchestratorConfig,
        *,
        cgroup_root: Path = CGROUP_FS,
        remove_child: Callable[[Path], None] = os.rmdir,
        exit_settle_secs: float = EXIT_SETTLE_SECS,
    ) -> None:
        self._config = config
        self._cgroup_root = cgroup_root
        self._remove_child = remove_child
        self._exit_settle_secs = exit_settle_secs
        self._split: SplitService | SplitRefusal | None = None
        self._live = _LiveChildren()

    def prepare(self, project_id: str, own_cgroup_path: str) -> SplitService | SplitRefusal:
        """Split and claim the service, then sweep it; once per manager, synchronous, never raises."""
        split = prepare_service_split(project_id, own_cgroup_path, cgroup_root=self._cgroup_root)
        if isinstance(split, SplitService):
            split = self._claimed(split)
        self._split = split
        if isinstance(split, SplitRefusal):
            logger.warning(
                'agent cgroups: service not split, agents stay in %s: %s', own_cgroup_path, split.reason
            )
            return split
        logger.info('agent cgroups: enabled +memory for the children of %s', split.service_dir)
        self.sweep()
        return split

    def _claimed(self, split: SplitService) -> SplitService | SplitRefusal:
        try:
            fd = _claim_service(split.service_dir)
        except _Refused as refused:
            return SplitRefusal(str(refused))
        weakref.finalize(self, os.close, fd)
        return split

    def placement_for(self, *, task_id: str, role: str) -> CgroupPlacement | None:
        """The placement for one invoke call, or None when no placement is attempted."""
        split = self._split
        if split is None or not self._placing():
            return None
        if isinstance(split, SplitRefusal):
            return _RefusedPlacement(split.reason)
        return AgentChildPlacement(
            split.service_dir, self._live, self._remove_child,
            task_id=task_id, role=role, exit_settle_secs=self._exit_settle_secs,
        )

    def _placing(self) -> bool:
        return self._config.agent_cgroups.enabled and not self._config.cpu_governance.exec_path

    def sweep(self) -> SweepOutcome | None:
        """Remove every agent child the kernel reports empty and no attempt still holds; never kills."""
        split = self._split
        if not isinstance(split, SplitService):
            return None
        removed = lingering = failed = 0
        for child in self._live.not_live(self._agent_children(split.service_dir)):
            if not _kernel_reports_empty(child):
                lingering += 1
            elif _removed(self._remove_child, child):
                removed += 1
            else:
                failed += 1
        outcome = SweepOutcome(removed=removed, lingering=lingering, failed=failed)
        if removed or lingering or failed:
            logger.info('agent cgroups: swept %s: %s', split.service_dir, outcome)
        return outcome

    async def sweep_pass(self) -> None:
        await asyncio.to_thread(self.sweep)

    @staticmethod
    def _agent_children(service_dir: Path) -> list[Path]:
        try:
            entries = list(service_dir.iterdir())
        except OSError as exc:
            logger.warning('agent cgroups: cannot list %s for the sweep: %s', service_dir, exc)
            return []
        return [entry for entry in entries if entry.name.startswith(AGENT_CHILD_PREFIX) and entry.is_dir()]
