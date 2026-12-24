"""The daemon's one owner of per-attempt agent cgroups inside its service.

PRD plans/per-consumer-resource-recording-prd.md D9, D10 and C5; the contract
is docs/cgroup-slice-topology.md §Agent cgroups.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from shared.cgroup_slice import DAEMON_SUBGROUP, project_slice_name

CGROUP_FS = Path('/sys/fs/cgroup')

_CONTROLLERS = 'cgroup.controllers'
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
        service = _project_service_of(project_id, own_cgroup_path)
        service_dir = cgroup_root / service.relative_to('/')
        _require_memory_controller(service_dir)
        _enable_memory(service_dir / _SUBTREE_CONTROL)
    except _Refused as refused:
        return SplitRefusal(str(refused))
    return SplitService(service_dir)


def _project_service_of(project_id: str, own_cgroup_path: str) -> PurePosixPath:
    try:
        slice_name = project_slice_name(project_id)
    except ValueError as exc:
        raise _Refused(str(exc)) from exc
    own = PurePosixPath(own_cgroup_path)
    service = own.parent
    shaped = (
        own.is_absolute()
        and own.name == DAEMON_SUBGROUP
        and service.name.startswith(_SERVICE_PREFIX)
        and service.name.endswith(_SERVICE_SUFFIX)
        and service.parent.name == slice_name
    )
    if not shaped:
        raise _Refused(
            f'own cgroup {own_cgroup_path!r} is not '
            f'{slice_name}/{_SERVICE_PREFIX}*{_SERVICE_SUFFIX}/{DAEMON_SUBGROUP}'
        )
    return service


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
