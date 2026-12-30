"""C5's shared half: what a cgroup placement hands one agent spawn, and the reading it returns after the attempt.

PRD ``plans/per-consumer-resource-recording-prd.md`` C5 and D9. A placement
chooses WHERE one attempt runs (:class:`SpawnPlacement`); the shared runner
(``shared/src/shared/claude_runner.py::run_cli_subprocess``) owns HOW the
spawned process joins that cgroup. After the attempt the placement reads the
child cgroup back as an :class:`AttemptResources` record, whose field names
are the runs.db ``invocations`` columns :data:`RESOURCE_COLUMNS` declares.

Absence never reads as zero (INV-11): a file the child does not expose reads
``None``, and a child nobody joined (no CPU usage) reads ``unavailable``.

Imports only the stdlib, ``shared.cgroup_stats`` and ``shared.secret_env``
(whose names a placement may not set); nothing from the orchestrator, which implements :class:`CgroupPlacement` and injects it. A
direct-import submodule, not re-exported from ``shared/__init__.py``.
"""

from __future__ import annotations

import dataclasses
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Protocol, Self

from shared.cgroup_stats import (
    CPU_STAT,
    MEMORY_PEAK,
    SWAP_PEAK,
    CgroupReading,
    PressureResource,
    Unreadable,
    read_cgroup,
)
from shared.secret_env import AGENT_ENDPOINT_VARS, is_secret_env_name

__all__ = [
    'RESOURCE_COLUMNS',
    'AttemptResources',
    'CgroupCapture',
    'CgroupPlacement',
    'SpawnPlacement',
    'read_attempt_resources',
    'resource_column_values',
]


class CgroupCapture(StrEnum):
    """When an attempt's child cgroup was read, or why it could not be."""

    EXIT = 'exit'
    LINGERING = 'lingering'
    UNAVAILABLE = 'unavailable'


_MEASURED = frozenset({CgroupCapture.EXIT, CgroupCapture.LINGERING})


@dataclass(frozen=True)
class AttemptResources:
    """One attempt's C5 reading; each field name is its ``invocations`` column."""

    cgroup_capture: CgroupCapture
    cgroup_capture_reason: str
    cpu_usec: int | None = None
    memory_peak_bytes: int | None = None
    swap_peak_bytes: int | None = None
    cpu_stall_some_usec: int | None = None
    memory_stall_some_usec: int | None = None
    memory_stall_full_usec: int | None = None
    io_stall_some_usec: int | None = None

    def __post_init__(self) -> None:
        _check_resources(self)

    @classmethod
    def unavailable(cls, reason: str) -> Self:
        """The measurement-free record for an attempt that could not be read."""
        return cls(cgroup_capture=CgroupCapture.UNAVAILABLE, cgroup_capture_reason=reason)


_MEASUREMENT_FIELDS = tuple(f.name for f in dataclasses.fields(AttemptResources))[2:]


def _check_resources(record: AttemptResources) -> None:
    """The one invariant check, run at construction and again at use."""
    capture = record.cgroup_capture
    if not isinstance(capture, CgroupCapture):
        raise ValueError(f'cgroup_capture must be a CgroupCapture, got {capture!r}')
    reason = record.cgroup_capture_reason
    if not isinstance(reason, str) or not reason:
        raise ValueError(f'cgroup_capture_reason must be a non-empty str, got {reason!r}')
    for name in _MEASUREMENT_FIELDS:
        value = getattr(record, name)
        if value is None:
            continue
        if type(value) is not int or value < 0:
            raise ValueError(f'{name} must be a non-negative int or None, got {value!r}')
        if capture is CgroupCapture.UNAVAILABLE:
            raise ValueError(f'an unavailable record carries no measurement, but {name}={value!r}')
    if capture in _MEASURED and (record.cpu_usec is None or record.cpu_usec < 1):
        raise ValueError(
            f'a {capture.value} record needs cpu_usec >= 1 (a child nobody joined '
            f'is not zero use), got cpu_usec={record.cpu_usec!r}'
        )


# Identity the caller sets per attempt and a placement must never override:
# the per-task config dir and the endpoint selection.
_RESERVED_ENV_NAMES = frozenset({'CLAUDE_CONFIG_DIR'}) | AGENT_ENDPOINT_VARS


def _check_env(env: Mapping[str, str]) -> Mapping[str, str]:
    for key, value in env.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ValueError(f'env must map str to str, got {key!r}: {value!r}')
        if is_secret_env_name(key) or key in _RESERVED_ENV_NAMES:
            raise ValueError(
                f'env may not set {key!r}: a placement never sets a secret, '
                'the account token, the config dir or the endpoint'
            )
    return MappingProxyType(dict(env))


@dataclass(frozen=True)
class SpawnPlacement:
    """Where one attempt goes: its child cgroup, and env the spawn merges in.

    The spawn merges *env* last, over the caller's env, so construction
    refuses every secret-named variable (``shared.secret_env``), the
    per-task ``CLAUDE_CONFIG_DIR`` and the endpoint variables: a placement
    can add env, never a credential or the attempt's identity. *env* is
    left out of the hash (a read-only mapping is unhashable), so equal
    placements still hash equal.
    """

    cgroup_dir: Path
    env: Mapping[str, str] = field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        if not Path(self.cgroup_dir).is_absolute():
            raise ValueError(f'cgroup_dir must be absolute, got {self.cgroup_dir!r}')
        object.__setattr__(self, 'cgroup_dir', Path(self.cgroup_dir))
        object.__setattr__(self, 'env', _check_env(self.env))


class CgroupPlacement(Protocol):
    """Puts each spawned attempt in its own child cgroup and reads it back.

    The runner calls both methods from a worker thread, never the event loop.
    It calls ``after_attempt`` exactly once for every successful
    ``before_spawn``, on every exit path (normal exit, timeouts, cancellation,
    a failed spawn), and turns a raise from either into an ``unavailable``
    reading: a placement never stops a spawn. Making one child per
    ``before_spawn`` call is the placement's job.
    """

    def before_spawn(self) -> SpawnPlacement:
        """Create this attempt's child cgroup and name it."""
        ...

    def after_attempt(self, placed: SpawnPlacement) -> AttemptResources:
        """Read *placed*'s child once the attempt's process group is gone."""
        ...


_PRESSURE_FILES = frozenset(resource.file_name for resource in PressureResource)
# Only these are read, so memory.stat (whose read flushes stats) is never opened.
_NEEDED_FILES = frozenset({CPU_STAT, MEMORY_PEAK, SWAP_PEAK}) | _PRESSURE_FILES


def _record_from(
    reading: CgroupReading, directory: Path, capture: CgroupCapture
) -> AttemptResources:
    usage = None if reading.cpu_stat is None else reading.cpu_stat.get('usage_usec')
    if usage is None:
        return AttemptResources.unavailable(f'no usage_usec in {directory / CPU_STAT}')
    if usage == 0:
        return AttemptResources.unavailable(
            f'usage_usec is 0 in {directory}: no process ran in the child '
            '(the agent never joined)'
        )
    pressure = reading.pressure
    cpu = pressure.get(PressureResource.CPU)
    memory = pressure.get(PressureResource.MEMORY)
    io = pressure.get(PressureResource.IO)
    return AttemptResources(
        cgroup_capture=capture,
        cgroup_capture_reason=f'read {directory} at {capture.value}',
        cpu_usec=usage,
        memory_peak_bytes=reading.memory_peak,
        swap_peak_bytes=reading.swap_peak,
        cpu_stall_some_usec=None if cpu is None else cpu.some_usec,
        memory_stall_some_usec=None if memory is None else memory.some_usec,
        memory_stall_full_usec=None if memory is None else memory.full_usec,
        io_stall_some_usec=None if io is None else io.some_usec,
    )


def read_attempt_resources(
    directory: str | Path, *, capture: CgroupCapture
) -> AttemptResources:
    """Read one attempt's child cgroup as a C5 record; never raises on a bad read."""
    directory = Path(directory)
    try:
        present = _NEEDED_FILES.intersection(os.listdir(directory))
    except OSError as exc:
        return AttemptResources.unavailable(
            f'cannot list {directory}: {type(exc).__name__}: {exc}'
        )
    reading = read_cgroup(directory, present=present)
    if isinstance(reading, Unreadable):
        return AttemptResources.unavailable(
            f'{directory / reading.file} unreadable: {reading.reason}'
        )
    return _record_from(reading, directory, capture)


#: The nine C5 ``invocations`` columns, in table order, with their ADD COLUMN tails.
RESOURCE_COLUMNS: tuple[tuple[str, str], ...] = tuple(
    (f.name, 'TEXT' if f.name.startswith('cgroup_capture') else 'INTEGER')
    for f in dataclasses.fields(AttemptResources)
)


def resource_column_values(resources: AttemptResources | None) -> tuple[object, ...]:
    """The row values for :data:`RESOURCE_COLUMNS`; ``None`` is nine NULLs."""
    if resources is None:
        return (None,) * len(RESOURCE_COLUMNS)
    if not isinstance(resources, AttemptResources):
        raise TypeError(f'resources must be an AttemptResources or None, got {resources!r}')
    _check_resources(resources)
    values = tuple(getattr(resources, name) for name, _ in RESOURCE_COLUMNS)
    return (str(resources.cgroup_capture.value), *values[1:])
