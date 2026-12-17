"""The ``build_cache`` facts of a verify: what reify's canonical build primitive
reported about the compiler cache its build used.

plans/canonical-build-path-shared-cache-prd.md defines the event (C6), its fold
onto the verify result (C9) and the healthy / degraded / neutral classification
the observer and alarm route on (C10). This module is the orchestrator's one
home of all three, and of the value's wire codec. It is a leaf: it imports
nothing from ``orchestrator``.

The event boundary (:func:`from_event`) and the wire boundary
(:func:`build_cache_from_wire`) share one field-validation path, so both accept
the same shapes. A record whose mode, backend, policy or reason is outside C6's
vocabulary is rejected; a counter or seconds value that is null, a bool or not a
number adds 0 (reify's event writer encodes a bad integer as JSON null).
"""

from __future__ import annotations

import dataclasses
import enum
import logging
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TypeVar

logger = logging.getLogger(__name__)


class BuildMode(enum.StrEnum):
    CANON = 'canon'
    REAL_PATH = 'real_path'


class CacheBackend(enum.StrEnum):
    SHARED = 'shared'
    LOCAL_FALLBACK = 'local_fallback'
    NONE = 'none'


class CachePolicy(enum.StrEnum):
    SHARED = 'shared'
    MIXED = 'mixed'
    INCREMENTAL = 'incremental'


class CacheReason(enum.StrEnum):
    NONE = ''
    STORE_UNREACHABLE = 'store_unreachable'
    STORE_LOST = 'store_lost'
    STORE_NOT_CONFIGURED = 'store_not_configured'
    READ_ONLY_SERVER = 'read_only_server'
    LEGACY_BUILD_DIR = 'legacy_build_dir'
    CANON_UNAVAILABLE = 'canon_unavailable'


class CacheHealth(enum.StrEnum):
    HEALTHY = 'healthy'
    DEGRADED = 'degraded'
    NEUTRAL = 'neutral'


# The worst-of ranking of C9's fold, worst first. Backend NONE ranks above
# SHARED so a folded real_path stays paired with none, never a misleading shared.
_MODE_WORST_FIRST: tuple[BuildMode, ...] = (BuildMode.REAL_PATH, BuildMode.CANON)
_BACKEND_WORST_FIRST: tuple[CacheBackend, ...] = (
    CacheBackend.LOCAL_FALLBACK, CacheBackend.NONE, CacheBackend.SHARED,
)

_COUNTERS = ('hits', 'misses', 'write_errors', 'uncached_machine_flags', 'detached_server')
_SECONDS = ('wall_secs', 'cpu_secs')


@dataclass(frozen=True)
class BuildCacheFacts:
    """One verify's build-cache facts: C9's fields plus the executing host's
    ``build_canon.expect_canon`` at the run."""

    mode: BuildMode
    backend: CacheBackend
    policy: CachePolicy
    reason: CacheReason
    hits: int
    misses: int
    write_errors: int
    uncached_machine_flags: int
    detached_server: int
    wall_secs: float
    cpu_secs: float
    expect_canon: bool = False

    def health(self) -> CacheHealth:
        """C10's classification. Write errors never count: concurrent writes of
        one key are normal under a canonical path (C6)."""
        if self.backend is CacheBackend.LOCAL_FALLBACK or self.reason is CacheReason.READ_ONLY_SERVER:
            return CacheHealth.DEGRADED
        if self.mode is BuildMode.REAL_PATH:
            return CacheHealth.DEGRADED if self.expect_canon else CacheHealth.NEUTRAL
        cache_used = self.backend is CacheBackend.SHARED
        no_cache_expected = self.backend is CacheBackend.NONE and self.policy is CachePolicy.INCREMENTAL
        if self.reason is CacheReason.NONE and (cache_used or no_cache_expected):
            return CacheHealth.HEALTHY
        return CacheHealth.NEUTRAL

    def to_wire(self) -> dict[str, object]:
        """JSON-native form: the observation row's and the verify result's wire value."""
        return {
            'mode': self.mode.value,
            'backend': self.backend.value,
            'policy': self.policy.value,
            'reason': self.reason.value,
            **{name: getattr(self, name) for name in (*_COUNTERS, *_SECONDS)},
            'expect_canon': self.expect_canon,
        }


_Label = TypeVar('_Label', bound=enum.StrEnum)


def _label(record: Mapping[str, object], key: str, kind: type[_Label]) -> _Label:
    value = record.get(key)
    if not isinstance(value, str):
        raise ValueError(f'{key} is {value!r}, not a string')
    try:
        return kind(value)
    except ValueError:
        raise ValueError(f'{key} {value!r} is outside {kind.__name__}') from None


def _number(record: Mapping[str, object], key: str) -> float:
    """A counter or seconds value; null, a bool, a non-number or a non-finite one is 0."""
    value = record.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return 0.0
    return float(value)


def _parse(record: object) -> BuildCacheFacts:
    """The one validation path of both boundaries; raises ValueError naming the defect."""
    if not isinstance(record, Mapping):
        raise ValueError(f'a {type(record).__name__}, not a mapping')
    return BuildCacheFacts(
        mode=_label(record, 'mode', BuildMode),
        backend=_label(record, 'backend', CacheBackend),
        policy=_label(record, 'policy', CachePolicy),
        reason=_label(record, 'reason', CacheReason),
        hits=int(_number(record, 'hits')),
        misses=int(_number(record, 'misses')),
        write_errors=int(_number(record, 'write_errors')),
        uncached_machine_flags=int(_number(record, 'uncached_machine_flags')),
        detached_server=int(_number(record, 'detached_server')),
        wall_secs=_number(record, 'wall_secs'),
        cpu_secs=_number(record, 'cpu_secs'),
        expect_canon=record.get('expect_canon') is True,
    )


def from_event(record: Mapping[str, object]) -> BuildCacheFacts | None:
    """The facts of one C6 ``build_cache`` event record, or None when it is
    malformed. Fields beyond C6's (``store_attempts``, ``subcommand``) are ignored."""
    try:
        return _parse(record)
    except ValueError:
        return None


def build_cache_from_wire(raw: object) -> BuildCacheFacts | None:
    """The facts *raw* encodes; None, logged, when it is malformed. Never raises,
    so a bad value costs only itself, never the verdict it rides on."""
    try:
        return _parse(raw)
    except ValueError as exc:
        logger.warning('build_cache: dropped a malformed build_cache from the wire: %s', exc)
        return None


def fold(facts: Iterable[BuildCacheFacts]) -> BuildCacheFacts | None:
    """C9's fold of several runs' facts: the worst mode and backend, the first
    non-empty reason, the first policy, summed counters and seconds, and
    expect_canon if any run's is. None for no facts; one fact unchanged."""
    items = list(facts)
    if len(items) <= 1:
        return items[0] if items else None
    first = items[0]
    return dataclasses.replace(
        first,
        mode=min((f.mode for f in items), key=_MODE_WORST_FIRST.index),
        backend=min((f.backend for f in items), key=_BACKEND_WORST_FIRST.index),
        reason=next((f.reason for f in items if f.reason is not CacheReason.NONE), CacheReason.NONE),
        **{name: sum(getattr(f, name) for f in items) for name in (*_COUNTERS, *_SECONDS)},
        expect_canon=any(f.expect_canon for f in items),
    )
