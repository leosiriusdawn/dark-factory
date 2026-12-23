"""C2, the width guard: refuses vector writes and searches on a container whose width is not the configured one.

Policy:
- In-scope containers (``embedder/scope.py::ScopeRules``) are probed. A guard whose registry may be
  partial (``EmbedderWidthGuard.for_config``) also probes a WRITE to an unvouched graph. Excluded
  containers and every other access pass untouched (plans/local-embedder-cutover-prd.md C2).
- One probe per container at a time, its verdict cached.
- ``ok`` is cached for the process. ``mismatch`` is terminal for the process and refuses both
  searches and writes; the guard never repairs, and a restart picks up an operator's fix.
- ``unknown`` lets searches through and refuses writes. It is re-probed on demand once
  ``UnknownBackoff.delay`` has elapsed; a run of unknowns reaching the streak threshold logs one
  error per run (INV-4).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum

from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV
from shared.streak import KeyedStreaks

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import ProjectRegistry, ScopeRules
from fused_memory.embedder.width import (
    ContainerFamily,
    EmbedderWidthMismatch,
    EmbedderWidthUnverified,
)
from fused_memory.embedder.width_probes import ProbeOutcome, WidthProbeResult

logger = logging.getLogger(__name__)

Probe = Callable[[], Awaitable[WidthProbeResult]]
_Key = tuple[ContainerFamily, str]

DEFAULT_STREAK_THRESHOLD = 5


class Access(StrEnum):
    SEARCH = 'search'
    WRITE = 'write'


class RegistryCompleteness(StrEnum):
    """Whether the guard's rules come from C0's own registry (the server's) or from one that may omit
    projects the server serves (a script's or timer's environment)."""

    COMPLETE = 'complete'
    MAY_BE_PARTIAL = 'may_be_partial'


@dataclass(frozen=True)
class UnknownBackoff:
    """How long an unknown verdict stands before the next use re-probes: base·2^(n-1), capped."""

    base_s: float = 5.0
    cap_s: float = 300.0

    def delay(self, consecutive_unknowns: int) -> float:
        return min(self.base_s * 2 ** (consecutive_unknowns - 1), self.cap_s)


@dataclass(frozen=True)
class WidthVerdict:
    family: ContainerFamily
    container: str
    outcome: ProbeOutcome
    configured: int
    live: int | None
    cause: str | None
    probed_at: float
    unknown_streak: int

    def as_status(self) -> dict[str, object]:
        return {
            'family': str(self.family),
            'container': self.container,
            'outcome': str(self.outcome),
            'configured': self.configured,
            'live': self.live,
            'cause': self.cause,
            'probed_at': self.probed_at,
            'unknown_streak': self.unknown_streak,
        }


DEFAULT_UNKNOWN_BACKOFF = UnknownBackoff()


class EmbedderWidthGuard:
    def __init__(
        self,
        rules: ScopeRules | Callable[[], ScopeRules],
        *,
        configured_width: int,
        backoff: UnknownBackoff = DEFAULT_UNKNOWN_BACKOFF,
        streak_threshold: int = DEFAULT_STREAK_THRESHOLD,
        clock: Callable[[], float] = time.monotonic,
        registry_completeness: RegistryCompleteness = RegistryCompleteness.COMPLETE,
    ) -> None:
        self._rules_source = rules
        self._registry_completeness = registry_completeness
        self._rules: ScopeRules | None = rules if isinstance(rules, ScopeRules) else None
        self._configured_width = configured_width
        self._backoff = backoff
        self._clock = clock
        self._streaks: KeyedStreaks[_Key] = KeyedStreaks(threshold=streak_threshold)
        self._verdicts: dict[_Key, WidthVerdict] = {}
        self._locks: dict[_Key, asyncio.Lock] = {}

    @classmethod
    def for_config(cls, config: FusedMemoryConfig) -> EmbedderWidthGuard:
        """A guard whose registry is resolved from the process environment on first use."""
        return cls(
            lambda: _environment_rules(config),
            configured_width=config.embedder.dimensions,
            registry_completeness=RegistryCompleteness.MAY_BE_PARTIAL,
        )

    @property
    def configured_width(self) -> int:
        return self._configured_width

    @property
    def backoff(self) -> UnknownBackoff:
        return self._backoff

    async def require(self, family: ContainerFamily, name: str, access: Access, probe: Probe) -> None:
        """Return when *access* to container *name* may proceed; raise a width refusal otherwise."""
        if not self._gates(family, name, access):
            return
        verdict = await self._verdict(family, name, probe)
        if verdict.outcome is ProbeOutcome.MISMATCH:
            raise EmbedderWidthMismatch(
                family=family, container=name, configured=self._configured_width, live=verdict.live,
            )
        if verdict.outcome is ProbeOutcome.UNKNOWN and access is Access.WRITE:
            raise EmbedderWidthUnverified(
                family=family, container=name, configured=self._configured_width, cause=verdict.cause or '',
            )

    async def check(self, family: ContainerFamily, name: str, probe: Probe) -> WidthVerdict:
        """Probe container *name* (subject to the cache) and record its verdict; never raises a refusal."""
        return await self._verdict(family, name, probe)

    def cached_result(self) -> tuple[WidthVerdict, ...]:
        return tuple(self._verdicts.values())

    def scope_rules(self) -> ScopeRules:
        """The rules, built once on first use, in-loop.

        For a ``for_config`` guard that is an environment read and, per registry root, a path
        resolve and a read of its ``dark-factory-orchestrator.yaml`` manifest.
        """
        if self._rules is None:
            source = self._rules_source
            assert callable(source)
            self._rules = source()
        return self._rules

    def _gates(self, family: ContainerFamily, name: str, access: Access) -> bool:
        rules = self.scope_rules()
        if rules.is_in_scope(family, name):
            return True
        return (
            self._registry_completeness is RegistryCompleteness.MAY_BE_PARTIAL
            and access is Access.WRITE
            and family is ContainerFamily.GRAPH
            and rules.is_unvouched_graph(name)
        )

    async def _verdict(self, family: ContainerFamily, name: str, probe: Probe) -> WidthVerdict:
        key = (family, name)
        async with self._locks.setdefault(key, asyncio.Lock()):
            cached = self._verdicts.get(key)
            if cached is not None and not self._due(cached):
                return cached
            verdict = self._record(key, await _run(probe))
            self._verdicts[key] = verdict
            return verdict

    def _due(self, verdict: WidthVerdict) -> bool:
        if verdict.outcome is not ProbeOutcome.UNKNOWN:
            return False
        return self._clock() >= verdict.probed_at + self._backoff.delay(verdict.unknown_streak)

    def _record(self, key: _Key, result: WidthProbeResult) -> WidthVerdict:
        family, name = key
        streak = 0
        if result.outcome is ProbeOutcome.UNKNOWN:
            step = self._streaks.failure(key)
            streak = step.count
            logger.warning('embedder width probe of %s %r is unknown: %s', family, name, result.cause)
            if step.fired:
                logger.error(
                    'embedder width probe of %s %r has been unknown %d times running: %s; '
                    'vector writes to it stay refused until a probe succeeds',
                    family, name, streak, result.cause,
                )
        else:
            self._streaks.success(key)
        if result.outcome is ProbeOutcome.MISMATCH:
            logger.error(
                'embedder width mismatch: %s %r holds vectors of %s; configured width is %d',
                family, name, result.live if result.live is not None else 'another width',
                self._configured_width,
            )
        return WidthVerdict(
            family=family,
            container=name,
            outcome=result.outcome,
            configured=self._configured_width,
            live=result.live,
            cause=result.cause,
            probed_at=self._clock(),
            unknown_streak=streak,
        )


def _environment_rules(config: FusedMemoryConfig) -> ScopeRules:
    registry = ProjectRegistry.from_environment(config.taskmaster)
    if not registry.extra_roots:
        logger.warning(
            'embedder width guard: %s names no extra project roots, so only %r is registered; '
            'another project\'s graph is unvouched here: writes to it are probed, '
            'searches of it are not width-checked',
            KNOWN_PROJECT_ROOTS_ENV, registry.primary_root,
        )
    return ScopeRules.from_config(config, registry)


async def _run(probe: Probe) -> WidthProbeResult:
    try:
        return await probe()
    except Exception as exc:  # a probe that raises is an unknown verdict, never a mismatch
        return WidthProbeResult(ProbeOutcome.UNKNOWN, cause=f'{type(exc).__name__}: {exc}')
