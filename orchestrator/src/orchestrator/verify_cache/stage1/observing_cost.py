"""What observing costs: each observed pass's CPU against the plain pass of observe-run nearest its start.

The plain passes are the only baseline, and the store's nearest_plain_pass is the only 'nearest' (the amendment of
2026-12-12). Per module, over the modules that completed in both passes of a pair, CPU is user plus system; the
figure is the ratio of summed observed CPU to summed plain CPU. Synchronous: it reads the store.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from orchestrator.verify_cache.observation_store import (
    CpuTimes,
    MalformedPassRecord,
    ModulePass,
    ObservationStore,
    PlainPass,
    StoredPass,
)
from orchestrator.verify_cache.stage1_states import InputUnreadable, Unproduced, state_lines

OBSERVING_COST_HEADING = 'The cost of observing'
LOWER_BOUND = "A lower bound: the tracers' own CPU is not in it."
_DAY_SECONDS = 86400.0


@dataclass(frozen=True)
class ModuleCost:
    """CPU seconds summed over *pairs* pairs, observed and plain."""

    pairs: int
    observed_cpu: float
    plain_cpu: float

    @property
    def ratio(self) -> float | None:
        return None if self.plain_cpu == 0 else self.observed_cpu / self.plain_cpu

    def __add__(self, other: ModuleCost) -> ModuleCost:
        return ModuleCost(
            self.pairs + other.pairs, self.observed_cpu + other.observed_cpu, self.plain_cpu + other.plain_cpu,
        )


_NONE = ModuleCost(0, 0.0, 0.0)


@dataclass(frozen=True)
class ObservingCostFigure:
    """Each module's cost, pooled over every module, the pairs with a module in common, and the largest gap in days
    between the two passes of such a pair."""

    modules: Mapping[str, ModuleCost]
    pooled: ModuleCost
    pairs: int
    largest_gap_days: float

    def __post_init__(self) -> None:
        object.__setattr__(self, 'modules', MappingProxyType(dict(self.modules)))


def observing_cost(
    observed: Sequence[StoredPass], store: ObservationStore,
) -> ObservingCostFigure | Unproduced | InputUnreadable:
    if not observed:
        return Unproduced('an observed pass')
    try:
        paired = [(stored, store.nearest_plain_pass(stored.record.started_at)) for stored in observed]
    except MalformedPassRecord as exc:
        return InputUnreadable(str(store.root), str(exc))
    except OSError as exc:
        return InputUnreadable(str(store.root), f'{type(exc).__name__}: {exc}')
    if all(plain is None for _, plain in paired):
        return Unproduced('a usable plain pass of observe-run')
    modules: dict[str, ModuleCost] = {}
    pairs = 0
    largest_gap = 0.0
    for stored, plain in paired:
        common = [] if plain is None else _common(stored.record.modules, plain)
        if plain is None or not common:
            continue
        pairs += 1
        largest_gap = max(largest_gap, abs((stored.record.started_at - plain.started_at).total_seconds()))
        for name, cost in common:
            modules[name] = modules.get(name, _NONE) + cost
    if not pairs:
        return InputUnreadable('the observed and plain passes', 'no module completed in both passes of any pair')
    pooled = sum(modules.values(), _NONE)
    return ObservingCostFigure(
        dict(sorted(modules.items())), ModuleCost(pairs, pooled.observed_cpu, pooled.plain_cpu), pairs,
        largest_gap / _DAY_SECONDS,
    )


def _common(observed: Sequence[ModulePass], plain: PlainPass) -> list[tuple[str, ModuleCost]]:
    """Each module completed in both passes, with its one pair's CPU."""
    baseline = {module.module: module for module in plain.modules if module.completed}
    return [
        (module.module, ModuleCost(1, _seconds(module.cpu), _seconds(baseline[module.module].cpu)))
        for module in observed
        if module.completed and module.module in baseline
    ]


def _seconds(cpu: CpuTimes) -> float:
    return cpu.user + cpu.system


def observing_cost_lines(figure: ObservingCostFigure | Unproduced | InputUnreadable) -> Iterator[str]:
    """The section's heading, then the figure, or its state."""
    yield OBSERVING_COST_HEADING
    if not isinstance(figure, ObservingCostFigure):
        yield from state_lines(figure)
        return
    noun = 'pair' if figure.pairs == 1 else 'pairs'
    yield (
        f'  {figure.pairs} {noun} of an observed pass and the nearest plain pass; '
        f'the largest gap in a pair {figure.largest_gap_days:.1f} days'
    )
    yield f'  CPU observed against plain, pooled: {_cost_text(figure.pooled)}'
    yield from (f'    {name}: {_cost_text(cost)}' for name, cost in figure.modules.items())
    yield f'  {LOWER_BOUND}'


def _cost_text(cost: ModuleCost) -> str:
    ratio = cost.ratio
    times = 'no plain CPU' if ratio is None else f'{ratio:.2f} times'
    return f'{times} ({cost.observed_cpu:.1f} s against {cost.plain_cpu:.1f} s, {cost.pairs} pairs)'

