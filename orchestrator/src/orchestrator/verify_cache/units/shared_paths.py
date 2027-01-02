"""Tests that write for each other (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4): a
test may read what an earlier test of the same session wrote, and a recording of it would then
rest on that earlier test rather than on the checkout.

A place is shared when another test could have written it:

- any path inside the checkout that is not a tracked file (an untracked file, the build's target/,
  a listing, an absence), since only tracked content is the checkout's own;
- any absolute path under /tmp;
- any path under the base of the units' temporary directories, which is another unit's (a unit's
  own temporary directory is never observed).

is_shared also tells begin which programs it has to build, those with a unit that read content in such a
place, and which answers of a program it left out are asked again (leave_out.py).

At close, each shared observation is asked again. For a unit that ran, an answer holds when it is
unchanged and was last changed before the session's earlier tests could have written it: before
thresholds_ns, read from the journal's order, never compared across clocks. For a unit that replayed,
only the answer is compared.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final

from orchestrator.verify_cache.units import journal
from orchestrator.verify_cache.units.observations import Ask, Asked
from orchestrator.verify_cache.units.parts import Observation, ObservationKind

TMP: Final = '/tmp'


@dataclass(frozen=True)
class SharedPlaces:
    """The places outside the checkout that tests share: the base of the units' temporary directories."""

    units_temp_base: str


def is_shared(observation: Observation, places: SharedPlaces) -> bool:
    """Whether another test of the session could have written what *observation* read."""
    path = observation.path
    if not path.startswith('/'):
        return observation.kind is not ObservationKind.TRACKED
    return beneath_tmp(path) or _beneath(path, places.units_temp_base)


def beneath_tmp(path: str) -> bool:
    """Whether the absolute *path* is /tmp, which every test shares, or lies under it."""
    return _beneath(path, TMP)


def thresholds_ns(records: Iterable[journal.Record]) -> Mapping[str, int]:
    """For each unit directory the journal entered, the instant from which an earlier test could
    have written what that unit read: the start of the first unit entered after the last Opened
    before it, or the session's first unit when no Opened comes before it. One pass over *records*."""
    thresholds: dict[str, int] = {}
    since_opened: int | None = None
    for record in records:
        if isinstance(record, journal.Opened):
            since_opened = None
        elif isinstance(record, journal.Entered):
            if since_opened is None:
                since_opened = record.started_ns
            thresholds.setdefault(record.unit_dir, since_opened)
    return MappingProxyType(thresholds)


def recheck(observations: Sequence[Observation], ask: Ask, threshold: int) -> tuple[Observation, ...]:
    """Each of *observations* of a unit that ran which no longer holds: its answer changed, or it is
    the same but was changed at or after *threshold*, or its read did not settle. An absence still
    absent holds."""
    return tuple(observation for observation in observations if not _holds_since(observation, ask, threshold))


def recheck_replayed(observations: Sequence[Observation], ask: Ask) -> tuple[Observation, ...]:
    """Each of *observations* of a unit that replayed whose answer is no longer the same."""
    return tuple(observation for observation in observations if _answer(observation, ask) is None)


def _holds_since(observation: Observation, ask: Ask, threshold: int) -> bool:
    asked = _answer(observation, ask)
    if asked is None:
        return False
    if asked.changed_at_ns is None:
        return observation.kind is ObservationKind.ABSENT
    return asked.changed_at_ns < threshold


def _answer(observation: Observation, ask: Ask) -> Asked | None:
    """The answer asked now when it is the one *observation* stored, else None."""
    asked = ask(observation.kind, observation.path)
    return asked if isinstance(asked, Asked) and asked.answer == observation.answer else None


def _beneath(path: str, top: str) -> bool:
    return path == top or path.startswith(f'{top.rstrip("/")}/')
