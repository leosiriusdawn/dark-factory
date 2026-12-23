"""The fall-back places each first-parent landing on main added and removed (plans/verify-result-cache-prd-a7-per-test.md,
leaf R2, row 42).

A place is a function of one blob's source model, so a landing's places are the difference between
source_model.fallback_places of the .py blobs it changed, read on each side: exactly what the two trees' graphs
would differ by, at a few models per landing. This module never inspects source itself. The per-commit record is
derived state under the main checkout's data directory, kept under the rule version it was computed by.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from itertools import pairwise
from pathlib import Path
from types import MappingProxyType
from typing import Protocol

from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.graph_parts import PartCache
from orchestrator.verify_cache.keyed_pairs import RecordAbsent, RecordAbsentKind, report_directory
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.source_model import (
    RULE_VERSION,
    FallbackReason,
    Place,
    SourceModel,
    fallback_places,
    model,
)
from orchestrator.verify_cache.wire import typed_field, wire_fields

LANDINGS_FORMAT = 1
LANDING_SCAN_LIMIT = 2000
_PYTHON_SUFFIX = '.py'


class LandingGit(Protocol):
    """The synchronous git reads a landing needs; each answers None when git failed."""

    def first_parent(self, commit: str, limit: int) -> tuple[str, ...] | None: ...

    def changed_paths(self, a: str, b: str) -> frozenset[str] | None: ...

    def tree_entries(self, commit: str) -> Mapping[str, str] | None: ...

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None: ...


@dataclass(frozen=True)
class Landing:
    """One first-parent step on main: the commit before it and the commit it landed."""

    parent: str
    commit: str


@dataclass(frozen=True)
class Landings:
    """The landings after a head up to a commit, oldest first."""

    landings: tuple[Landing, ...]


@dataclass(frozen=True)
class NotOnLine:
    """The head is not on the commit's first-parent line within the scan limit, or git could not walk it."""

    reason: str


def landings(git: LandingGit, from_head: str, to_commit: str, *, scan_limit: int = LANDING_SCAN_LIMIT) -> Landings | NotOnLine:
    """Each first-parent landing after *from_head* up to *to_commit*, oldest first; never a guess when the head is
    not found."""
    line = git.first_parent(to_commit, scan_limit + 1)
    if line is None:
        return NotOnLine(f'git could not walk the first-parent line of {to_commit}')
    if from_head not in line:
        return NotOnLine(f'{from_head} is not on the first-parent line of {to_commit} within {scan_limit} commits')
    newest_first = line[:line.index(from_head) + 1]
    oldest_first = newest_first[::-1]
    return Landings(tuple(Landing(parent, commit) for parent, commit in pairwise(oldest_first)))


@dataclass(frozen=True)
class LandingPlaces:
    """The fall-back places a landing added and removed, each sorted."""

    parent: str
    commit: str
    added: tuple[Place, ...]
    removed: tuple[Place, ...]


@dataclass(frozen=True)
class UnreadableLanding:
    parent: str
    commit: str
    reason: str


def places_changed(
    git: LandingGit, parts: PartCache, parent: str, commit: str, *, now: datetime,
) -> LandingPlaces | UnreadableLanding:
    """The places of the .py blobs the landing from *parent* to *commit* changed, diffed side against side; models
    come through *parts*, so they are shared with the definition graph."""
    changed = git.changed_paths(parent, commit)
    if changed is None:
        return UnreadableLanding(parent, commit, f'git could not diff {parent} and {commit}')
    python = sorted(path for path in changed if path.endswith(_PYTHON_SUFFIX))
    if not python:
        return LandingPlaces(parent, commit, (), ())
    sides = []
    for tree in (parent, commit):
        entries = git.tree_entries(tree)
        if entries is None:
            return UnreadableLanding(parent, commit, f'git could not list {tree}')
        sides.append({path: entries[path] for path in python if path in entries})
    models = _models({oid for side in sides for oid in side.values()}, git, parts, now)
    if models is None:
        return UnreadableLanding(parent, commit, 'git could not read the changed blobs')
    before, after = (
        {place for path, oid in side.items() for place in fallback_places(models[oid], path)} for side in sides
    )
    return LandingPlaces(parent, commit, tuple(sorted(after - before)), tuple(sorted(before - after)))


def _models(oids: set[str], git: LandingGit, parts: PartCache, now: datetime) -> dict[str, SourceModel] | None:
    cached = parts.load(sorted(oids), now)
    wanted = sorted(oids - set(cached))
    blobs = git.blobs(wanted) if wanted else {}
    if blobs is None or any(oid not in blobs for oid in wanted):
        return None
    fresh = {oid: model(blobs[oid]) for oid in wanted}
    parts.save(fresh, now)
    return {**cached, **fresh}


@dataclass(frozen=True)
class LandingsRecord:
    """The landings computed on the current first-parent line, keyed by the commit each landed. Its order means
    nothing: the line gives the order."""

    landings: Mapping[str, LandingPlaces | UnreadableLanding]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'landings', MappingProxyType(dict(self.landings)))


def landings_path(main_checkout: Path) -> Path:
    return report_directory(main_checkout) / 'landings.json'


def write_landings(main_checkout: Path, record: LandingsRecord) -> None:
    payload = {
        'format': LANDINGS_FORMAT,
        'rule_version': RULE_VERSION,
        'landings': {commit: _landing_json(landing) for commit, landing in record.landings.items()},
    }
    atomic_write_text(landings_path(main_checkout), json.dumps(payload, sort_keys=True) + '\n', mkdir=True)


def read_landings(main_checkout: Path) -> LandingsRecord | RecordAbsent:
    """The stored landings when they were computed under this rule version."""
    path = landings_path(main_checkout)
    try:
        payload = json.loads(path.read_text())
    except FileNotFoundError:
        return RecordAbsent(RecordAbsentKind.MISSING, f'{path}: not written yet')
    except (OSError, ValueError) as exc:
        return RecordAbsent(RecordAbsentKind.MALFORMED, f'{path}: {exc}')
    try:
        fields = wire_fields(payload, frozenset({'format', 'rule_version', 'landings'}), str(path))
        if typed_field(fields, 'rule_version', int, str(path)) != RULE_VERSION:
            return RecordAbsent(RecordAbsentKind.STALE, f'{path}: rule version {fields["rule_version"]}, not {RULE_VERSION}')
        if typed_field(fields, 'format', int, str(path)) != LANDINGS_FORMAT:
            raise ValueError(f'format must be {LANDINGS_FORMAT}, got {fields["format"]!r}')
        return LandingsRecord({
            commit: _landing_from_json(commit, value, f'{path}.landings.{commit}')
            for commit, value in typed_field(fields, 'landings', dict, str(path)).items()
        })
    except (TypeError, ValueError, KeyError, IndexError) as exc:
        return RecordAbsent(RecordAbsentKind.MALFORMED, f'{path}: {exc}')


def _landing_json(landing: LandingPlaces | UnreadableLanding) -> dict[str, object]:
    if isinstance(landing, UnreadableLanding):
        return {'parent': landing.parent, 'unreadable': landing.reason}
    return {
        'parent': landing.parent,
        'added': [_place_json(place) for place in landing.added],
        'removed': [_place_json(place) for place in landing.removed],
    }


def _place_json(place: Place) -> list[str]:
    return [place.path, place.qualname, place.reason.value]


def _landing_from_json(commit: str, value: object, where: str) -> LandingPlaces | UnreadableLanding:
    if isinstance(value, dict) and set(value) == {'parent', 'unreadable'}:
        return UnreadableLanding(
            typed_field(value, 'parent', str, where), commit, typed_field(value, 'unreadable', str, where),
        )
    fields = wire_fields(value, frozenset({'parent', 'added', 'removed'}), where)
    return LandingPlaces(
        typed_field(fields, 'parent', str, where),
        commit,
        _places(typed_field(fields, 'added', list, where), where),
        _places(typed_field(fields, 'removed', list, where), where),
    )


def _places(items: Sequence[object], where: str) -> tuple[Place, ...]:
    places = []
    for item in items:
        if not isinstance(item, list) or len(item) != 3 or not all(isinstance(part, str) for part in item):
            raise ValueError(f'{where} holds {item!r}, not [path, qualname, reason]')
        places.append(Place(item[0], item[1], FallbackReason(item[2])))
    return tuple(places)


@dataclass(frozen=True)
class LandingsProgress:
    """One advance: the landings computed, those still to compute, and the line they were read from."""

    computed: int
    remaining: int
    line: Landings | NotOnLine


def advance_landings(
    git: LandingGit, parts: PartCache, main_checkout: Path, from_head: str, to_commit: str, *, limit: int,
    now: datetime, budget: RunBudget,
) -> LandingsProgress:
    """Compute and store at most *limit* landings after *from_head* up to *to_commit* not stored yet, oldest first,
    each started only while *budget* lasts; the record keeps only the landings on that line."""
    line = landings(git, from_head, to_commit)
    if isinstance(line, NotOnLine):
        return LandingsProgress(0, 0, line)
    stored = read_landings(main_checkout)
    held = stored.landings if isinstance(stored, LandingsRecord) else {}
    on_line = {landing.commit for landing in line.landings}
    known = {commit: landing for commit, landing in held.items() if commit in on_line}
    due = [landing for landing in line.landings if landing.commit not in known]
    computed = 0
    for landing in due[:limit]:
        if budget.spent():
            break
        known[landing.commit] = places_changed(git, parts, landing.parent, landing.commit, now=now)
        computed += 1
    if computed or len(known) != len(held):
        write_landings(main_checkout, LandingsRecord(known))
    return LandingsProgress(computed, len(due) - computed, line)
