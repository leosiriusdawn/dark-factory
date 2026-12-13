"""The stage-1 figures' stored work: each usable observed pass's window of trees, one tree keyed for a pass's
sampled tests, the per-pass record of what was keyed, and the (pass, commit) pairs still to key
(plans/verify-result-cache-prd-a7-per-test.md, leaf R2).

A pass's window is its head, then every merge verify from its start up to the next usable observed pass's start
(by event id), then that next pass's head. A plain or unusable pass ends no window. The record is derived state
under the main checkout's data directory: one that is missing, stale or malformed is keyed again. Synchronous by
design: only the lane's report process keys a tree (INV-8). Works on report_key.KeyObservation values, so it
imports no df_* module.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType

from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.definition_graph import (
    DefinitionGraph,
    GraphBuildError,
    TreeReader,
    build_graph,
)
from orchestrator.verify_cache.graph_parts import PartCache
from orchestrator.verify_cache.merge_verified_trees import MergeVerify
from orchestrator.verify_cache.observation_store import (
    StoredPass,
    TestRef,
    Usable,
    observed_usability,
)
from orchestrator.verify_cache.report_key import (
    AccessReader,
    CachingAccessReader,
    KeyBases,
    KeyObservation,
    reporting_keys,
)
from orchestrator.verify_cache.source_model import RULE_VERSION, FallbackReason, Place
from orchestrator.verify_cache.tree_objects import TreeReadError
from orchestrator.verify_cache.wire import optional_field, typed_field, wire_fields

RECORD_FORMAT = 1
KEY_HEX_CHARS = 16
NO_MERGE_SHA = 'the merge verify recorded no merge_sha'

_RECORD_KEYS = frozenset({
    'format', 'rule_version', 'sample', 'places', 'trees',
    'blocked_at_load', 'load_records', 'next_pass_differs', 'second_run_differs',
})


class TreeRole(StrEnum):
    HEAD = 'head'
    MERGE_VERIFY = 'merge_verify'
    NEXT_HEAD = 'next_head'


@dataclass(frozen=True)
class TreeRef:
    """One tree of a window: its role, its commit (None for a merge verify that named none), and its event."""

    role: TreeRole
    commit: str | None
    event: MergeVerify | None = None


@dataclass(frozen=True)
class PassWindow:
    """A usable observed pass and the trees its observations are keyed at, in order."""

    pass_directory: Path
    head: str
    started_at: datetime
    trees: tuple[TreeRef, ...]


def windows(passes: Sequence[StoredPass], merge_verifies: Sequence[MergeVerify]) -> tuple[PassWindow, ...]:
    """One window per usable observed pass of *passes*, oldest first."""
    usable = sorted(
        (stored for stored in passes if isinstance(observed_usability(stored.record), Usable)),
        key=lambda stored: stored.record.started_at,
    )
    events = sorted(merge_verifies, key=lambda verify: verify.event_id)
    found = []
    for index, stored in enumerate(usable):
        following = usable[index + 1] if index + 1 < len(usable) else None
        start = stored.record.started_at
        end = None if following is None else following.record.started_at
        within = [
            TreeRef(TreeRole.MERGE_VERIFY, verify.merge_sha, verify)
            for verify in events
            if start <= verify.at and (end is None or verify.at < end)
        ]
        closing = () if following is None else (TreeRef(TreeRole.NEXT_HEAD, following.record.head),)
        trees = (TreeRef(TreeRole.HEAD, stored.record.head), *within, *closing)
        found.append(PassWindow(stored.directory, stored.record.head, start, trees))
    return tuple(found)


@dataclass(frozen=True)
class TestKeys:
    """One test's three reporting keys at one tree, each cut to KEY_HEX_CHARS, and the fall-back places it reaches."""

    __test__ = False

    narrow: str
    worker: str
    imports: str
    places: frozenset[Place]


@dataclass(frozen=True)
class KeyedTree:
    """A tree keyed for a pass's sampled tests; *unkeyed* holds each test the graph refused to key, with why, and
    *places_in_tree* counts the tree's fall-back places, reached by a sampled test or not."""

    tests: Mapping[TestRef, TestKeys]
    unkeyed: Mapping[TestRef, str] = field(default_factory=dict)
    places_in_tree: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, 'tests', MappingProxyType(dict(self.tests)))
        object.__setattr__(self, 'unkeyed', MappingProxyType(dict(self.unkeyed)))



@dataclass(frozen=True)
class UnreadableTree:
    """A tree that could not be keyed: git could not list or read it, or no commit was named."""

    reason: str


@dataclass(frozen=True)
class GraphSource:
    """How a tree's definition graph is built: git's reads, the part cache shared by every tree of a run, the time.

    The latest graph built is kept, so a tree asked for twice in a row is built once; no older graph is kept."""

    reader: TreeReader
    parts: PartCache
    now: datetime
    _latest: dict[str, DefinitionGraph] = field(default_factory=dict, init=False, compare=False, repr=False)

    def graph(self, commit: str) -> DefinitionGraph:
        if commit not in self._latest:
            self._latest.clear()
            self._latest[commit] = build_graph(commit, self.reader, self.parts, now=self.now)
        return self._latest[commit]


def key_tree(
    sample: Mapping[TestRef, KeyObservation], commit: str | None, graph_source: GraphSource, reader: AccessReader,
) -> KeyedTree | UnreadableTree:
    """Every test of *sample* keyed at *commit*'s graph, sharing one set of closure bases and one read of the
    accesses; an UnreadableTree, never an exception, when the tree cannot be read."""
    _refuse_on_loop_thread()
    if commit is None:
        return UnreadableTree(NO_MERGE_SHA)
    try:
        graph = graph_source.graph(commit)
        caching = CachingAccessReader(reader)
        caching.prefetch(commit, (access for observation in sample.values() for access in observation.accesses))
        bases = KeyBases(graph)
        tests: dict[TestRef, TestKeys] = {}
        unkeyed: dict[TestRef, str] = {}
        for ref, observation in sample.items():
            try:
                keys = reporting_keys(observation, graph, caching, bases=bases)
            except GraphBuildError as exc:
                unkeyed[ref] = str(exc)
                continue
            tests[ref] = TestKeys(
                keys.narrow[:KEY_HEX_CHARS], keys.worker[:KEY_HEX_CHARS], keys.imports[:KEY_HEX_CHARS], keys.places,
            )
    except (GraphBuildError, TreeReadError) as exc:
        return UnreadableTree(f'{commit}: {exc}')
    return KeyedTree(tests, unkeyed, len(graph.fallback_places()))


def _refuse_on_loop_thread() -> None:
    """INV-8, checked before any read so the refusal is raised rather than stored as an unreadable tree."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise GraphBuildError('key_tree called on an event-loop thread (INV-8): run it in the lane process or a worker thread')


@dataclass(frozen=True)
class SampleSpec:
    """How the sample was drawn: every test of this many test files per module."""

    files_per_module: int


@dataclass(frozen=True)
class Population:
    """A module's whole test count and test seconds in the pass, the weights its sampled share is pooled by."""

    tests: int
    seconds: float


@dataclass(frozen=True)
class Sample:
    """The sample a pass was keyed on: its spec, each module's population, and each sampled test's seconds."""

    spec: SampleSpec
    population: Mapping[str, Population]
    tests: Mapping[TestRef, float]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'population', MappingProxyType(dict(self.population)))
        object.__setattr__(self, 'tests', MappingProxyType(dict(self.tests)))



class OwnerKind(StrEnum):
    MODULE = 'module'
    PACKAGE = 'package'


@dataclass(frozen=True, order=True)
class LoadOwner:
    """What a load was of: a first-party module by its path, or a library package by its import name."""

    kind: OwnerKind
    name: str


@dataclass(frozen=True)
class LoadRecordSummary:
    """A pass's module contents recorded more than once, across its workers and modules, and how their load records differ."""

    compared: int
    differing: int
    by_field: Mapping[str, int]
    without_object_id: int
    package_loads: int

    def __post_init__(self) -> None:
        object.__setattr__(self, 'by_field', MappingProxyType(dict(self.by_field)))



@dataclass(frozen=True)
class KeyedPass:
    """One usable observed pass's record: its sample, each tree keyed by commit, and the summaries later work
    adds. Every test a tree or summary names is a sampled test."""

    sample: Sample
    trees: Mapping[str, KeyedTree | UnreadableTree]
    blocked_at_load: Mapping[TestRef, frozenset[LoadOwner]] | None = None
    load_records: LoadRecordSummary | None = None
    next_pass_differs: Mapping[TestRef, tuple[str, ...]] | None = None
    second_run_differs: Mapping[TestRef, tuple[str, ...]] | None = None
    rule_version: int = RULE_VERSION

    def __post_init__(self) -> None:
        for name in ('trees', 'blocked_at_load', 'next_pass_differs', 'second_run_differs'):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, MappingProxyType(dict(value)))
        named = {ref for tree in self.trees.values() if isinstance(tree, KeyedTree) for ref in (*tree.tests, *tree.unkeyed)}
        for summary in (self.blocked_at_load, self.next_pass_differs, self.second_run_differs):
            named.update(summary or ())
        unsampled = sorted(named - set(self.sample.tests), key=lambda ref: (ref.module, ref.test))
        if unsampled:
            raise ValueError(f'KeyedPass names tests outside its sample: {unsampled}')


    def keyed(self, tree: TreeRef) -> KeyedTree | UnreadableTree | None:
        """What this record holds for *tree*: unreadable when it names no commit, None when not yet keyed."""
        if tree.commit is None:
            return UnreadableTree(NO_MERGE_SHA)
        return self.trees.get(tree.commit)


def record_path(main_checkout: Path, pass_directory: Path) -> Path:
    return keyed_directory(main_checkout) / f'{pass_directory.name}.json'


def keyed_directory(main_checkout: Path) -> Path:
    return report_directory(main_checkout) / 'keyed'


def report_directory(main_checkout: Path) -> Path:
    """Where the stage-1 report keeps its derived records, under the main checkout's untracked data."""
    return main_checkout / 'data' / 'verify_cache' / 'report'


class RecordAbsentKind(StrEnum):
    MISSING = 'missing'
    STALE = 'stale'
    MALFORMED = 'malformed'


@dataclass(frozen=True)
class RecordAbsent:
    """No usable record for a pass: none written, one of another rule version or sample spec, or one that does not decode."""

    kind: RecordAbsentKind
    reason: str


def write_record(main_checkout: Path, pass_directory: Path, record: KeyedPass) -> None:
    atomic_write_text(
        record_path(main_checkout, pass_directory), json.dumps(_record_json(record), sort_keys=True) + '\n', mkdir=True,
    )


def read_record(main_checkout: Path, pass_directory: Path, spec: SampleSpec) -> KeyedPass | RecordAbsent:
    """The record of the pass at *pass_directory* when it was keyed under this rule version and *spec*."""
    path = record_path(main_checkout, pass_directory)
    try:
        text = path.read_text()
    except FileNotFoundError:
        return RecordAbsent(RecordAbsentKind.MISSING, f'{path}: not written yet')
    except OSError as exc:
        return RecordAbsent(RecordAbsentKind.MALFORMED, f'{path}: {exc}')
    try:
        payload = json.loads(text)
        stored_version = payload.get('rule_version') if isinstance(payload, dict) else None
        if isinstance(stored_version, int) and stored_version != RULE_VERSION:
            return RecordAbsent(RecordAbsentKind.STALE, f'{path}: rule version {stored_version}, not {RULE_VERSION}')
        record = _record_from_json(payload, str(path))
    except (ValueError, TypeError, KeyError, IndexError) as exc:
        return RecordAbsent(RecordAbsentKind.MALFORMED, f'{path}: {exc}')
    if record.sample.spec != spec:
        return RecordAbsent(RecordAbsentKind.STALE, f'{path}: sample {record.sample.spec}, not {spec}')
    return record


@dataclass(frozen=True)
class Pair:
    """One (pass, tree) to key: the unit of stored, bounded work."""

    window: PassWindow
    tree: TreeRef


@dataclass(frozen=True)
class Remaining:
    """The pairs not yet stored, in the order to key them, and the records of passes no longer in the store."""

    pairs: tuple[Pair, ...]
    removals: tuple[str, ...]


def remaining(windows: Sequence[PassWindow], records: Mapping[str, KeyedPass]) -> Remaining:
    """The pairs of *windows* that *records* (by pass directory name) do not hold: the newest window's head first,
    then each window's in order, oldest window first; a commit is one pair per window."""
    due = [_due(window, records.get(window.pass_directory.name)) for window in windows]
    newest_head = [pair for pair in due[-1] if pair.tree.role is TreeRole.HEAD] if due else []
    ordered = [*newest_head, *(pair for pairs in due for pair in pairs if pair not in newest_head)]
    present = {window.pass_directory.name for window in windows}
    return Remaining(tuple(ordered), tuple(sorted(name for name in records if name not in present)))


def _due(window: PassWindow, record: KeyedPass | None) -> list[Pair]:
    seen: set[str] = set()
    pairs = []
    for tree in window.trees:
        if tree.commit is None or tree.commit in seen:
            continue
        seen.add(tree.commit)
        if record is None or tree.commit not in record.trees:
            pairs.append(Pair(window, tree))
    return pairs


def _record_json(record: KeyedPass) -> dict[str, object]:
    tests = list(record.sample.tests)
    test_index = {ref: index for index, ref in enumerate(tests)}
    places = sorted({
        place for tree in record.trees.values() if isinstance(tree, KeyedTree)
        for keys in tree.tests.values() for place in keys.places
    })
    place_index = {place: index for index, place in enumerate(places)}

    def tree_json(tree: KeyedTree | UnreadableTree) -> dict[str, object]:
        if isinstance(tree, UnreadableTree):
            return {'unreadable': tree.reason}
        return {
            'tests': [
                [test_index[ref], keys.narrow, keys.worker, keys.imports, sorted(place_index[p] for p in keys.places)]
                for ref, keys in tree.tests.items()
            ],
            'unkeyed': [[test_index[ref], reason] for ref, reason in tree.unkeyed.items()],
            'places_in_tree': tree.places_in_tree,
        }

    def by_test(value: Mapping[TestRef, Iterable[object]] | None, item: type) -> list[object] | None:
        if value is None:
            return None
        return [[test_index[ref], [item(entry) for entry in entries]] for ref, entries in value.items()]

    return {
        'format': RECORD_FORMAT,
        'rule_version': record.rule_version,
        'sample': {
            'files_per_module': record.sample.spec.files_per_module,
            'population': {
                module: {'tests': population.tests, 'seconds': population.seconds}
                for module, population in record.sample.population.items()
            },
            'tests': [{**ref.to_json(), 'seconds': record.sample.tests[ref]} for ref in tests],
        },
        'places': [[place.path, place.qualname, place.reason.value] for place in places],
        'trees': {commit: tree_json(tree) for commit, tree in record.trees.items()},
        'blocked_at_load': None if record.blocked_at_load is None else [
            [test_index[ref], [[owner.kind.value, owner.name] for owner in sorted(owners)]]
            for ref, owners in record.blocked_at_load.items()
        ],
        'load_records': None if record.load_records is None else {
            'compared': record.load_records.compared,
            'differing': record.load_records.differing,
            'by_field': dict(record.load_records.by_field),
            'without_object_id': record.load_records.without_object_id,
            'package_loads': record.load_records.package_loads,
        },
        'next_pass_differs': by_test(record.next_pass_differs, str),
        'second_run_differs': by_test(record.second_run_differs, str),
    }


def _record_from_json(payload: object, where: str) -> KeyedPass:
    fields = wire_fields(payload, _RECORD_KEYS, where)
    if typed_field(fields, 'format', int, where) != RECORD_FORMAT:
        raise ValueError(f'{where}.format must be {RECORD_FORMAT}, got {fields["format"]!r}')
    sample_fields = wire_fields(fields['sample'], frozenset({'files_per_module', 'population', 'tests'}), f'{where}.sample')
    tests: list[TestRef] = []
    seconds: dict[TestRef, float] = {}
    for index, entry in enumerate(typed_field(sample_fields, 'tests', list, f'{where}.sample')):
        test_where = f'{where}.sample.tests[{index}]'
        entry_fields = wire_fields(entry, frozenset({'module', 'test', 'seconds'}), test_where)
        ref = TestRef.from_json({'module': entry_fields['module'], 'test': entry_fields['test']}, test_where)
        tests.append(ref)
        seconds[ref] = float(_number(entry_fields, 'seconds', test_where))
    population = {
        module: _population(value, f'{where}.sample.population.{module}')
        for module, value in typed_field(sample_fields, 'population', dict, f'{where}.sample').items()
    }
    sample = Sample(
        SampleSpec(typed_field(sample_fields, 'files_per_module', int, f'{where}.sample')), population, seconds,
    )
    places = tuple(
        Place(_typed_text(item, 0, where), _typed_text(item, 1, where), FallbackReason(_typed_text(item, 2, where)))
        for item in typed_field(fields, 'places', list, where)
    )
    trees = {
        commit: _tree_from_json(value, tests, places, f'{where}.trees.{commit}')
        for commit, value in typed_field(fields, 'trees', dict, where).items()
    }
    load_records = fields['load_records']
    blocked = _by_test(fields, 'blocked_at_load', tests, where)
    return KeyedPass(
        sample=sample,
        trees=trees,
        blocked_at_load=None if blocked is None else {
            ref: frozenset(_owner(entry, f'{where}.blocked_at_load') for entry in entries)
            for ref, entries in blocked.items()
        },
        load_records=None if load_records is None else _load_summary(load_records, f'{where}.load_records'),
        next_pass_differs=_differs(fields, 'next_pass_differs', tests, where),
        second_run_differs=_differs(fields, 'second_run_differs', tests, where),
        rule_version=typed_field(fields, 'rule_version', int, where),
    )


def _tree_from_json(
    payload: object, tests: Sequence[TestRef], places: Sequence[Place], where: str,
) -> KeyedTree | UnreadableTree:
    if isinstance(payload, dict) and set(payload) == {'unreadable'}:
        return UnreadableTree(typed_field(payload, 'unreadable', str, where))
    fields = wire_fields(payload, frozenset({'tests', 'unkeyed', 'places_in_tree'}), where)
    keyed: dict[TestRef, TestKeys] = {}
    for item in typed_field(fields, 'tests', list, where):
        if not isinstance(item, list) or len(item) != 5:
            raise ValueError(f'{where}.tests holds {item!r}, not [test, narrow, worker, imports, places]')
        index, narrow, worker, imports, reached = item
        keyed[tests[_index(index, where)]] = TestKeys(
            _text(narrow, where), _text(worker, where), _text(imports, where),
            frozenset(places[_index(place, where)] for place in _list(reached, where)),
        )
    unkeyed = {}
    for item in typed_field(fields, 'unkeyed', list, where):
        if not isinstance(item, list) or len(item) != 2:
            raise ValueError(f'{where}.unkeyed holds {item!r}, not [test, reason]')
        unkeyed[tests[_index(item[0], where)]] = _text(item[1], where)
    return KeyedTree(keyed, unkeyed, typed_field(fields, 'places_in_tree', int, where))


def _by_test(fields: Mapping[str, object], name: str, tests: Sequence[TestRef], where: str) -> dict[TestRef, list[object]] | None:
    """A per-test summary's entries by test, undecoded; None when the summary was not computed."""
    items = optional_field(fields, name, list, where)
    if items is None:
        return None
    found: dict[TestRef, list[object]] = {}
    for item in items:
        if not isinstance(item, list) or len(item) != 2:
            raise ValueError(f'{where}.{name} holds {item!r}, not [test, entries]')
        found[tests[_index(item[0], where)]] = _list(item[1], f'{where}.{name}')
    return found


def _differs(fields: Mapping[str, object], name: str, tests: Sequence[TestRef], where: str) -> dict[TestRef, tuple[str, ...]] | None:
    found = _by_test(fields, name, tests, where)
    return None if found is None else {
        ref: tuple(_text(entry, f'{where}.{name}') for entry in entries) for ref, entries in found.items()
    }


def _owner(value: object, where: str) -> LoadOwner:
    if not isinstance(value, list) or len(value) != 2:
        raise ValueError(f'{where} holds {value!r}, not [kind, name]')
    return LoadOwner(OwnerKind(_text(value[0], where)), _text(value[1], where))


def _load_summary(value: object, where: str) -> LoadRecordSummary:
    fields = wire_fields(
        value, frozenset({'compared', 'differing', 'by_field', 'without_object_id', 'package_loads'}), where,
    )
    by_field = typed_field(fields, 'by_field', dict, where)
    return LoadRecordSummary(
        typed_field(fields, 'compared', int, where),
        typed_field(fields, 'differing', int, where),
        {_text(name, where): _int(count, where) for name, count in by_field.items()},
        typed_field(fields, 'without_object_id', int, where),
        typed_field(fields, 'package_loads', int, where),
    )


def _population(value: object, where: str) -> Population:
    fields = wire_fields(value, frozenset({'tests', 'seconds'}), where)
    return Population(typed_field(fields, 'tests', int, where), float(_number(fields, 'seconds', where)))


def _number(fields: Mapping[str, object], name: str, where: str) -> float:
    value = fields[name]
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise TypeError(f'{where}.{name} must be a number, got {value!r}')
    return value


def _typed_text(item: object, position: int, where: str) -> str:
    if not isinstance(item, list) or len(item) <= position:
        raise ValueError(f'{where} holds {item!r}, not a list with an item at {position}')
    return _text(item[position], where)


def _text(value: object, where: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f'{where} must hold a str, got {value!r}')
    return value


def _int(value: object, where: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f'{where} must hold an int, got {value!r}')
    return value


def _index(value: object, where: str) -> int:
    index = _int(value, where)
    if index < 0:
        raise ValueError(f'{where} holds a negative index {index}')
    return index


def _list(value: object, where: str) -> list[object]:
    if not isinstance(value, list):
        raise TypeError(f'{where} must hold a list, got {value!r}')
    return value
