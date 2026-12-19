"""The stage-1 report's key figures (plans/verify-result-cache-prd-a7-per-test.md, leaf R2).

measure_figures runs the bounded keying run over the store as the report read it; the figures are read from the
records that run keeps, never recomputed from a graph. Each figure is a pure function of those records and is
either measured or a typed state saying why not: nothing produced its input, no observed pass is usable, its
work is not yet keyed, or its input could not be read. A measured figure is never empty. Synchronous: the
report calls it off its event loop (INV-8). Imports no df_* module.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import TypeVar

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.run_reason_code import FileRunCode
from orchestrator.verify_cache.keyed_pairs import (
    NO_MERGE_SHA,
    KeyedPass,
    KeyedTree,
    LoadOwner,
    LoadRecordSummary,
    PassWindow,
    RecordAbsentKind,
    SampleSpec,
    TestKeys,
    TreeRef,
    TreeRole,
    UnreadableTree,
)
from orchestrator.verify_cache.landing_places import (
    Landing,
    LandingPlaces,
    Landings,
    LandingsRecord,
    NotOnLine,
    UnreadableLanding,
    read_landings,
)
from orchestrator.verify_cache.merge_verified_trees import (
    EventsUnreadable,
    MergeVerifies,
    MergeVerify,
    NoEvents,
)
from orchestrator.verify_cache.observation_store import (
    StoredPass,
    TestRef,
    Unusable,
    observed_usability,
)
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.source_model import RULE_VERSION, Place
from orchestrator.verify_cache.stage1.keying_run import (
    KeyingLimits,
    KeyingProgress,
    KeyingRun,
    NothingToKey,
    advance,
    second_run_modules,
)
from orchestrator.verify_cache.stage1.passes import NoProducer, ReadPasses
from orchestrator.verify_cache.stage1.run_reasons import (
    FileReasons,
    MergeVerifyReasons,
    NoBlock,
    NoFileForTest,
    Undecodable,
    file_of,
    read_run_reasons,
)
from orchestrator.verify_cache.stage1_states import (
    STATE_TEXT,
    FigureState,
    InputUnreadable,
    NotYetKeyed,
    NoUsablePass,
    SectionState,
    Unproduced,
    state_lines,
)

PLACE_MARK_SHARE = 0.10
"""A place reaching this share of a module's test time or more is marked (Leo's threshold of 2026-12-08)."""


class Measure(StrEnum):
    COUNT = 'count'
    SECONDS = 'seconds'


@dataclass(frozen=True)
class Tally:
    """Tests counted and their test seconds."""

    tests: float
    seconds: float

    def of(self, measure: Measure) -> float:
        return self.tests if measure is Measure.COUNT else self.seconds

    def __add__(self, other: Tally) -> Tally:
        return Tally(self.tests + other.tests, self.seconds + other.seconds)


_NONE = Tally(0, 0.0)


@dataclass(frozen=True)
class Share:
    """A part of a whole, by count and by seconds."""

    part: Tally
    whole: Tally

    def ratio(self, measure: Measure) -> float | None:
        whole = self.whole.of(measure)
        return None if whole == 0 else self.part.of(measure) / whole


@dataclass(frozen=True)
class ModuleShares:
    """A share per module, and pooled over the modules by their population (see :func:`pool`)."""

    modules: Mapping[str, Share]
    pooled: Share

    def __post_init__(self) -> None:
        object.__setattr__(self, 'modules', MappingProxyType(dict(self.modules)))


def pool(modules: Mapping[str, Share], population: Mapping[str, Tally]) -> Share:
    """Each module's ratio weighted by its population, per measure; the result is in population units, so its
    part is the estimated tests or seconds of the whole population, not of the sample."""

    def pooled(measure: Measure) -> tuple[float, float]:
        weighted = [
            (population[module].of(measure), ratio)
            for module, share in modules.items()
            if (ratio := share.ratio(measure)) is not None
        ]
        return sum(weight * ratio for weight, ratio in weighted), sum(weight for weight, _ in weighted)

    (count_part, count_whole), (seconds_part, seconds_whole) = pooled(Measure.COUNT), pooled(Measure.SECONDS)
    return Share(Tally(count_part, seconds_part), Tally(count_whole, seconds_whole))


@dataclass(frozen=True)
class _Counted:
    """One sampled test counted in a figure's whole, and whether it is in the part."""

    ref: TestRef
    seconds: float
    part: bool


def _shares(counted: Iterable[_Counted], records: Iterable[KeyedPass]) -> ModuleShares:
    parts: dict[str, Tally] = {}
    wholes: dict[str, Tally] = {}
    for one in counted:
        tally = Tally(1, one.seconds)
        wholes[one.ref.module] = wholes.get(one.ref.module, _NONE) + tally
        if one.part:
            parts[one.ref.module] = parts.get(one.ref.module, _NONE) + tally
    modules = {module: Share(parts.get(module, _NONE), whole) for module, whole in sorted(wholes.items())}
    return ModuleShares(modules, pool(modules, _population(records)))


def _population(records: Iterable[KeyedPass]) -> dict[str, Tally]:
    """Each module's population summed over *records*: the weights a pooled share is taken by."""
    found: dict[str, Tally] = {}
    for record in records:
        for module, population in record.sample.population.items():
            found[module] = found.get(module, _NONE) + Tally(population.tests, population.seconds)
    return found


class KeyVariant(StrEnum):
    NARROW = 'narrow'
    WIDEST_WORKER = 'widest_worker'
    WIDEST_IMPORTS = 'widest_imports'

    def of(self, keys: TestKeys) -> str:
        match self:
            case KeyVariant.NARROW:
                return keys.narrow
            case KeyVariant.WIDEST_WORKER:
                return keys.worker
            case KeyVariant.WIDEST_IMPORTS:
                return keys.imports


@dataclass(frozen=True)
class KeyedWindow:
    """A usable observed pass's window, its record (None before any of it is keyed), and whether the pass has a
    second run to compare with its first."""

    window: PassWindow
    record: KeyedPass | None
    second_run: bool = False

    def tree(self, role: TreeRole) -> KeyedTree | UnreadableTree | None:
        """The first tree of *role* in the window as the record holds it."""
        ref = next((tree for tree in self.window.trees if tree.role is role), None)
        return None if ref is None else _keyed(self.record, ref)


@dataclass(frozen=True)
class KeyHeldFigure:
    """How often a sampled test's key held at a merge verify: equal to its key at the window's previous readable
    tree. *on_widest* is the share of those compared that reach a fall-back place at the merge verify.
    *not_yet_keyed* counts the merge verifies not compared yet because they, or a tree before them in their window,
    are not yet keyed; none is compared across a tree not yet keyed."""

    variant: KeyVariant
    held: ModuleShares
    on_widest: ModuleShares
    passes: int
    merge_verifies: int
    unreadable: tuple[str, ...]
    rule_version: int
    not_yet_keyed: int


@dataclass(frozen=True)
class _Comparison:
    """One sampled test compared at a merge verify with the window's previous readable tree."""

    tree: TreeRef
    ref: TestRef
    seconds: float
    keys: TestKeys
    before: TestKeys
    record: KeyedPass

    def held(self, variant: KeyVariant) -> bool:
        return variant.of(self.keys) == variant.of(self.before)


@dataclass(frozen=True)
class MergeVerifyComparisons:
    """Every comparison at a merge verify in the windows, the records they came from, and what was not compared;
    one walk serves every key variant's key-held figure and its split by run reason."""

    comparisons: tuple[_Comparison, ...]
    contributing: tuple[KeyedPass, ...]
    merge_verifies: int
    not_yet_keyed: int
    unreadable: tuple[str, ...]
    any_verify: bool

    def state(self) -> FigureState | None:
        """The state of a figure over these comparisons when there are none to measure."""
        if not self.any_verify:
            return Unproduced('a merge verify in the window of a usable observed pass')
        if not self.comparisons:
            if self.not_yet_keyed:
                return NotYetKeyed()
            return InputUnreadable('the merge-verified trees', _no_comparison(self.unreadable))
        return None


def compare_at_merge_verifies(records: Sequence[KeyedWindow]) -> MergeVerifyComparisons:
    """Each merge verify compared with the previous readable tree of its window; none across a tree not yet keyed."""
    comparisons: list[_Comparison] = []
    contributing: list[KeyedPass] = []
    merge_verifies = not_yet_keyed = 0
    unreadable: dict[str, None] = {}
    any_verify = False
    for keyed in records:
        previous: KeyedTree | None = None
        waiting = compared_here = False
        for ref in keyed.window.trees:
            is_verify = ref.role is TreeRole.MERGE_VERIFY
            any_verify = any_verify or is_verify
            found = _keyed(keyed.record, ref)
            if found is None:
                not_yet_keyed += is_verify
                previous, waiting = None, True
                continue
            if isinstance(found, UnreadableTree):
                unreadable[found.reason] = None
                continue
            if is_verify and previous is None and waiting:
                not_yet_keyed += 1
            if is_verify and previous is not None:
                assert keyed.record is not None
                seconds = keyed.record.sample.tests
                both = [
                    _Comparison(ref, test, seconds[test], found.tests[test], previous.tests[test], keyed.record)
                    for test in found.tests if test in previous.tests
                ]
                comparisons.extend(both)
                merge_verifies += bool(both)
                compared_here = compared_here or bool(both)
            previous, waiting = found, False
        if compared_here:
            assert keyed.record is not None
            contributing.append(keyed.record)
    return MergeVerifyComparisons(
        tuple(comparisons), tuple(contributing), merge_verifies, not_yet_keyed, tuple(unreadable), any_verify,
    )


def key_held(walk: MergeVerifyComparisons, variant: KeyVariant) -> KeyHeldFigure | FigureState:
    state = walk.state()
    if state is not None:
        return state
    held = [_Counted(one.ref, one.seconds, one.held(variant)) for one in walk.comparisons]
    widest = [_Counted(one.ref, one.seconds, bool(one.keys.places)) for one in walk.comparisons]
    return KeyHeldFigure(
        variant, _shares(held, walk.contributing), _shares(widest, walk.contributing), len(walk.contributing),
        walk.merge_verifies, walk.unreadable, walk.contributing[0].rule_version, walk.not_yet_keyed,
    )


@dataclass(frozen=True)
class KeyHeldByReasonFigure:
    """The key-held figure split by each compared test's file's run reason at its merge verify. *merge_verifies*
    counts those whose block decoded and gave a comparison; comparisons at a merge verify with no block, and of a
    test whose file its block does not name, are counted apart; *undecodable* counts the merge verifies whose
    block did not decode, by reason."""

    variant: KeyVariant
    held: Mapping[FileRunCode, ModuleShares]
    merge_verifies: int
    compared_without_block: int
    compared_without_file: int
    undecodable: Mapping[str, int]
    rule_version: int

    def __post_init__(self) -> None:
        object.__setattr__(self, 'held', MappingProxyType(dict(self.held)))
        object.__setattr__(self, 'undecodable', MappingProxyType(dict(self.undecodable)))


def key_held_by_reason(
    walk: MergeVerifyComparisons, variant: KeyVariant, reasons: Mapping[int, MergeVerifyReasons],
) -> KeyHeldByReasonFigure | FigureState:
    state = walk.state()
    if state is not None:
        return state
    counted: dict[FileRunCode, list[_Counted]] = {}
    contributing: dict[int, KeyedPass] = {}
    decoded: set[int] = set()
    counted_at: set[int] = set()
    undecodable: dict[int, str] = {}
    without_block = without_file = 0
    for one in walk.comparisons:
        event, found = _reasons_at(one.tree, reasons)
        match found:
            case NoBlock():
                without_block += 1
            case Undecodable(detail=detail):
                undecodable[event] = detail
            case FileReasons():
                decoded.add(event)
                resolved = file_of(one.ref, found)
                if isinstance(resolved, NoFileForTest):
                    without_file += 1
                    continue
                counted.setdefault(resolved.code, []).append(_Counted(one.ref, one.seconds, one.held(variant)))
                counted_at.add(event)
                contributing.setdefault(id(one.record), one.record)
    if not decoded and not undecodable:
        return Unproduced("a merge verify's schedule block with each file's run reason")
    if not counted:
        details = '; '.join(dict.fromkeys(undecodable.values())) or "no compared test's file is named by its block"
        return InputUnreadable("the merge verifies' schedule blocks", details)
    by_reason: dict[str, int] = {}
    for detail in undecodable.values():
        by_reason[detail] = by_reason.get(detail, 0) + 1
    records = tuple(contributing.values())
    return KeyHeldByReasonFigure(
        variant,
        {code: _shares(counted[code], records) for code in sorted(counted, key=run_code_label)},
        len(counted_at),
        without_block,
        without_file,
        by_reason,
        records[0].rule_version,
    )


def _reasons_at(tree: TreeRef, reasons: Mapping[int, MergeVerifyReasons]) -> tuple[int, MergeVerifyReasons]:
    if tree.event is None:
        return -1, NoBlock()
    return tree.event.event_id, reasons.get(tree.event.event_id, NoBlock())


def run_code_label(code: FileRunCode) -> str:
    """A run-reason category as the report prints it: the reason's value, and a VALUE file's extras."""
    if code.reason is None:
        return 'left out'
    extras = [words for flag, words in ((code.bound_due, 'bound-due'), (code.rotation_turn, 'on its rotation turn'))
              if flag]
    return ', '.join([str(code.reason), *extras])


def _keyed(record: KeyedPass | None, ref: TreeRef) -> KeyedTree | UnreadableTree | None:
    """What *record* holds for *ref*; None while not yet keyed."""
    if record is None:
        return None if ref.commit is not None else UnreadableTree(NO_MERGE_SHA)
    return record.keyed(ref)


def _no_comparison(unreadable: Sequence[str]) -> str:
    return '; '.join(unreadable) or 'no sampled test was keyed at both a merge verify and the tree before it'


class SampleKind(StrEnum):
    CONSECUTIVE_PASSES = 'consecutive_passes'
    SECOND_RUN = 'second_run'


@dataclass(frozen=True)
class SameKeyFigure:
    """Sampled tests whose key held while their observed inputs differed, by the field that differed: between a
    pass and the next one at their two heads, or between a pass's first and second run. Nothing is marked or filed.
    *not_yet_keyed* counts the passes whose comparison is not made yet."""

    variant: KeyVariant
    kind: SampleKind
    any_field: ModuleShares
    by_field: Mapping[str, ModuleShares]
    passes: int
    rule_version: int
    not_yet_keyed: int

    def __post_init__(self) -> None:
        object.__setattr__(self, 'by_field', MappingProxyType(dict(self.by_field)))


@dataclass(frozen=True)
class _Compared:
    """One sampled test compared across two observations: whether its key held, and the fields that differ."""

    ref: TestRef
    seconds: float
    same_key: bool
    fields: tuple[str, ...]


_SAME_KEY_SOURCES = MappingProxyType({
    SampleKind.CONSECUTIVE_PASSES: 'a next usable observed pass to compare with',
    SampleKind.SECOND_RUN: 'a second run of a usable observed pass',
})


def same_key_different_inputs(
    records: Sequence[KeyedWindow], variant: KeyVariant, kind: SampleKind,
) -> SameKeyFigure | FigureState:
    candidates = [keyed for keyed in records if _has_sample(keyed, kind)]
    if not candidates:
        return Unproduced(_SAME_KEY_SOURCES[kind])
    compared: list[_Compared] = []
    contributing: list[KeyedPass] = []
    not_yet_keyed = 0
    for keyed in candidates:
        found = _compare(keyed, variant, kind)
        if found is None:
            not_yet_keyed += 1
        elif found:
            assert keyed.record is not None
            compared.extend(found)
            contributing.append(keyed.record)
    if not compared:
        return NotYetKeyed() if not_yet_keyed else InputUnreadable('the keyed heads', 'no sampled test was keyed at both')
    fields = sorted({name for one in compared if one.same_key for name in one.fields})
    return SameKeyFigure(
        variant,
        kind,
        _shares((_Counted(one.ref, one.seconds, one.same_key and bool(one.fields)) for one in compared), contributing),
        {
            name: _shares((_Counted(one.ref, one.seconds, one.same_key and name in one.fields) for one in compared), contributing)
            for name in fields
        },
        len(contributing),
        contributing[0].rule_version,
        not_yet_keyed,
    )


def _has_sample(keyed: KeyedWindow, kind: SampleKind) -> bool:
    if kind is SampleKind.SECOND_RUN:
        return keyed.second_run
    return keyed.window.trees[-1].role is TreeRole.NEXT_HEAD


def _compare(keyed: KeyedWindow, variant: KeyVariant, kind: SampleKind) -> list[_Compared] | None:
    """The window's tests compared for *kind*; None while the comparison is not yet keyed."""
    record = keyed.record
    head = keyed.tree(TreeRole.HEAD)
    other = head if kind is SampleKind.SECOND_RUN else keyed.tree(TreeRole.NEXT_HEAD)
    differs = None if record is None else (
        record.second_run_differs if kind is SampleKind.SECOND_RUN else record.next_pass_differs
    )
    if record is None or differs is None or head is None or other is None:
        return None
    if not isinstance(head, KeyedTree) or not isinstance(other, KeyedTree):
        return []
    return [
        _Compared(ref, record.sample.tests[ref], variant.of(head.tests[ref]) == variant.of(other.tests[ref]), fields)
        for ref, fields in differs.items()
        if ref in head.tests and ref in other.tests
    ]


@dataclass(frozen=True)
class BlockedAtLoadFigure:
    """The newest usable observed pass's sampled tests blocked at load, and the owners whose loads block them."""

    blocked: ModuleShares
    owners: tuple[LoadOwner, ...]
    rule_version: int


def blocked_at_load(records: Sequence[KeyedWindow]) -> BlockedAtLoadFigure | FigureState:
    newest = _newest_record(records)
    if not isinstance(newest, KeyedPass):
        return newest
    if newest.blocked_at_load is None:
        return NotYetKeyed()
    if not newest.sample.tests:
        return Unproduced('a sampled test in the newest usable observed pass')
    blocked = newest.blocked_at_load
    counted = (_Counted(ref, seconds, bool(blocked.get(ref))) for ref, seconds in newest.sample.tests.items())
    owners = tuple(sorted({owner for found in blocked.values() for owner in found}))
    return BlockedAtLoadFigure(_shares(counted, [newest]), owners, newest.rule_version)


@dataclass(frozen=True)
class LoadRecordsFigure:
    """The newest usable observed pass's module contents recorded more than once, and how their records differ;
    pass-wide counts of contents, not of tests, so by count only."""

    summary: LoadRecordSummary
    rule_version: int


def differing_load_records(records: Sequence[KeyedWindow]) -> LoadRecordsFigure | FigureState:
    newest = _newest_record(records)
    if not isinstance(newest, KeyedPass):
        return newest
    return NotYetKeyed() if newest.load_records is None else LoadRecordsFigure(newest.load_records, newest.rule_version)


def _newest_record(records: Sequence[KeyedWindow]) -> KeyedPass | FigureState:
    if not records:
        return Unproduced('a usable observed pass')
    record = records[-1].record
    return NotYetKeyed() if record is None else record


@dataclass(frozen=True)
class PlaceRow:
    """A fall-back place a module's sampled tests reach at the newest usable observed pass's head: the sampled
    tests reaching it, the module's test seconds it reaches (scaled from the sample to the population), that
    share of the module's test time, and whether the share reaches PLACE_MARK_SHARE."""

    place: Place
    module: str
    tests: int
    seconds: float
    share: float
    marked: bool


@dataclass(frozen=True)
class WidestKeyTable:
    """Table 4: one row per (place, module), largest first, and how many of the tree's places no sampled test reaches."""

    rows: tuple[PlaceRow, ...]
    unreached: int
    places_in_tree: int
    rule_version: int


def widest_key_table(records: Sequence[KeyedWindow]) -> WidestKeyTable | FigureState:
    if not records:
        return Unproduced('a usable observed pass')
    newest = records[-1]
    head = newest.tree(TreeRole.HEAD)
    if head is None:
        return NotYetKeyed()
    if isinstance(head, UnreadableTree):
        return InputUnreadable(newest.window.head, head.reason)
    assert newest.record is not None
    sample = newest.record.sample
    sampled_seconds: dict[str, float] = {}
    for ref, seconds in sample.tests.items():
        sampled_seconds[ref.module] = sampled_seconds.get(ref.module, 0.0) + seconds
    reaching: dict[tuple[Place, str], Tally] = {}
    for ref, keys in head.tests.items():
        for place in keys.places:
            reaching[place, ref.module] = reaching.get((place, ref.module), _NONE) + Tally(1, sample.tests[ref])
    rows = []
    for (place, module), tally in reaching.items():
        share = tally.seconds / sampled_seconds[module] if sampled_seconds[module] else 0.0
        population = sample.population.get(module)
        scaled = share * population.seconds if population is not None else tally.seconds
        rows.append(PlaceRow(place, module, int(tally.tests), scaled, share, share >= PLACE_MARK_SHARE))
    rows.sort(key=lambda row: (-row.seconds, row.place, row.module))
    reached = {place for place, _ in reaching}
    return WidestKeyTable(
        tuple(rows), max(0, head.places_in_tree - len(reached)), head.places_in_tree, newest.record.rule_version,
    )


@dataclass(frozen=True)
class AddedPlace:
    """A place a landing added, and the sampled seconds reaching it at the landing's keyed tree, or not yet keyed."""

    place: Place
    seconds: float | NotYetKeyed


@dataclass(frozen=True)
class LandingRow:
    landing: LandingPlaces | UnreadableLanding
    added: tuple[AddedPlace, ...]


@dataclass(frozen=True)
class LandingsFigure:
    """The computed landings on main's first-parent line since the oldest usable observed pass's head, oldest
    first, and how many landings on that line are not computed yet; a landings record is read only at the current
    rule version."""

    rows: tuple[LandingRow, ...]
    not_yet_keyed: int
    rule_version: int = RULE_VERSION


def places_per_landing(
    line: Sequence[Landing],
    stored: Mapping[str, LandingPlaces | UnreadableLanding],
    records: Sequence[KeyedWindow],
) -> LandingsFigure | FigureState:
    """The rows of *line*'s landings found in *stored*, in the line's order; the line sets order and scope."""
    if not line:
        return Unproduced("a landing on main since the oldest usable observed pass's head")
    computed = [stored[landing.commit] for landing in line if landing.commit in stored]
    if not computed:
        return NotYetKeyed()
    return LandingsFigure(tuple(_landing_row(landing, records) for landing in computed), len(line) - len(computed))


def _landing_row(landing: LandingPlaces | UnreadableLanding, records: Sequence[KeyedWindow]) -> LandingRow:
    if isinstance(landing, UnreadableLanding):
        return LandingRow(landing, ())
    tree = _newest_keyed_at(landing.commit, records)
    return LandingRow(landing, tuple(
        AddedPlace(place, NotYetKeyed() if tree is None else _reaching(place, *tree)) for place in landing.added
    ))


def _newest_keyed_at(commit: str, records: Sequence[KeyedWindow]) -> tuple[KeyedTree, KeyedPass] | None:
    for keyed in reversed(records):
        tree = None if keyed.record is None else keyed.record.trees.get(commit)
        if isinstance(tree, KeyedTree):
            assert keyed.record is not None
            return tree, keyed.record
    return None


def _reaching(place: Place, tree: KeyedTree, record: KeyedPass) -> float:
    return sum(record.sample.tests[ref] for ref, keys in tree.tests.items() if place in keys.places)


@dataclass(frozen=True)
class FigureInputs:
    """What the figures read: the observed tree, the main checkout whose records and runs.db they use, the keying
    budgets, the time they are measured at, the ref of main the landings run up to, and the time budget after which
    keying starts no more work."""

    tree: Path
    main_checkout: Path
    runs_db: Path
    keying: KeyingLimits
    now: datetime
    main_ref: str
    budget: RunBudget = field(default_factory=RunBudget.unbounded)


@dataclass(frozen=True)
class Figures:
    """This run's keying progress, the sample spec, the trees the records hold as unreadable, and every figure,
    each measured or in its state."""

    progress: KeyingRun
    sample: SampleSpec
    key_held: Mapping[KeyVariant, KeyHeldFigure | FigureState]
    key_held_by_reason: Mapping[KeyVariant, KeyHeldByReasonFigure | FigureState]
    same_key: Mapping[tuple[KeyVariant, SampleKind], SameKeyFigure | FigureState]
    blocked: BlockedAtLoadFigure | FigureState
    load_records: LoadRecordsFigure | FigureState
    widest_key_table: WidestKeyTable | FigureState
    landings: LandingsFigure | FigureState
    unreadable_trees: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'key_held', MappingProxyType(dict(self.key_held)))
        object.__setattr__(self, 'key_held_by_reason', MappingProxyType(dict(self.key_held_by_reason)))
        object.__setattr__(self, 'same_key', MappingProxyType(dict(self.same_key)))


def measure_figures(inputs: FigureInputs, read: ReadPasses | NoProducer) -> Figures:
    """Advance the keying of *read*'s observed passes and measure the figures from what is kept."""
    observed = read.observed if isinstance(read, ReadPasses) else ()
    git = GitCli(inputs.main_checkout)
    progress = advance(
        observed, inputs.runs_db, inputs.tree, inputs.main_checkout, git, inputs.keying,
        now=inputs.now, main_ref=inputs.main_ref, budget=inputs.budget,
    )
    spec = SampleSpec(inputs.keying.files_per_module)
    if not observed:
        return _every_figure(progress, spec, Unproduced('an observed pass'))
    if not isinstance(progress, KeyingProgress):
        return _every_figure(progress, spec, NoUsablePass(_unusable_reasons(observed[-1])))
    records = _keyed_windows(observed, progress)
    events_state = _events_state(progress, inputs.runs_db)
    reasons = {} if events_state is not None else read_run_reasons(_window_merge_verifies(records), git)
    walk = compare_at_merge_verifies(records)
    return Figures(
        progress=progress,
        sample=spec,
        key_held={
            variant: key_held(walk, variant) if events_state is None else events_state for variant in KeyVariant
        },
        key_held_by_reason={
            variant: key_held_by_reason(walk, variant, reasons) if events_state is None else events_state
            for variant in KeyVariant
        },
        same_key={
            (variant, kind): same_key_different_inputs(records, variant, kind)
            for variant in KeyVariant for kind in SampleKind
        },
        blocked=blocked_at_load(records),
        load_records=differing_load_records(records),
        widest_key_table=widest_key_table(records),
        landings=_landings_figure(progress, inputs.main_checkout, records),
        unreadable_trees=_unreadable_trees(records),
    )


def _every_figure(progress: KeyingRun, spec: SampleSpec, state: FigureState) -> Figures:
    return Figures(
        progress, spec, dict.fromkeys(KeyVariant, state), dict.fromkeys(KeyVariant, state),
        {(variant, kind): state for variant in KeyVariant for kind in SampleKind},
        state, state, state, state,
    )


def _unusable_reasons(stored: StoredPass) -> tuple[str, ...]:
    usability = observed_usability(stored.record)
    return usability.missing if isinstance(usability, Unusable) else ()


def _keyed_windows(observed: Sequence[StoredPass], progress: KeyingProgress) -> list[KeyedWindow]:
    """Each window of the keying run with the record it left, so no record is decoded twice in one run."""
    by_directory = {stored.directory: stored for stored in observed}
    return [
        KeyedWindow(
            window,
            progress.records.get(window.pass_directory.name),
            bool(second_run_modules(by_directory[window.pass_directory])),
        )
        for window in progress.windows
    ]


def _unreadable_trees(records: Sequence[KeyedWindow]) -> tuple[str, ...]:
    found = {
        tree.reason: None
        for keyed in records if keyed.record is not None
        for tree in keyed.record.trees.values() if isinstance(tree, UnreadableTree)
    }
    return tuple(found)


def _events_state(progress: KeyingProgress, runs_db: Path) -> FigureState | None:
    """The state of every figure read at the merge verifies when their events were not read; None when they were."""
    match progress.events:
        case NoEvents():
            return Unproduced(str(runs_db))
        case EventsUnreadable(error=error):
            return InputUnreadable(str(runs_db), error)
        case MergeVerifies():
            return None


def _window_merge_verifies(records: Sequence[KeyedWindow]) -> list[MergeVerify]:
    found = {ref.event.event_id: ref.event for keyed in records for ref in keyed.window.trees if ref.event is not None}
    return list(found.values())


def _landings_figure(
    progress: KeyingProgress, main_checkout: Path, records: Sequence[KeyedWindow],
) -> LandingsFigure | FigureState:
    match progress.landings_line:
        case NotOnLine(reason=reason):
            return InputUnreadable('the first-parent line of main', reason)
        case Landings(landings=line):
            stored = read_landings(main_checkout)
            if isinstance(stored, LandingsRecord):
                return places_per_landing(line, stored.landings, records)
            if stored.kind is RecordAbsentKind.MALFORMED:
                return InputUnreadable(stored.reason, 'the landings record does not decode')
            return places_per_landing(line, {}, records)



TABLE_4_HEADING = 'Table 4: On the widest key'
KEY_HELD_HEADING = 'Key held at a merge verify'
KEY_HELD_BY_REASON_HEADING = "Key held at a merge verify, by the schedule's run reason"
SAME_KEY_HEADING = 'Same key, different inputs'
BLOCKED_HEADING = 'Sampled tests blocked at load, in the newest usable observed pass'
LOAD_RECORDS_HEADING = 'Load records that differ, in the newest usable observed pass'
LANDINGS_HEADING = 'Fall-back places added and removed per landing on main'
KEYING_HEADING = 'Keying'
LIMITS_HEADING = 'Limits'

LIMITS = (
    'The first figure assumes a pass earned at the previous merge verify; it is not a measured hit rate.',
    "An observation is of the observed pass's run, not of a gate run: a gate run may execute and read otherwise.",
    'One observed pass a day does not see a key that moves and moves back between two passes.',
    'One pass in seven runs plain, so about once a week one observed pass covers two days of trees.',
)
"""Each limit of the figures as one sentence: A7.6's words, the reading of 2026-12-10, and A7.22's plain passes."""


def figure_lines(figures: Figures) -> Iterator[str]:
    """Each figure's heading and its state or rows, then the keying block and the Limits; printing is the last
    step, so every line here is built from the typed figures."""
    yield TABLE_4_HEADING
    yield from _figure_body(figures.widest_key_table, _table_4_lines)
    for variant, held in figures.key_held.items():
        yield f'{KEY_HELD_HEADING}, {variant} key'
        yield from _figure_body(held, _key_held_lines)
    for variant, split in figures.key_held_by_reason.items():
        yield f'{KEY_HELD_BY_REASON_HEADING}, {variant} key'
        yield from _figure_body(split, _key_held_by_reason_lines)
    for (variant, kind), same in figures.same_key.items():
        yield f'{SAME_KEY_HEADING}, {variant} key, {kind}'
        yield from _figure_body(same, _same_key_lines)
    yield BLOCKED_HEADING
    yield from _figure_body(figures.blocked, _blocked_lines)
    yield LOAD_RECORDS_HEADING
    yield from _figure_body(figures.load_records, _load_records_lines)
    yield LANDINGS_HEADING
    yield from _figure_body(figures.landings, _landings_lines)
    yield KEYING_HEADING
    yield from _keying_lines(figures)
    yield LIMITS_HEADING
    yield from (f'  {sentence}' for sentence in LIMITS)


_F = TypeVar('_F')


def _figure_body(figure: _F | FigureState, measured: Callable[[_F], Iterator[str]]) -> Iterator[str]:
    match figure:
        case Unproduced() | NoUsablePass() | NotYetKeyed() | InputUnreadable():
            yield from state_lines(figure)
        case _:
            yield from measured(figure)


_MEASURE_WORDS = MappingProxyType({Measure.SECONDS: ('by test time', 's'), Measure.COUNT: ('by count', 'tests')})


def _share_lines(label: str, shares: ModuleShares) -> Iterator[str]:
    """*label*'s share by test time and by count, pooled and then per module."""
    for measure, (words, unit) in _MEASURE_WORDS.items():
        parts = [f'pooled {_ratio(shares.pooled, measure, unit)}']
        parts.extend(f'{module} {_ratio(share, measure, unit)}' for module, share in shares.modules.items())
        yield f'  {label}, {words}: ' + '; '.join(parts)


def _ratio(share: Share, measure: Measure, unit: str) -> str:
    ratio = share.ratio(measure)
    if ratio is None:
        return 'none compared'
    return f'{ratio:.1%} ({share.part.of(measure):.1f} of {share.whole.of(measure):.1f} {unit})'


def _key_held_lines(figure: KeyHeldFigure) -> Iterator[str]:
    yield (
        f'  from {figure.passes} observed passes and {figure.merge_verifies} merge verifies, '
        f'rule version {figure.rule_version}'
    )
    yield from _share_lines('held', figure.held)
    yield from _share_lines('on the widest key', figure.on_widest)
    if figure.unreadable:
        yield f'  merge-verified trees that could not be read: {len(figure.unreadable)}'
    yield from _not_yet_keyed_line(figure.not_yet_keyed, 'merge verifies')


def _key_held_by_reason_lines(figure: KeyHeldByReasonFigure) -> Iterator[str]:
    yield f'  from {figure.merge_verifies} merge verifies with a schedule block, rule version {figure.rule_version}'
    for code, shares in figure.held.items():
        yield from _share_lines(f'held, {run_code_label(code)}', shares)
    yield f'  compared at merge verifies with no schedule block: {figure.compared_without_block}'
    if figure.compared_without_file:
        yield f'  compared tests whose file the schedule block does not name: {figure.compared_without_file}'
    if figure.undecodable:
        yield f'  merge verifies whose schedule block could not be decoded: {sum(figure.undecodable.values())}'
        yield from (f'    {count}: {reason}' for reason, count in figure.undecodable.items())


def _same_key_lines(figure: SameKeyFigure) -> Iterator[str]:
    yield f'  from {figure.passes} observed passes, rule version {figure.rule_version}'
    yield from _share_lines('same key, an input differed', figure.any_field)
    for name, shares in figure.by_field.items():
        yield from _share_lines(f'same key, {name} differed', shares)
    yield from _not_yet_keyed_line(figure.not_yet_keyed, 'comparisons')


def _blocked_lines(figure: BlockedAtLoadFigure) -> Iterator[str]:
    yield f'  rule version {figure.rule_version}'
    yield from _share_lines('blocked at load', figure.blocked)
    yield from (f'  blocked by the load of {owner.kind} {owner.name}' for owner in figure.owners)


def _load_records_lines(figure: LoadRecordsFigure) -> Iterator[str]:
    summary = figure.summary
    yield f'  rule version {figure.rule_version}'
    yield f'  module contents recorded more than once: {summary.compared}; their records differ: {summary.differing}'
    yield from (f'    {name} differs: {count}' for name, count in summary.by_field.items())
    yield f'  loads with no object id: {summary.without_object_id}; library package loads: {summary.package_loads}'


def _table_4_lines(table: WidestKeyTable) -> Iterator[str]:
    yield (
        f'  rule version {table.rule_version}; {table.places_in_tree} fall-back places in the tree, '
        f'{table.unreached} reached by no sampled test'
    )
    for row in table.rows:
        mark = 'MARKED ' if row.marked else ''
        yield (
            f'  {mark}{_place_text(row.place)}: {row.module}, {row.tests} sampled tests, {row.seconds:.1f} s, '
            f"{row.share:.1%} of the module's test time"
        )


def _landings_lines(figure: LandingsFigure) -> Iterator[str]:
    yield f'  rule version {figure.rule_version}'
    for row in figure.rows:
        landing = row.landing
        if isinstance(landing, UnreadableLanding):
            yield f'  {landing.commit}: {STATE_TEXT[SectionState.INPUT_UNREADABLE]}: {landing.reason}'
            continue
        yield f'  {landing.commit}: {len(landing.added)} added, {len(landing.removed)} removed'
        for added in row.added:
            reaching = (
                STATE_TEXT[SectionState.NOT_YET_KEYED] if isinstance(added.seconds, NotYetKeyed)
                else f'{added.seconds:.1f} sampled s reach it'
            )
            yield f'    added {_place_text(added.place)}: {reaching}'
        yield from (f'    removed {_place_text(place)}' for place in landing.removed)
    yield from _not_yet_keyed_line(figure.not_yet_keyed, 'landings')


def _not_yet_keyed_line(count: int, what: str) -> Iterator[str]:
    """A measured figure's work still remaining, so a partial figure is never printed as complete (INV-11)."""
    if count:
        yield f'  {STATE_TEXT[SectionState.NOT_YET_KEYED]}: {count} {what}'


def _place_text(place: Place) -> str:
    return f'{place.path} {place.qualname} ({place.reason})'


def _keying_lines(figures: Figures) -> Iterator[str]:
    yield f'  sample: every test of {figures.sample.files_per_module} files per module'
    match figures.progress:
        case NothingToKey():
            yield f'  {STATE_TEXT[SectionState.NO_PRODUCER]}: a usable observed pass to key'
        case KeyingProgress() as progress:
            yield (
                f'  units keyed this run: {progress.units_keyed}; units remaining: {progress.units_remaining} '
                '(a unit keys one pair or makes one comparison)'
            )
            yield (
                f'  landings computed this run: {progress.landings_computed}; '
                f'landings remaining: {progress.landings_remaining}'
            )
            yield from (f'  record rebuilt: {reason}' for reason in progress.rebuilt)
            yield from (f'  observations not read: {reason}' for reason in progress.unreadable_observations)
            if progress.stopped is not None:
                yield f'  keying stopped: {progress.stopped}'
    yield f'  trees that could not be read: {len(figures.unreadable_trees)}'
    yield from (f'    {reason}' for reason in figures.unreadable_trees)
