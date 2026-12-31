"""A task per divergence, for an agent to fix at the root, and a cap on them
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 On every divergence, step 3, and Storms).

Admission evicts and pins; this module files. _TABLE is A8.6's table: each kind's DefectTable, whose
instrument says into whose store its tasks go, dark-factory's or the project's own. A *site* is a kind and
the program or script it is about, and has at most one open task, which every pin of the site holds.

A pass starts from the registry's pins, so nothing a restart or a failure interrupted is lost, and does
four things. It reads the live status of every task a pin holds, a cancelled one counting as closed. It
clears the task of each pin that diverged after that task closed, since the fix did not hold. It lifts
the pins that lift (pins.py). And it files the pins without a task through defect_filing.py::file_rows,
which finds the site's open task or files one. Whatever cannot be done is logged, leaves the pins as they
are, and is tried again by the next pass. Every verify that brings a complete report asks for a pass,
which runs in the background, one at a time: talking to the task server may take minutes, and no verdict
waits for it.

A class files at most TASKS_A_DAY tasks a day, over both stores, counted in its registry row. What is
over that is listed in one summary task a day, class and store, which carries the finding keys of the
sites it lists: so it is their open task, for the lookup as for their pins. It is submitted with both, so
its sites follow its ticket, on a later day too, and get no tasks of their own while it is undecided. The
curator may fold it into another open task, which then is the summary: so a pass only ever adds its own
sites to the end of the details, whose other text may be another author's. Once it has closed it lists no more,
and the next pass files another.

The task store keeps no closing time. A closed task's updatedAt stands for it: any later write moves it,
so it is never before the closing and a pin can only lift late. That a pin needs a new filing is kept by
clearing its task at once, before a later write can hide it, and filing itself never writes to a closed task
(defect_filing.py::Instrument.unwritten_after). A task may be created and closed before a pass
learns that its ticket became it. Its pins get it all the same, and the next pass, which reads when it
closed, clears it from those that diverged later.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Final, NamedTuple

from shared.finding_area import REPO_AREA
from shared.project_id import project_id_for_root
from shared.project_layout import CheckoutRootError
from shared.task_statuses import TERMINAL

from orchestrator.evals.paths import project_checkout
from orchestrator.verify_cache.defect_filing import (
    DefectRow,
    DefectTable,
    Filed,
    FilingNotStarted,
    FilingRun,
    Instrument,
    RowOutcome,
    TaskStore,
    TestUnitDaySite,
    TestUnitSite,
    carry_keys,
    file_rows,
    site_key,
)
from orchestrator.verify_cache.instants import utc_now
from orchestrator.verify_cache.task_server import Answer, open_task_server
from orchestrator.verify_cache.units.documents import (
    Divergence,
    DivergenceKind,
    TestUnitClass,
    rust_unit_program,
)
from orchestrator.verify_cache.units.evidence import Evidence, EvidenceFiles, NoEvidence
from orchestrator.verify_cache.units.pins import Pin, PinSubject, TaskRef, subject_kind_of
from orchestrator.verify_cache.units.store import TestUnitStore

logger = logging.getLogger(__name__)

DARK_FACTORY: Final = 'dark_factory'
#: How many tasks a class files a day, its summaries apart (A8.6 Storms).
TASKS_A_DAY: Final = 10
#: How many sites a summary's details list, over every pass that adds to them, before the rest are only counted.
SITES_LISTED: Final = 100
#: For how long a key the curator dropped is not submitted again.
_DROPPED_FOR_HOURS: Final = 24.0
#: How old evidence no pin refers to must be to go: a verify writes it just before its pin.
_UNPINNED_FOR: Final = timedelta(hours=1)


class _KindFiling(NamedTuple):
    """How a kind of divergence is filed: its table, and what its task says it is evidence of."""

    table: DefectTable
    says: str


_TABLE: Final[Mapping[DivergenceKind, _KindFiling]] = MappingProxyType({
    DivergenceKind.MISSED_INPUT: _KindFiling(
        DefectTable.TEST_UNIT_MISSED_INPUT,
        'A unit whose recording held was run and failed, and two of its later runs failed too. The test '
        'depends on something that was not observed, so a replay of it would have hidden the failure. Find '
        'what it is and make the cache observe it.',
    ),
    DivergenceKind.UNSTABLE_OBSERVATIONS: _KindFiling(
        DefectTable.TEST_UNIT_UNSTABLE_OBSERVATIONS,
        'A unit whose recording held was run and passed, but read the content of a file its recording does '
        'not name. Something that decides what the test reads was not observed. Find what it is and make the '
        'cache observe it.',
    ),
    DivergenceKind.UNCLASSIFIED: _KindFiling(
        DefectTable.TEST_UNIT_UNCLASSIFIED,
        'A unit whose recording held was run and failed, and its later runs did not settle whether it fails '
        'again. Find out whether the cache missed an input or the test gives different results on the same '
        'inputs, and fix that.',
    ),
    DivergenceKind.UNSTABLE_RESULT: _KindFiling(
        DefectTable.TEST_UNIT_UNSTABLE_RESULT,
        'A unit whose recording held was run and failed, and then two of its later runs passed. The test '
        'gives different results on the same inputs. Make it give one.',
    ),
    DivergenceKind.WRONG_BUILD: _KindFiling(
        DefectTable.TEST_UNIT_WRONG_BUILD,
        'A build recording held, the program was built anyway, and its content or its list of tests '
        'differed. The inputs the project lists for the program leave something out. Find what it is and '
        'list it.',
    ),
    DivergenceKind.SHARED_PATH: _KindFiling(
        DefectTable.TEST_UNIT_SHARED_PATH,
        'A unit replayed or was left out, and an answer it had been given about a place verifies can write '
        'had changed by the end. The test reads what another test or another verify writes. Give it a place '
        'of its own.',
    ),
})
#: The two sides and the table of each one's summaries. Dark-factory's comes first: a missed input is
#: what keeps a class from turning on, so it is not to wait for the day's last tasks.
_SUMMARIES: Final[Mapping[Instrument, DefectTable]] = MappingProxyType({
    Instrument.TEST_UNITS_CACHE: DefectTable.TEST_UNIT_CACHE_STORM,
    Instrument.TEST_UNITS_PROJECT: DefectTable.TEST_UNIT_PROJECT_STORM,
})


@dataclass(frozen=True)
class _Site:
    """What one task is about: a kind of divergence, and the program of a Rust unit or of a wrong build,
    or else the script or command itself."""

    unit_class: TestUnitClass
    kind: DivergenceKind
    program: str

    @classmethod
    def of(cls, unit_class: TestUnitClass, kind: DivergenceKind, subject: str) -> _Site:
        names_a_test = unit_class is TestUnitClass.RUST and subject_kind_of(kind) is PinSubject.TEST_UNIT
        return cls(unit_class, kind, rust_unit_program(subject) if names_a_test else subject)

    @classmethod
    def of_pin(cls, pin: Pin) -> _Site:
        return cls.of(pin.unit_class, pin.divergence, pin.subject)

    @property
    def instrument(self) -> Instrument:
        return _TABLE[self.kind].table.instrument


class _RepoArea:
    """Contract §3's rule for a site of the test-unit cache, which no member directory contains."""

    def area_of(self, anchor: str) -> str:
        return REPO_AREA


_AREA: Final = _RepoArea()


def dark_factory_root_for(project_root: Path) -> Path:
    """Dark-factory's root as the dispatcher of *project_root* finds it: that root itself when it is
    dark-factory's, else the main checkout this code runs from, or a known project root, whichever has
    dark-factory's id. A runner's gate checkout has another. Raises CheckoutRootError when none has it."""
    return project_root if project_id_for_root(project_root) == DARK_FACTORY else project_checkout(DARK_FACTORY)


class _Passes:
    """The task that makes the passes asked for, and the run the next one is for, if one is asked for."""

    def __init__(self) -> None:
        self.making: asyncio.Task[None] | None = None
        self.asked_for: str | None = None


@dataclass(frozen=True, eq=False)
class DivergenceFiling:
    """How the dispatcher of *project_root* files its divergences: from the pins in *store*, with what
    *evidence* keeps of them, through the task server at *task_server_url*."""

    project_root: Path
    store: TestUnitStore
    evidence: EvidenceFiles
    task_server_url: str
    dark_factory_root: Callable[[], Path]
    clock: Callable[[], datetime] = utc_now
    _passes: _Passes = field(default_factory=_Passes, init=False, repr=False)

    @classmethod
    def on_dispatcher(cls, project_root: Path, *, store: TestUnitStore, task_server_url: str) -> DivergenceFiling:
        return cls(
            project_root, store, EvidenceFiles.of(project_root), task_server_url,
            dark_factory_root=lambda: dark_factory_root_for(project_root),
        )

    async def keep_evidence(self, divergences: Iterable[Divergence]) -> None:
        """Keep the last of *divergences* for each site, before they are pinned. A fault is logged: it
        costs the task its evidence and nothing else."""
        latest = {_Site.of(one.unit_class, one.kind, one.subject): one for one in divergences}
        if latest:
            await asyncio.to_thread(self._keep, latest, self.clock())

    def _keep(self, latest: Mapping[_Site, Divergence], now: datetime) -> None:
        for site, divergence in latest.items():
            try:
                self.evidence.keep(self._key(site), Evidence(divergence, now))
            except (OSError, ValueError) as exc:
                logger.warning('verify_cache.units.evidence_not_kept subject=%s: %s', divergence.subject, exc)

    def ask(self, run_id: str) -> None:
        """Have a pass made for run *run_id* in the background: now, or once the one being made ends. One
        pass answers everything asked for before it began."""
        self._passes.asked_for = run_id
        if self._passes.making is None or self._passes.making.done():
            self._passes.making = asyncio.create_task(self._make_passes(), name='test-unit divergence filing')

    async def _make_passes(self) -> None:
        while (run_id := self._passes.asked_for) is not None:
            self._passes.asked_for = None
            try:
                await self.run_pass(run_id)
            except Exception as exc:
                logger.warning('verify_cache.units.filing_failed run=%s: %s: %s', run_id, type(exc).__name__, exc)

    async def settled(self) -> None:
        """Wait until no pass is being made or asked for."""
        if self._passes.making is not None:
            await asyncio.wait({self._passes.making})

    async def run_pass(self, run_id: str) -> None:
        """Read the pins' tasks, clear and lift what they say, and file what has none, for run *run_id*."""
        pins = await self.store.pins()
        roots = self._roots() if pins else {}
        if closed_at := await self._closing_times(pins, roots, run_id):
            await self.store.release_pins(closed_at)
            await self.store.lift_pins(closed_at)
            pins = await self.store.pins()
        await asyncio.to_thread(self._drop_unpinned_evidence, pins)
        unfiled: dict[_Site, list[Pin]] = {}
        for pin in pins:
            if pin.task is None:
                unfiled.setdefault(_Site.of_pin(pin), []).append(pin)
        awaited = self._awaited(unfiled)
        for instrument in _SUMMARIES:
            for unit_class in TestUnitClass:
                sites = {site: held for site, held in unfiled.items()
                         if site.instrument is instrument and site.unit_class is unit_class}
                if sites and (root := roots.get(instrument.files_into)) is not None:
                    await self._file(instrument, root, sites, awaited, run_id)

    def _roots(self) -> Mapping[TaskStore, Path]:
        """The root of each side's project; dark-factory's is left out, and why is logged, when it cannot
        be found."""
        roots = {TaskStore.PROJECT: self.project_root}
        try:
            roots[TaskStore.DARK_FACTORY] = self.dark_factory_root()
        except CheckoutRootError as exc:
            logger.warning('verify_cache.units.no_dark_factory_root, so its divergences are not filed: %s', exc)
        return roots

    # --- the tasks the pins hold -----------------------------------------------------------------

    async def _closing_times(
        self, pins: Sequence[Pin], roots: Mapping[TaskStore, Path], run_id: str,
    ) -> Mapping[TaskRef, datetime]:
        """When each closed task that a pin holds closed; one that is open, or whose status could not be
        read, is left out, and why it could not is logged."""
        refs = {pin.task for pin in pins if pin.task is not None}
        closed_at: dict[TaskRef, datetime] = {}
        for root in dict.fromkeys(roots.values()):
            asked = sorted((ref for ref in refs if ref.project == project_id_for_root(root)), key=lambda ref: ref.task_id)
            if not asked:
                continue
            async with open_task_server(
                self.task_server_url, root, f'test-unit pins, run {run_id}',
            ) as server:
                answer = await server.call(
                    'get_tasks', {'ids': [ref.task_id for ref in asked], 'fields': ['status', 'updatedAt']})
            closed_at.update(_closed(asked, answer))
        return closed_at

    # --- filing ----------------------------------------------------------------------------------

    @property
    def _project(self) -> str:
        return project_id_for_root(self.project_root)

    def _anchored(self, site: _Site) -> TestUnitSite:
        return TestUnitSite(self._project, site.unit_class, site.program)

    def _key(self, site: _Site) -> str:
        """The finding key of *site*'s task, which also names its evidence."""
        return site_key(self._anchored(site), _TABLE[site.kind].table, _AREA)

    def _awaited(self, unfiled: Iterable[_Site]) -> frozenset[str]:
        """The finding keys of all *unfiled* sites and of today's summaries. A pass files each class, and each
        summary, in a call of its own, so a call must not take what another one offers for gone."""
        today = _day_of(self.clock())
        summaries = {
            site_key(TestUnitDaySite(self._project, unit_class, today), table, _AREA)
            for table in _SUMMARIES.values() for unit_class in TestUnitClass
        }
        return frozenset(summaries.union(map(self._key, unfiled)))

    def _row(self, site: _Site, pins: Sequence[Pin]) -> DefectRow:
        """The row of *site*, whose *pins* have no task, with what is kept of its latest divergence."""
        kind_filing = _TABLE[site.kind]
        statement = f'{kind_filing.says}\n\n{self._what_a_pin_is()}\n\n{self.evidence.told(self._key(site))}'
        return DefectRow(
            self._anchored(site), kind_filing.table, tests=tuple(pin.subject for pin in pins), seconds=0.0, statement=statement)

    def _what_a_pin_is(self) -> str:
        config = self.project_root / 'dark-factory-orchestrator.yaml'
        return (
            f'Found by the verifies of `{self._project}`. What is pinned is run and compared at every verify and '
            'never replays. Its pin lifts once this task is closed and its recordings have then held for a day; '
            'a divergence after the closing files a new task. '
            f'`orchestrator verify-cache units status --config {config}` prints every pin.'
        )

    async def _file(
        self, instrument: Instrument, root: Path, sites: Mapping[_Site, Sequence[Pin]],
        awaited: frozenset[str], run_id: str,
    ) -> None:
        """File *sites*, of one class and *instrument*, into the project at *root*, as far as the class's
        day allows, list the rest in the day's summary, and give their pins the tasks. *awaited* are the
        finding keys of every site and summary of the pass."""
        now = self.clock()
        run = FilingRun(
            self.project_root, instrument, run_id, now, _AREA,
            filed_into=root if instrument.files_into is TaskStore.DARK_FACTORY else None, awaited=awaited,
        )
        [unit_class] = {site.unit_class for site in sites}
        day = _day_of(now)
        rows = await asyncio.to_thread(lambda: [self._row(site, pins) for site, pins in sites.items()])
        filed = await self._file_rows(rows, await self._left(unit_class, day), run)
        if filed is None:
            return
        if tasks := filed.submitted - filed.unticketed:
            await self.store.count_filed(unit_class, day, tasks)
        by_key = {self._key(site): site for site in sites}
        pins_of: dict[TaskRef, list[Pin]] = {}
        for outcome in filed.outcomes:
            if outcome.task_id is not None:
                pins_of.setdefault(_task(run, outcome.task_id), []).extend(sites[by_key[outcome.key]])
            elif not outcome.over_cap:
                _log_unfiled(run, outcome)
        for task, pins in pins_of.items():
            await self.store.refer_pins(task, pins)
        over = {by_key[outcome.key]: sites[by_key[outcome.key]] for outcome in filed.outcomes if outcome.over_cap}
        if over:
            await self._summarise(run, TestUnitDaySite(self._project, unit_class, day), over)

    async def _left(self, unit_class: TestUnitClass, day: date) -> int:
        """How many tasks *unit_class* may still file on *day*."""
        record = (await self.store.class_records()).get(unit_class)
        already_filed = 0 if record is None else sum(filing.filed for filing in record.filings if filing.day == day)
        return max(0, TASKS_A_DAY - already_filed)

    async def _file_rows(self, rows: Sequence[DefectRow], cap: int, run: FilingRun) -> Filed | None:
        """What file_rows made of *rows*; None, and why is logged, when it did not start."""
        try:
            return await file_rows(self.task_server_url, rows, cap, _DROPPED_FOR_HOURS, run)
        except FilingNotStarted as exc:
            logger.warning('verify_cache.units.not_filed instrument=%s rows=%d: %s', run.instrument, len(rows), exc)
            return None

    async def _summarise(
        self, run: FilingRun, storm: TestUnitDaySite, sites: Mapping[_Site, Sequence[Pin]],
    ) -> None:
        """Have the summary task of *storm* on *run*'s side list *sites*, filed with them when no open one is
        there, else after those it lists already, and give it to their pins. One that has closed since it was
        filed takes none of them, and the next pass files another."""
        filed = await self._file_rows([self._summary_row(run, storm, sites)], 1, run)
        if filed is None:
            return
        [outcome] = filed.outcomes
        if outcome.task_id is None:
            _log_unfiled(run, outcome)
            return
        summary = _task(run, outcome.task_id)
        listed = {_Site.of_pin(pin) for pin in await self.store.pins() if pin.task == summary}
        listing = self._listing(storm, sites, max(0, SITES_LISTED - len(listed)))
        async with open_task_server(
            self.task_server_url, run.task_root, f'test-unit storm summary, run {run.run_id}',
        ) as server:
            refusal = await carry_keys(
                server, outcome.task_id, [self._key(site) for site in sites], run.instrument, appended=listing)
        if refusal is not None:
            logger.warning('verify_cache.units.not_listed summary=%s#%d sites=%d: %s',
                           summary.project, summary.task_id, len(sites), refusal.why)
            return
        await self.store.refer_pins(summary, [pin for pins in sites.values() for pin in pins])

    def _summary_row(
        self, run: FilingRun, storm: TestUnitDaySite, sites: Mapping[_Site, Sequence[Pin]],
    ) -> DefectRow:
        says = (
            f'On {storm.day.isoformat()} the `{storm.unit_class}` test units had more divergences than the '
            f'{TASKS_A_DAY} tasks a class files in a day. This task is about the rest, which its details list '
            'with the file that keeps what was observed of each. Look for one cause behind them first, and '
            'file a task for each that needs its own fix.'
        )
        return DefectRow(
            storm, _SUMMARIES[run.instrument], tests=tuple(pin.subject for pins in sites.values() for pin in pins),
            seconds=0.0, statement=f'{says}\n\n{self._what_a_pin_is()}',
            covers=tuple(self._key(site) for site in sites), details=self._listing(storm, sites, SITES_LISTED),
        )

    def _listing(self, storm: TestUnitDaySite, sites: Mapping[_Site, Sequence[Pin]], room: int) -> str:
        """The first *room* of *sites* a line each and the number of the rest, under a line that says what
        they are, since they may follow another author's text."""
        heading = (
            f'Divergences of the `{storm.unit_class}` test units of `{storm.project}` on {storm.day.isoformat()}, '
            f'over the {TASKS_A_DAY} tasks a class files in a day, each with the file that keeps what was observed:'
        )
        lines = [
            f'- {_TABLE[site.kind].table.title}, `{site.program}`, {len(pins)} pinned: '
            f'{self.evidence.path(self._key(site))}'
            for site, pins in sorted(sites.items(), key=lambda item: (item[0].kind, item[0].program))
        ]
        more = [f'- and {len(lines) - room} more'] if len(lines) > room else []
        return '\n'.join([heading, *lines[:room], *more])

    def _drop_unpinned_evidence(self, pins: Sequence[Pin]) -> None:
        """Remove the evidence of every site no pin is of: its pins lifted, or became another kind's."""
        pinned = {self._key(_Site.of_pin(pin)) for pin in pins}
        for name in self.evidence.names() - pinned:
            evidence = self.evidence.read(name)
            if isinstance(evidence, NoEvidence) or self.clock() - evidence.at >= _UNPINNED_FOR:
                self.evidence.remove(name)


def _day_of(at: datetime) -> date:
    """The day *at* counts for: a class's ten, and its summary, are of a UTC day."""
    return at.astimezone(UTC).date()


def _task(run: FilingRun, task_id: str) -> TaskRef:
    """Task *task_id* of the project *run* files into."""
    return TaskRef(project_id_for_root(run.task_root), int(task_id))


def _log_unfiled(run: FilingRun, outcome: RowOutcome) -> None:
    logger.warning('verify_cache.units.not_filed instrument=%s site=%s: %s, %s',
                   run.instrument, outcome.row.site.anchor, outcome.state, outcome.reason)


def _closed(asked: Sequence[TaskRef], answer: Answer) -> Mapping[TaskRef, datetime]:
    """When each closed one of the tasks *asked* about closed, by get_tasks' *answer*."""
    names = ' '.join(f'{ref.project}#{ref.task_id}' for ref in asked)
    if answer.reply is None:
        logger.warning('verify_cache.units.status_unread tasks=%s: %s', names, answer.failure)
        return {}
    try:
        rows = {int(row['id']): row for row in answer.reply['tasks']}
        lacking = [f'{ref.project}#{ref.task_id}' for ref in asked if ref.task_id not in rows]
        if lacking:
            logger.warning('verify_cache.units.no_such_task, so its pins stay: %s', ' '.join(lacking))
        return {
            ref: datetime.fromisoformat(rows[ref.task_id]['updatedAt']) for ref in asked
            if ref.task_id in rows and rows[ref.task_id]['status'] in TERMINAL
        }
    except (KeyError, TypeError, ValueError) as exc:
        logger.warning(
            'verify_cache.units.status_unread tasks=%s: get_tasks answered otherwise than asked: %s: %s',
            names, type(exc).__name__, exc,
        )
        return {}
