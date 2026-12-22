"""The landed-test check's procedure: production's landed tests, run in each arm's blinded tree.

The procedure and its parameters are pre-registered in
plans/live-shadow-eval-prd.md §"Production's landed tests (task 11772)".
Every arm, the control included, takes the one path: the tests run
unmodified, then the adapter is offered the tests that could not run or
failed on something other than an assertion. Only the driver re-runs, so
rule 4 holds by construction: an assertion failure is never offered, and a
test whose re-run is not "cannot run" is frozen.
"""

from __future__ import annotations

import hashlib
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING

from orchestrator.config import ModuleConfig, OrchestratorConfig, resolve_module_configs
from orchestrator.evals.landed_test_llm import (
    AdapterAnswer,
    AdaptRequest,
    AuditAnswer,
    AuditedFile,
    AuditItem,
    AuditRequest,
    OfferedTest,
    TestAdapter,
    TestAuditor,
    TestFileView,
    apply_edits,
)
from orchestrator.evals.landed_test_records import (
    AdapterRuling,
    AdapterVerdict,
    ArmRecord,
    ArmRecordLoadError,
    ArmUnmeasured,
    AuditMark,
    AuditVerdict,
    FileAdaptation,
    FileEdit,
    TestRecord,
    TestRun,
    classify_run,
    is_offered,
    landed_tests_path,
    load_arm_record,
    save_arm_record,
)
from orchestrator.evals.landed_test_trees import (
    LandedTestFiles,
    landed_test_files,
    materialise_blinded_tree,
    node_ids_in,
    release_blinded_tree,
    write_overlay,
)
from orchestrator.evals.measurement import Scored, Unmeasured
from orchestrator.event_store import EventStore
from orchestrator.run_store import RunStore, ShadowCellQuery
from orchestrator.shadow_types import ReferenceKind, ShadowCellState, ShadowShape
from orchestrator.verify import provision_merge_tree, run_node_id_results

if TYPE_CHECKING:
    from orchestrator.merge_lane.screen import NodeIdRunner
    from orchestrator.run_store import ShadowCell

#: Pre-registered: the adapter gets at most this many rounds per arm.
MAX_ADAPTER_ROUNDS = 3
#: Pre-registered: the share of adapted tests the auditor sees, by a stable hash (:func:`audit_sampled`).
AUDIT_SAMPLE_PERCENT = 50

_PYTHON_SUFFIX = '.py'

Provision = Callable[[Path, OrchestratorConfig], Awaitable[bool]]
ResolveModules = Callable[[OrchestratorConfig, Sequence[str]], Sequence[ModuleConfig]]


def configured_modules(config: OrchestratorConfig, paths: Sequence[str]) -> Sequence[ModuleConfig]:
    """The module configs *config* registers for *paths*."""
    return resolve_module_configs(config, paths).configs


@dataclass(frozen=True)
class LandedTestDeps:
    """What the check calls out to; the defaults are production's own runner, provisioning and modules."""

    adapter: TestAdapter
    auditor: TestAuditor
    scratch_root: Path
    run_ids: NodeIdRunner = run_node_id_results
    provision: Provision = provision_merge_tree
    resolve_modules: ResolveModules = configured_modules


@dataclass(frozen=True)
class ProductionTests:
    """Production's landed test files: its pytest files' text and node ids, and its support files' text.

    ``support`` is every other landed Python file of the overlay
    (``conftest.py``, helpers); the adapter may edit it as it may a test.
    """

    files: LandedTestFiles
    sources: Mapping[str, str]
    support: Mapping[str, str]
    node_ids: tuple[tuple[str, str], ...]
    unparseable: tuple[str, ...]

    @classmethod
    def of(cls, landed: LandedTestFiles) -> ProductionTests:
        sources = {path: landed.overlay[path].decode('utf-8') for path in landed.tests}
        parsed = {path: node_ids_in(path, source) for path, source in sources.items()}
        return cls(
            files=landed,
            sources=sources,
            support={
                path: data.decode('utf-8') for path, data in landed.overlay.items()
                if path.endswith(_PYTHON_SUFFIX) and path not in sources
            },
            node_ids=tuple((node_id, path) for path, ids in parsed.items() for node_id in ids.ids),
            unparseable=tuple(path for path, ids in parsed.items() if ids.parse_error is not None),
        )

    @property
    def editable(self) -> dict[str, str]:
        """Production's text of every file the adapter may edit: the pytest files, then the support files."""
        return {**self.sources, **self.support}

    @property
    def unsupported(self) -> tuple[str, ...]:
        """The landed test files this check cannot run: other languages, and pytest files that would not parse."""
        return (*self.files.unsupported, *self.unparseable)


_POPULATION_READER = 'landed-test-population'


class SkipReason(StrEnum):
    """Why a landed cell of the population is counted but not checked."""

    NO_TIP = 'no_tip'
    NO_RESULT_PATH = 'no_result_path'
    TRAIN_UNION_REFERENCE = 'train_union_reference'


@dataclass(frozen=True)
class SkippedCell:
    cell_id: str
    task_id: str
    candidate: str
    reason: SkipReason


@dataclass(frozen=True)
class LandedTask:
    """One landed task: the base and reference its cells share, and the cells the check can run."""

    task_id: str
    base_sha: str
    reference_sha: str
    cells: tuple[ShadowCell, ...]


@dataclass(frozen=True)
class LandedPopulation:
    tasks: tuple[LandedTask, ...]
    skipped: tuple[SkippedCell, ...]


def landed_population(store: RunStore, project_id: str, *, limit_tasks: int | None = None) -> LandedPopulation:
    """The first *limit_tasks* landed tasks (all when None), by their earliest landed implementer cell's settle."""
    if limit_tasks is not None and limit_tasks < 1:
        raise ValueError(f'limit_tasks must be None or at least 1 (got {limit_tasks!r})')
    query = ShadowCellQuery(project_id, states=frozenset({ShadowCellState.SETTLED}), shape=ShadowShape.IMPLEMENTER)
    landed = [cell for cell in store.find_shadow_cells(query) if cell.reference_kind is ReferenceKind.LANDED]
    by_task: dict[str, list[ShadowCell]] = {}
    for cell in sorted(landed, key=_landing_order):
        by_task.setdefault(cell.task_id, []).append(cell)
    events = EventStore(store.db_path, _POPULATION_READER)
    union: list[ShadowCell] = []
    eligible: list[tuple[LandedTask, list[ShadowCell]]] = []
    for cells in by_task.values():
        task = _landed_task(cells)
        if _is_train_union_reference(events, task):
            union.extend(cells)
        else:
            eligible.append((task, cells))
    chosen = eligible[:limit_tasks]
    return LandedPopulation(
        tasks=tuple(task for task, _ in chosen),
        skipped=(
            *(SkippedCell(c.cell_id, c.task_id, c.candidate, SkipReason.TRAIN_UNION_REFERENCE) for c in union),
            *(
                SkippedCell(cell.cell_id, cell.task_id, cell.candidate, reason)
                for _, cells in chosen for cell in cells if (reason := _skip_reason(cell)) is not None
            ),
        ),
    )


def _is_train_union_reference(events: EventStore, task: LandedTask) -> bool:
    """Whether the task's reference is a train's union merge, whose diff carries co-members' changes."""
    train = events.latest_train_landing(task.task_id, cross_run=True, fire_safe=False)
    return train is not None and train.merge_sha == task.reference_sha and train.spans_other_tasks


def _landing_order(cell: ShadowCell) -> tuple[datetime, str]:
    if cell.settled_at is None:
        raise ValueError(f'settled shadow cell {cell.cell_id!r} has no settled_at, so it has no landing order')
    return cell.settled_at, cell.cell_id


def _skip_reason(cell: ShadowCell) -> SkipReason | None:
    if cell.tip_sha is None:
        return SkipReason.NO_TIP
    if cell.result_path is None:
        return SkipReason.NO_RESULT_PATH
    return None


def _landed_task(cells: Sequence[ShadowCell]) -> LandedTask:
    first = cells[0]
    for cell in cells[1:]:
        for name in ('base_sha', 'reference_sha'):
            if getattr(cell, name) != getattr(first, name):
                raise ValueError(
                    f'task {first.task_id!r}: cells {first.cell_id!r} and {cell.cell_id!r} disagree on {name} '
                    f'({getattr(first, name)!r} vs {getattr(cell, name)!r})'
                )
    return LandedTask(
        task_id=first.task_id,
        base_sha=first.base_sha,
        reference_sha=_reference_sha(first),
        cells=tuple(cell for cell in cells if _skip_reason(cell) is None),
    )


class TaskOutcome(StrEnum):
    CHECKED = 'checked'
    NO_LANDED_TESTS = 'no_landed_tests'
    BASE_UNPROVISIONED = 'base_unprovisioned'


@dataclass(frozen=True)
class TaskCheck:
    """One task's check: its outcome and, when checked, each arm's record."""

    task_id: str
    outcome: TaskOutcome
    arms: tuple[ArmRecord, ...] = ()


@dataclass(frozen=True)
class LandedTestRun:
    """What one run did: the tasks it checked, the cells it skipped, and the records it wrote, kept or audited."""

    tasks: tuple[TaskCheck, ...]
    skipped: tuple[SkippedCell, ...]
    written: tuple[Path, ...]
    kept: tuple[Path, ...]
    audited: tuple[Path, ...]

    @property
    def checked(self) -> tuple[str, ...]:
        return self._task_ids(TaskOutcome.CHECKED)

    @property
    def without_landed_tests(self) -> tuple[str, ...]:
        return self._task_ids(TaskOutcome.NO_LANDED_TESTS)

    @property
    def base_unprovisioned(self) -> tuple[str, ...]:
        return self._task_ids(TaskOutcome.BASE_UNPROVISIONED)

    def _task_ids(self, outcome: TaskOutcome) -> tuple[str, ...]:
        return tuple(task.task_id for task in self.tasks if task.outcome is outcome)


async def run_landed_test_check(
    population: LandedPopulation, config: OrchestratorConfig, deps: LandedTestDeps, *, force: bool = False,
) -> LandedTestRun:
    """Check each task's arms without a complete record (every arm when *force*), then audit every stored record.

    A record that is unmeasured, holds an adapter-unmeasured test, or cannot
    be read is checked again, as a missing one is, so a transient failure is
    never sticky. Each task's records are written as it finishes; the audit
    then fills the marks each stored record lacks and rewrites only the
    records it changed.
    """
    checks: list[TaskCheck] = []
    written: list[Path] = []
    kept: list[Path] = []
    for task in population.tasks:
        keep = {cell.cell_id for cell in task.cells if not force and _has_complete_record(cell)}
        kept.extend(landed_tests_path(_result_path(cell)) for cell in task.cells if cell.cell_id in keep)
        pending = tuple(cell for cell in task.cells if cell.cell_id not in keep)
        if not pending:
            continue
        checked = await check_task(replace(task, cells=pending), config, deps)
        checks.append(checked)
        result_paths = {cell.cell_id: _result_path(cell) for cell in pending}
        written.extend(save_arm_record(arm, result_paths[arm.cell_id]) for arm in checked.arms)
    audited = await _audit_stored(population, deps.auditor)
    return LandedTestRun(tuple(checks), population.skipped, tuple(written), tuple(kept), audited)


def _has_complete_record(cell: ShadowCell) -> bool:
    try:
        record = load_arm_record(_result_path(cell))
    except ArmRecordLoadError:
        return False
    return record is not None and record.complete


def _readable_record(result_path: Path) -> ArmRecord | None:
    """The record stored beside *result_path*; None when there is none or it cannot be read (the report names it)."""
    try:
        return load_arm_record(result_path)
    except ArmRecordLoadError:
        return None


async def _audit_stored(population: LandedPopulation, auditor: TestAuditor) -> tuple[Path, ...]:
    result_paths = [_result_path(cell) for task in population.tasks for cell in task.cells]
    stored = [(path, record) for path in result_paths if (record := _readable_record(path)) is not None]
    audited = await audit_records([record for _, record in stored], auditor)
    return tuple(
        save_arm_record(after, path) for (path, before), after in zip(stored, audited, strict=True) if after != before
    )


def _result_path(cell: ShadowCell) -> Path:
    if cell.result_path is None:
        raise ValueError(f'shadow cell {cell.cell_id!r} has no result_path to keep its record beside')
    return cell.result_path


async def check_task(task: LandedTask, config: OrchestratorConfig, deps: LandedTestDeps) -> TaskCheck:
    """Each of *task*'s arms checked, with production's originals and each arm's adaptations run on the base (PRD step 7).

    A landed change with no pytest test to run builds no tree: each arm's
    record holds only the landed test files this check cannot run.
    """
    landed = await landed_test_files(config.project_root, task.reference_sha)
    if not landed.tests and not landed.unsupported:
        return TaskCheck(task.task_id, TaskOutcome.NO_LANDED_TESTS)
    production = ProductionTests.of(landed)
    if not production.node_ids:
        return TaskCheck(task.task_id, TaskOutcome.CHECKED, tuple(_arm_record(cell, production) for cell in task.cells))
    base_tree = await materialise_blinded_tree(config.project_root, task.base_sha, landed.overlay, deps.scratch_root)
    try:
        return await _check_over_base(task, production, base_tree, config, deps)
    finally:
        await release_blinded_tree(base_tree)


async def _check_over_base(
    task: LandedTask, production: ProductionTests, base_tree: Path, config: OrchestratorConfig, deps: LandedTestDeps,
) -> TaskCheck:
    if not await deps.provision(base_tree, config):
        return TaskCheck(task.task_id, TaskOutcome.BASE_UNPROVISIONED)
    modules = deps.resolve_modules(config, list(production.sources))
    base = _TreeRunner(base_tree, config, modules, deps.run_ids)
    on_base = await base.run([node_id for node_id, _ in production.node_ids])
    arms = []
    for cell in task.cells:
        arm = await check_arm(cell, production, config, deps, on_base=on_base)
        arms.append(await _sanity(arm, base, production.editable))
    return TaskCheck(task.task_id, TaskOutcome.CHECKED, tuple(arms))


async def _sanity(arm: ArmRecord, base: _TreeRunner, originals: Mapping[str, str]) -> ArmRecord:
    """*arm* with each adapted test re-run on the base, every file as it stood when that test was re-run in the arm."""
    rounds: dict[int, list[TestRecord]] = {}
    for test in arm.tests:
        if test.adapted_round is not None:
            rounds.setdefault(test.adapted_round, []).append(test)
    on_base_adapted: dict[str, TestRun] = {}
    for round_, adapted in sorted(rounds.items()):
        edited = dict.fromkeys(adaptation.path for adaptation in arm.adaptations if adaptation.round <= round_)
        texts = {path: adapted_source(arm, path, round_, originals[path]) for path in edited}
        on_base_adapted.update(await _run_with_texts(base, texts, originals, [test.node_id for test in adapted]))
    return replace(arm, tests=tuple(
        replace(test, on_base_adapted=on_base_adapted[test.node_id]) if test.node_id in on_base_adapted else test
        for test in arm.tests
    ))


async def _run_with_texts(
    runner: _TreeRunner, texts: Mapping[str, str], originals: Mapping[str, str], node_ids: Sequence[str],
) -> dict[str, TestRun]:
    """*node_ids* run with *texts* written over production's files, which are restored after."""
    try:
        for path, text in texts.items():
            runner.write(path, text)
        return await runner.run(node_ids)
    finally:
        for path in texts:
            runner.write(path, originals[path])


def adapted_source(record: ArmRecord, path: str, round_: int, original: str) -> str:
    """The text of *path* a test adapted in *round_* ran against: its latest adaptation by then, else *original*."""
    adaptation = _adaptation_by(record, path, round_)
    return original if adaptation is None else adaptation.adapted


def _adaptation_by(record: ArmRecord, path: str, round_: int) -> FileAdaptation | None:
    by_then = [adaptation for adaptation in record.adaptations if adaptation.path == path and adaptation.round <= round_]
    return max(by_then, key=lambda adaptation: adaptation.round, default=None)


def audit_sampled(task_id: str, cell_id: str, node_id: str) -> bool:
    """Whether the auditor sees this adapted test: a sha256 sample of the triple, so adding records changes nothing."""
    digest = hashlib.sha256('\0'.join((task_id, cell_id, node_id)).encode('utf-8')).hexdigest()
    return int(digest, 16) % 100 < AUDIT_SAMPLE_PERCENT


async def audit_records(records: Sequence[ArmRecord], auditor: TestAuditor) -> tuple[ArmRecord, ...]:
    """*records* with a mark on each sampled adapted test lacking a measured one, and the audit's cost added.

    One request per arm and file, each item in the text its test ran
    against. An unmeasured answer marks its items unmeasured, which a later
    call audits again. Records with nothing due are returned unchanged.
    """
    return tuple([await _audit_arm(record, auditor) for record in records])


async def _audit_arm(record: ArmRecord, auditor: TestAuditor) -> ArmRecord:
    by_file: dict[str, list[AuditItem]] = {}
    for test in record.tests:
        item = _audit_item(record, test)
        if item is not None:
            by_file.setdefault(test.path, []).append(item)
    if not by_file:
        return record
    marks: dict[str, AuditMark] = {}
    cost = 0.0
    for items in by_file.values():
        answer = await auditor.audit(AuditRequest(tuple(items)))
        cost += answer.cost_usd
        marks.update(_audit_marks(answer, items))
    return replace(
        record,
        tests=tuple(replace(test, audit=marks[test.node_id]) if test.node_id in marks else test for test in record.tests),
        audit_cost_usd=record.audit_cost_usd + cost,
    )


def _audit_item(record: ArmRecord, test: TestRecord) -> AuditItem | None:
    """The audit item for *test* when one is due: adapted, sampled, a file edited by its round, and not measured yet.

    The item shows the test's own file and every support file edited by
    then; a test file other than its own cannot change what it asserts.
    """
    round_ = test.adapted_round
    if round_ is None or (test.audit is not None and test.audit.measured):
        return None
    if not audit_sampled(record.task_id, record.cell_id, test.node_id):
        return None
    tested = {other.path for other in record.tests}
    support = tuple(
        AuditedFile(adaptation.path, adaptation.original, adaptation.adapted)
        for path in dict.fromkeys(adaptation.path for adaptation in record.adaptations if adaptation.path not in tested)
        if (adaptation := _adaptation_by(record, path, round_)) is not None
    )
    own = _adaptation_by(record, test.path, round_)
    if own is None and not support:
        return None
    original = own.original if own is not None else record.production_sources[test.path]
    return AuditItem(test.node_id, test.path, original, original if own is None else own.adapted, support)


def _audit_marks(answer: Scored[AuditAnswer] | Unmeasured, items: Sequence[AuditItem]) -> dict[str, AuditMark]:
    if isinstance(answer, Unmeasured):
        return {item.node_id: AuditMark(AuditVerdict.UNMEASURED, answer.reason) for item in items}
    return {item.node_id: answer.value.marks[item.node_id] for item in items}


async def check_arm(
    cell: ShadowCell, production: ProductionTests, config: OrchestratorConfig, deps: LandedTestDeps,
    *, on_base: Mapping[str, TestRun],
) -> ArmRecord:
    """*cell*'s record: production's tests run unmodified in its blinded tree, then adapted (PRD steps 2 to 4).

    *on_base* is each original test's run on the base commit; a test with
    none there is never a harness gap.
    """
    overlay = production.files.overlay
    tree = await materialise_blinded_tree(config.project_root, _tip_sha(cell), overlay, deps.scratch_root)
    try:
        return await _check_tree(cell, production, on_base, tree, config, deps)
    finally:
        await release_blinded_tree(tree)


async def _check_tree(
    cell: ShadowCell, production: ProductionTests, on_base: Mapping[str, TestRun], tree: Path,
    config: OrchestratorConfig, deps: LandedTestDeps,
) -> ArmRecord:
    if not await deps.provision(tree, config):
        return _arm_record(cell, production, unmeasured=ArmUnmeasured.PROVISIONING_FAILED)
    modules = deps.resolve_modules(config, list(production.sources))
    arm = _ArmRun(_TreeRunner(tree, config, modules, deps.run_ids), deps.adapter, production)
    await arm.run(production.node_ids, on_base)
    return _arm_record(
        cell, production,
        tests=arm.records(), adaptations=tuple(arm.adaptations), adapter_cost_usd=arm.adapter_cost_usd,
    )


def _tip_sha(cell: ShadowCell) -> str:
    if cell.tip_sha is None:
        raise ValueError(f'shadow cell {cell.cell_id!r} kept no tip_sha, so it has no tree to check')
    return cell.tip_sha


def _reference_sha(cell: ShadowCell) -> str:
    if cell.reference_sha is None:
        raise ValueError(f'shadow cell {cell.cell_id!r} has no reference_sha, so production landed nothing to check')
    return cell.reference_sha


def _arm_record(
    cell: ShadowCell,
    production: ProductionTests,
    *,
    tests: tuple[TestRecord, ...] = (),
    adaptations: tuple[FileAdaptation, ...] = (),
    unmeasured: ArmUnmeasured | None = None,
    adapter_cost_usd: float = 0.0,
) -> ArmRecord:
    return ArmRecord(
        project_id=cell.project_id,
        task_id=cell.task_id,
        cell_id=cell.cell_id,
        candidate=cell.candidate,
        base_sha=cell.base_sha,
        reference_sha=_reference_sha(cell),
        tip_sha=_tip_sha(cell),
        tests=tests,
        adaptations=adaptations,
        unsupported_files=production.unsupported,
        production_sources=MappingProxyType(production.editable),
        unmeasured=unmeasured,
        adapter_cost_usd=adapter_cost_usd,
    )


@dataclass(frozen=True)
class _TreeRunner:
    """Runs node ids in one provisioned tree and classifies each result once."""

    tree: Path
    config: OrchestratorConfig
    modules: Sequence[ModuleConfig]
    run_ids: NodeIdRunner

    async def run(self, node_ids: Sequence[str]) -> dict[str, TestRun]:
        if not node_ids:
            return {}
        results = await self.run_ids(self.tree, self.config, self.modules, node_ids)
        return {node_id: classify_run(results[node_id]) for node_id in node_ids}

    def write(self, path: str, text: str) -> None:
        write_overlay(self.tree, {path: text.encode('utf-8')})


@dataclass(frozen=True)
class _Progress:
    """One test's history in one arm so far."""

    node_id: str
    path: str
    unmodified: TestRun
    on_base_original: TestRun | None
    ruling: AdapterRuling | None = None
    adapter_unmeasured: bool = False
    adapted: TestRun | None = None
    adapted_round: int | None = None

    @property
    def latest_run(self) -> TestRun:
        return self.unmodified if self.adapted is None else self.adapted

    @property
    def awaiting_adapter(self) -> bool:
        """Offered next round: never yet ruled and offerable, or adapted and still unable to run."""
        if self.adapter_unmeasured:
            return False
        if self.ruling is None:
            return is_offered(self.unmodified, self.on_base_original)
        return self.ruling.verdict is AdapterVerdict.ADAPTED and not self.latest_run.ran

    def ruled(self, ruling: AdapterRuling, run: TestRun | None, round_: int) -> _Progress:
        if ruling.verdict is not AdapterVerdict.ADAPTED:
            return replace(self, ruling=ruling, adapted=None, adapted_round=None)
        return replace(self, ruling=ruling, adapted=run, adapted_round=round_)

    def to_record(self) -> TestRecord:
        return TestRecord(
            node_id=self.node_id,
            path=self.path,
            unmodified=self.unmodified,
            on_base_original=self.on_base_original,
            ruling=self.ruling,
            adapter_unmeasured=self.adapter_unmeasured,
            adapted=self.adapted,
            adapted_round=self.adapted_round,
        )


class _ArmRun:
    """One arm's tests: the unmodified run, then up to :data:`MAX_ADAPTER_ROUNDS` adapter rounds."""

    def __init__(self, runner: _TreeRunner, adapter: TestAdapter, production: ProductionTests) -> None:
        self._runner = runner
        self._adapter = adapter
        self._originals = production.editable
        self._support = tuple(production.support)
        self._texts = dict(self._originals)
        self._progress: dict[str, _Progress] = {}
        self.adaptations: list[FileAdaptation] = []
        self.adapter_cost_usd = 0.0

    def records(self) -> tuple[TestRecord, ...]:
        return tuple(progress.to_record() for progress in self._progress.values())

    async def run(self, node_ids: Sequence[tuple[str, str]], on_base: Mapping[str, TestRun]) -> None:
        unmodified = await self._runner.run([node_id for node_id, _ in node_ids])
        self._progress = {
            node_id: _Progress(node_id, path, unmodified[node_id], on_base.get(node_id)) for node_id, path in node_ids
        }
        for round_ in range(1, MAX_ADAPTER_ROUNDS + 1):
            offered = [progress for progress in self._progress.values() if progress.awaiting_adapter]
            if not offered:
                return
            await self._adapter_round(round_, offered)

    async def _adapter_round(self, round_: int, offered: Sequence[_Progress]) -> None:
        answer = await self._adapter.adapt(self._request(round_, offered))
        self.adapter_cost_usd += answer.cost_usd
        if isinstance(answer, Unmeasured):
            for progress in offered:
                self._progress[progress.node_id] = replace(progress, adapter_unmeasured=True)
            return
        await self._apply_answer(round_, offered, answer.value)

    def _request(self, round_: int, offered: Sequence[_Progress]) -> AdaptRequest:
        paths = dict.fromkeys((*(progress.path for progress in offered), *self._support))
        return AdaptRequest(
            tree=self._runner.tree,
            round=round_,
            files=tuple(TestFileView(path, self._texts[path]) for path in paths),
            offered=tuple(OfferedTest(progress.node_id, progress.latest_run) for progress in offered),
        )

    async def _apply_answer(self, round_: int, offered: Sequence[_Progress], answer: AdapterAnswer) -> None:
        self._edit_files(round_, answer.edits)
        rulings = {progress.node_id: answer.ruling_for(progress.node_id) for progress in offered}
        adapted = [node_id for node_id, ruling in rulings.items() if ruling.verdict is AdapterVerdict.ADAPTED]
        reruns = await self._runner.run(adapted)
        for progress in offered:
            self._progress[progress.node_id] = progress.ruled(
                rulings[progress.node_id], reruns.get(progress.node_id), round_,
            )

    def _edit_files(self, round_: int, edits: Sequence[FileEdit]) -> None:
        for path in dict.fromkeys(edit.path for edit in edits):
            file_edits = tuple(edit for edit in edits if edit.path == path)
            self._texts[path] = apply_edits(self._texts[path], file_edits)
            self._runner.write(path, self._texts[path])
            self.adaptations.append(FileAdaptation(path, round_, file_edits, self._originals[path], self._texts[path]))
