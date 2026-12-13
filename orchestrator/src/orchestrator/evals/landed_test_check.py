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

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING

from orchestrator.config import ModuleConfig, OrchestratorConfig, resolve_module_configs
from orchestrator.evals.landed_test_llm import (
    AdapterAnswer,
    AdaptRequest,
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
    ArmUnmeasured,
    FileAdaptation,
    FileEdit,
    TestRecord,
    TestRun,
    classify_run,
)
from orchestrator.evals.landed_test_trees import (
    LandedTestFiles,
    materialise_blinded_tree,
    node_ids_in,
    release_blinded_tree,
    write_overlay,
)
from orchestrator.evals.measurement import Unmeasured
from orchestrator.verify import provision_merge_tree, run_node_id_results

if TYPE_CHECKING:
    from orchestrator.merge_lane.screen import NodeIdRunner
    from orchestrator.run_store import ShadowCell

#: Pre-registered: the adapter gets at most this many rounds per arm.
MAX_ADAPTER_ROUNDS = 3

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
    """Production's pytest files of one landed change: their text, their node ids, and those that would not parse."""

    sources: Mapping[str, str]
    node_ids: tuple[tuple[str, str], ...]
    unparseable: tuple[str, ...]

    @classmethod
    def of(cls, landed: LandedTestFiles) -> ProductionTests:
        sources = {path: landed.overlay[path].decode('utf-8') for path in landed.tests}
        parsed = {path: node_ids_in(path, source) for path, source in sources.items()}
        return cls(
            sources=sources,
            node_ids=tuple((node_id, path) for path, ids in parsed.items() for node_id in ids.ids),
            unparseable=tuple(path for path, ids in parsed.items() if ids.parse_error is not None),
        )


async def check_arm(
    cell: ShadowCell, landed: LandedTestFiles, config: OrchestratorConfig, deps: LandedTestDeps,
) -> ArmRecord:
    """*cell*'s record: production's tests run unmodified in its blinded tree, then adapted (PRD steps 2 to 4)."""
    production = ProductionTests.of(landed)
    tree = await materialise_blinded_tree(config.project_root, _tip_sha(cell), landed.overlay, deps.scratch_root)
    try:
        return await _check_tree(cell, landed, production, tree, config, deps)
    finally:
        await release_blinded_tree(tree)


async def _check_tree(
    cell: ShadowCell, landed: LandedTestFiles, production: ProductionTests, tree: Path,
    config: OrchestratorConfig, deps: LandedTestDeps,
) -> ArmRecord:
    if not await deps.provision(tree, config):
        return _arm_record(cell, landed, production, unmeasured=ArmUnmeasured.PROVISIONING_FAILED)
    modules = deps.resolve_modules(config, list(production.sources))
    arm = _ArmRun(_TreeRunner(tree, config, modules, deps.run_ids), deps.adapter, production.sources)
    await arm.run(production.node_ids)
    return _arm_record(
        cell, landed, production,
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
    landed: LandedTestFiles,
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
        unsupported_files=(*landed.unsupported, *production.unparseable),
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
            return self.unmodified.offered_to_adapter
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
            ruling=self.ruling,
            adapter_unmeasured=self.adapter_unmeasured,
            adapted=self.adapted,
            adapted_round=self.adapted_round,
        )


class _ArmRun:
    """One arm's tests: the unmodified run, then up to :data:`MAX_ADAPTER_ROUNDS` adapter rounds."""

    def __init__(self, runner: _TreeRunner, adapter: TestAdapter, originals: Mapping[str, str]) -> None:
        self._runner = runner
        self._adapter = adapter
        self._originals = originals
        self._texts = dict(originals)
        self._progress: dict[str, _Progress] = {}
        self.adaptations: list[FileAdaptation] = []
        self.adapter_cost_usd = 0.0

    def records(self) -> tuple[TestRecord, ...]:
        return tuple(progress.to_record() for progress in self._progress.values())

    async def run(self, node_ids: Sequence[tuple[str, str]]) -> None:
        unmodified = await self._runner.run([node_id for node_id, _ in node_ids])
        self._progress = {node_id: _Progress(node_id, path, unmodified[node_id]) for node_id, path in node_ids}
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
        paths = dict.fromkeys(progress.path for progress in offered)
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
