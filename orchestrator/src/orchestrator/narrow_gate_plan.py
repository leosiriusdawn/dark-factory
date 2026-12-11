"""What the narrow merge gate runs, and the decision that carries it (rationale: docs/narrow-merge-gate.md)."""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath
from types import MappingProxyType

from orchestrator.cargo_scope import files_to_crates
from orchestrator.config import ModuleConfig
from orchestrator.narrow_gate_class import (
    GateClassification,
    GateMiss,
    MergeGateResolution,
    has_comment_predicate,
)
from orchestrator.narrow_gate_config import NarrowCommandSet, NarrowGlobalCommands
from orchestrator.verify_artifact_consumers import (
    BEHAVIOURAL_ARTIFACTS,
    ConsumerDemand,
    consumer_demand,
)
from orchestrator.verify_cmd import cargo_scope, parse_config_command, render
from orchestrator.verify_evidence import COMMAND_FIELD_BY_LEG, Leg
from orchestrator.verify_plan import (
    FileKind,
    PlannedRun,
    ScopeKind,
    VerifyPlan,
    classify_file,
    deselecting_expression_for_command,
    planned_run_leg,
    scope_prefix_to_keyword,
    whole_tree_guard_family,
)

WorktreeReader = Callable[[str], str | None]
PkgTestLister = Callable[[str], list[str]]

_MODULE_FORM_SUFFIX = '.py'
_GLOBAL_FORM_SUFFIX = '.rs'
GLOBAL_FORM_PREFIX = ''
_GLOBAL_SLOT_TOOLS: Mapping[Leg, str] = MappingProxyType({Leg.TEST: 'pytest', Leg.LINT: 'lint', Leg.TYPE: 'pyright'})


@dataclass(frozen=True)
class NarrowGateDecision:
    """A merge verify's gate: its classification, and the plan a narrow one runs."""

    classification: GateClassification
    plan: VerifyPlan | None
    changed_paths: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.resolution.is_narrow != (self.plan is not None):
            raise ValueError(f'a {self.resolution.value} decision carries a plan iff it is narrow; got plan={self.plan!r}')

    @property
    def resolution(self) -> MergeGateResolution:
        return self.classification.resolution

    @property
    def miss(self) -> GateMiss | None:
        return self.classification.miss

    @classmethod
    def full(cls, miss: GateMiss, changed_paths: Sequence[str] = ()) -> NarrowGateDecision:
        """The full-gate decision for *miss*."""
        return cls(GateClassification(MergeGateResolution.FULL, miss), None, tuple(changed_paths))


def narrow_gate_plan(
    resolution: MergeGateResolution,
    changed_paths: Sequence[str],
    module_configs: Sequence[ModuleConfig],
    *,
    list_pkg_tests: PkgTestLister,
    worktree_reader: WorktreeReader,
    global_commands: NarrowGlobalCommands,
    workspace_crates: Mapping[str, str],
) -> VerifyPlan | None:
    """The narrow *resolution*'s command set over *changed_paths*; None when no narrow set can vouch for them.

    The module form, used while any module is registered: every module runs its whole-tree guard
    family plus the consumers of any touched behavioural artifact, and the comments gate adds
    file-scoped ruff and pyright on each owning module's changed ``.py`` files.

    The global form, used when none is: the project-declared *global_commands*. The docs gate runs
    the docs set verbatim; the comments gate chains, per slot, the docs command and the comments
    command scoped to the crates (*workspace_crates*: crate dir to package name) owning the changed
    ``.rs`` files.

    Each form vouches for one comment language (module ``.py``, global ``.rs``). A comment-checked
    path in another language, a changed file no module or crate owns, or a set in which nothing
    would run, yields None.
    """
    if not resolution.is_narrow:
        raise ValueError(f'narrow_gate_plan builds a narrow command set; {resolution.value} has none')
    if not module_configs:
        return _global_form_plan(resolution, changed_paths, global_commands, workspace_crates)
    return _module_form_plan(resolution, changed_paths, module_configs, list_pkg_tests, worktree_reader)


def _module_form_plan(
    resolution: MergeGateResolution,
    changed_paths: Sequence[str],
    module_configs: Sequence[ModuleConfig],
    list_pkg_tests: PkgTestLister,
    worktree_reader: WorktreeReader,
) -> VerifyPlan | None:
    py_by_owner = _changed_py_by_owner(changed_paths, module_configs) if resolution is MergeGateResolution.COMMENTS else {}
    if py_by_owner is None:
        return None
    demand = consumer_demand(
        changed_paths, [mc.prefix for mc in module_configs if mc.test_command], BEHAVIOURAL_ARTIFACTS,
    )
    runs = tuple(
        run
        for mc in module_configs
        for run in (
            _check_run(mc.prefix, mc.lint_command, 'ruff check', 'lint', resolution, py_by_owner.get(mc.prefix, ())),
            _check_run(mc.prefix, mc.type_check_command, 'pyright', 'pyright', resolution, py_by_owner.get(mc.prefix, ())),
            _pytest_run(mc, resolution, demand.get(mc.prefix), list_pkg_tests, worktree_reader),
        )
    )
    return _plan_if_any_command(runs)


def _plan_if_any_command(runs: tuple[PlannedRun, ...]) -> VerifyPlan | None:
    if not any(run.cmd is not None for run in runs):
        return None
    return VerifyPlan(runs)


def _global_form_plan(
    resolution: MergeGateResolution,
    changed_paths: Sequence[str],
    global_commands: NarrowGlobalCommands,
    workspace_crates: Mapping[str, str],
) -> VerifyPlan | None:
    comments = NarrowCommandSet()
    rs_files: tuple[str, ...] = ()
    crates: list[str] = []
    if resolution is MergeGateResolution.COMMENTS:
        comments = global_commands.comments
        checked = _comment_checked_paths(changed_paths, _GLOBAL_FORM_SUFFIX)
        owning = None if checked is None else files_to_crates(list(checked), dict(workspace_crates))
        if checked is None or owning is None or not _has_a_command(comments):
            return None
        rs_files, crates = checked, owning
    runs = tuple(
        _global_run(leg, resolution, global_commands.docs, comments, crates, rs_files) for leg in _GLOBAL_SLOT_TOOLS
    )
    return _plan_if_any_command(runs)


def _has_a_command(command_set: NarrowCommandSet) -> bool:
    return any(getattr(command_set, slot) for slot in COMMAND_FIELD_BY_LEG.values())


def _global_run(
    leg: Leg,
    resolution: MergeGateResolution,
    docs: NarrowCommandSet,
    comments: NarrowCommandSet,
    crates: list[str],
    rs_files: tuple[str, ...],
) -> PlannedRun:
    """The *leg* slot's run: FILE_SCOPED over *rs_files* only when its comments command was narrowed to *crates*."""
    slot = COMMAND_FIELD_BY_LEG[leg]
    label = f'{_GLOBAL_SLOT_TOOLS[leg]}: {resolution.value}:'
    docs_command, comments_command = getattr(docs, slot), getattr(comments, slot)
    scoped = _crate_scoped(comments_command, crates) if comments_command else None
    command = ' && '.join(c for c in (docs_command, scoped or comments_command) if c)
    if not command:
        return PlannedRun(
            GLOBAL_FORM_PREFIX, None, ScopeKind.SKIPPED, f'{label} no {slot} in narrow_merge_gate.global_commands',
        )
    if scoped is None:
        declared = ' and '.join(name for name, c in (('docs', docs_command), ('comments', comments_command)) if c)
        return PlannedRun(
            GLOBAL_FORM_PREFIX, parse_config_command(command), ScopeKind.FULL_SUITE,
            f'{label} the project-declared {declared} {slot}, unscoped',
        )
    return PlannedRun(
        GLOBAL_FORM_PREFIX,
        parse_config_command(command),
        ScopeKind.FILE_SCOPED,
        f'{label} the project-declared docs and comments {slot}, for {len(rs_files)} changed .rs file(s) '
        'whose change is comments only',
        scoped_targets=rs_files,
    )


def _crate_scoped(command: str, crates: list[str]) -> str | None:
    """*command* with its ``--workspace`` narrowed to *crates*; None when it names no workspace to narrow."""
    parsed = parse_config_command(command)
    scoped = cargo_scope(parsed, crates)
    return None if scoped is parsed else render(scoped)


def global_form_module_config(plan: VerifyPlan) -> ModuleConfig:
    """The one ModuleConfig that executes a global-form *plan*: each slot's planned command, None for a skipped one."""
    commands = {
        COMMAND_FIELD_BY_LEG[leg]: render(run.cmd)
        for run in plan.runs
        if run.module_prefix == GLOBAL_FORM_PREFIX and run.cmd is not None and (leg := planned_run_leg(run)) is not None
    }
    return ModuleConfig(
        prefix=GLOBAL_FORM_PREFIX,
        test_command=commands.get('test_command'),
        lint_command=commands.get('lint_command'),
        type_check_command=commands.get('type_check_command'),
    )


def planned_commands(plan: VerifyPlan) -> tuple[str, ...]:
    """The rendered command of every run *plan* prescribes, in plan order; the verify cache may replay one rather than run it."""
    return tuple(render(run.cmd) for run in plan.runs if run.cmd is not None)


def module_test_lister(tree_paths: Sequence[str], prefixes: Sequence[str]) -> PkgTestLister:
    """A ``list_pkg_tests`` seam over a tree's paths: each module's collectable test files, wherever under it they sit.

    A path counts under its longest owning prefix only, so a nested module's tests run once, under its own command.
    """
    owned: dict[str, list[str]] = {}
    for path in tree_paths:
        owner = _owner(path, prefixes)
        if owner is not None and classify_file(path, None) is FileKind.COLLECTABLE_TEST:
            owned.setdefault(owner, []).append(path)
    return lambda prefix: list(owned.get(prefix, ()))


def _owner(path: str, prefixes: Sequence[str]) -> str | None:
    return max((p for p in prefixes if path.startswith(p + '/')), key=len, default=None)


def _changed_py_by_owner(
    changed_paths: Sequence[str], module_configs: Sequence[ModuleConfig],
) -> Mapping[str, tuple[str, ...]] | None:
    checked = _comment_checked_paths(changed_paths, _MODULE_FORM_SUFFIX)
    if checked is None:
        return None
    prefixes = [mc.prefix for mc in module_configs]
    owned: dict[str, list[str]] = {}
    for path in checked:
        owner = _owner(path, prefixes)
        if owner is None:
            return None
        owned.setdefault(owner, []).append(path)
    return {owner: tuple(paths) for owner, paths in owned.items()}


def _comment_checked_paths(changed_paths: Sequence[str], suffix: str) -> tuple[str, ...] | None:
    """The sorted changed paths a comment predicate checked; None when any is in a language other than *suffix*'s."""
    checked = tuple(sorted(p for p in changed_paths if has_comment_predicate(p)))
    if any(PurePosixPath(path).suffix != suffix for path in checked):
        return None
    return checked


def _check_run(
    prefix: str,
    command: str | None,
    keyword: str,
    tool: str,
    resolution: MergeGateResolution,
    py_files: tuple[str, ...],
) -> PlannedRun:
    label = f'{tool}: {resolution.value}:'
    if resolution is MergeGateResolution.DOCS:
        return PlannedRun(prefix, None, ScopeKind.SKIPPED, f'{label} prose changes only, nothing for {tool} to check')
    if not py_files:
        return PlannedRun(prefix, None, ScopeKind.SKIPPED, f'{label} no changed .py file under {prefix}')
    if not command:
        return PlannedRun(prefix, None, ScopeKind.SKIPPED, f'{label} no {tool} command configured')
    return PlannedRun(
        prefix,
        scope_prefix_to_keyword(command, keyword, list(py_files)),
        ScopeKind.FILE_SCOPED,
        f'{label} file-scoped to {len(py_files)} changed .py file(s) whose change is comments only',
        scoped_targets=py_files,
    )


def _pytest_run(
    mc: ModuleConfig,
    resolution: MergeGateResolution,
    demand: ConsumerDemand | None,
    list_pkg_tests: PkgTestLister,
    worktree_reader: WorktreeReader,
) -> PlannedRun:
    label = f'pytest: {resolution.value}:'
    if not mc.test_command:
        return PlannedRun(mc.prefix, None, ScopeKind.SKIPPED, f'{label} no test_command configured')
    artifacts = ', '.join(demand.artifacts) if demand else ''
    if demand is not None and demand.full_suite:
        return PlannedRun(
            mc.prefix, parse_config_command(mc.test_command), ScopeKind.FULL_SUITE,
            f'{label} behavioural artifact(s) {artifacts} touched — {mc.prefix} full suite consumes them',
        )
    family = whole_tree_guard_family((mc.prefix,), list_pkg_tests, worktree_reader)
    consumers = demand.test_files if demand else ()
    targets = tuple(sorted({*family, *consumers}))
    if not targets:
        return PlannedRun(
            mc.prefix, None, ScopeKind.SKIPPED,
            f'{label} no whole-tree guard family and no behavioural-artifact consumer under {mc.prefix}',
        )
    deselecting = deselecting_expression_for_command(mc.test_command, targets, worktree_reader)
    if deselecting is not None:
        return PlannedRun(
            mc.prefix, None, ScopeKind.SKIPPED,
            f"{label} the narrowed selection is entirely deselected by the module's -m {deselecting!r}",
        )
    consumed = f' plus consumer test(s) of behavioural artifact(s) {artifacts}' if consumers else ''
    return PlannedRun(
        mc.prefix,
        scope_prefix_to_keyword(mc.test_command, 'pytest', list(targets)),
        ScopeKind.FILE_SCOPED,
        f'{label} the {len(family)}-module whole-tree guard family{consumed}',
        scoped_targets=targets,
    )
