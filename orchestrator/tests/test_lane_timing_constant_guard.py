"""Guards: no lane timing budget is pinned by a constant or by a fallback (INV-16).

The lane's no-progress, probe, worktree-grace and periodic-reap budgets derive
from the merge-verify budget through ``LaneTimingBudgets``; a literal class or
module constant under a retired name would silently re-pin one of them.  A
``SpeculativeMergeWorker`` built without ``timing=`` runs on the package
defaults' derivation, which only tests may rely on, so every construction
under orchestrator/src must pass it.
Split out of test_config_merge_verify_progress.py so its whole-tree sweep does
not widen that module's behavioural tests to the guard-family ceiling.
"""

from __future__ import annotations

import ast
import functools
import textwrap
from pathlib import Path

import pytest
from _tree_scan import (
    ORCHESTRATOR_SRC,
    ORCHESTRATOR_SRC_DIR,
    TREE_PASS_XDIST_GROUP,
    ParsedModule,
    TreeAnalysis,
    TreePass,
    python_files,
)

from orchestrator.verify_budget import LANE_BUDGETS_INVARIANT

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]

_MERGE_LANE_SRC_DIR = ORCHESTRATOR_SRC_DIR / 'merge_lane'
_RETIRED_TIMING_CONSTANTS = frozenset({
    'INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS',
    'INFLIGHT_VERIFY_PROGRESS_PROBE_SECS',
    'RESOURCE_AUDIT_WORKTREE_GRACE_SECS',
    'PERIODIC_REAP_MIN_AGE_SECS',
})


def _is_literal(node: ast.expr | None) -> bool:
    if isinstance(node, ast.UnaryOp):
        node = node.operand
    return isinstance(node, ast.Constant)


def _target_name(target: ast.expr) -> str | None:
    if isinstance(target, ast.Name):
        return target.id
    if isinstance(target, ast.Attribute):
        return target.attr
    return None


def _literal_timing_constant_lines_in(tree: ast.Module) -> tuple[int, ...]:
    """Lines assigning a literal to one of the retired lane timing constant names."""
    hits: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            targets = node.targets
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
            targets = [node.target]
        else:
            continue
        if _is_literal(node.value) and any(
            _target_name(t) in _RETIRED_TIMING_CONSTANTS for t in targets
        ):
            hits.append(node.lineno)
    return tuple(hits)


def _literal_timing_constant_lines(module: ParsedModule) -> tuple[int, ...]:
    if not module.may_name(*_RETIRED_TIMING_CONSTANTS):
        return ()
    return _literal_timing_constant_lines_in(module.tree)


ANALYSIS = TreeAnalysis(
    name=Path(__file__).stem,
    files=functools.partial(python_files, _MERGE_LANE_SRC_DIR),
    extract=_literal_timing_constant_lines,
)

_WORKER_CLASS = 'SpeculativeMergeWorker'


def _called_name(call: ast.Call) -> str | None:
    if isinstance(call.func, ast.Name):
        return call.func.id
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    return None


def _worker_constructions_in(tree: ast.Module) -> tuple[tuple[int, bool], ...]:
    """Each ``SpeculativeMergeWorker(...)`` call's line, and whether it passes ``timing=``."""
    return tuple(
        (node.lineno, any(kw.arg == 'timing' for kw in node.keywords))
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and _called_name(node) == _WORKER_CLASS
    )


def _worker_constructions(module: ParsedModule) -> tuple[tuple[int, bool], ...]:
    if not module.may_name(_WORKER_CLASS):
        return ()
    return _worker_constructions_in(module.tree)


WORKER_CONSTRUCTIONS = TreeAnalysis(
    name=f'{Path(__file__).stem}.worker_constructions',
    files=ORCHESTRATOR_SRC,
    extract=_worker_constructions,
)
TREE_ANALYSES = (ANALYSIS, WORKER_CONSTRUCTIONS)


def test_the_guard_reports_a_seeded_module_and_class_constant() -> None:
    seeded = textwrap.dedent("""\
        INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS = 5400.0
        class W:
            PERIODIC_REAP_MIN_AGE_SECS: float = 21600.0
        """)
    assert _literal_timing_constant_lines_in(ast.parse(seeded)) == (1, 3)


def test_no_merge_lane_module_sets_a_lane_timing_budget_as_a_constant(tree_pass: TreePass) -> None:
    facts = tree_pass.facts(ANALYSIS)
    assert facts, 'the tree pass examined no merge_lane source'
    hits = [
        f'{path.relative_to(_MERGE_LANE_SRC_DIR)}:{line}'
        for path, lines in sorted(facts.items())
        for line in lines
    ]
    assert hits == [], f'{LANE_BUDGETS_INVARIANT}: lane timing budgets set as constants at {hits}'


def test_the_guard_reports_a_seeded_worker_built_without_timing() -> None:
    seeded = textwrap.dedent("""\
        a = SpeculativeMergeWorker(git_ops, queue, timing=timing)
        b = worker.SpeculativeMergeWorker(git_ops, queue)
        """)
    assert _worker_constructions_in(ast.parse(seeded)) == ((1, True), (2, False))


def test_every_production_merge_worker_is_built_with_its_timing(tree_pass: TreePass) -> None:
    constructions = [
        (f'{path.relative_to(ORCHESTRATOR_SRC_DIR)}:{line}', passes_timing)
        for path, found in sorted(tree_pass.facts(WORKER_CONSTRUCTIONS).items())
        for line, passes_timing in found
    ]
    assert constructions, f'the tree pass found no {_WORKER_CLASS} construction under orchestrator/src'
    untimed = [site for site, passes_timing in constructions if not passes_timing]
    assert untimed == [], (
        f'{LANE_BUDGETS_INVARIANT}: {_WORKER_CLASS} built without timing= at {untimed}; '
        'it would run on the package defaults instead of the budgets derived from its config'
    )
