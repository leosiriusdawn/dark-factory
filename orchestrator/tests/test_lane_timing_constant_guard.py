"""Guard: no merge_lane module sets a lane timing budget as a literal constant (INV-16).

The lane's no-progress, probe, worktree-grace and periodic-reap budgets derive
from the merge-verify budget through ``LaneTimingBudgets``; a literal class or
module constant under a retired name would silently re-pin one of them.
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
TREE_ANALYSES = (ANALYSIS,)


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
