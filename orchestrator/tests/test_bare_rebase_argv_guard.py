"""No orchestrator source spawns a bare ``git rebase`` (task 5697).

With rerere on, a conflicting rebase dies on a stale ``MERGE_RR.lock`` before
writing its stop state, and ``rerere.autoupdate`` silently stages a stale
recorded resolution.  A ``-c rerere.enabled=false`` on the starting rebase does
not carry into a later ``--continue``, so the scan covers every argv rather than
one verb.  It bans no ``--continue`` token: the sanctioned form
``[*RECOVERY_GIT, 'rebase', ...]`` (or ``rebase_recovery.guarded_rebase``)
exists for every call site, which is why this is not the trap esc-4797-12
warned about.
"""
from __future__ import annotations

import ast
import itertools
from pathlib import Path

import pytest
from _tree_scan import ORCHESTRATOR_SRC, TREE_PASS_XDIST_GROUP, ParsedModule, TreeAnalysis, TreePass

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]


def _bare_rebase_argv_lines_in(tree: ast.Module) -> tuple[int, ...]:
    """Lines of list/tuple literals in *tree* holding 'git' immediately followed by 'rebase'."""
    offenders = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.List, ast.Tuple)):
            continue
        values = [elt.value if isinstance(elt, ast.Constant) else None for elt in node.elts]
        if any(a == 'git' and b == 'rebase' for a, b in itertools.pairwise(values)):
            offenders.append(node.lineno)
    return tuple(offenders)


def _bare_rebase_argv_lines(module: ParsedModule) -> tuple[int, ...]:
    if not module.may_name('rebase'):
        return ()
    return _bare_rebase_argv_lines_in(module.tree)


ANALYSIS = TreeAnalysis(name=Path(__file__).stem, files=ORCHESTRATOR_SRC, extract=_bare_rebase_argv_lines)
TREE_ANALYSES = (ANALYSIS,)


def test_the_detector_flags_a_bare_argv_and_spares_the_guarded_one() -> None:
    tree = ast.parse(
        "bare = ['git', 'rebase', 'main']\n"
        "guarded = [*RECOVERY_GIT, 'rebase', 'main']\n"
        "cont = ('env', 'GIT_EDITOR=true', 'git', 'rebase', '--continue')\n"
    )

    assert _bare_rebase_argv_lines_in(tree) == (1, 3)


def test_no_bare_git_rebase_argv_survives(tree_pass: TreePass) -> None:
    facts = tree_pass.facts(ANALYSIS)
    assert facts, 'the tree pass examined no orchestrator source'

    offenders = {path.name: lines for path, lines in facts.items() if lines}

    assert offenders == {}
