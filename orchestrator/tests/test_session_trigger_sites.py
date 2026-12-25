"""Every SpawnSite member names a real spawn site: orchestrator source references each one (task 12339).

The session entry points take a required trigger, so no session starts without
a site; this guard closes the other direction, so no declared site is
fictional.
"""
from __future__ import annotations

import ast
from pathlib import Path

import pytest
from _tree_scan import ORCHESTRATOR_SRC, TREE_PASS_XDIST_GROUP, ParsedModule, TreeAnalysis, TreePass
from shared.session_trigger import SpawnSite

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]


def _spawn_sites_named_in(tree: ast.Module) -> frozenset[str]:
    """The member names of every ``SpawnSite.<NAME>`` attribute reference in *tree*."""
    return frozenset(
        node.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == SpawnSite.__name__
    )


def _spawn_sites_named(module: ParsedModule) -> frozenset[str]:
    if not module.may_name(SpawnSite.__name__):
        return frozenset()
    return _spawn_sites_named_in(module.tree)


ANALYSIS = TreeAnalysis(name=Path(__file__).stem, files=ORCHESTRATOR_SRC, extract=_spawn_sites_named)
TREE_ANALYSES = (ANALYSIS,)


def test_the_detector_reads_attribute_references_only() -> None:
    tree = ast.parse(
        "trigger = cause.at(SpawnSite.DEBUGGER)\n"
        "site = SpawnSite('reviewer')\n"
        "other = Elsewhere.STEWARD\n"
    )

    assert _spawn_sites_named_in(tree) == frozenset({'DEBUGGER'})


def test_every_spawn_site_is_referenced_in_orchestrator_source(tree_pass: TreePass) -> None:
    facts = tree_pass.facts(ANALYSIS)
    assert facts, 'the tree pass examined no orchestrator source'
    referenced = frozenset().union(*facts.values())

    assert sorted(site.name for site in SpawnSite if site.name not in referenced) == []
