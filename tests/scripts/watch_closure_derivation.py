"""The import closure each WATCH_CLOSURE row must equal, derived from the workspace source.

shared/src/shared/fleet_coordination.py::WATCH_CLOSURE decides which merges
count toward a tier's staleness and on-merge restart. A change to any workspace
member a tier's process loads, directly or through another member, can alter
its behaviour, so that member's src/ and pyproject.toml must be watched, plus
the root uv.lock that pins every member's dependencies.

The derivation over-approximates on purpose: it works at member granularity and
counts every absolute import in a file, including function-local, lazy and
TYPE_CHECKING-only ones. That errs toward an extra restart, which each tier's
min-interval caps, and never toward a missed one.
"""

from __future__ import annotations

import ast
import functools
import pathlib
import tomllib
from collections import deque
from collections.abc import Iterator, Mapping
from typing import NamedTuple

from shared.fleet_coordination import WATCH_CLOSURE, Tier

ROOT_MEMBER_BY_TIER: Mapping[Tier, str] = {
    Tier.ORCHESTRATOR_FLEET: "orchestrator",
    Tier.FUSED_MEMORY: "fused-memory",
}


class _Hop(NamedTuple):
    importer: str
    imported: str
    example: pathlib.Path


@functools.cache
def member_by_package(repo_root: pathlib.Path) -> Mapping[str, str]:
    pyproject = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    members = pyproject["tool"]["uv"]["workspace"]["members"]
    return {
        init.parent.name: member
        for member in members
        for init in (repo_root / member / "src").glob("*/__init__.py")
    }


def absolute_import_roots(tree: ast.AST) -> Iterator[str]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield alias.name.partition(".")[0]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            yield node.module.partition(".")[0]


@functools.cache
def members_imported_by(repo_root: pathlib.Path, member: str) -> Mapping[str, pathlib.Path]:
    """Map each other member that `member`'s src/ imports to one example importing file."""
    packages = member_by_package(repo_root)
    imported: dict[str, pathlib.Path] = {}
    for path in sorted((repo_root / member / "src").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for package in absolute_import_roots(tree):
            target = packages.get(package)
            if target is not None and target != member:
                imported.setdefault(target, path.relative_to(repo_root))
    return imported


def import_closure(repo_root: pathlib.Path, root: str) -> dict[str, list[_Hop]]:
    """Every member reachable from `root` by imports, with the chain that first reaches it."""
    chains: dict[str, list[_Hop]] = {root: []}
    queue = deque([root])
    while queue:
        member = queue.popleft()
        for target, example in members_imported_by(repo_root, member).items():
            if target not in chains:
                chains[target] = [*chains[member], _Hop(member, target, example)]
                queue.append(target)
    return chains


def describe_chain(root: str, hops: list[_Hop]) -> str:
    return " -> ".join(
        [root, *(f"{hop.imported} (imported by {hop.example})" for hop in hops)]
    )


def expected_row(chains: Mapping[str, list[_Hop]]) -> dict[str, list[_Hop]]:
    """Each entry the closure requires, with the import chain that requires it."""
    expected: dict[str, list[_Hop]] = {"uv.lock": []}
    for member, hops in chains.items():
        expected[f"{member}/src/"] = hops
        expected[f"{member}/pyproject.toml"] = hops
    return expected


def closure_drift(repo_root: pathlib.Path) -> list[str]:
    """One line per WATCH_CLOSURE entry missing from or extra to its tier's derived closure."""
    problems: list[str] = []
    for tier, root in ROOT_MEMBER_BY_TIER.items():
        expected = expected_row(import_closure(repo_root, root))
        watched = set(WATCH_CLOSURE[tier])
        problems += [
            f"{tier}: missing {entry}, loaded via: {describe_chain(root, expected[entry])}"
            for entry in sorted(expected.keys() - watched)
        ] + [
            f"{tier}: extra {entry}: no import chain from {root} reaches it"
            for entry in sorted(watched - expected.keys())
        ]
    return problems
