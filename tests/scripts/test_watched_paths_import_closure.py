"""Each WATCH_CLOSURE row covers exactly the workspace members its tier's process loads.

shared/src/shared/fleet_coordination.py::WATCH_CLOSURE decides which merges
count toward a tier's staleness and on-merge restart: the watchdog, both
config defaults and, through them, both on-merge coordinators read it. A change
to any workspace member a process loads, directly or through another member,
can alter its behaviour, so that member's src/ and pyproject.toml must be
watched, plus the root uv.lock that pins every member's dependencies. This
guard derives each row from the source instead of trusting the literal table.

The derivation over-approximates on purpose: it works at member granularity and
counts every absolute import in a file, including function-local, lazy and
TYPE_CHECKING-only ones. That errs toward an extra restart, which each tier's
min-interval caps, and never toward a missed one.
"""

from __future__ import annotations

import ast
import functools
import pathlib
import textwrap
import tomllib
from collections import deque
from collections.abc import Iterator, Mapping
from typing import NamedTuple

import pytest
from shared.fleet_coordination import WATCH_CLOSURE, Tier
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
ROOT_MEMBER_BY_TIER: Mapping[Tier, str] = {
    Tier.ORCHESTRATOR_FLEET: "orchestrator",
    Tier.FUSED_MEMORY: "fused-memory",
}


class _Hop(NamedTuple):
    importer: str
    imported: str
    example: pathlib.Path


@functools.cache
def _member_by_package(repo_root: pathlib.Path) -> Mapping[str, str]:
    pyproject = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    members = pyproject["tool"]["uv"]["workspace"]["members"]
    return {
        init.parent.name: member
        for member in members
        for init in (repo_root / member / "src").glob("*/__init__.py")
    }


def _absolute_import_roots(tree: ast.AST) -> Iterator[str]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield alias.name.partition(".")[0]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            yield node.module.partition(".")[0]


@functools.cache
def _members_imported_by(repo_root: pathlib.Path, member: str) -> Mapping[str, pathlib.Path]:
    """Map each other member that `member`'s src/ imports to one example importing file."""
    member_by_package = _member_by_package(repo_root)
    imported: dict[str, pathlib.Path] = {}
    for path in sorted((repo_root / member / "src").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for package in _absolute_import_roots(tree):
            target = member_by_package.get(package)
            if target is not None and target != member:
                imported.setdefault(target, path.relative_to(repo_root))
    return imported


def _import_closure(repo_root: pathlib.Path, root: str) -> dict[str, list[_Hop]]:
    """Every member reachable from `root` by imports, with the chain that first reaches it."""
    chains: dict[str, list[_Hop]] = {root: []}
    queue = deque([root])
    while queue:
        member = queue.popleft()
        for target, example in _members_imported_by(repo_root, member).items():
            if target not in chains:
                chains[target] = [*chains[member], _Hop(member, target, example)]
                queue.append(target)
    return chains


def _describe_chain(root: str, hops: list[_Hop]) -> str:
    return " -> ".join(
        [root, *(f"{hop.imported} (imported by {hop.example})" for hop in hops)]
    )


def _expected_row(chains: Mapping[str, list[_Hop]]) -> dict[str, list[_Hop]]:
    """Each entry the closure requires, with the import chain that requires it."""
    expected: dict[str, list[_Hop]] = {"uv.lock": []}
    for member, hops in chains.items():
        expected[f"{member}/src/"] = hops
        expected[f"{member}/pyproject.toml"] = hops
    return expected


def test_every_watch_closure_row_covers_exactly_the_members_its_tier_loads() -> None:
    problems: list[str] = []
    for tier, root in ROOT_MEMBER_BY_TIER.items():
        expected = _expected_row(_import_closure(REPO_ROOT, root))
        watched = set(WATCH_CLOSURE[tier])
        problems += [
            f"{tier}: missing {entry}, loaded via: {_describe_chain(root, expected[entry])}"
            for entry in sorted(expected.keys() - watched)
        ] + [
            f"{tier}: extra {entry}: no import chain from {root} reaches it"
            for entry in sorted(watched - expected.keys())
        ]
    assert not problems, (
        "WATCH_CLOSURE must list, per tier, the src/ and pyproject.toml of exactly the "
        "workspace members that tier's process loads, plus the root uv.lock:\n"
        + "\n".join(problems)
    )


def test_every_tier_has_a_root_member() -> None:
    assert set(ROOT_MEMBER_BY_TIER) == set(Tier)


def test_every_watch_closure_entry_is_distinct_and_exists() -> None:
    problems = [
        f"{tier}: duplicate entries in {row}"
        for tier, row in WATCH_CLOSURE.items()
        if len(set(row)) != len(row)
    ] + [
        f"{tier}: {entry} names no path in this checkout"
        for tier, row in WATCH_CLOSURE.items()
        for entry in row
        if not (REPO_ROOT / entry).exists()
    ]
    assert not problems, "\n".join(problems)


_SEEDED_SOURCES: Mapping[str, str] = {
    "root": """
        from __future__ import annotations

        from typing import TYPE_CHECKING

        import eager

        if TYPE_CHECKING:
            from typed import Thing


        def later() -> None:
            import lazy
    """,
    "eager": "from deep.core import value\n",
    "lazy": "",
    "typed": "",
    "deep": "",
    "unrelated": "import os\n",
}


def _seed_workspace(repo_root: pathlib.Path) -> None:
    members = list(_SEEDED_SOURCES)
    (repo_root / "pyproject.toml").write_text(
        f"[tool.uv.workspace]\nmembers = {members!r}\n", encoding="utf-8"
    )
    for member, source in _SEEDED_SOURCES.items():
        package = repo_root / member / "src" / member
        package.mkdir(parents=True)
        (package / "__init__.py").write_text(textwrap.dedent(source), encoding="utf-8")
        (repo_root / member / "pyproject.toml").write_text(
            f'[project]\nname = "{member}"\n', encoding="utf-8"
        )


def test_the_derivation_counts_module_level_lazy_type_checking_and_transitive_imports(
    tmp_path: pathlib.Path,
) -> None:
    _seed_workspace(tmp_path)

    assert set(_import_closure(tmp_path, "root")) == {"root", "eager", "lazy", "typed", "deep"}
