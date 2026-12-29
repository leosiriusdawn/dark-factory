"""The WATCH_CLOSURE table's own checks, and the import-closure derivation's seeded test.

The derivation lives in tests/scripts/watch_closure_derivation.py. The check
that each row equals its tier's derived closure is row 24's W1, in
tests/scripts/test_fleet_supervision_boundary.py::TestRow24ClosureTable.
"""

from __future__ import annotations

import pathlib
import textwrap
from collections.abc import Mapping

import pytest
from shared.fleet_coordination import WATCH_CLOSURE, Tier
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT
from watch_closure_derivation import ROOT_MEMBER_BY_TIER, import_closure

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]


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

    assert set(import_closure(tmp_path, "root")) == {"root", "eager", "lazy", "typed", "deep"}
