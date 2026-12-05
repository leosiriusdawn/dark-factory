"""Contract: the /cancel-with-children skill carries the shared decision table, and resolves by name.

PRD plans/cancel-with-children-prd.md §6 row 25, the SKILL.md half (task 8146).
The decision table has one home, ``shared/src/shared/cancel_dispositions.py::DECISION_TABLE``.
The skill embeds its markdown render between the ``cancel-decision-table`` markers, so
a hand edit of either copy fails here. The Stage 2 half of row 25 is pinned in
``fused-memory/tests/test_stages.py``, and the render's own content in
``shared/tests/test_cancel_dispositions.py``.

The marked span comes from ``tests/scripts/verify_command_invariants.py::marked_body``,
whose ``marked_span`` docstring says why every marker failure is loud.
"""
from __future__ import annotations

import pathlib

import pytest
import verify_command_invariants as vci
from shared.cancel_dispositions import render_decision_table_markdown
from shared.whole_tree_guard_family import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)

REPO_ROOT = pathlib.Path(__file__).parents[2]

SKILL_DIR = REPO_ROOT / "skills" / "cancel-with-children"
SKILL_PATH = SKILL_DIR / "SKILL.md"

MARKER_SLUG = "cancel-decision-table"

_RENDER_COMMAND = (
    "uv run --project shared python -c "
    "'from shared.cancel_dispositions import render_decision_table_markdown as r; print(r())'"
)


def _frontmatter(text: str) -> dict[str, str]:
    lines = text.splitlines()
    assert lines and lines[0] == "---", (
        f"{SKILL_PATH} must open with a `---` frontmatter block"
    )
    closing = lines.index("---", 1)
    fields = {}
    for line in lines[1:closing]:
        key, separator, value = line.partition(":")
        if separator:
            fields[key.strip()] = value.strip().strip('"')
    return fields


def test_the_skill_decision_table_is_the_shared_render():
    marked = vci.marked_body(
        SKILL_PATH.read_text(),
        slug=MARKER_SLUG,
        source="skills/cancel-with-children/SKILL.md",
        label="the cancel-children decision table",
        task="8146",
    )
    assert marked.strip() == render_decision_table_markdown(), (
        f"the table between the {MARKER_SLUG!r} markers in {SKILL_PATH} has drifted from "
        "shared/src/shared/cancel_dispositions.py::DECISION_TABLE. Never hand-edit the "
        "block: change DECISION_TABLE if the rule changed, then paste the output of\n"
        f"    {_RENDER_COMMAND}\n"
        "between the markers."
    )


def test_the_skill_frontmatter_names_its_directory():
    fields = _frontmatter(SKILL_PATH.read_text())
    assert fields.get("name") == SKILL_DIR.name, (
        f"{SKILL_PATH}'s frontmatter `name` must be {SKILL_DIR.name!r}: the Skill tool and the "
        "~/.claude/skills symlink resolve the skill by its directory name"
    )
    for key in ("description", "argument-hint"):
        assert fields.get(key), f"{SKILL_PATH}'s frontmatter needs a non-empty `{key}`"
