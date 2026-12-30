"""Contract: the /team seat definitions and the Workflow scripts that spawn them.

A Workflow script spawns every seat as ``agentType: 'team-<effort>'``, built from
the seat's effort value, so the seat runs under its definition in
``skills/team/agents/`` and that definition's tool denies. PRD
plans/tool-surface-slimming-prd.md §4.4 and §5 item 5 (task 14136).

The deny list's one home is the five definitions. Agent-definition frontmatter
cannot include a shared file, so the list is written five times; these tests
are the lockstep check that keeps the copies equal and carrying the ruled names.
"""
from __future__ import annotations

import pathlib
from typing import Any

import pytest
from markdown_frontmatter import read_frontmatter

pytestmark = [pytest.mark.whole_tree_guard]

REPO_ROOT = pathlib.Path(__file__).parents[2]

AGENTS_DIR = REPO_ROOT / "skills" / "team" / "agents"

EFFORT_LEVELS = ("low", "medium", "high", "xhigh", "max")

# Leo's 2026-12-15 ruling, plans/tool-surface-slimming-prd.md §2 item 2.
RULED_DENIES = (
    "Agent",
    "ListAgents",
    "Skill",
    "Workflow",
    "ReportFindings",
    "ScheduleWakeup",
    "mcp__t3-code",
    "mcp__playwright",
)


def _deny_list(filename: str, fields: dict[str, Any]) -> tuple[str, ...]:
    raw = fields.get("disallowedTools")
    assert raw is not None, f"{filename} declares no `disallowedTools`"
    # The comma-separated string is the spelling verified against the CLI; a YAML
    # list is a different shape the seat definitions have not been tested with.
    assert isinstance(raw, str), (
        f"{filename}: `disallowedTools` must be one comma-separated string, got a "
        f"{type(raw).__name__} ({raw!r})"
    )
    return tuple(entry.strip() for entry in raw.split(",") if entry.strip())


def _definitions() -> dict[str, dict[str, Any]]:
    return {path.name: read_frontmatter(path) for path in sorted(AGENTS_DIR.glob("team-*.md"))}


def test_every_effort_level_has_a_seat_type_named_for_it():
    definitions = _definitions()
    assert set(definitions) == {f"team-{level}.md" for level in EFFORT_LEVELS}, (
        f"{AGENTS_DIR} must hold exactly one team-<effort>.md per effort level "
        f"{EFFORT_LEVELS}; found {sorted(definitions)}"
    )
    for filename, fields in definitions.items():
        stem = filename.removesuffix(".md")
        assert fields.get("name") == stem, (
            f"{filename}: `name` is {fields.get('name')!r}, must equal {stem!r}, because "
            "Workflow scripts build agentType as `team-${effort}`"
        )
        assert fields.get("effort") == stem.removeprefix("team-"), (
            f"{filename}: `effort` is {fields.get('effort')!r}, must equal the name's suffix"
        )


def test_every_seat_type_declares_the_same_deny_list():
    definitions = _definitions()
    lists = {filename: _deny_list(filename, fields) for filename, fields in definitions.items()}
    for filename, denies in lists.items():
        assert denies, f"{filename} declares an empty `disallowedTools`"
    reference_file, reference = next(iter(lists.items()))
    for filename, denies in lists.items():
        assert denies == reference, (
            f"{filename} deny list {denies} differs from {reference_file} deny list "
            f"{reference}; the five seat definitions must stay in lockstep"
        )


def test_the_deny_list_carries_the_ruled_tools():
    for filename, fields in _definitions().items():
        denies = _deny_list(filename, fields)
        missing = [name for name in RULED_DENIES if name not in denies]
        assert not missing, (
            f"{filename} deny list {denies} lacks the ruled names {missing}; Skill and "
            "Workflow are denied together (PRD §5 item 5)"
        )
        assert not any(entry.startswith("mcp__exa") for entry in denies), (
            f"{filename} denies exa, which research seats use (PRD §4.4)"
        )
