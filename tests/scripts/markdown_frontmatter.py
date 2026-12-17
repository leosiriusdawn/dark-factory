"""Read the ``---`` frontmatter block that opens a SKILL.md or agent definition.

One reader for the tests under ``tests/scripts/`` that pin skill and agent
frontmatter, so a malformed block fails the same way everywhere. Test files
must not import each other, which is why it lives in a plain module.

The block is parsed with ``yaml.safe_load``, as YAML is what Claude Code reads.
Every failure names the file and says what is wrong with it: a missing opening
or closing fence, YAML that does not parse, or a block that is not a mapping.
A caller that needs a field in a particular shape (for example
``disallowedTools`` as a comma-separated string) checks that shape itself.
"""
from __future__ import annotations

import pathlib
from typing import Any

import yaml

FENCE = "---"


def read_frontmatter(path: pathlib.Path) -> dict[str, Any]:
    """Return the mapping in ``path``'s opening ``---`` block; fail naming ``path``."""
    lines = path.read_text().splitlines()
    assert lines and lines[0] == FENCE, (
        f"{path} must open with a `{FENCE}` frontmatter block on its first line"
    )
    try:
        closing = lines.index(FENCE, 1)
    except ValueError:
        raise AssertionError(
            f"{path} opens a `{FENCE}` frontmatter block but never closes it with a "
            f"`{FENCE}` line"
        ) from None
    block = "\n".join(lines[1:closing])
    try:
        fields = yaml.safe_load(block)
    except yaml.YAMLError as error:
        raise AssertionError(f"{path} frontmatter is not valid YAML: {error}") from None
    if fields is None:
        return {}
    assert isinstance(fields, dict), (
        f"{path} frontmatter must be a YAML mapping, got {type(fields).__name__}"
    )
    return fields
