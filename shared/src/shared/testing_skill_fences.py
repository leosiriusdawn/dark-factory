"""The fenced code blocks of a skill's markdown.

The INV-10 tier-1 skill tests (docs/legibility/design-invariants.md) find the
fenced examples in a SKILL.md and execute them. They read those blocks through
this one walker, so a change to fence parsing lands once for all of them. The
escalation and orchestrator suites both run such tests, and neither can import
the other's test tree, so the walker lives here in the shipped ``shared`` package.
"""

from __future__ import annotations

import re
import textwrap
from pathlib import Path
from typing import NamedTuple

__all__ = ['FencedBlock', 'fenced_blocks']

_HEADING = re.compile(r'^#+\s+(.*)$')


class FencedBlock(NamedTuple):
    heading: str
    first_body_line: int
    body_lines: tuple[str, ...]

    def source(self) -> str:
        return textwrap.dedent('\n'.join(self.body_lines))


def fenced_blocks(markdown: Path) -> list[FencedBlock]:
    """Every fenced block in ``markdown``, indented or not, under its nearest heading.

    A fence is a run of three or more backticks opening a stripped line; the
    block closes at the first stripped line that is exactly that run.
    """
    blocks: list[FencedBlock] = []
    heading, fence, body, start = '', '', [], 0
    for number, line in enumerate(markdown.read_text(encoding='utf-8').splitlines(), start=1):
        stripped = line.strip()
        if fence:
            if stripped == fence:
                blocks.append(FencedBlock(heading, start, tuple(body)))
                fence = ''
            else:
                body.append(line)
        elif stripped.startswith('```'):
            fence, body, start = stripped[:len(stripped) - len(stripped.lstrip('`'))], [], number + 1
        elif match := _HEADING.match(line):
            heading = match.group(1).strip()
    assert not fence, f'{markdown.name}: a fence opened before line {start} never closes'
    return blocks
