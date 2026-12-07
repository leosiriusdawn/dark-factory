"""The fenced code blocks of a skill's markdown.

The INV-10 tier-1 skill tests (docs/legibility/design-invariants.md) find the
fenced examples in a SKILL.md and execute them. They read those blocks through
this one walker, and turn a block into the literal keyword arguments of its one
call through ``literal_call_kwargs``, so a change to fence parsing, or to which
example shapes count as one literal call, lands once for all of them. The
escalation and orchestrator suites both run such tests, and neither can import
the other's test tree, so the walker lives here in the shipped ``shared`` package.
"""

from __future__ import annotations

import ast
import re
import textwrap
from pathlib import Path
from typing import Any, NamedTuple

__all__ = ['FencedBlock', 'fenced_blocks', 'literal_call_kwargs']

_HEADING = re.compile(r'^#+\s+(.*)$')


class FencedBlock(NamedTuple):
    heading: str
    first_body_line: int
    body_lines: tuple[str, ...]

    def source(self) -> str:
        return textwrap.dedent('\n'.join(self.body_lines))

    def label(self) -> str:
        return f'{self.heading} (line {self.first_body_line})'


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


def literal_call_kwargs(block: FencedBlock, call_name: str) -> dict[str, Any]:
    """The literal keyword arguments of ``block``, which must be exactly one ``call_name(...)`` call.

    Positional arguments, a ``**`` splat, a bare ``...`` and any non-literal value
    are refused, so the example runs as written with nothing left to fill in.
    """
    where = block.label()
    try:
        tree = ast.parse(block.source(), mode='eval')
    except SyntaxError as exc:
        raise AssertionError(f'{where}: not a Python call expression: {exc}') from exc
    call = tree.body
    assert isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == call_name, (
        f'{where}: the block is not a single {call_name}(...) call'
    )
    assert not call.args, f'{where}: positional arguments; every argument must be a keyword'
    kwargs: dict[str, Any] = {}
    for keyword in call.keywords:
        assert keyword.arg is not None, f'{where}: a **mapping splat; every argument must be a literal keyword'
        ellipses = [n for n in ast.walk(keyword.value) if isinstance(n, ast.Constant) and n.value is Ellipsis]
        assert not ellipses, f'{where}: {keyword.arg}= contains a bare ... (an Ellipsis, not a placeholder string)'
        try:
            kwargs[keyword.arg] = ast.literal_eval(keyword.value)
        except ValueError as exc:
            raise AssertionError(f'{where}: {keyword.arg}= is not a literal: {exc}') from exc
    return kwargs
