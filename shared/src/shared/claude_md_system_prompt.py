"""CLAUDE.md carried in a Claude role's system prompt in place of the CLI's own load (task 10454)."""

from __future__ import annotations

import re
from pathlib import Path

DISABLE_CLAUDE_MDS_VAR = 'CLAUDE_CODE_DISABLE_CLAUDE_MDS'

_FRAMING = (
    'Codebase and user instructions are shown below. Be sure to adhere to these '
    'instructions. IMPORTANT: These instructions OVERRIDE any default behavior '
    'and you MUST follow them exactly as written.'
)
_USER_HEADER = (
    "Contents of ~/.claude/CLAUDE.md (user's private global instructions for all projects):"
)
_PROJECT_HEADER = 'Contents of CLAUDE.md (project instructions, checked into the codebase):'

_COMMENT_OPEN = re.compile(r' {0,3}<!--')
_COMMENT_CLOSE = '-->'
_FENCE_OPEN = re.compile(r' {0,3}(`{3,}(?=[^`]*$)|~{3,})')


def strip_html_comments(text: str) -> str:
    """Remove top-level HTML comment blocks the way CLI 2.1.325 does before loading CLAUDE.md.

    A block is a line starting (0-3 spaces) with ``<!--`` outside fenced code,
    through the line holding ``-->``, plus the blank lines after it. Text after
    the last ``-->`` survives; inline, fenced, indented and unterminated
    comments are left alone.
    """
    lines = text.replace('\r\n', '\n').replace('\r', '\n').splitlines(keepends=True)
    kept: list[str] = []
    fence: str | None = None
    index = 0
    while index < len(lines):
        line = lines[index]
        if fence is not None:
            fence = None if _closes_fence(line, fence) else fence
        elif (end := _comment_block_end(lines, index)) is not None:
            kept.append(_residual(''.join(lines[index:end])))
            index = end
            continue
        else:
            fence = _fence_opener(line)
        kept.append(line)
        index += 1
    return ''.join(kept)


def compose_system_prompt(role_prompt: str, *, project_file: Path, user_file: Path) -> str:
    """Return *role_prompt* followed by the CLI's instruction framing and both files' bodies.

    The user file comes first, as the CLI orders them. A missing or
    comment-only file is skipped, and with neither the role prompt is returned
    unchanged. Any other read or decode error propagates.
    """
    parts = [
        f'{header}\n\n{body}'
        for header, path in ((_USER_HEADER, user_file), (_PROJECT_HEADER, project_file))
        if (body := _instruction_body(path))
    ]
    if not parts:
        return role_prompt
    return '\n\n'.join([role_prompt, _FRAMING, *parts])


def _instruction_body(path: Path) -> str:
    try:
        text = path.read_text(encoding='utf-8')
    except FileNotFoundError:
        return ''
    return strip_html_comments(text).strip()


def _fence_opener(line: str) -> str | None:
    match = _FENCE_OPEN.match(line.rstrip('\n'))
    return match.group(1) if match else None


def _closes_fence(line: str, opener: str) -> bool:
    run = line.strip()
    return len(run) >= len(opener) and set(run) == {opener[0]} and _indent(line) <= 3


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip(' '))


def _comment_block_end(lines: list[str], start: int) -> int | None:
    """Index just past the comment block opening at *start*, or None when there is none."""
    opening = _COMMENT_OPEN.match(lines[start])
    if opening is None:
        return None
    search_from = opening.end()
    for index in range(start, len(lines)):
        if _COMMENT_CLOSE in lines[index][search_from:]:
            return _skip_blank_lines(lines, index + 1)
        search_from = 0
    return None


def _skip_blank_lines(lines: list[str], index: int) -> int:
    while index < len(lines) and not lines[index].strip():
        index += 1
    return index


def _residual(block: str) -> str:
    tail = block[block.rindex(_COMMENT_CLOSE) + len(_COMMENT_CLOSE):]
    return tail if tail.strip() else ''
