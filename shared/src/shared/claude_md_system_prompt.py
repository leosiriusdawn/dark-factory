"""CLAUDE.md carried in a Claude role's system prompt in place of the CLI's own load (task 10454)."""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from pathlib import Path

from shared.git_async import run_git

logger = logging.getLogger(__name__)

DISABLE_CLAUDE_MDS_VAR = 'CLAUDE_CODE_DISABLE_CLAUDE_MDS'

#: Instruction files the CLI loads from a session tree that a composed prompt leaves behind.
_UNCARRIED_PATHSPECS = (
    ':(glob)**/CLAUDE.md',
    ':(glob)**/CLAUDE.local.md',
    ':(glob)**/.claude/CLAUDE.md',
    ':(glob)**/.claude/rules/**',
)
_CARRIED_PROJECT_FILE = 'CLAUDE.md'
_PROBE_TIMEOUT_SECONDS = 5.0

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


async def claude_md_dispatch(
    system_prompt: str,
    env_overrides: Mapping[str, str] | None,
    *,
    session_dir: Path,
    user_file: Path | None = None,
) -> tuple[str, dict[str, str]]:
    """Return the composed system prompt and a copy of *env_overrides* that disables the CLI's own load.

    The project file is ``session_dir/CLAUDE.md``; the user file defaults to
    ``~/.claude/CLAUDE.md``, resolved per call. The disable variable is
    assigned over any caller value, since the CLI's load on top of the composed
    copy would carry the text twice. Instruction files the CLI would have
    loaded from the session tree and this prompt does not carry are named in
    one WARNING.
    """
    composed = compose_system_prompt(
        system_prompt,
        project_file=session_dir / _CARRIED_PROJECT_FILE,
        user_file=user_file if user_file is not None else Path.home() / '.claude' / 'CLAUDE.md',
    )
    if uncarried := await _uncarried_instruction_files(session_dir):
        logger.warning(
            'claude_md_in_system_prompt: %s holds instruction files the CLI would load, which '
            'the composed system prompt does not carry and %s=1 leaves unloaded: %s',
            session_dir, DISABLE_CLAUDE_MDS_VAR, ', '.join(uncarried),
        )
    return composed, {**(env_overrides or {}), DISABLE_CLAUDE_MDS_VAR: '1'}


async def _uncarried_instruction_files(session_dir: Path) -> tuple[str, ...]:
    """Sorted session-relative instruction files besides the carried one; () whenever git cannot say."""
    try:
        result = await run_git(
            ['git', 'ls-files', '--cached', '--others', '--exclude-standard', '-z', '--',
             *_UNCARRIED_PATHSPECS],
            cwd=session_dir,
            timeout=_PROBE_TIMEOUT_SECONDS,
        )
    except (OSError, UnicodeDecodeError) as exc:
        logger.debug('uncarried instruction-file probe failed in %s: %r', session_dir, exc)
        return ()
    if not result.ok:
        logger.debug(
            'uncarried instruction-file probe failed in %s: rc=%s timed_out=%s %s',
            session_dir, result.returncode, result.timed_out, result.stderr,
        )
        return ()
    paths = {path for path in result.stdout.split('\0') if path}
    return tuple(sorted(paths - {_CARRIED_PROJECT_FILE}))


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
