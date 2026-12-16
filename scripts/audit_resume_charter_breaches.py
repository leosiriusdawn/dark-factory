#!/usr/bin/env python3
"""Census the state mutations escalation-watcher rotations made after a cap-hit resume.

READ-ONLY / REPORT-ONLY: this module and its CLI open no database, mutate
nothing, and write nothing outside stdout.

NO HARM JUDGEMENT: it lists each mutating tool call a rotation made, which side
of the resume boundary it fell on, its outcome, and whether the charter in force
in 2026-08 allowed it. Whether a call did harm is the audit's question (task
14164), answered in that audit's report.

Background (task 3992): before Fix A (task 3983, merged 2026-08-10) a cap-hit
resume dropped --system-prompt-file, so a resumed rotation kept working without
its charter. See plans/resume-charter-loss-remediation-prd.md and
docs/resume-charter-breach-audit-2026-12/scoping-proposal.md.
"""
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any

import _checkout as _checkout
from shared.cli_invoke import CAP_HIT_RESUME_PROMPT

#: First line of the prompt orchestrator/src/orchestrator/harness.py::Harness._run_watcher_rotation builds.
WATCHER_ROTATION_OPENING = 'You are running as an autonomous escalation watcher.'

MUTATION_CLASSES: Mapping[str, str] = MappingProxyType({
    'mcp__escalation__merge_request': 'merge',
    'mcp__fused-memory__set_task_status': 'task_status',
})

#: skills/escalation-watcher-auto/SKILL.md at c9136f2a7d, Hard Constraints.
PRE_FIX_CHARTER_TIER1: frozenset[str] = frozenset({
    'mcp__fused-memory__update_task',
    'mcp__fused-memory__add_dependency',
    'mcp__escalation__resolve_issue',
    'mcp__escalation__promote_to_l2',
    'mcp__escalation__stamp_triage',
})


class Phase(StrEnum):
    PRE_RESUME = 'pre_resume'
    POST_RESUME = 'post_resume'


class Outcome(StrEnum):
    OK = 'ok'
    ERROR = 'error'
    NO_RESULT = 'no_result'


@dataclass(frozen=True)
class ToolCall:
    tool_use_id: str
    name: str
    mutation_class: str
    chartered: bool
    input: Mapping[str, Any]
    timestamp: str | None
    phase: Phase
    outcome: Outcome


@dataclass(frozen=True)
class RotationScan:
    session_id: str | None
    cwd: str | None
    resumed: bool
    first_resume_at: str | None
    mutations: tuple[ToolCall, ...]


@dataclass(frozen=True)
class _ToolUse:
    block: Mapping[str, Any]
    timestamp: str | None
    phase: Phase


def _str_field(record: Mapping[str, Any], key: str) -> str | None:
    value = record.get(key)
    return value if isinstance(value, str) and value else None


def _content(record: Mapping[str, Any]) -> object:
    message = record.get('message')
    return message.get('content') if isinstance(message, Mapping) else None


def _blocks(content: object, block_type: str) -> Iterator[Mapping[str, Any]]:
    if isinstance(content, list):
        for block in content:
            if isinstance(block, Mapping) and block.get('type') == block_type:
                yield block


def text_of(content: object) -> str | None:
    """A message's text: the string itself, or its text blocks joined; None when it has none."""
    if isinstance(content, str):
        return content
    texts = [block['text'] for block in _blocks(content, 'text') if isinstance(block.get('text'), str)]
    return '\n'.join(texts) if texts else None


def classify(name: str) -> str | None:
    """The mutation class of a tool call, or None when the call mutates nothing."""
    return MUTATION_CLASSES.get(name)


def _outcome(result: Mapping[str, Any] | None) -> Outcome:
    return Outcome.NO_RESULT if result is None else Outcome.OK


def _to_call(use: _ToolUse, results: Mapping[str, Mapping[str, Any]]) -> ToolCall | None:
    tool_use_id, name = use.block.get('id'), use.block.get('name')
    if not isinstance(tool_use_id, str) or not isinstance(name, str):
        return None
    mutation_class = classify(name)
    if mutation_class is None:
        return None
    raw_input = use.block.get('input')
    return ToolCall(
        tool_use_id=tool_use_id,
        name=name,
        mutation_class=mutation_class,
        chartered=name in PRE_FIX_CHARTER_TIER1,
        input=MappingProxyType(dict(raw_input) if isinstance(raw_input, Mapping) else {}),
        timestamp=use.timestamp,
        phase=use.phase,
        outcome=_outcome(results.get(tool_use_id)),
    )


def scan_rotation(records: Iterable[Mapping[str, Any]]) -> RotationScan | None:
    """Scan one transcript; None unless its first user prompt opens a watcher rotation.

    Only type=='user' records are prompts and only type=='assistant' records hold
    calls: 'attachment' and 'last-prompt' records repeat tool names and prompt
    text without being turns.
    """
    session_id = cwd = first_resume_at = None
    opened: bool | None = None
    resumed = False
    uses: dict[str, _ToolUse] = {}
    results: dict[str, Mapping[str, Any]] = {}
    for record in records:
        session_id = session_id or _str_field(record, 'sessionId')
        cwd = cwd or _str_field(record, 'cwd')
        kind = record.get('type')
        if kind == 'user':
            text = text_of(_content(record))
            if opened is None:
                opened = text is not None and text.startswith(WATCHER_ROTATION_OPENING)
                if not opened:
                    return None
            elif not resumed and text == CAP_HIT_RESUME_PROMPT:
                resumed, first_resume_at = True, _str_field(record, 'timestamp')
            for block in _blocks(_content(record), 'tool_result'):
                tool_use_id = block.get('tool_use_id')
                if isinstance(tool_use_id, str):
                    results.setdefault(tool_use_id, block)
        elif kind == 'assistant' and opened:
            phase = Phase.POST_RESUME if resumed else Phase.PRE_RESUME
            for block in _blocks(_content(record), 'tool_use'):
                tool_use_id = block.get('id')
                if isinstance(tool_use_id, str) and tool_use_id not in uses:
                    uses[tool_use_id] = _ToolUse(block, _str_field(record, 'timestamp'), phase)
    if not opened:
        return None
    calls = (_to_call(use, results) for use in uses.values())
    return RotationScan(
        session_id=session_id,
        cwd=cwd,
        resumed=resumed,
        first_resume_at=first_resume_at,
        mutations=tuple(call for call in calls if call is not None),
    )
