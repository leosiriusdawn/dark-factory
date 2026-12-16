#!/usr/bin/env python3
"""Report the tool surface Claude sessions were offered against what they called.

Read-only. It scans Claude CLI session transcripts and reports, per session
type x project: the tools offered, the tools called, and the unused share of
input tokens. Per tool it reports loads, calls, error-result calls and
ToolSearch misses. Output is a JSON document (``--json``) and markdown tables
(``--md``, else stdout). PRD: plans/tool-surface-slimming-prd.md §8 α (task
14134).

Usage:

    python3 scripts/tool_surface_report.py --since 2026-12-08 --until 2026-12-15 \\
        --project-root /home/leo/src/dark-factory --json out.json --jobs 4

It reads two transcript roots. One is each project's dispatched-agent archive,
whose layout's home is ``shared/src/shared/transcript_archive.py::durable_archive_path``:
``<key>/<encoded-cwd>/<sid>.jsonl``, with subagents at
``<key>/<encoded-cwd>/<sid>/subagents/*.jsonl``. The other is the CLI's own
``~/.claude/projects``, which has the same shape one level up.

Provenance: a port of the 2026-12-15 tool-surface waste study's extract.py,
classify.py and aggregate.py (``~/.cache/df-mcp-tool-waste-2026-12-15/``,
untracked). Its extraction fields, request weighting, classification rules and
unused-token formulas are kept. Error-result and ToolSearch-miss accounting are
new here.
"""
from __future__ import annotations

import collections
import json
import os
from dataclasses import dataclass, field
from typing import Final, TypeGuard

import _checkout as _checkout
from shared.transcript_fields import is_list, is_non_empty_str, record_field

# ----------------------------------------------------------------------------- constants

#: Chars per token for tool-definition JSON. The study calibrated it on 2,345
#: in-session shape-delta events (2.49 pooled over events above 5,000 chars).
TOOL_JSON_CHARS_PER_TOKEN: Final = 2.5
#: Chars per token for the deferred-tool name list (identifiers; uncalibrated).
NAME_LIST_CHARS_PER_TOKEN: Final = 3.0
#: Chars per token for MCP server instructions and listings (prose; uncalibrated).
PROSE_CHARS_PER_TOKEN: Final = 4.0
#: The CLI's stand-in tool for the deferred set. It is never a tool an agent calls.
DEFERRED_PLACEHOLDER: Final = 'DeferredToolPlaceholder'

#: A line containing none of these bytes is never parsed. They are bare words,
#: not compact JSON framing such as ``"type":"assistant"``, because a false
#: negative drops data silently while a false positive costs one parse.
_LINE_MARKERS: Final = (
    b'assistant',
    b'api-request',
    b'tool_result',
    b'deferred_tools_delta',
    b'mcp_instructions_delta',
    b'skill_listing',
    b'agent_listing_delta',
)
#: While entrypoint or cwd is unknown, this many leading lines are parsed regardless.
_META_LINES: Final = 40
_META_LINE_MAX_BYTES: Final = 100_000
_USAGE_INPUT_KEYS: Final = ('input_tokens', 'cache_read_input_tokens', 'cache_creation_input_tokens')
TOOL_SEARCH: Final = 'ToolSearch'
_SELECT_PREFIX: Final = 'select:'


def _compact_json(value: object) -> str:
    return json.dumps(value, separators=(',', ':'))


def _unicode_json(value: object) -> str:
    return json.dumps(value, separators=(',', ':'), ensure_ascii=False)


def _is_dict(value: object) -> TypeGuard[dict]:
    return isinstance(value, dict)


def select_names(query: object) -> tuple[str, ...]:
    """The tool names a ToolSearch ``select:`` query asks for, in order; () for a keyword query."""
    if not isinstance(query, str) or not query.lstrip().startswith(_SELECT_PREFIX):
        return ()
    listed = query.lstrip()[len(_SELECT_PREFIX):].split(',')
    return tuple(dict.fromkeys(name.strip() for name in listed if name.strip()))


def _result_text(content: object) -> str | None:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        texts = [b['text'] for b in content if isinstance(b, dict) and b.get('type') == 'text' and isinstance(b.get('text'), str)]
        return ''.join(texts) if texts else None
    return None


def is_error_result(block: dict) -> bool:
    """Whether a tool_result block reports a failed call.

    Two shapes count. One is ``is_error`` set: an MCP ToolError, a pydantic
    validation failure or a built-in tool's failure. The other is an ordinary
    result whose text is a JSON object with a truthy top-level ``error`` or a
    non-empty ``error_type``: the fused-memory and escalation servers' refusal
    contract. ``{"error": null}`` and nested maps such as ``store_errors`` are
    success replies.
    """
    if block.get('is_error'):
        return True
    text = _result_text(block.get('content'))
    if text is None or 'error' not in text or not text.lstrip().startswith('{'):
        return False
    try:
        payload = json.loads(text)
    except ValueError:
        return False
    if not isinstance(payload, dict):
        return False
    error_type = payload.get('error_type')
    return bool(payload.get('error')) or (isinstance(error_type, str) and bool(error_type))


def _tool_reference_names(content: object) -> frozenset[str]:
    if not isinstance(content, list):
        return frozenset()
    return frozenset(
        b['tool_name'] for b in content
        if isinstance(b, dict) and b.get('type') == 'tool_reference' and isinstance(b.get('tool_name'), str)
    )


# ----------------------------------------------------------------------------- extraction


@dataclass(frozen=True)
class SessionScan:
    """What one transcript file says, as plain picklable values.

    ``eager_initial`` and ``request_weighted_tool_chars`` are tool-definition
    chars (compact JSON) by tool name, without the deferred placeholder.
    ``input_tokens`` sums input, cache-read and cache-creation tokens over
    distinct assistant message ids.
    """

    path: str
    eager_initial: dict[str, int] = field(default_factory=dict)
    request_weighted_tool_chars: dict[str, int] = field(default_factory=dict)
    n_requests: int = 0
    n_shapes: int = 0
    deferred_offered: tuple[str, ...] = ()
    mcp_instructions: dict[str, int] = field(default_factory=dict)
    skill_listing_chars: int = 0
    agent_listing_chars: int = 0
    input_tokens: int = 0
    n_messages: int = 0
    fingerprint: str | None = None
    entrypoint: str | None = None
    cwd: str | None = None
    n_bad_lines: int = 0
    error: str | None = None
    tool_calls: dict[str, int] = field(default_factory=dict)
    loads_via_toolsearch: tuple[str, ...] = ()
    error_calls: dict[str, int] = field(default_factory=dict)
    toolsearch_misses: dict[str, int] = field(default_factory=dict)


def _shape_tools(shape: dict) -> dict[str, int]:
    tools: dict[str, int] = {}
    specs = shape.get('tools')
    for spec in specs if isinstance(specs, list) else ():
        name = spec.get('name') if isinstance(spec, dict) else None
        if isinstance(name, str) and name != DEFERRED_PLACEHOLDER:
            tools[name] = len(_compact_json(spec))
    return tools


def _fingerprint(shape: dict) -> str | None:
    system = shape.get('system')
    if not isinstance(system, list) or not system:
        return None
    block = system[1] if len(system) > 1 else system[0]
    text = block.get('text') if isinstance(block, dict) else str(block)
    return (text if isinstance(text, str) else '')[:200]


class _Scanner:
    """The mutable fold behind :func:`scan_transcript`; one instance per file."""

    def __init__(self) -> None:
        self.n_lines = 0
        self.n_bad_lines = 0
        self.entrypoint: str | None = None
        self.cwd: str | None = None
        self.shapes: dict[str, dict[str, int]] = {}
        self.shape_requests: collections.Counter[str] = collections.Counter()
        self.current_shape: str | None = None
        self.n_anonymous_shapes = 0
        self.n_shapes = 0
        self.n_requests = 0
        self.eager_initial: dict[str, int] | None = None
        self.fingerprint: str | None = None
        self.deferred_offered: set[str] = set()
        self.mcp_instructions: dict[str, int] = {}
        self.skill_listing_chars = 0
        self.agent_listing_chars = 0
        self.message_input: dict[str, list[int]] = {}
        self.tool_names: dict[str, str] = {}
        self.select_requests: dict[str, tuple[str, ...]] = {}
        self.tool_calls: collections.Counter[str] = collections.Counter()
        self.results_seen: set[str] = set()
        self.loads: set[str] = set()
        self.error_calls: collections.Counter[str] = collections.Counter()
        self.toolsearch_misses: collections.Counter[str] = collections.Counter()

    def _wants(self, line: bytes) -> bool:
        if any(marker in line for marker in _LINE_MARKERS):
            return True
        meta_unknown = self.entrypoint is None or self.cwd is None
        return meta_unknown and self.n_lines <= _META_LINES and len(line) < _META_LINE_MAX_BYTES

    def feed(self, line: bytes) -> None:
        self.n_lines += 1
        if not self._wants(line):
            return
        try:
            record = json.loads(line)
        except ValueError:
            self.n_bad_lines += 1
            return
        if not isinstance(record, dict):
            return
        self._glean_meta(record)
        match record.get('type'):
            case 'api-request-shape':
                self._on_shape(record)
            case 'api-request':
                self._on_request(record)
            case 'assistant':
                self._on_assistant(record)
            case 'attachment':
                self._on_attachment(record)
            case 'user':
                self._on_user(record)

    def _glean_meta(self, record: dict) -> None:
        if self.entrypoint is None and isinstance(entrypoint := record.get('entrypoint'), str):
            self.entrypoint = entrypoint
        if self.cwd is None and isinstance(cwd := record.get('cwd'), str):
            self.cwd = cwd

    def _on_shape(self, record: dict) -> None:
        shape = record.get('shape')
        shape = shape if isinstance(shape, dict) else {}
        key = record.get('shapeHash')
        if not isinstance(key, str):
            self.n_anonymous_shapes += 1
            key = f'anon-{self.n_anonymous_shapes}'
        tools = _shape_tools(shape)
        self.shapes[key] = tools
        self.current_shape = key
        self.n_shapes += 1
        if self.eager_initial is None:
            self.eager_initial = dict(tools)
            self.fingerprint = _fingerprint(shape)

    def _on_request(self, record: dict) -> None:
        self.n_requests += 1
        key = record.get('shapeHash')
        if isinstance(key, str) and key in self.shapes:
            self.shape_requests[key] += 1
        elif self.current_shape is not None:
            self.shape_requests[self.current_shape] += 1

    def _on_assistant(self, record: dict) -> None:
        message_id = record_field(record, 'id', is_non_empty_str) or record.get('uuid')
        usage = record_field(record, 'usage', _is_dict)
        if usage is not None and isinstance(message_id, str):
            values = [int(usage.get(key) or 0) for key in _USAGE_INPUT_KEYS]
            seen = self.message_input.get(message_id)
            self.message_input[message_id] = values if seen is None else [max(a, b) for a, b in zip(seen, values, strict=True)]
        for position, block in enumerate(record_field(record, 'content', is_list) or ()):
            if isinstance(block, dict) and block.get('type') == 'tool_use':
                self._on_tool_use(block, f'{message_id}#{position}')

    def _on_tool_use(self, block: dict, fallback_id: str) -> None:
        name = block.get('name')
        block_id = block.get('id')
        use_id = block_id if isinstance(block_id, str) else fallback_id
        if not isinstance(name, str) or use_id in self.tool_names:
            return
        self.tool_names[use_id] = name
        self.tool_calls[name] += 1
        tool_input = block.get('input')
        requested = select_names(tool_input.get('query')) if name == TOOL_SEARCH and isinstance(tool_input, dict) else ()
        if requested:
            self.select_requests[use_id] = requested

    def _on_user(self, record: dict) -> None:
        for block in record_field(record, 'content', is_list) or ():
            if isinstance(block, dict) and block.get('type') == 'tool_result':
                self._on_tool_result(block)

    def _on_tool_result(self, block: dict) -> None:
        returned = _tool_reference_names(block.get('content'))
        self.loads.update(returned)
        use_id = block.get('tool_use_id')
        if not isinstance(use_id, str) or use_id in self.results_seen:
            return
        name = self.tool_names.get(use_id)
        if name is None:
            return
        self.results_seen.add(use_id)
        if is_error_result(block):
            self.error_calls[name] += 1
        for missed in self.select_requests.get(use_id, ()):
            if missed not in returned:
                self.toolsearch_misses[missed] += 1

    def _on_attachment(self, record: dict) -> None:
        attached = record.get('attachment')
        if not isinstance(attached, dict):
            return
        kind = attached.get('type')
        if kind == 'deferred_tools_delta':
            added = attached.get('addedNames')
            if isinstance(added, list):
                self.deferred_offered.update(n for n in added if isinstance(n, str))
        elif kind == 'mcp_instructions_delta':
            names, blocks = attached.get('addedNames'), attached.get('addedBlocks')
            if isinstance(names, list) and isinstance(blocks, list) and len(names) == len(blocks):
                for name, block in zip(names, blocks, strict=True):
                    if isinstance(name, str) and isinstance(block, str):
                        self.mcp_instructions.setdefault(name, len(block))
        elif kind == 'skill_listing':
            self.skill_listing_chars += len(_unicode_json(attached.get('content')))
        elif kind == 'agent_listing_delta':
            self.agent_listing_chars += len(_unicode_json(attached.get('addedLines')))

    def result(self, path: str, error: str | None = None) -> SessionScan:
        weighted: collections.Counter[str] = collections.Counter()
        for key, n_requests in self.shape_requests.items():
            for name, chars in self.shapes[key].items():
                weighted[name] += chars * n_requests
        return SessionScan(
            path=path,
            eager_initial=dict(self.eager_initial or {}),
            request_weighted_tool_chars=dict(weighted),
            n_requests=self.n_requests,
            n_shapes=self.n_shapes,
            deferred_offered=tuple(sorted(self.deferred_offered)),
            mcp_instructions=dict(self.mcp_instructions),
            skill_listing_chars=self.skill_listing_chars,
            agent_listing_chars=self.agent_listing_chars,
            input_tokens=sum(sum(values) for values in self.message_input.values()),
            n_messages=len(self.message_input),
            fingerprint=self.fingerprint,
            entrypoint=self.entrypoint,
            cwd=self.cwd,
            n_bad_lines=self.n_bad_lines,
            error=error,
            tool_calls=dict(self.tool_calls),
            loads_via_toolsearch=tuple(sorted(self.loads)),
            error_calls=dict(self.error_calls),
            toolsearch_misses=dict(self.toolsearch_misses),
        )


def scan_transcript(path: str | os.PathLike[str]) -> SessionScan:
    """Scan one transcript file. Total: it never raises.

    A malformed line is counted in ``n_bad_lines``; a file that cannot be read
    yields a scan whose ``error`` is set. That is the study's never-abort rule,
    and the ``--jobs`` process pool relies on it.
    """
    scanner = _Scanner()
    try:
        with open(path, 'rb') as fh:
            for line in fh:
                scanner.feed(line)
    except Exception as exc:  # one bad file must never abort a run
        return scanner.result(os.fspath(path), error=f'{type(exc).__name__}: {exc}')
    return scanner.result(os.fspath(path))
