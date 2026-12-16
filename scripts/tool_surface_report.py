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

import argparse
import collections
import json
import os
import re
import sys
from collections.abc import Iterable, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, astuple, dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from enum import StrEnum
from pathlib import Path, PurePath
from typing import Final, TypeGuard

import _checkout as _checkout
from shared.project_layout import CheckoutRootError, agent_transcripts_dir, default_project_root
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

_SUBAGENTS_DIR: Final = 'subagents'
_TRANSCRIPT_SUFFIX: Final = '.jsonl'
#: A main transcript's file stem: the CLI's session id.
_SESSION_ID_STEM: Final = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')
#: A subagent transcript's file stem prefix, below a 'subagents' directory.
_SUBAGENT_STEM_PREFIX: Final = 'agent-'

RECON_PROJECT: Final = 'fused-memory-recon'
OTHER_PROJECT: Final = 'other'
STUB_EMPTY: Final = 'stub-empty'

#: (system-prompt fingerprint prefix, session type, project override). The
#: first matching prefix wins, so order matters. Ported verbatim from the
#: study's classify.py, whose classify_rules.md names each prompt's source.
ROLE_RULES: Final[tuple[tuple[str, str, str | None], ...]] = (
    ('You are the task curator', 'curator', RECON_PROJECT),
    ('You are a TDD implementer', 'implementer', None),
    ('You are a code reviewer specializing in: **Comprehensive', 'reviewer-comprehensive', None),
    ('You are a code reviewer', 'reviewer-other', None),
    ('You are a TDD architect', 'planner', None),
    ('You are a Memory Consolidator', 'recon-stage1-consolidator', RECON_PROJECT),
    ('You are an Integrity Check agent', 'recon-stage2-integrity', RECON_PROJECT),
    ('You are a Task-Knowledge Sync agent', 'recon-stage3-task-sync', RECON_PROJECT),
    ('You are a Quality Judge', 'recon-judge', RECON_PROJECT),
    ('You are the pack judge', 'fm-pack-judge', RECON_PROJECT),
    ('You are a task-routing classifier', 'fm-path-scope-classifier', RECON_PROJECT),
    ('# Rater brief: the subject-level', 'fm-write-triage-rater', RECON_PROJECT),
    ('You are a Codebase Explorer', 'recon-verifier', RECON_PROJECT),
    ('You are a task steward', 'steward', None),
    ('You are a precise CLASSIFICATION JUDGE', 'resettled-adjudicator', None),
    ('You are a debugger', 'debugger', None),
    ('# Unblock-Auto', 'unblock-auto', None),
    ('You are a merge conflict resolver', 'merge-fix', None),
    ('You are a SIMPLE_TASK agent', 'simple-task', None),
    ('You are an integration reviewer', 'integration-reviewer', None),
    ('# Escalation Watcher (Autonomous)', 'escalation-watcher-auto', None),
)

#: (subagent system-prompt fingerprint prefix, subtype), first match wins.
SUBAGENT_RULES: Final[tuple[tuple[str, str], ...]] = (
    ('You are one seat on a roster', 'team-seat'),
    ('You are a subagent spawned by a workflow', 'workflow-seat'),
    ('You are an agent for Claude Code', 'agent-tool'),
    ('You are a file search specialist', 'agent-tool-explore'),
    ('You are the Claude guide agent', 'agent-tool-guide'),
)

#: A home session whose recorded cwd is under one of these, and under no given
#: project root, is eval scratch rather than interactive or headless work.
SCRATCH_CWD_ROOTS: Final = (Path('/tmp'), Path('/var/tmp'), Path.home() / '.cache')
_HEADLESS_ENTRYPOINTS: Final = ('sdk-cli', 'sdk-ts')

_MCP_PREFIX: Final = 'mcp__'
#: An MCP instruction block is keyed by the server's display name ('claude.ai
#: Gmail'), a tool by its prefix ('mcp__claude_ai_Gmail__'); this maps one to the other.
_SERVER_KEY_JUNK: Final = re.compile(r'[^A-Za-z0-9_-]')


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


# ----------------------------------------------------------------------------- discovery


@dataclass(frozen=True)
class Window:
    """Whole UTC days: a file is in when its mtime is in [since 00:00Z, until+1 day 00:00Z)."""

    since: date
    until: date

    def contains(self, mtime: float) -> bool:
        start = datetime.combine(self.since, time.min, tzinfo=UTC).timestamp()
        end = datetime.combine(self.until + timedelta(days=1), time.min, tzinfo=UTC).timestamp()
        return start <= mtime < end


class Corpus(StrEnum):
    """Which transcript root a file was found under."""

    #: A project's dispatched-agent archive.
    DISPATCHED = 'dispatched'
    #: The CLI's own projects dir, ~/.claude/projects.
    HOME = 'home'


@dataclass(frozen=True)
class TranscriptRef:
    """Where one transcript file sits. ``project`` is the project-root name for the dispatched corpus, else None."""

    path: str
    corpus: Corpus
    corpus_root: str
    project: str | None
    is_subagent: bool
    session_id: str
    parent_session_id: str | None


def _is_transcript(directories: tuple[str, ...], stem: str) -> bool:
    """Whether a .jsonl file is a session transcript, judged by its name.

    A main transcript is named by its session id, and a subagent's, below a
    'subagents' directory, is 'agent-<id>'. Any other .jsonl in these trees is
    not a session, such as a workflow run's journal.jsonl beside its seats or a
    session's tool-results/*.jsonl output, and is never scanned or counted.
    """
    if _SUBAGENTS_DIR in directories:
        return stem.startswith(_SUBAGENT_STEM_PREFIX)
    return _SESSION_ID_STEM.fullmatch(stem) is not None


def _transcript_ref(
    path: Path, directories: tuple[str, ...], corpus: Corpus, corpus_root: Path, project: str | None
) -> TranscriptRef:
    # Agent-tool subagents sit at <sid>/subagents/<agent>.jsonl and workflow
    # seats one level deeper (<sid>/subagents/workflows/<wf>/<agent>.jsonl), so
    # the session is the directory above the last 'subagents' component.
    is_subagent = _SUBAGENTS_DIR in directories
    parent: str | None = None
    if is_subagent:
        last = len(directories) - 1 - directories[::-1].index(_SUBAGENTS_DIR)
        parent = directories[last - 1] if last > 0 else None
    return TranscriptRef(
        path=str(path), corpus=corpus, corpus_root=str(corpus_root), project=project,
        is_subagent=is_subagent, session_id=path.stem, parent_session_id=parent,
    )


def _walk_corpus(corpus_root: Path, corpus: Corpus, project: str | None, window: Window) -> list[TranscriptRef]:
    refs: list[TranscriptRef] = []
    if not corpus_root.is_dir():
        return refs
    for dirpath, dirnames, filenames in os.walk(corpus_root):
        dirnames.sort()
        directories = Path(dirpath).relative_to(corpus_root).parts
        for filename in sorted(filenames):
            if not filename.endswith(_TRANSCRIPT_SUFFIX):
                continue
            if not _is_transcript(directories, filename[:-len(_TRANSCRIPT_SUFFIX)]):
                continue
            path = Path(dirpath) / filename
            try:
                mtime = path.stat().st_mtime
            except OSError:
                continue
            if window.contains(mtime):
                refs.append(_transcript_ref(path, directories, corpus, corpus_root, project))
    return refs


def absent_corpus_dirs(project_roots: Iterable[Path], claude_projects_dir: Path) -> list[Path]:
    """The transcript dirs :func:`discover` would skip because they do not exist, in its walk order."""
    dirs = [*(agent_transcripts_dir(root) for root in project_roots), Path(claude_projects_dir)]
    return [directory for directory in dirs if not directory.is_dir()]


def discover(project_roots: Iterable[Path], claude_projects_dir: Path, window: Window) -> list[TranscriptRef]:
    """Every in-window transcript: each root's dispatched archive, then the CLI's projects dir.

    A root or directory that does not exist is skipped; see :func:`absent_corpus_dirs`.
    """
    refs: list[TranscriptRef] = []
    for root in project_roots:
        refs.extend(_walk_corpus(agent_transcripts_dir(root), Corpus.DISPATCHED, Path(root).name, window))
    refs.extend(_walk_corpus(Path(claude_projects_dir), Corpus.HOME, None, window))
    return refs


# ----------------------------------------------------------------------------- classification


@dataclass(frozen=True)
class ClassifiedSession:
    ref: TranscriptRef
    scan: SessionScan
    session_type: str
    project: str


def _encode_path(path: PurePath) -> str:
    """The CLI's directory-name encoding of a cwd: every non-alphanumeric character becomes '-'."""
    return re.sub(r'[^A-Za-z0-9]', '-', str(path))


def _home_encoded_cwd(ref: TranscriptRef) -> str | None:
    """A home-corpus transcript's encoded-cwd directory: the first component below the corpus root."""
    parts = PurePath(ref.path).relative_to(ref.corpus_root).parts
    return parts[0] if len(parts) > 1 else None


def _longest_containing(cwd: str | None, encoded: str | None, roots: Sequence[Path]) -> Path | None:
    """The most specific of *roots* holding the recorded cwd, else (no cwd) prefixing the encoded dir name.

    Most specific is longest. For a cwd that is the deepest containing root. For
    an encoded name depth can tie, as /src/solar and /src/solar-platform both
    prefix '-src-solar-platform'; the encoding maps each character to one, so
    the longest root is the longest encoded prefix. A tie breaks by path, so the
    answer never depends on the order of *roots*.
    """
    if cwd is not None:
        matches = [root for root in roots if PurePath(cwd).is_relative_to(root)]
    elif encoded is not None:
        matches = [root for root in roots if encoded == _encode_path(root) or encoded.startswith(_encode_path(root) + '-')]
    else:
        matches = []
    return max(matches, key=lambda root: (len(str(root)), str(root)), default=None)


def _home_project_root(ref: TranscriptRef, scan: SessionScan, project_roots: Sequence[Path]) -> Path | None:
    return _longest_containing(scan.cwd, _home_encoded_cwd(ref), project_roots)


def _is_scratch(ref: TranscriptRef, scan: SessionScan, project_roots: Sequence[Path]) -> bool:
    if ref.corpus != Corpus.HOME or _home_project_root(ref, scan, project_roots) is not None:
        return False
    return _longest_containing(scan.cwd, _home_encoded_cwd(ref), SCRATCH_CWD_ROOTS) is not None


def _role(fingerprint: str) -> tuple[str | None, str | None]:
    for prefix, session_type, project in ROLE_RULES:
        if fingerprint.startswith(prefix):
            return session_type, project
    return None, None


def _own_kind(ref: TranscriptRef, scan: SessionScan, project_roots: Sequence[Path]) -> tuple[str, str | None]:
    """(session type, project override), ignoring subagent-ness. The study's classify.py::own_kind."""
    fingerprint = (scan.fingerprint or '').strip()
    role, project = _role(fingerprint)
    scratch = _is_scratch(ref, scan, project_roots)
    if role is not None:
        return ('eval-scratch' if scratch and role == 'simple-task' else role), project
    if not fingerprint and not scan.n_requests:
        return STUB_EMPTY, None
    if ref.corpus == Corpus.DISPATCHED:
        return 'unknown', None
    if scratch:
        return 'eval-scratch', None
    if scan.entrypoint in _HEADLESS_ENTRYPOINTS:
        return 'headless', None
    return 'interactive', None


def _subagent_subtype(scan: SessionScan) -> str | None:
    fingerprint = (scan.fingerprint or '').strip()
    return next((subtype for prefix, subtype in SUBAGENT_RULES if fingerprint.startswith(prefix)), None)


def _parent_kind(parent_type: str | None, corpus: Corpus) -> str:
    """A subagent's label prefix, from its parent's own type. A missing or stub parent defaults by corpus."""
    if parent_type is None or parent_type == STUB_EMPTY:
        return 'interactive' if corpus == Corpus.HOME else 'dispatched'
    if parent_type in ('interactive', 'eval-scratch', 'headless'):
        return parent_type
    return 'dispatched'


def _project(ref: TranscriptRef, scan: SessionScan, override: str | None, project_roots: Sequence[Path]) -> str:
    if override is not None:
        return override
    if ref.corpus == Corpus.DISPATCHED:
        return ref.project or OTHER_PROJECT
    root = _home_project_root(ref, scan, project_roots)
    return root.name if root is not None else OTHER_PROJECT


def classify(
    sessions: Iterable[tuple[TranscriptRef, SessionScan]], project_roots: Iterable[Path]
) -> list[ClassifiedSession]:
    """Label each session with its session type and project, in input order.

    A subagent's type is '<parent kind>-subagent/<subtype>', its parent found by
    (corpus root, session id) among the main transcripts.
    """
    roots = tuple(Path(root) for root in project_roots)
    pairs = list(sessions)
    own = {ref.path: _own_kind(ref, scan, roots) for ref, scan in pairs}
    main_types = {(ref.corpus_root, ref.session_id): own[ref.path][0] for ref, _ in pairs if not ref.is_subagent}
    classified: list[ClassifiedSession] = []
    for ref, scan in pairs:
        session_type, override = own[ref.path]
        if ref.is_subagent:
            parent_type = main_types.get((ref.corpus_root, ref.parent_session_id or ''))
            stub_default = STUB_EMPTY if session_type == STUB_EMPTY else 'unclassified'
            subtype = _subagent_subtype(scan) or stub_default
            session_type = f'{_parent_kind(parent_type, ref.corpus)}-subagent/{subtype}'
        classified.append(ClassifiedSession(ref, scan, session_type, _project(ref, scan, override, roots)))
    return classified


# ----------------------------------------------------------------------------- aggregation


@dataclass(frozen=True)
class ToolStats:
    """One tool's figures over a set of sessions: session counts, then event counts."""

    sessions_offered: int = 0
    sessions_eager: int = 0
    loads: int = 0
    sessions_called: int = 0
    calls: int = 0
    error_calls: int = 0
    toolsearch_misses: int = 0

    def __add__(self, other: ToolStats) -> ToolStats:
        return ToolStats(*(a + b for a, b in zip(astuple(self), astuple(other), strict=True)))


@dataclass(frozen=True)
class Cell:
    """One session type x project. Token figures are totals; shares are pooled over the cell."""

    session_type: str
    project: str
    sessions: int
    offered_tools_per_session: float
    called_tools_per_session: float
    input_tokens: int
    unused_schema_tokens: float
    unused_allin_tokens: float
    unused_share_schemas: float
    unused_share_allin: float
    listing_tokens: float
    tools: tuple[tuple[str, ToolStats], ...]


@dataclass(frozen=True)
class Report:
    cells: tuple[Cell, ...]
    tools: tuple[tuple[str, ToolStats], ...]
    exclusions: dict[str, int]
    sessions_scanned: int


@dataclass(frozen=True)
class _SessionMetrics:
    n_offered: int
    n_called: int
    input_tokens: int
    unused_schema_tokens: float
    unused_allin_tokens: float
    listing_tokens: float
    tools: dict[str, ToolStats]


def exclusion_reason(scan: SessionScan) -> str | None:
    """The one validity rule: the reason a session is excluded from every figure, or None when it is valid."""
    if scan.error is not None:
        return 'scan_error'
    if scan.n_messages == 0:
        return 'no_messages'
    if scan.n_shapes == 0:
        return 'no_shape'
    if scan.n_requests == 0:
        return 'no_request'
    return None


def tool_server(tool_name: str) -> str | None:
    """X for mcp__X__name; None for a built-in."""
    if not tool_name.startswith(_MCP_PREFIX):
        return None
    parts = tool_name.split('__')
    return parts[1] if len(parts) > 2 else None


def _session_metrics(scan: SessionScan) -> _SessionMetrics:
    """The study's aggregate.py::session_metrics, restricted to the reported figures.

    A tool is unused when the session never called it. Unused schemas are its
    request-weighted chars. All-in adds the uncalled deferred-only names and the
    instructions of servers none of whose offered tools was called, both
    assumed present in every request.
    """
    used = set(scan.tool_calls)
    eager = {name for name in scan.eager_initial if name != DEFERRED_PLACEHOLDER}
    deferred_only = [n for n in scan.deferred_offered if n not in eager and n != DEFERRED_PLACEHOLDER]
    offered = eager | set(deferred_only)
    called = offered & used
    used_servers = {server for name in called if (server := tool_server(name)) is not None}
    instructions = {_SERVER_KEY_JUNK.sub('_', key): chars for key, chars in scan.mcp_instructions.items()}

    unused_schema = sum(
        chars for name, chars in scan.request_weighted_tool_chars.items()
        if name not in used and name != DEFERRED_PLACEHOLDER
    ) / TOOL_JSON_CHARS_PER_TOKEN
    unused_names = sum(len(n) + 1 for n in deferred_only if n not in used) / NAME_LIST_CHARS_PER_TOKEN
    unused_instructions = sum(c for key, c in instructions.items() if key not in used_servers) / PROSE_CHARS_PER_TOKEN

    loads = set(scan.loads_via_toolsearch)
    names = (offered | used | loads | set(scan.error_calls) | set(scan.toolsearch_misses)) - {DEFERRED_PLACEHOLDER}
    tools = {
        name: ToolStats(
            sessions_offered=int(name in offered),
            sessions_eager=int(name in eager),
            loads=int(name in loads),
            sessions_called=int(scan.tool_calls.get(name, 0) > 0),
            calls=scan.tool_calls.get(name, 0),
            error_calls=scan.error_calls.get(name, 0),
            toolsearch_misses=scan.toolsearch_misses.get(name, 0),
        )
        for name in names
    }
    return _SessionMetrics(
        n_offered=len(offered),
        n_called=len(called),
        input_tokens=scan.input_tokens,
        unused_schema_tokens=unused_schema,
        unused_allin_tokens=unused_schema + (unused_names + unused_instructions) * scan.n_requests,
        listing_tokens=(scan.skill_listing_chars + scan.agent_listing_chars) / PROSE_CHARS_PER_TOKEN,
        tools=tools,
    )


def _sum_tools(metrics: Iterable[_SessionMetrics]) -> tuple[tuple[str, ToolStats], ...]:
    totals: dict[str, ToolStats] = {}
    for session in metrics:
        for name, stats in session.tools.items():
            totals[name] = totals[name] + stats if name in totals else stats
    return tuple(sorted(totals.items()))


def _share(part: float, whole: int) -> float:
    return part / whole if whole else 0.0


def _cell(session_type: str, project: str, metrics: Sequence[_SessionMetrics]) -> Cell:
    n = len(metrics)
    input_tokens = sum(m.input_tokens for m in metrics)
    unused_schema = sum(m.unused_schema_tokens for m in metrics)
    unused_allin = sum(m.unused_allin_tokens for m in metrics)
    return Cell(
        session_type=session_type,
        project=project,
        sessions=n,
        offered_tools_per_session=sum(m.n_offered for m in metrics) / n,
        called_tools_per_session=sum(m.n_called for m in metrics) / n,
        input_tokens=input_tokens,
        unused_schema_tokens=unused_schema,
        unused_allin_tokens=unused_allin,
        unused_share_schemas=_share(unused_schema, input_tokens),
        unused_share_allin=_share(unused_allin, input_tokens),
        listing_tokens=sum(m.listing_tokens for m in metrics),
        tools=_sum_tools(metrics),
    )


def aggregate(sessions: Iterable[ClassifiedSession]) -> Report:
    """Fold classified sessions into cells and per-tool rows. Pure, and independent of input order.

    Invalid sessions (see :func:`exclusion_reason`) are counted per reason and feed no
    figure. Every session type x project cell is kept.
    """
    exclusions: collections.Counter[str] = collections.Counter()
    scanned = 0
    by_cell: dict[tuple[str, str], list[tuple[str, _SessionMetrics]]] = collections.defaultdict(list)
    for session in sessions:
        scanned += 1
        reason = exclusion_reason(session.scan)
        if reason is not None:
            exclusions[reason] += 1
            continue
        by_cell[(session.project, session.session_type)].append((session.scan.path, _session_metrics(session.scan)))
    # Sorting each cell's sessions by path makes the float sums independent of discovery order.
    ordered = {key: [m for _, m in sorted(rows, key=lambda row: row[0])] for key, rows in sorted(by_cell.items())}
    return Report(
        cells=tuple(_cell(session_type, project, rows) for (project, session_type), rows in ordered.items()),
        tools=_sum_tools(m for rows in ordered.values() for m in rows),
        exclusions=dict(sorted(exclusions.items())),
        sessions_scanned=scanned,
    )


# ----------------------------------------------------------------------------- rendering

SCHEMA_VERSION: Final = 1
_POOL_CHUNKSIZE: Final = 8

PER_TYPE_HEADER: Final = (
    'session type', 'project', 'sessions', 'offered tools/session', 'called tools/session',
    'unused share (schemas)', 'unused share (all-in)', 'listing tokens/session',
)
PER_TOOL_HEADER: Final = ('tool', 'sessions offered', 'loads', 'calls', 'error calls', 'ToolSearch misses')


@dataclass(frozen=True)
class ReportParams:
    """What a run covered, recorded in the JSON so a later comparison can re-run it like-for-like."""

    since: date
    until: date
    project_roots: tuple[str, ...]
    claude_projects_dir: str
    generated_at: str


def _tool_rows(tools: Iterable[tuple[str, ToolStats]]) -> list[dict]:
    return [{'tool': name, 'server': tool_server(name), **asdict(stats)} for name, stats in tools]


def _cell_json(cell: Cell) -> dict:
    return {
        'session_type': cell.session_type,
        'project': cell.project,
        'sessions': cell.sessions,
        'offered_tools_per_session': round(cell.offered_tools_per_session, 2),
        'called_tools_per_session': round(cell.called_tools_per_session, 2),
        'input_tokens': cell.input_tokens,
        'unused_schema_tokens': round(cell.unused_schema_tokens),
        'unused_allin_tokens': round(cell.unused_allin_tokens),
        'unused_share_schemas': round(cell.unused_share_schemas, 4),
        'unused_share_allin': round(cell.unused_share_allin, 4),
        'listing_tokens': round(cell.listing_tokens),
        'tools': _tool_rows(cell.tools),
    }


def render_json(report: Report, params: ReportParams) -> dict:
    """The report as a json.dumps-able document. Shares are rounded to 4 places, token figures to integers."""
    return {
        'schema_version': SCHEMA_VERSION,
        'params': {
            'since': params.since.isoformat(),
            'until': params.until.isoformat(),
            'project_roots': list(params.project_roots),
            'claude_projects_dir': params.claude_projects_dir,
            'generated_at': params.generated_at,
        },
        'token_ratios': {
            'TOOL_JSON_CHARS_PER_TOKEN': TOOL_JSON_CHARS_PER_TOKEN,
            'NAME_LIST_CHARS_PER_TOKEN': NAME_LIST_CHARS_PER_TOKEN,
            'PROSE_CHARS_PER_TOKEN': PROSE_CHARS_PER_TOKEN,
        },
        'exclusions': dict(report.exclusions),
        'sessions_scanned': report.sessions_scanned,
        'cells': [_cell_json(cell) for cell in report.cells],
        'tools': _tool_rows(report.tools),
    }


def md_table(header: Sequence[str], rows: Iterable[Sequence[object]]) -> str:
    lines = ['| ' + ' | '.join(header) + ' |', '|' + '|'.join('---' for _ in header) + '|']
    lines.extend('| ' + ' | '.join(str(value) for value in row) + ' |' for row in rows)
    return '\n'.join(lines)


def _percent(share: float) -> str:
    return f'{share * 100:.1f}%'


def render_markdown(report: Report) -> str:
    valid = sum(cell.sessions for cell in report.cells)
    excluded = ', '.join(f'{reason} {count}' for reason, count in report.exclusions.items()) or 'none'
    per_type = md_table(PER_TYPE_HEADER, (
        (
            cell.session_type, cell.project, cell.sessions,
            f'{cell.offered_tools_per_session:.1f}', f'{cell.called_tools_per_session:.1f}',
            _percent(cell.unused_share_schemas), _percent(cell.unused_share_allin),
            round(cell.listing_tokens / cell.sessions),
        )
        for cell in report.cells
    ))
    per_tool = md_table(PER_TOOL_HEADER, (
        (name, stats.sessions_offered, stats.loads, stats.calls, stats.error_calls, stats.toolsearch_misses)
        for name, stats in report.tools
        if stats.calls or stats.error_calls or stats.toolsearch_misses
    ))
    return (
        '# Tool surface report\n\n'
        f'{report.sessions_scanned} transcripts scanned, {valid} valid sessions; excluded: {excluded}.\n\n'
        '## Per session type x project\n\n'
        f'{per_type}\n\n'
        '## Per tool (tools with calls, error calls or ToolSearch misses)\n\n'
        f'{per_tool}\n'
    )


# ----------------------------------------------------------------------------- CLI


def _iso_date(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f'{text!r} is not a date (YYYY-MM-DD)') from None


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        value = 0
    if value < 1:
        raise argparse.ArgumentTypeError(f'{text!r} is not an integer >= 1')
    return value


def _build_parser() -> argparse.ArgumentParser:
    today = datetime.now(UTC).date()
    parser = argparse.ArgumentParser(description=(__doc__ or '').splitlines()[0])
    parser.add_argument('--since', type=_iso_date, default=today - timedelta(days=7),
                        help='first UTC day, by transcript mtime (default: 7 days ago)')
    parser.add_argument('--until', type=_iso_date, default=today, help='last UTC day, inclusive (default: today)')
    parser.add_argument('--project-root', action='append', type=Path, default=None,
                        help='a project whose dispatched-agent archive is read; repeatable '
                             '(default: the main checkout enclosing this script)')
    parser.add_argument('--claude-projects-dir', type=Path, default=Path.home() / '.claude' / 'projects',
                        help="the CLI's own transcript dir (default: ~/.claude/projects)")
    parser.add_argument('--json', type=Path, default=None, dest='json_path', help='write the JSON report here')
    parser.add_argument('--md', type=Path, default=None, dest='md_path',
                        help='write the markdown here instead of stdout')
    parser.add_argument('--jobs', type=_positive_int, default=1, help='scanner processes (default: 1)')
    return parser


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.until < args.since:
        parser.error(f'--until {args.until} is earlier than --since {args.since}')
    if args.project_root is None:
        try:
            args.project_root = [default_project_root()]
        except CheckoutRootError as exc:
            parser.error(f'no --project-root given and none can be derived: {exc}')
    args.project_root = [Path(root).resolve() for root in args.project_root]
    return args


def _scan_all(paths: Sequence[str], jobs: int) -> list[SessionScan]:
    if jobs == 1:
        return [scan_transcript(path) for path in paths]
    with ProcessPoolExecutor(jobs) as pool:
        return list(pool.map(scan_transcript, paths, chunksize=_POOL_CHUNKSIZE))


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    # A mistyped root would otherwise drop its project from the report unnoticed.
    for directory in absent_corpus_dirs(args.project_root, args.claude_projects_dir):
        print(f'tool_surface_report: no transcript dir at {directory}; skipped', file=sys.stderr)
    refs = discover(args.project_root, args.claude_projects_dir, Window(args.since, args.until))
    scans = _scan_all([ref.path for ref in refs], args.jobs)
    report = aggregate(classify(zip(refs, scans, strict=True), args.project_root))
    params = ReportParams(
        since=args.since,
        until=args.until,
        project_roots=tuple(str(root) for root in args.project_root),
        claude_projects_dir=str(args.claude_projects_dir),
        generated_at=datetime.now(UTC).isoformat(timespec='seconds'),
    )
    if args.json_path is not None:
        document = json.dumps(render_json(report, params), indent=1, sort_keys=True)
        args.json_path.write_text(document + '\n', encoding='utf-8')
    markdown = render_markdown(report)
    if args.md_path is not None:
        args.md_path.write_text(markdown, encoding='utf-8')
    else:
        sys.stdout.write(markdown)
    valid = sum(cell.sessions for cell in report.cells)
    print(f'tool_surface_report: {len(refs)} transcripts scanned, {valid} valid sessions, '
          f'exclusions {report.exclusions}', file=sys.stderr)
    return 0


# The guard is load-bearing: under the spawn and forkserver start methods
# (forkserver is CPython 3.14's Linux default) each pool worker re-imports
# this file, and must not re-run the report.
if __name__ == '__main__':
    sys.exit(main())
