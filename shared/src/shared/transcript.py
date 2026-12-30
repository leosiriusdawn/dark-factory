"""The claude session transcript, read from disk: its locator, readers and detectors (S20 γ).

A claude session writes its transcript to
``<config_dir>/projects/<project>/<session_id>.jsonl``.  This module finds that
file (``transcript_path``), reads it tolerantly (``read_transcript_records``),
and answers the questions the runner, the cap-retry loop and the orchestrator
ask of it: how many assistant turns, did startup complete, did the session end
on a still-pending background task, which model served it, is there progress
worth resuming, and what evidence a killed run left.

Everything here is a pure function of the records, or one tolerant read of the
file followed by such a function; nothing raises.  How a record nests its
fields is decided once, in ``shared.transcript_fields.record_field``; this
module reads record content through ``content_blocks`` and restates the rule
nowhere.

Stdlib-only (``shared/tests/test_pure_stdlib_leaves.py::PURE_STDLIB_LEAVES``)
and below ``shared.cli_invoke``, which re-exports the moved names until ο3
(task 9898); ``shared/tests/test_cli_invoke_layering.py`` governs both.
"""

from __future__ import annotations

import enum
import json
import logging
import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TypeGuard

from shared.transcript_fields import (
    SYNTHETIC_MODEL_SENTINEL,
    is_list,
    is_non_empty_str,
    record_field,
)

logger = logging.getLogger(__name__)

__all__ = [
    'TranscriptEvidence',
    'content_blocks',
    'count_transcript_turns',
    'detect_ended_awaiting_background',
    'detect_resumable_progress',
    'detect_transcript_model_id',
    'ended_awaiting_background_for_session',
    'note_unreadable_transcript',
    'read_transcript_records',
    'resumable_progress_for_session',
    'transcript_evidence',
    'transcript_evidence_for_session',
    'transcript_exists',
    'transcript_model_id_for_session',
    'transcript_path',
]

# The wire name of the synthetic tool ``--json-schema`` output rides on.  Its
# one home is here, the lowest module that needs it: ``transcript_evidence``
# filters it out of a run's tool uses, and ``shared.cli_result`` imports it to
# spot a denied schema tool in ``parse_claude_output``.  The tool scoping that
# keeps it reachable is ``shared.cli_invoke``'s (``build_claude_argv``).
SCHEMA_OUTPUT_TOOL = 'StructuredOutput'

# The transcript attachment type recording that the CLI accepted a
# ``StructuredOutput`` call against the schema (``transcript_evidence``).
_SCHEMA_OUTPUT_ATTACHMENT = 'structured_output'


def transcript_path(config_dir: Path, session_id: str) -> Path | None:
    """Locate the transcript file for *session_id* under *config_dir*.

    Globs ``<config_dir>/projects/*/<session_id>.jsonl`` and returns the first
    match, or None if nothing is found or an error occurs.  Uses session_id
    (a unique UUID) as the glob anchor — version-robust per PRD decision #2.
    Never raises, for any input: every reader here locates through it.  A miss
    is silent, because it is the common case; a failed lookup is logged at
    WARNING.
    """
    try:
        matches = list(config_dir.glob(f'projects/*/{session_id}.jsonl'))
        return matches[0] if matches else None
    except Exception as exc:
        logger.warning(
            f'transcript_path: failed to glob for session {session_id} under {config_dir}: '
            f'{type(exc).__name__}: {exc}'
        )
        return None


def transcript_exists(config_dir: Path, session_id: str) -> bool:
    """Return ``True`` iff a transcript for *session_id* exists under *config_dir*.

    A boolean existence check wrapping :func:`transcript_path` (the
    version-robust glob-by-session-id locator), for callers (e.g. the
    orchestrator's session-resume eligibility guard) that need only that.
    Total — never raises: any glob error or absent file yields ``False``.
    """
    return transcript_path(config_dir, session_id) is not None


def read_transcript_records(
    config_dir: Path,
    session_id: str,
) -> list[dict] | None:
    """Read and return all parsed records from the transcript for *session_id*.

    Locates ``<config_dir>/projects/*/<session_id>.jsonl`` via glob and parses
    each line as JSON, returning a list of dicts in order.  Parsing is TOLERANT:
    unparseable lines (e.g. a truncated final line left by SIGKILL) are silently
    skipped.

    Returns:
    - ``list[dict]`` — all successfully-parsed records (may be empty).
    - ``None`` — transcript file could not be located, or the whole read raised
      a catastrophic error.  Never raises; logs at debug/warning on failure.
    """
    try:
        path = transcript_path(config_dir, session_id)
        if path is None:
            return None
        records: list[dict] = []
        with path.open(encoding='utf-8') as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                    if isinstance(record, dict):
                        records.append(record)
                except json.JSONDecodeError:
                    logger.debug(f'read_transcript_records: skipping unparseable line in {path}')
        return records
    except Exception:
        logger.warning(
            f'read_transcript_records: failed to read transcript for session {session_id}'
        )
        return None


def _is_assistant_turn(record: object) -> bool:
    """True iff *record* is one assistant turn; every transcript turn count uses this."""
    return isinstance(record, dict) and record.get('type') == 'assistant'


def count_transcript_turns(
    config_dir: Path,
    session_id: str,
) -> int | None:
    """Count assistant turns in the on-disk JSONL transcript for *session_id*.

    Delegates to ``read_transcript_records`` and counts records with
    ``type == "assistant"``.  Inherits the same TOLERANT parsing semantics
    (truncated lines skipped, None on file-not-found or catastrophic error).

    Returns:
    - ``int`` — number of assistant records found (may be 0).
    - ``None`` — transcript file could not be located, or the whole read raised
      a catastrophic error.  Never raises; logs at debug/warning on failure.
    """
    records = read_transcript_records(config_dir, session_id)
    if records is None:
        return None
    return assistant_turn_count(records)


def startup_complete_for_session(config_dir: Path, session_id: str) -> bool | None:
    """Has the CLI finished starting up for *session_id*, whether or not turn 1 has landed?

    SESSION-TRANSCRIPT-MATERIALIZED (``docs/startup-completion-artifact-matrix.md`` §4):
    True once the transcript holds any record, False while it holds none, and
    None when it cannot be located or read. A truncated file parses to ``[]``,
    so it answers False, not None.
    """
    records = read_transcript_records(config_dir, session_id)
    if records is None:
        return None
    return len(records) >= 1


def assistant_turn_count(records: list[dict]) -> int:
    """The number of assistant turns in parsed *records*."""
    return sum(1 for r in records if _is_assistant_turn(r))


def note_unreadable_transcript(
    elapsed_secs: float,
    *,
    grace_secs: float,
    config_dir: object,
    session_id: str,
    label: str,
) -> bool:
    """Escape hatch for the silent ``count_transcript_turns() is None`` degrade.

    THIS LOGS; IT DOES NOT KILL.  The conservative degrade it observes is
    correct and stays exactly as it is — the watchdog must never kill on an
    unreadable transcript, because "unreadable" is indistinguishable from
    "not written yet".  What was wrong was that it ran *silently*.

    This is the storm escape for a fail-soft that ran silently for three weeks.
    From 2026-07-18 (task 2744) to 2026-08-11 (task 4003) every reconciliation
    stage had its ``CLAUDE_CONFIG_DIR`` outside the sandbox writable set, so the
    CLI could never write a transcript; every poll read None; the liveness
    watchdog degraded to inert and every cap-retry force-freshed instead of
    resuming, and neither fail-soft said anything the operator could see.

    SCOPE — this covers the WATCHDOG path only.  The cap-retry force-fresh is
    the OTHER consumer of the same unreadable transcript, but it is not routed
    through here: it already emits its own WARNING at the point of decision
    ("capped session ... has no transcript under ... — retrying FRESH"), which
    names the session it is about to drop.  It is a one-shot decision, not a
    poll loop, so it has no streak to latch and needs no escape; do not read
    this helper as covering it.

    WALL-CLOCK, NOT POLL COUNT.  The bound is ``grace_secs`` — the caller's
    existing "how long before we may conclude something is wrong" budget — and
    NOT a number of polls.  A poll count means two unrelated durations in the
    watchdog's two regimes (``_WATCHDOG_POLL_SECS`` = 5 s vs
    ``_WATCHDOG_WORKING_POLL_SECS`` = 60 s), and in the startup regime three
    polls is ~15 s after spawn, which a healthy recon stage routinely spends on
    MCP server init before the CLI lays down its first record.  That would fire
    the WARNING once on every healthy invocation — exactly the "tuned out"
    failure mode this exists to avoid.

    STATELESS BY DESIGN — the caller owns the once-per-crossing latch.  Every
    call at or past the bound fires, so a caller that invokes this on every poll
    of a long wedged run WILL storm; ``run_cli_subprocess`` latches a local
    ``unreadable_escape_fired`` and clears it on any readable read, so a later
    relapse is a new crossing and fires again.  The latch is deliberately not a
    module global: a global would make concurrent invocations in one process
    silence each other.

    Scope: only invocations configured with BOTH ``config_dir`` and
    ``session_id`` reach here, i.e. roles that are SUPPOSED to have a
    transcript.  A role with neither is not expected to have one and its Nones
    mean nothing.  (Both call sites are already inside branches requiring them,
    so no additional guard is needed here.)

    Deliberately a log rather than an escalation call: ``shared`` sits at the
    bottom of the dependency stack and must not take an import edge on the
    escalation client.

    Args:
        elapsed_secs: Seconds since the watchdog started for this invocation.
        grace_secs: The bound past which an unreadable transcript is a defect
            rather than patience (``run_cli_subprocess`` passes its
            ``startup_grace_secs``).
        config_dir: The ``CLAUDE_CONFIG_DIR`` the transcript was expected under.
        session_id: The session whose transcript could not be read.
        label: The invocation label (which agent/model), for the log line.

    Returns:
        True if this call fired the escape, False if it is still inside grace.
    """
    if elapsed_secs < grace_secs:
        return False

    logger.warning(
        'Transcript UNREADABLE %.1fs after spawn (grace=%.1fs) — '
        'label=%s session_id=%s config_dir=%s. This invocation was configured '
        'with both config_dir and session_id, so it is SUPPOSED to have a '
        'transcript; an unreadable one means the transcript is not being '
        'written at all (a sandbox/permission or path problem), not that the '
        'agent is slow. Consequences, both silent by design until now: the '
        'liveness watchdog is degraded to INERT for this invocation (it never '
        'kills on None), and any cap-retry will force-fresh instead of '
        'resuming, losing the session. Archetype: the recon Landlock instance, '
        '2026-07-18 -> 2026-08-11, where the per-run CLAUDE_CONFIG_DIR sat '
        'outside the sandbox writable set (task 4003). Check that config_dir '
        'is inside the sandbox writable set and that the path exists.',
        elapsed_secs,
        grace_secs,
        label,
        session_id,
        config_dir,
    )
    return True


# Background-management tool names that "reap" a launched background task.  Any
# of them AFTER the last background launch is conclusive evidence the session
# engaged with its pending work rather than abandoning it, so it clears the
# abandonment verdict.
#
# WHICH OF THESE ARE REAL: only ``TaskStop`` (task 5332).  ``BashOutput`` and
# ``KillShell`` were never observed in this fleet at all, ``KillBash`` is an
# older CLI spelling, and ``TaskOutput`` was live until the registry dropped it.
# The query behind those claims, its dates and the fleet census live at exactly
# one site -- orchestrator/tests/test_roles_harness_tool_inventory.py::
# MEASURED_ABSENT_TOOLS -- and are deliberately not restated here, because six
# hand-copies of them had already drifted apart in shape.
#
# KEEP EVERY MEMBER ANYWAY.  This is an ACCEPT set, so the two directions of
# error are not symmetric: a never-observed name costs nothing, while dropping
# one silently regresses detection if a CLI build ever ships it again — and the
# registry demonstrably churns in BOTH directions, so "absent today" is not
# "gone forever".
#
# AND THE SET DOES NOT HAVE TO BE CURRENT, which is the part a future reader
# tempted to "resync" it needs first.  ``detect_ended_awaiting_background`` reaps
# on this set OR on either of two other clauses: a tool_use of ANY kind whose
# input references the background task's id or output-file path (task 3639),
# or a delivered task-notification naming it (task 5986).  The tool_use
# clause is tool-agnostic, so it catches the ``Read``-the-output-file shape the
# role wait-guidance now prescribes
# (orchestrator/src/orchestrator/agents/harness_guidance.py::WAIT_PATTERN_GUIDANCE)
# — which is why correcting those prompts needed no change to this detector.  If the first
# clause were the whole mechanism, only ``TaskStop`` would still fire it.
#
# That is an executable claim, not a comment's promise: the exact prescribed
# shape — a ``Read`` tool_use whose ``file_path`` is the launch's output file —
# is pinned by tests/test_cli_invoke_background.py::TestForegroundBgLogReadIsAReap::
# test_read_tool_of_bg_log_is_false.  Narrowing ``_iter_input_strings`` (say, to
# a ``command`` key) fails there rather than silently downgrading every
# correctly-behaved session to failure.
_BACKGROUND_REAP_TOOLS = frozenset(
    {'BashOutput', 'KillShell', 'KillBash', 'TaskOutput', 'TaskStop'}
)

# The three tools of the ``mcp__verdict-tools__`` server
# (``orchestrator/src/orchestrator/mcp/verdict_tools.py::create_server``; prefix
# registered at ``orchestrator/src/orchestrator/agents/roles.py::_FAMILY_TOOL_PREFIXES``).  Calling
# one writes the role's whole deliverable to ``verdicts/<role>.json``, so the
# session is by construction not waiting on anything (task 3639).  The set is
# explicit rather than a ``submit_*`` prefix rule: ``submit_task`` is called
# mid-session to file follow-up work while a background command is genuinely
# still running — exactly the abandonment task 2761 exists to catch — and
# ``confirm_plan`` is excluded on the same reasoning.
_TERMINAL_SUBMISSION_TOOLS = frozenset({
    'submit_review_verdict', 'submit_completion_verdict',
    'submit_merge_disposition',
})


def _tool_base_name(name: object) -> str:
    """Return the segment of an MCP tool *name* after the last ``__``.

    ``mcp__verdict-tools__submit_review_verdict`` → ``submit_review_verdict``;
    a bare name passes through unchanged; a non-``str`` yields ``''``.  Matching
    on the trailing segment keeps the terminal-submission set robust to the
    server being renamed or the tool being exposed unprefixed, without
    loosening WHICH names qualify.
    """
    if not isinstance(name, str):
        return ''
    return name.rsplit('__', 1)[-1]

# Captures the output-file path from the CLI's background-launch tool_result
# sentence: "... Output is being written to: /tmp/.../tasks/<id>.output. You
# will be notified ...".  The trailing ``\.?`` strips the sentence-terminating
# period without eating the path's own ``.output`` suffix (the lookahead
# requires whitespace/end after it, which a mid-path dot never satisfies).
_BG_LOG_PATH_RE = re.compile(r'Output is being written to:\s*(\S+?)\.?(?=\s|$)')

# Minimum length for a background identity token to be usable as a reap key.
# The token is matched as a SUBSTRING of later tool inputs, so a short one is
# not merely weak evidence — it is actively destructive: a 1-2 char id matches
# essentially every serialized input, marking the first subsequent tool_use of
# any kind as a reap and silently muting the abandonment verdict for the whole
# transcript.  Real ``backgroundTaskId`` values sampled from transcripts are 9
# chars (e.g. ``b1ucu6z5t``) and log paths are far longer, so 6 discards only
# degenerate/corrupt ids while never rejecting a real one.  Note the tradeoff
# is NOT free in the module's usual fail-safe direction: dropping a token loses
# a reap and so makes the detector MORE likely to fire (i.e. to downgrade), the
# direction this module otherwise avoids.  It is accepted because the floor is
# unreachable by any observed real id — the guard is inert on real transcripts
# — whereas the failure it prevents mutes the detector for the ENTIRE
# transcript, which is the strictly larger loss (reviewer_comprehensive
# amendment, task 3639).
_MIN_BG_TOKEN_LEN = 6


def _is_usable_token(value: object) -> TypeGuard[str]:
    """True when *value* can identify a background task (see ``_MIN_BG_TOKEN_LEN``)."""
    return isinstance(value, str) and len(value) >= _MIN_BG_TOKEN_LEN


def content_blocks(record: object) -> list | None:
    """*record*'s content-block list: ``message.content`` if a list, else a flat
    ``content`` if a list, else None.

    The nesting rule itself is ``shared.transcript_fields.record_field``'s;
    callers that iterate read ``content_blocks(record) or []``.
    """
    return record_field(record, 'content', is_list)


def _iter_result_texts(record: dict):
    """Yield the text of every ``tool_result`` block in a transcript *record*.

    Tolerant of both content nestings (via ``content_blocks``) and of a block
    ``content`` that is either a plain ``str`` or a list of
    ``{'type': 'text', 'text': ...}`` sub-blocks.  Malformed shapes yield
    nothing rather than raising.
    """
    for block in content_blocks(record) or []:
        if not isinstance(block, dict) or block.get('type') != 'tool_result':
            continue
        content = block.get('content')
        if isinstance(content, str):
            yield content
        elif isinstance(content, list):
            for sub in content:
                if isinstance(sub, dict) and isinstance(sub.get('text'), str):
                    yield sub['text']


def _iter_input_strings(value: object) -> Iterator[str]:
    """Yield every ``str`` reachable inside a tool_use ``input`` *value*.

    Walks dict values (and str keys) and list/tuple items; scalars that are
    not ``str`` (``int``/``float``/``bool``/``None``) yield nothing, and any
    other object yields its ``str()`` — what ``json.dumps(..., default=str)``
    would expose for an exotic leaf such as a ``Path``.

    The walk keeps its own stack, so an input nested past the interpreter's
    recursion limit (``json.loads`` decodes one) is walked whole and never
    raises.  Yielding the already-materialized strings lets ``any()``
    short-circuit on the first hit without copying a ``Write`` body or an
    ``Edit`` pair the way serializing the whole input would.
    """
    pending: list[object] = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, str):
            yield item
        elif isinstance(item, dict):
            pending.extend(key for key in item if isinstance(key, str))
            pending.extend(item.values())
        elif isinstance(item, (list, tuple)):
            pending.extend(item)
        elif item is not None and not isinstance(item, (int, float)):
            # bool is an int subclass, so it is covered by the isinstance above.
            yield str(item)


def _collect_bg_tokens(record: dict, tokens: set[str]) -> None:
    """Add *record*'s background-launch identity tokens to *tokens*, if any.

    A background launch's ``user`` tool_result record carries the task's
    identity in TWO places; both are read (union, not either/or) so a CLI
    version emitting only one still yields a token:

    - structured — ``record['toolUseResult']['backgroundTaskId']``;
    - text — the path captured from the ``Output is being written to: <path>``
      sentence in the tool_result body.

    The task id is a substring of the log path
    (``/tmp/claude-1000/<slug>/<sess>/tasks/<id>.output``), so either token
    identifies a later reference to the file.  Every access is isinstance-
    guarded: a malformed record contributes nothing and never raises.

    Tokens shorter than ``_MIN_BG_TOKEN_LEN`` are DROPPED (see that constant):
    a degenerate id would substring-match essentially every tool input and
    silently mute the detector altogether.
    """
    tur = record.get('toolUseResult')
    if isinstance(tur, dict):
        task_id = tur.get(_BASH_LAUNCH_ID_FIELD)
        if _is_usable_token(task_id):
            tokens.add(task_id)
    for text in _iter_result_texts(record):
        for match in _BG_LOG_PATH_RE.findall(text):
            if _is_usable_token(match):
                tokens.add(match)


_MONITOR_TOOL = 'Monitor'
# The ``toolUseResult`` field in which the CLI reports the id of the task a
# launch call started: a confirmed Monitor arm, a backgrounded Bash.
_MONITOR_LAUNCH_ID_FIELD = 'taskId'
_BASH_LAUNCH_ID_FIELD = 'backgroundTaskId'
_TASK_NOTIFICATION = 'task-notification'


class _BackgroundEvent(enum.Enum):
    LAUNCH = 'launch'
    REAP = 'reap'
    # A terminal verdict submission: a reap that also outranks a launch whose
    # call it follows, however late that launch is confirmed.
    SUBMISSION = 'submission'


def _mentions_token(texts: Iterable[str], tokens: set[str]) -> bool:
    """Return True when any of *texts* contains any of *tokens* — the single
    definition of "references a background task"."""
    return any(token in text for text in texts for token in tokens)


def _confirmed_launch(record: dict, launch_calls: Mapping[str, str]) -> tuple[str, str] | None:
    """Return ``(call id, started task's id)`` when *record* confirms a launch,
    else None.

    A confirmation is a tool_result answering a call in *launch_calls* (call id
    → confirming field, from ``_launch_call``) whose ``toolUseResult`` holds
    that field as a usable token (see ``_MIN_BG_TOKEN_LEN``).  A call the CLI
    ran in the foreground anyway, or rejected, carries no such field.  Never
    raises.
    """
    tur = record.get('toolUseResult')
    if not isinstance(tur, dict):
        return None
    for block in content_blocks(record) or []:
        if not isinstance(block, dict) or block.get('type') != 'tool_result':
            continue
        call_id = block.get('tool_use_id')
        if not isinstance(call_id, str) or call_id not in launch_calls:
            continue
        task_id = tur.get(launch_calls[call_id])
        if _is_usable_token(task_id):
            return call_id, task_id
    return None


def _delivered_notification_texts(record: dict) -> list[str] | None:
    """Return the texts of the task-notification *record* DELIVERED to the
    model, or None when *record* is not such a delivery.

    A delivery is a mid-turn ``attachment`` record (``queued_command`` with
    ``commandMode`` ``task-notification``, text in ``prompt``) or a ``user``
    record whose ``origin.kind`` is ``task-notification`` (text in its content,
    a ``str`` or ``text`` sub-blocks).  ``queue-operation`` records are queue
    bookkeeping, not delivery.  Never raises.
    """
    record_type = record.get('type')
    if record_type == 'attachment':
        attachment = record.get('attachment')
        if not (
            isinstance(attachment, dict)
            and attachment.get('type') == 'queued_command'
            and attachment.get('commandMode') == _TASK_NOTIFICATION
        ):
            return None
        prompt = attachment.get('prompt')
        return [prompt] if isinstance(prompt, str) else []
    if record_type == 'user':
        origin = record.get('origin')
        if not (isinstance(origin, dict) and origin.get('kind') == _TASK_NOTIFICATION):
            return None
        text = record_field(record, 'content', is_non_empty_str)
        if text is not None:
            return [text]
        return [
            sub['text']
            for sub in content_blocks(record) or []
            if isinstance(sub, dict) and isinstance(sub.get('text'), str)
        ]
    return None


def _launch_call(block: dict) -> tuple[str, str] | None:
    """Return ``(call id, confirming field)`` when tool_use *block* asks the CLI
    to start a background task, else None.

    A ``Monitor`` call is confirmed by ``_MONITOR_LAUNCH_ID_FIELD``, and a
    ``Bash`` call with a truthy ``input.run_in_background`` by
    ``_BASH_LAUNCH_ID_FIELD``.  A block whose ``id`` is not a ``str`` is never
    a launch call.  Never raises.
    """
    call_id = block.get('id')
    if not isinstance(call_id, str):
        return None
    name = block.get('name')
    if name == _MONITOR_TOOL:
        return call_id, _MONITOR_LAUNCH_ID_FIELD
    if name == 'Bash':
        inp = block.get('input')
        if isinstance(inp, dict) and inp.get('run_in_background'):
            return call_id, _BASH_LAUNCH_ID_FIELD
    return None


def _classify_tool_use(block: dict, tokens: set[str]) -> _BackgroundEvent | None:
    """Classify one tool_use *block* as a submission, a reap, or neither.

    A launch is never classified at its call: it is positioned at the result
    that confirms it (``_confirmed_launch``).  Branch order is load-bearing:
    ``Monitor`` call → terminal submission → named reap tool → token
    reference.  A ``Monitor`` call is neither, so a Monitor naming a pending
    launch's token does not reap it; any other call naming one, a backgrounded
    Bash included, does.
    """
    name = block.get('name')
    if not isinstance(name, str):
        name = ''  # a malformed name matches no tool and must not raise on lookup
    if name == _MONITOR_TOOL:
        return None
    if _tool_base_name(name) in _TERMINAL_SUBMISSION_TOOLS:
        return _BackgroundEvent.SUBMISSION
    if name in _BACKGROUND_REAP_TOOLS:
        return _BackgroundEvent.REAP
    if tokens and _mentions_token(_iter_input_strings(block.get('input')), tokens):
        return _BackgroundEvent.REAP
    return None


def _background_events(records: list[dict]) -> Iterator[_BackgroundEvent]:
    """Yield the background events of *records*, in record order.

    Owns the identity tokens harvested so far, the launch calls seen so far
    (each mapped to the ``toolUseResult`` field that would confirm it), and the
    launch calls a terminal submission followed, which no later confirmation
    makes a launch.
    """
    tokens: set[str] = set()
    launch_calls: dict[str, str] = {}
    submitted_after_calls: set[str] = set()
    for record in records:
        if not isinstance(record, dict):
            continue
        texts = _delivered_notification_texts(record)
        if texts is not None:
            if tokens and _mentions_token(texts, tokens):
                yield _BackgroundEvent.REAP
            continue
        if record.get('type') == 'user':
            _collect_bg_tokens(record, tokens)
            confirmed = _confirmed_launch(record, launch_calls)
            if confirmed is not None:
                call_id, task_id = confirmed
                tokens.add(task_id)
                if call_id not in submitted_after_calls:
                    yield _BackgroundEvent.LAUNCH
            continue
        if record.get('type') != 'assistant':
            continue
        for block in content_blocks(record) or []:
            if not isinstance(block, dict) or block.get('type') != 'tool_use':
                continue
            launch_call = _launch_call(block)
            if launch_call is not None:
                call_id, confirming_field = launch_call
                launch_calls[call_id] = confirming_field
            event = _classify_tool_use(block, tokens)
            if event is _BackgroundEvent.SUBMISSION:
                submitted_after_calls.update(launch_calls)
            if event is not None:
                yield event


def detect_ended_awaiting_background(records: list[dict]) -> bool:
    """Return True when the transcript's final background event was an unreaped
    launch — i.e. the agent ended its turn while a background task it started
    was still pending, silently abandoning the work (the Reify-5164 RCA).

    Contract (high-precision, no fragile parsing).  Over the ordered transcript
    *records*:

    - a **launch** = a CONFIRMED background start, positioned at its
      confirming ``user`` record: a tool_result answering an earlier
      ``run_in_background`` ``Bash`` call or ``Monitor`` call, whose structured
      ``toolUseResult`` carries the started task's id (``backgroundTaskId`` /
      ``taskId``) of at least ``_MIN_BG_TOKEN_LEN`` characters.  Not a launch:
      a call the CLI ran in the foreground anyway, a rejected or errored call,
      a call with no result, and the call itself.  A ``Bash`` call can still
      reap by token like any tool_use; a ``Monitor`` call is neither a launch
      nor a reap;

    - a **reap** = any of:

      * any ``BashOutput`` / ``KillShell`` / ``KillBash`` tool_use, or their
        Task-tool analogues ``TaskOutput`` (collects a backgrounded
        Task/subagent's result) and ``TaskStop`` (terminates it);
      * a tool_use of ANY kind whose input references a launch's identity: a
        Bash task's id or output-file path, as recorded in its tool_result
        (``toolUseResult.backgroundTaskId`` and the CLI's ``Output is being
        written to: <path>`` sentence), or an armed Monitor's task id;
      * a task-notification DELIVERED to the model whose text contains a
        launch's identity token — a Monitor event or expiry, or a Bash
        completion.  Delivery is either a mid-turn ``attachment`` record
        (``queued_command`` with ``commandMode`` ``task-notification``) or a
        ``user`` record whose ``origin.kind`` is ``task-notification`` (the CLI
        outlived the turn and delivered it as a new one).  Queue bookkeeping
        (``queue-operation`` records) is not delivery: an event enqueued by a
        process that then exited never reached the agent;
      * a terminal verdict submission (one of ``_TERMINAL_SUBMISSION_TOOLS``,
        matched on the segment after the last ``__``) — calling one writes the
        role's whole deliverable to ``verdicts/<role>.json``, so the session has
        finished its job and cannot still be waiting on anything.  It also
        outranks a launch whose call it follows, even one confirmed after it.

    Fire (True) iff the final background event is a launch — the session's
    final background event was a launch never followed by a reap.  Any
    engagement with a background task (a reap of any kind after it) clears the
    verdict, keeping precision high and avoiding fragile shell-id /
    result-text parsing that differs across CLI versions.

    Ordering in a parallel batch: the CLI writes every tool_use of a message
    before any tool_result, so a reap issued beside a launch call sits before
    that launch's confirmation.  It cannot engage a task not yet started, so
    the launch outranks it.  A terminal submission is the exception, since it
    ends the job whatever is still pending.  Both verdicts are pinned:
    shared/tests/test_cli_invoke_background.py::TestBashLaunchNeedsConfirmation::test_reap_beside_the_launch_call_does_not_outrank_it
    and
    shared/tests/test_cli_invoke_background.py::TestVerdictSubmissionClearsVerdict::test_submission_beside_the_launch_call_is_false.

    RCA for the second reap clause (task 3639): the original vocabulary named
    only the three background-management tools, so the very common shape of
    reading the bg-log directly — ``Bash tail/cat/grep <log>``, or ``Read`` /
    ``Grep`` on that path, which the CLI's own launch message recommends ("To
    check interim output, use Read on that file path") and which
    ``agents/harness_guidance.py``'s wait-guidance explicitly sanctions — counted as no
    engagement at all.  On the ``_lane-31`` specimen (four backgrounded
    ``cargo test`` runs, each tailed, zero ``BashOutput``) the detector fired
    and falsified ``success`` on a completed run; the measured false-positive
    rate for the class was ~98%.  Matching on the tool_result's identity token
    rather than on shell verbs covers the whole observed reap surface in one
    tool-agnostic rule, with no enumeration of spellings to drift out of date.

    ACCEPTED remaining gap: a launch whose own command self-redirects (e.g.
    ``… > /tmp/x.log``) and is later tailed is NOT recognised as reaped, since
    no CLI-issued token exists to key on and parsing the command's redirection
    target would reintroduce exactly the fragility this rule avoids.  That
    shape keeps today's (firing) behaviour.

    ACCEPTED gap: a foreground ``Bash`` the CLI auto-moved to the background
    after its timeout answers no launch call, so it is not a launch, and a
    session that ends waiting on it → False.  Counting it was measured and
    rejected by task 11122; the numbers live at
    shared/tests/test_cli_invoke_background.py::TestBashLaunchNeedsConfirmation::test_auto_backgrounded_foreground_bash_is_false_documented_gap,
    and the census behind the confirmed-launch rule in that class's docstring.

    Fail-safe / conservative by construction — a ``success``→failure downgrade
    must NEVER re-run a genuinely complete task on ambiguous data:

    - no launches, an empty/None/garbage record list, or a reap positioned after
      the last launch → False;
    - malformed records/blocks (non-dict, missing keys, wrong nesting) are
      skipped, never raise.

    Tolerant to both transcript content nestings:
    ``record['message']['content']`` (the real CLI shape) and a flat
    ``record['content']``.

    Known conservative false negative (accepted): an agent that polls a
    still-running task once with ``BashOutput`` and THEN ends its turn anyway
    reaps after the launch → False.  Erring toward NOT downgrading a possibly
    complete run is the safe direction for a success→failure flip.

    Its Monitor analogue (accepted on the same grounds): a streaming Monitor
    that delivered a mid-stream event, after which the session ended awaiting
    a later one, is reaped by that delivery → False.  Telling a terminal event
    from a mid-stream one would need parsing of the notification text.

    Reaps are positional, not per launch (accepted on the same grounds): an
    earlier launch's delivered completion that lands after a later launch
    clears the verdict while that later launch is still pending → False.
    Per-launch tracking was measured and rejected by task 7127; the numbers
    live at
    shared/tests/test_cli_invoke_background.py::TestDeliveredNotificationIsAReap::test_earlier_completion_after_later_launch_is_false_documented_gap.
    """
    if not records:
        return False
    final_event: _BackgroundEvent | None = None
    for event in _background_events(records):
        final_event = event
    return final_event is _BackgroundEvent.LAUNCH


def detect_transcript_model_id(records: list[dict]) -> str | None:
    """Return the exact model id the CLI actually served, from *records*.

    Reads the non-empty string ``model`` field (via
    ``shared.transcript_fields.record_field``) of each ``type == 'assistant'``
    record, skipping malformed records rather than raising, and discards
    :data:`shared.transcript_fields.SYNTHETIC_MODEL_SENTINEL` as absent.

    Returns the LAST surviving id, or None when no record carries one.  Last
    over first because a run that fails over or is downgraded mid-flight ends
    on the model that actually produced its final output.

    Pure and total — operates on already-parsed records, so it costs no I/O at
    a seam that has already read them.
    """
    found: str | None = None
    for record in records:
        if not isinstance(record, dict) or record.get('type') != 'assistant':
            continue
        model = record_field(record, 'model', is_non_empty_str)
        if model is not None and model != SYNTHETIC_MODEL_SENTINEL:
            found = model
    return found


def detect_resumable_progress(records: list[dict] | None) -> bool:
    """Return True when the transcript *records* hold work worth CONTINUING.

    The question the cap-hit resume branch must answer after "can I reach the
    transcript?": does that transcript record anything to continue?  A session
    capped before it made any tool call has a perfectly reachable transcript
    holding only a statement of intent, and resuming it injects
    CAP_HIT_RESUME_PROMPT ("continue where you left off") pointing at nothing.

    SCOPE — what this does NOT cover.  Legibility census 2026-08-16 §1.2
    (session 4396db7a) is the ADJACENT sighting that named the failure mode; it
    is NOT a specimen this predicate catches, and 4274 does not close it.  That
    session spawned an Agent-tool sub-agent, and a sub-agent's turns are written
    to a sidecar ``<session_id>/subagents/agent-*.jsonl`` carrying the PARENT's
    ``sessionId`` — never a separately-addressable session file, and not
    reachable by ``transcript_path``'s ``projects/*/<id>.jsonl`` glob.
    The parent chain that ``read_transcript_records`` DOES read therefore
    necessarily holds the ``Task``/``Agent`` ``tool_use`` block that spawned the
    sub-agent (measured 2026-08-29: in all 6 of 89 orchestrator transcripts that
    spawned sub-agents, spanning CLI 2.1.215-2.1.251, that block is in the
    non-sidechain parent chain; 0 of 89 parent files contain sidechain records
    at all).  This predicate returns True on that shape by construction.  The
    census declined to file a task for 1.2 (§4) and left the remedy with task
    **2561**'s runner-side persistence protocol; that ownership stands.

    What this DOES cover is the adjacent class the same RCA exposes: a
    TOP-LEVEL session capped before it made any tool call, which
    :func:`invoke_with_cap_retry` would otherwise hand CAP_HIT_RESUME_PROMPT's
    false continuity claim.

    "Progress" = at least one assistant ``tool_use`` block, OR more than one
    assistant turn.  tool_use is the only durable evidence in a transcript that
    the agent DID something rather than narrated an intention; the second
    disjunct deliberately protects prose-only workers (synthesis, judge, review
    agents) whose accumulated reasoning IS the thing worth resuming.

    Contract — the False case is narrow BY CONSTRUCTION.  Returns False only
    when emptiness is affirmatively PROVEN: *records* is a non-None list AND it
    contains zero assistant ``tool_use`` blocks AND at most one assistant
    record.  Returns True in every other case.

    FAIL-SAFE DIRECTION (load-bearing, and the inverse of
    :func:`detect_ended_awaiting_background`'s).  This predicate can only ever
    cause a resume→fresh DOWNGRADE, and a wrong downgrade DISCARDS REAL AGENT
    WORK — strictly worse than the confusing-but-harmless prompt it exists to
    prevent.  So every ambiguity resolves to True (resume, today's behaviour):

    - ``None`` records (unreadable/absent transcript) → True;
    - non-dict records, non-list content, non-dict blocks, blocks missing
      ``type``, unknown block types, unknown nestings → skipped as
      unclassifiable, never raise, and never counted as evidence of emptiness.

    Reads content through :func:`content_blocks`; content it cannot read is
    ambiguous.
    """
    if records is None:
        return True
    ambiguous = False
    assistant_count = 0
    tool_use_count = 0
    for record in records:
        if not isinstance(record, dict):
            # Unclassifiable: this could itself have been an assistant turn, so
            # it can never contribute to a proof of emptiness.
            ambiguous = True
            continue
        if record.get('type') != 'assistant':
            continue
        assistant_count += 1
        blocks = content_blocks(record)
        if blocks is None:
            # An assistant record whose content shape we do not recognise may
            # well contain tool calls we cannot see.
            ambiguous = True
            continue
        for block in blocks:
            if not isinstance(block, dict):
                ambiguous = True
                continue
            btype = block.get('type')
            if btype == 'tool_use':
                tool_use_count += 1
            elif btype != 'text':
                # Any block type this predicate does not model (a missing
                # 'type', 'server_tool_use', 'thinking') might be work; only a
                # plain text block is positive evidence of prose.
                #
                # 'thinking' is NOT a future shape — it is in current
                # transcripts, and it is why this guard's real-world coverage
                # is partial.  Measured 2026-08-29 over the 89 orchestrator
                # agent transcripts under
                # .worktrees/*/.task/claude-config-*/projects/ (CLI
                # 2.1.215-2.1.251): 89 of 89 contain 'thinking' blocks (1,939
                # total), and the FIRST assistant record's only block type is
                # 'thinking' in 29 of 89.  Replaying each transcript truncated
                # to its first assistant record — the exact "capped before any
                # work" shape this predicate exists for — the predicate returns
                # False (fires) on 60 of 89 and True (silently INERT, resumes
                # anyway) on the 29 whose opening turn is a thinking block.  Do
                # not over-read the guard's coverage: roughly a third of the
                # real population is unprotected today.
                #
                # Modelling 'thinking' as not-work would WIDEN the False branch,
                # and a wrong widening DISCARDS REAL AGENT WORK — a design
                # change, not a fix.  Abstaining is the safe direction and
                # stays.
                ambiguous = True
    if ambiguous:
        return True
    return not (tool_use_count == 0 and assistant_count <= 1)


def resumable_progress_for_session(
    config_dir: Path,
    session_id: str,
) -> bool:
    """Return True when *session_id*'s on-disk transcript holds work worth
    CONTINUING — the second half of cap-hit resume eligibility, after
    :func:`transcript_exists` answers "can I reach it at all?".

    Mirrors ``ended_awaiting_background_for_session``' shape: delegate all I/O
    to ``read_transcript_records`` (which already owns the version-robust
    glob-by-session-id lookup, tolerant JSONL parsing that skips the truncated
    final line a SIGKILL leaves, and a never-raises contract), then apply the
    pure ``detect_resumable_progress`` detector.  Never raises.

    Unlike its background sibling this wrapper passes ``None`` STRAIGHT THROUGH
    to the predicate instead of short-circuiting, because the fail-safe
    direction is INVERTED: the background detector fails safe to False to avoid
    downgrading a genuine success, whereas this one fails safe to True to avoid
    discarding real work.  An unreadable transcript therefore resumes.
    """
    records = read_transcript_records(config_dir, session_id)
    return detect_resumable_progress(records)


def ended_awaiting_background_for_session(
    config_dir: Path,
    session_id: str,
) -> bool:
    """Return True when *session_id*'s on-disk transcript ended its turn with a
    still-pending background task (a confirmed background launch; see
    ``detect_ended_awaiting_background`` for the contract).

    Mirrors ``count_transcript_turns``' shape: delegate to
    ``read_transcript_records``; if it returns None (transcript not located or a
    catastrophic read error) return False (fail-safe — an unreadable transcript
    must never downgrade a success on ambiguous data); otherwise apply the pure
    ``detect_ended_awaiting_background`` detector.  Never raises.
    """
    records = read_transcript_records(config_dir, session_id)
    if records is None:
        return False
    return detect_ended_awaiting_background(records)


def transcript_model_id_for_session(
    config_dir: Path,
    session_id: str,
) -> str | None:
    """Return the exact model id served for *session_id*, read from its transcript.

    Mirrors ``ended_awaiting_background_for_session``' shape: delegate to
    ``read_transcript_records``; if it returns None (transcript not located or
    a catastrophic read error) return None; otherwise apply the pure
    :func:`detect_transcript_model_id` detector.  Never raises — an
    unattributable run records NULL, which reads correctly as "not recorded",
    rather than failing the invocation over telemetry.

    ``run_cli_subprocess`` does not call this: it already holds the parsed
    records and applies the pure detector to them directly.
    """
    records = read_transcript_records(config_dir, session_id)
    if records is None:
        return None
    return detect_transcript_model_id(records)


@dataclass(frozen=True)
class TranscriptEvidence:
    """What a run did, as recorded in its transcript.

    - ``assistant_turns``: the turn count ``count_transcript_turns`` reports.
    - ``accepted_schema_payload``: the ``data`` of the last ``structured_output``
      attachment, i.e. the CLI's record that it accepted a ``StructuredOutput``
      call against the schema, else None. A rejected or merely attempted call
      (schema mismatch, unparseable input, permission denial, or killed before
      validation) has none.
    - ``other_tool_uses``: every tool_use name other than ``StructuredOutput``,
      in transcript order, duplicates kept.
    """

    assistant_turns: int
    accepted_schema_payload: dict | None
    other_tool_uses: tuple[str, ...]


def _accepted_schema_output(record: object) -> dict | None:
    """Return the verdict *record* shows the CLI accepted, else None. Never raises."""
    if not isinstance(record, dict) or record.get('type') != 'attachment':
        return None
    attachment = record.get('attachment')
    if not isinstance(attachment, dict) or attachment.get('type') != _SCHEMA_OUTPUT_ATTACHMENT:
        return None
    data = attachment.get('data')
    return data if isinstance(data, dict) else None


def _tool_use_names(record: dict) -> list[str]:
    """Return the name of every well-formed tool_use block in *record*."""
    return [
        block['name'] for block in content_blocks(record) or []
        if isinstance(block, dict)
        and block.get('type') == 'tool_use'
        and isinstance(block.get('name'), str)
    ]


def transcript_evidence(records: list[dict]) -> TranscriptEvidence:
    """Summarise transcript *records* as :class:`TranscriptEvidence`.

    Recovers evidence from a run whose stdout never arrived (a killed
    process), so it complements ``parse_claude_output``'s stdout-based
    ``schema_salvaged`` path rather than duplicating it. The payload is taken
    from the CLI's acceptance record, never from the model's tool_use input.
    Pure: whether to trust a recovered payload is the caller's decision. Only
    assistant records count as turns, and malformed records and blocks are
    skipped without raising.
    """
    assistant_turns = 0
    accepted_schema_payload: dict | None = None
    other_tool_uses: list[str] = []
    for record in records:
        accepted = _accepted_schema_output(record)
        if accepted is not None:
            accepted_schema_payload = accepted
            continue
        if not _is_assistant_turn(record):
            continue
        assistant_turns += 1
        other_tool_uses += [
            name for name in _tool_use_names(record) if name != SCHEMA_OUTPUT_TOOL
        ]
    return TranscriptEvidence(assistant_turns, accepted_schema_payload, tuple(other_tool_uses))


def transcript_evidence_for_session(
    config_dir: Path,
    session_id: str,
) -> TranscriptEvidence | None:
    """Return :func:`transcript_evidence` for *session_id*'s on-disk transcript.

    Delegates all I/O to ``read_transcript_records``. Returns None when no
    transcript can be read, so a missing transcript is never reported as
    empty evidence. Never raises.
    """
    records = read_transcript_records(config_dir, session_id)
    if records is None:
        return None
    return transcript_evidence(records)
