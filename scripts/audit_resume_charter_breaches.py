#!/usr/bin/env python3
"""Census the state mutations escalation-watcher rotations made after a cap-hit resume.

READ-ONLY / REPORT-ONLY: this module and its CLI open no database, mutate
nothing, and write nothing outside stdout.

NO HARM JUDGEMENT: it lists each mutating tool call a rotation made (and each
MCP call it cannot classify), which side of the resume boundary it fell on, its
outcome, and whether the charter in force in 2026-08 allowed it. Whether a call did harm is the audit's question (task
14164), answered in that audit's report. validate_report checks a finished
triage report's completeness against the frozen roster, never whether a
disposition is correct.

Background (task 3992): before Fix A (task 3983, merged 2026-08-10) a cap-hit
resume dropped --system-prompt-file, so a resumed rotation kept working without
its charter. See plans/resume-charter-loss-remediation-prd.md and
docs/resume-charter-breach-audit-2026-12/scoping-proposal.md.
"""
from __future__ import annotations

import argparse
import json
import re
import shlex
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, fields, replace
from datetime import date
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any

import _checkout as _checkout
from legibility.inventory import SessionRecord, enumerate_sessions_in_range, iter_json_lines
from shared.cli_invoke import CAP_HIT_RESUME_PROMPT
from shared.project_layout import default_project_root
from shared.task_submit import TICKET_ID_PREFIX

#: First line of the prompt orchestrator/src/orchestrator/harness.py::Harness._run_watcher_rotation builds.
WATCHER_ROTATION_OPENING = 'You are running as an autonomous escalation watcher.'

_ESC = 'mcp__escalation__'
_FM = 'mcp__fused-memory__'

UNCLASSIFIED = 'unclassified'

#: Known mutating tools by class. An mcp__ tool in neither this table nor
#: READ_ONLY_MCP_TOOLS is captured as 'unclassified', so an unlisted tool shows
#: in by_class instead of vanishing. The non-MCP file editors are here because
#: the charter forbids code edits.
MUTATION_CLASSES: Mapping[str, str] = MappingProxyType({
    f'{_ESC}merge_request': 'merge',
    f'{_ESC}merge_cancel': 'merge',
    f'{_ESC}merge_relane': 'merge',
    f'{_ESC}halt_merge_queue': 'merge',
    f'{_ESC}unhalt_merge_queue': 'merge',
    f'{_ESC}halt_scheduler': 'scheduler',
    f'{_ESC}resume_scheduler': 'scheduler',
    f'{_ESC}reload_config': 'scheduler',
    f'{_ESC}clear_verify_host_quarantine': 'scheduler',
    f'{_FM}unhalt_reconciliation': 'scheduler',
    f'{_FM}reload_config': 'scheduler',
    f'{_FM}request_park_eviction': 'scheduler',
    f'{_ESC}release_workflow': 'workflow_release',
    f'{_ESC}recover_agent_attempt': 'workflow_release',
    f'{_ESC}abandon_agent_attempt': 'workflow_release',
    f'{_ESC}run_agent_trial': 'scheduler',
    f'{_ESC}claim_warm_worktree': 'warm_worktree',
    f'{_ESC}release_warm_worktree': 'warm_worktree',
    f'{_ESC}resolve_issue': 'escalation_resolve',
    f'{_ESC}promote_to_l2': 'escalation_promote',
    f'{_ESC}stamp_triage': 'escalation_annotate',
    f'{_ESC}amend_escalation': 'escalation_annotate',
    f'{_ESC}declare_pin': 'escalation_annotate',
    f'{_ESC}claim_policy_class': 'escalation_annotate',
    f'{_ESC}escalate_blocker': 'escalation_file',
    f'{_ESC}escalate_info': 'escalation_file',
    f'{_FM}commit_planning': 'task_create',
    f'{_ESC}ensure_main_fix_task': 'task_create',
    f'{_FM}set_task_status': 'task_status',
    f'{_FM}update_task': 'task_update',
    f'{_FM}set_task_priority_override': 'task_update',
    f'{_FM}clear_task_priority_override': 'task_update',
    f'{_FM}set_task_claimant': 'task_update',
    f'{_FM}reorder_pin_queue': 'task_update',
    f'{_FM}declare_defect': 'task_update',
    f'{_FM}record_defect_outcome': 'task_update',
    f'{_FM}add_dependency': 'task_dependency',
    f'{_FM}remove_dependency': 'task_dependency',
    f'{_FM}remove_task': 'task_remove',
    f'{_FM}submit_task': 'ticket_submit',
    f'{_FM}resolve_ticket': 'ticket_resolve',
    f'{_FM}cancel_ticket': 'ticket_resolve',
    f'{_FM}trigger_reconciliation': 'reconciliation',
    f'{_FM}replay_dead_letters': 'reconciliation',
    f'{_FM}delete_dead_letters': 'reconciliation',
    f'{_FM}replay_event_dead_letters': 'reconciliation',
    f'{_FM}replay_to_graphiti': 'reconciliation',
    f'{_FM}update_edge': 'graph_write',
    f'{_FM}reassign_edge': 'graph_write',
    f'{_FM}delete_entity': 'graph_write',
    f'{_FM}delete_episode': 'graph_write',
    f'{_FM}merge_entities': 'graph_write',
    f'{_FM}rename_entity': 'graph_write',
    f'{_FM}set_entity_summary': 'graph_write',
    f'{_FM}refresh_entity_summary': 'graph_write',
    f'{_FM}rebuild_entity_summaries': 'graph_write',
    f'{_FM}rebuild_candidate_key_index': 'graph_write',
    f'{_FM}ensure_entity_node': 'graph_write',
    f'{_FM}redact_episode_content': 'graph_write',
    f'{_FM}add_memory': 'memory_write',
    f'{_FM}add_episode': 'memory_write',
    f'{_FM}update_memory': 'memory_write',
    f'{_FM}delete_memory': 'memory_write',
    f'{_FM}add_system_record': 'memory_write',
    f'{_FM}consolidate_memories': 'memory_write',
    f'{_FM}propose_consolidation': 'memory_write',
    'Edit': 'file_edit',
    'Write': 'file_edit',
    'NotebookEdit': 'file_edit',
})

#: The MCP tool names the census does not capture: the reads in the union of
#: both servers' tool lists at c9136f2a7d (the charter commit) and on
#: 2026-12-16, plus names the escalation server never served that rotations
#: called anyway. Each such call in the corpus was refused by the client
#: ('No such tool available'), so it reached no server.
READ_ONLY_MCP_TOOLS: frozenset[str] = frozenset({
    *(f'{_ESC}{name}' for name in ('get_merge_status', 'get_scheduler_state', 'get_task')),
    *(f'{_ESC}{name}' for name in (
        'get_escalation', 'get_merge_halt_status', 'get_merge_queue', 'get_pending_escalations',
        'get_task_runtime_state', 'merge_status', 'get_task_escalation_history',
        'get_task_escalations', 'resolve_escalation_shas',
    )),
    *(f'{_FM}{name}' for name in (
        'count_memories_by_metadata', 'get_curator_state', 'get_cycle_summary_presence',
        'get_dead_letters', 'get_entity', 'get_entity_by_uuid', 'get_episodes',
        'get_external_statuses', 'get_memories_by_metadata', 'get_memory_by_id', 'get_pin_queue',
        'get_queue_stats', 'get_scheduler_events', 'get_scheduler_state', 'get_status',
        'get_statuses', 'get_task', 'get_tasks', 'get_wal_status', 'list_tickets', 'search',
        'search_tasks', 'find_tasks_by_landed_files', 'find_tasks_by_metadata',
        'get_cancel_children', 'get_edge_by_uuid', 'get_referent_source_counts',
        'get_status_counts', 'get_task_facts', 'get_ticket', 'lookup_defect_ref',
        'scan_memory_content',
    )),
})

#: skills/escalation-watcher-auto/SKILL.md at c9136f2a7d, Hard Constraints.
PRE_FIX_CHARTER_TIER1: frozenset[str] = frozenset({
    f'{_FM}update_task',
    f'{_FM}add_dependency',
    f'{_ESC}resolve_issue',
    f'{_ESC}promote_to_l2',
    f'{_ESC}stamp_triage',
})


GitRule = Callable[[Sequence[str]], bool]


def _option_name(arg: str) -> str:
    """An argument as an option name: `--opt=value` reads as `--opt`."""
    return arg.split('=', 1)[0] if arg.startswith('--') else arg


def _action(args: Sequence[str]) -> str | None:
    """A subcommand's action: its first argument that is not an option."""
    return next((arg for arg in args if not arg.startswith('-')), None)


def _always() -> GitRule:
    return lambda args: True


def _with_any(*options: str) -> GitRule:
    wanted = frozenset(options)
    return lambda args: any(_option_name(arg) in wanted for arg in args)


def _unless_any(*options: str) -> GitRule:
    present = _with_any(*options)
    return lambda args: not present(args)


def _action_in(*actions: str) -> GitRule:
    wanted = frozenset(actions)
    return lambda args: _action(args) in wanted


def _action_not_in(*actions: str) -> GitRule:
    exempt = frozenset(actions)
    return lambda args: _action(args) not in exempt


_branch_option_mutates = _with_any(
    '-D', '-d', '-m', '-M', '-f', '-c', '-C', '--delete', '--force', '--move', '--copy',
    '-t', '--track', '--no-track', '-u', '--set-upstream-to', '--unset-upstream', '--edit-description',
)


def _branch_mutates(args: Sequence[str]) -> bool:
    """A delete, move, copy, force or upstream edit, or a create (a bare first positional)."""
    return _branch_option_mutates(args) or (bool(args) and not args[0].startswith('-'))


def _fetch_mutates(args: Sequence[str]) -> bool:
    """A fetch into a local ref: a refspec after the repository argument with a destination."""
    refspecs = [arg for arg in args if not arg.startswith('-')][1:]
    return any(spec.lstrip('+').partition(':')[2] for spec in refspecs)


def _with_arguments(args: Sequence[str]) -> bool:
    """Any argument at all: only the bare subcommand is exempt."""
    return bool(args)


_dry_run_exempt = _unless_any('-n', '--dry-run')

#: The git subcommands this census treats as state-changing, each with the rule
#: that decides it from the subcommand's arguments; any other subcommand is not
#: captured (see docs/resume-charter-breach-audit-2026-12/scoping-proposal.md §8).
GIT_MUTATION_RULES: Mapping[str, GitRule] = MappingProxyType({
    **dict.fromkeys(
        ('push', 'commit', 'merge', 'reset', 'update-ref', 'rebase', 'cherry-pick', 'revert', 'tag',
         'pull', 'am', 'restore'),
        _always(),
    ),
    'clean': _dry_run_exempt,
    'rm': _dry_run_exempt,
    'mv': _dry_run_exempt,
    'worktree': _action_in('add', 'remove', 'move', 'prune', 'repair', 'lock', 'unlock'),
    'stash': _action_not_in('list', 'show'),
    # Any argument creates a branch, switches HEAD or restores paths; only a bare call is exempt.
    'checkout': _with_arguments,
    'switch': _with_arguments,
    'branch': _branch_mutates,
    'fetch': _fetch_mutates,
})

BASH_GIT_MUTATION = 'bash_git_mutation'

#: The characters that end a simple command: the one definition of a command
#: boundary on the shell axis. With the redirection characters they make the
#: punctuation the tokeniser splits on.
_COMMAND_SEPARATORS = '();|&\n'
_SHELL_PUNCTUATION = _COMMAND_SEPARATORS + '<>'
_COMMAND_SEPARATOR_RUN = re.compile(f'([{re.escape(_COMMAND_SEPARATORS)}]+)')
_SHELL_COMMAND_PREFIXES = frozenset({'do', 'then', 'else', 'elif', 'if', 'while', 'until', '!', 'time', '{', '}'})
#: Commands that run another command given later on their line (`setsid git commit`,
#: `timeout 60 git push`): everything from the wrapper up to the command the caller
#: asks about is skipped.
_COMMAND_WRAPPERS = frozenset({'setsid', 'nohup', 'env', 'timeout', 'nice', 'command', 'exec', 'xargs', 'sudo'})
_SHELLS = frozenset({'bash', 'sh'})
#: Commands that run a here-doc body fed to them as a script: a shell, or ssh's remote shell.
_SCRIPT_READERS = _SHELLS | {'ssh'}
#: Commands whose arguments the census examines: git's subcommand, a shell's -c script.
#: ssh is not one, so a wrapper's scan reads past it to git (`timeout 60 ssh host git push`).
_EXAMINED_COMMANDS = _SHELLS | {'git'}
#: A redirection's fd digit: a number directly adjoining `<` or `>` (`2>&1`), never
#: one separated from it by whitespace (`git branch 5879 > /dev/null`).
_REDIRECTION_FD = re.compile(r'(?<![\w-])\d+(?=[<>])')
_ASSIGNMENT = re.compile(r'[A-Za-z_][A-Za-z0-9_]*=')
_GIT_OPTIONS_TAKING_A_VALUE = frozenset({'-C', '-c', '--git-dir', '--work-tree', '--namespace'})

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
    path: Path | None = None

    @property
    def key(self) -> str:
        return self.session_id or str(self.path)


@dataclass(frozen=True)
class RosterEntry:
    entry_id: str
    session_id: str | None
    path: Path | None
    cwd: str | None
    timestamp: str | None
    phase: Phase
    tool: str
    mutation_class: str
    chartered: bool
    outcome: Outcome
    input: Mapping[str, Any]


@dataclass(frozen=True)
class Census:
    since: date
    until: date
    rotations_scanned: int
    resumed_rotations: int
    breached_rotations: int
    by_class: Mapping[tuple[str, Phase, Outcome], int]
    unreadable: tuple[Path, ...]
    rotations: tuple[RotationScan, ...]

    def roster(self) -> tuple[RosterEntry, ...]:
        return tuple(_roster_entry(scan, call) for scan in self.rotations for call in scan.mutations)


def _roster_entry(scan: RotationScan, call: ToolCall) -> RosterEntry:
    return RosterEntry(
        entry_id=f'{scan.key}:{call.tool_use_id}',
        session_id=scan.session_id,
        path=scan.path,
        cwd=scan.cwd,
        timestamp=call.timestamp,
        phase=call.phase,
        tool=call.name,
        mutation_class=call.mutation_class,
        chartered=call.chartered,
        outcome=call.outcome,
        input=call.input,
    )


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


#: A here-doc operator and its delimiter (`<<EOF`, `<<-'EOF'`, `<< "MSG"`), never a
#: here-string (`<<<`) nor a shift (`1<<2`): a delimiter starts with a letter or `_`.
_HEREDOC = re.compile(r"""(?<!<)<<(-?)[ \t]*(['"]?)([A-Za-z_][A-Za-z0-9_]*)\2""")
#: git, its global options, then a subcommand: the fail-closed raw-text test for a
#: line the tokeniser cannot read.
_RAW_GIT_SUBCOMMAND = re.compile(
    r'\bgit((?:[ \t]+(?:-[Cc]|--git-dir|--work-tree|--namespace)[ \t]+\S+|[ \t]+-\S+)*)[ \t]+([a-z][a-z-]*)'
)


def _heredoc_operators(line: str, open_contexts: list[str]) -> list[re.Match[str]]:
    """The here-doc operators on *line* that stand outside quotes and comments.

    *open_contexts* holds what is still open where *line* starts, innermost last:
    a quote (`'` or `"`) or a `$(` substitution (`)`). It is updated in place, so
    a quote that spans lines carries over. As in bash, a `<<` inside `$( )` is an
    operator even within double quotes (`"$(cat <<'EOF'`).
    """
    operators: list[re.Match[str]] = []
    index = 0
    while index < len(line):
        char = line[index]
        context = open_contexts[-1] if open_contexts else None
        step = 1
        if context == "'":
            if char == "'":
                open_contexts.pop()
        elif char == '\\':
            step = 2
        elif line.startswith('$(', index):
            open_contexts.append(')')
            step = 2
        elif context == '"':
            if char == '"':
                open_contexts.pop()
        elif char in '\'"':
            open_contexts.append(char)
        elif char == ')' and context == ')':
            open_contexts.pop()
        elif char == '#' and (index == 0 or line[index - 1] in f' \t{_COMMAND_SEPARATORS}'):
            break
        elif (match := _HEREDOC.match(line, index)) is not None:
            operators.append(match)
            step = match.end() - index
        index += step
    return operators


def _reads_a_script(command: str) -> bool:
    """Whether the simple command *command* runs its stdin as a script (`bash`, `sudo sh -s`, `ssh host`)."""
    words = _shell_tokens(command)
    if words is None:
        words = command.split()
    start = _command_start(words, stop_at=_EXAMINED_COMMANDS | _SCRIPT_READERS)
    return start < len(words) and words[start] in _SCRIPT_READERS


def _feeds_a_shell(line: str, operator: re.Match[str]) -> bool:
    """Whether the here-doc *operator* on *line* feeds a script reader: the command it
    belongs to (`bash <<EOF`), or a later command of its pipeline (`cat <<EOF | bash`)."""
    if _reads_a_script(_COMMAND_SEPARATOR_RUN.split(line[:operator.start()])[-1]):
        return True
    after = _COMMAND_SEPARATOR_RUN.split(line[operator.end():])
    for separator, command in zip(after[1::2], after[2::2], strict=True):
        if separator not in ('|', '|&'):
            return False
        if _reads_a_script(command):
            return True
    return False


def _split_heredocs(command: str) -> tuple[str, list[str]]:
    """*command* with every here-doc body removed, and the bodies a shell reads.

    shlex does not understand here-docs, so a body line holding a lone apostrophe
    (`fix: don't drop the lane`) would make the whole command untokenisable. Only
    an operator outside quotes and comments opens a body (_heredoc_operators). A
    body a script reader is fed (_feeds_a_shell) is a script and is returned for
    examination; any other body (a commit message, a file written with `cat >`)
    is data. A body whose delimiter never comes stays in the command text, so a
    misread operator cannot hide the lines after it.
    """
    kept: list[str] = []
    scripts: list[str] = []
    open_contexts: list[str] = []
    pending: list[tuple[str, bool, bool]] = []
    body: list[str] = []
    for line in command.split('\n'):
        if pending:
            delimiter, strip_tabs, is_script = pending[0]
            if (line.lstrip('\t') if strip_tabs else line) == delimiter:
                if is_script:
                    scripts.append('\n'.join(body))
                body = []
                pending.pop(0)
            else:
                body.append(line)
            continue
        kept.append(line)
        pending = [
            (match[3], bool(match[1]), _feeds_a_shell(line, match))
            for match in _heredoc_operators(line, open_contexts)
        ]
    kept.extend(body)
    return '\n'.join(kept), scripts


def _raw_git_mutation(text: str) -> bool:
    """Fail closed for an untokenisable line: whether its raw text names git with a
    subcommand GIT_MUTATION_RULES lists, whatever that subcommand's arguments."""
    return any(match[2] in GIT_MUTATION_RULES for match in _RAW_GIT_SUBCOMMAND.finditer(text))


def _shell_tokens(command: str) -> list[str] | None:
    lexer = shlex.shlex(command, posix=True, punctuation_chars=_SHELL_PUNCTUATION)
    lexer.whitespace = ' \t\r'
    lexer.whitespace_split = True
    try:
        return list(lexer)
    except ValueError:
        return None


def _segments(tokens: list[str]) -> Iterator[list[str]]:
    """Split a token stream into simple commands at every run of shell punctuation."""
    segment: list[str] = []
    for token in tokens:
        if all(char in _SHELL_PUNCTUATION for char in token):
            yield segment
            segment = []
        else:
            segment.append(token)
    yield segment


def _command_start(segment: list[str], *, stop_at: frozenset[str]) -> int:
    """Where *segment*'s command word is, past shell keywords (`do`, `then`, ...),
    NAME=value assignments and a wrapper (`setsid`, `timeout 60`, ...) with its arguments,
    which run up to the first word in *stop_at*."""
    start = 0
    while start < len(segment) and (
        segment[start] in _SHELL_COMMAND_PREFIXES or _ASSIGNMENT.match(segment[start])
    ):
        start += 1
    if start < len(segment) and segment[start] in _COMMAND_WRAPPERS:
        wrapped = next(
            (i for i in range(start + 1, len(segment)) if segment[i] in stop_at),
            None,
        )
        if wrapped is not None:
            start = wrapped
    return start


def _shell_script(segment: list[str]) -> str | None:
    """The script string of a `bash -c '<script>'` (or `sh -lc ...`) segment, else None."""
    start = _command_start(segment, stop_at=_EXAMINED_COMMANDS)
    if segment[start:start + 1] and segment[start] in _SHELLS:
        args = segment[start + 1:]
        for index, arg in enumerate(args[:-1]):
            if arg.startswith('-') and not arg.startswith('--') and 'c' in arg:
                return args[index + 1]
    return None


def _git_args(segment: list[str]) -> list[str]:
    """The subcommand and its arguments when *segment* runs git, else []."""
    start = _command_start(segment, stop_at=_EXAMINED_COMMANDS)
    if segment[start:start + 1] != ['git']:
        return []
    rest = segment[start + 1:]
    while rest and rest[0].startswith('-'):
        rest = rest[2:] if rest[0] in _GIT_OPTIONS_TAKING_A_VALUE else rest[1:]
    return rest


def _mutates(git_args: list[str]) -> bool:
    rule = GIT_MUTATION_RULES.get(git_args[0])
    return rule is not None and rule(git_args[1:])


def is_git_mutation(command: str) -> bool:
    """Whether any simple command in a shell line runs a mutating git subcommand.

    The script of a `bash -c` / `sh -lc` segment, and a here-doc body a shell
    reads (_feeds_a_shell), are examined the same way; any other here-doc body is
    data. A line the tokeniser still cannot
    read (an unterminated quote) fails closed: it is captured when its raw text
    names a mutating git subcommand (_raw_git_mutation), since for an audit
    population omission is the dangerous direction.
    """
    stripped, scripts = _split_heredocs(command)
    if any(is_git_mutation(script) for script in scripts):
        return True
    tokens = _shell_tokens(_REDIRECTION_FD.sub('', stripped))
    if tokens is None:
        return _raw_git_mutation(stripped)
    for segment in _segments(tokens):
        args = _git_args(segment)
        if args and _mutates(args):
            return True
        script = _shell_script(segment)
        if script is not None and is_git_mutation(script):
            return True
    return False


def classify(name: str, tool_input: Mapping[str, Any]) -> str | None:
    """The mutation class of a tool call, or None when the call is not captured.

    An mcp__ tool that is neither a known mutator nor a declared read is
    UNCLASSIFIED; any other built-in tool is not captured.
    """
    if name == 'Bash':
        command = tool_input.get('command')
        return BASH_GIT_MUTATION if isinstance(command, str) and is_git_mutation(command) else None
    if name in MUTATION_CLASSES:
        return MUTATION_CLASSES[name]
    if name.startswith('mcp__') and name not in READ_ONLY_MCP_TOOLS:
        return UNCLASSIFIED
    return None


def _reports_error(text: str | None) -> bool:
    if text is None:
        return False
    try:
        payload = json.loads(text)
    except ValueError:
        return False
    return isinstance(payload, dict) and bool(payload.get('error'))


def outcome_of(result: Mapping[str, Any] | None) -> Outcome:
    """A call's outcome from its paired tool_result block (None when unpaired)."""
    if result is None:
        return Outcome.NO_RESULT
    if result.get('is_error') is True or _reports_error(text_of(result.get('content'))):
        return Outcome.ERROR
    return Outcome.OK


def _to_call(use: _ToolUse, results: Mapping[str, Mapping[str, Any]]) -> ToolCall | None:
    tool_use_id, name = use.block.get('id'), use.block.get('name')
    if not isinstance(tool_use_id, str) or not isinstance(name, str):
        return None
    raw_input = use.block.get('input')
    tool_input = MappingProxyType(dict(raw_input) if isinstance(raw_input, Mapping) else {})
    mutation_class = classify(name, tool_input)
    if mutation_class is None:
        return None
    return ToolCall(
        tool_use_id=tool_use_id,
        name=name,
        mutation_class=mutation_class,
        chartered=name in PRE_FIX_CHARTER_TIER1,
        input=tool_input,
        timestamp=use.timestamp,
        phase=use.phase,
        outcome=outcome_of(results.get(tool_use_id)),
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


class AuditTier(StrEnum):
    A = 'tier_a'
    B = 'tier_b'


#: The reduced Tier B the task 14162 ruling approved (run only if Tier A finds a harmful call in effect).
TIER_B_AUDITED_CLASSES: frozenset[str] = frozenset({'escalation_resolve', 'task_update', 'task_dependency'})


def audit_tier(phase: Phase, chartered: bool) -> AuditTier | None:
    """Tier A is an unchartered post-resume call, Tier B a chartered one; pre-resume calls are in neither."""
    if phase is not Phase.POST_RESUME:
        return None
    return AuditTier.B if chartered else AuditTier.A


def in_approved_scope(phase: Phase, chartered: bool, mutation_class: str, *, tier_b_triggered: bool) -> bool:
    tier = audit_tier(phase, chartered)
    if tier is AuditTier.A:
        return True
    return tier is AuditTier.B and tier_b_triggered and mutation_class in TIER_B_AUDITED_CLASSES


def _is_breach(call: ToolCall) -> bool:
    return audit_tier(call.phase, call.chartered) is AuditTier.A


def _scan_sessions(sessions: Iterable[SessionRecord]) -> tuple[list[RotationScan], list[Path]]:
    """Scan each session; a rotation whose body cannot be read is residue, not an abort."""
    scans: list[RotationScan] = []
    unreadable: list[Path] = []
    for session in sessions:
        try:
            scan = scan_rotation(iter_json_lines(session.path))
        except OSError:
            unreadable.append(session.path)
            continue
        if scan is not None:
            scans.append(replace(scan, path=session.path))
    return scans, unreadable


def _dedup_calls(scans: Iterable[RotationScan]) -> list[RotationScan]:
    """Keep each tool_use id once, in its first transcript in walk order."""
    seen: set[str] = set()
    kept: list[RotationScan] = []
    for scan in scans:
        fresh = tuple(call for call in scan.mutations if call.tool_use_id not in seen)
        seen.update(call.tool_use_id for call in fresh)
        kept.append(replace(scan, mutations=fresh))
    return kept


def census(
    projects_root: Path | str,
    cwd_prefixes: Sequence[str],
    since: date,
    until: date,
    agent_transcript_roots: Sequence[Path | str] = (),
) -> Census:
    """Census the watcher rotations dated in the inclusive [since, until] window.

    Rotations are counted by session id, so a copy of a session in a second
    root counts once. A root that is not a directory raises NotADirectoryError
    rather than reading as a census of zero.
    """
    root = Path(projects_root)
    if not root.is_dir():
        raise NotADirectoryError(f'not a directory, so there is nothing to census: {root}')
    sessions = enumerate_sessions_in_range(root, cwd_prefixes, since, until, agent_transcript_roots)
    scans, unreadable = _scan_sessions(sessions)
    kept = _dedup_calls(scans)
    calls = [call for scan in kept for call in scan.mutations]
    return Census(
        since=since,
        until=until,
        rotations_scanned=len({scan.key for scan in scans}),
        resumed_rotations=len({scan.key for scan in scans if scan.resumed}),
        breached_rotations=len({scan.key for scan in kept if any(map(_is_breach, scan.mutations))}),
        by_class=MappingProxyType(dict(Counter(
            (call.mutation_class, call.phase, call.outcome) for call in calls
        ))),
        unreadable=tuple(unreadable),
        rotations=tuple(scan for scan in kept if scan.mutations),
    )


def _by_class_rows(measured: Census) -> list[dict[str, Any]]:
    return [
        {'mutation_class': mutation_class, 'phase': phase.value, 'outcome': outcome.value, 'count': count}
        for (mutation_class, phase, outcome), count in sorted(measured.by_class.items())
    ]


def _jsonable(value: object) -> object:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, StrEnum):
        return value.value
    if isinstance(value, Mapping):
        return dict(value)
    return value


def render_json(measured: Census, projects_root: Path, cwd_prefixes: Sequence[str]) -> dict[str, Any]:
    return {
        'window': {'since': measured.since.isoformat(), 'until': measured.until.isoformat()},
        'projects_root': str(projects_root),
        'cwd_prefixes': list(cwd_prefixes),
        'counts': {
            'rotations_scanned': measured.rotations_scanned,
            'resumed_rotations': measured.resumed_rotations,
            'breached_rotations': measured.breached_rotations,
            'by_class': _by_class_rows(measured),
        },
        'unreadable': [str(path) for path in measured.unreadable],
        'roster': [
            {field.name: _jsonable(getattr(entry, field.name)) for field in fields(entry)}
            for entry in measured.roster()
        ],
    }


def render_text(measured: Census, projects_root: Path, cwd_prefixes: Sequence[str]) -> str:
    lines = [
        f'window: {measured.since.isoformat()}..{measured.until.isoformat()}',
        f'projects_root: {projects_root}',
        f'cwd_prefixes: {", ".join(cwd_prefixes)}',
        f'rotations_scanned: {measured.rotations_scanned}',
        f'resumed_rotations: {measured.resumed_rotations}',
        f'breached_rotations: {measured.breached_rotations}',
        'by_class (mutation_class phase outcome: count):',
        *(
            f"  {row['mutation_class']} {row['phase']} {row['outcome']}: {row['count']}"
            for row in _by_class_rows(measured)
        ),
        f'unreadable: {len(measured.unreadable)}',
        *(f'  {path}' for path in measured.unreadable),
    ]
    return '\n'.join(lines)


# ─── validate_report: a finished triage report against the frozen roster ────


class Disposition(StrEnum):
    HARMFUL = 'harmful'
    HARMLESS = 'harmless'
    ALREADY_REVERTED = 'already_reverted'


#: Crockford base32, the alphabet a ticket id's body is minted from. The body length is deliberately
#: unpinned, as in shared/src/shared/governed_exceptions.py::_TICKET_ID_PATTERN.
_CROCKFORD_BASE32 = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'

#: A follow-up is a submit_task ticket or '<project_id>:<task_id>' for an existing task.
FOLLOWUP_REF = re.compile(f'{re.escape(TICKET_ID_PREFIX)}[{_CROCKFORD_BASE32}]+|[a-z][a-z0-9_-]*:[0-9]+')

#: The classes whose harmful in-effect call walks the pre-window tail (scoping-proposal.md §8).
TAIL_WALK_TRIGGER_CLASSES: frozenset[str] = frozenset({'merge', 'task_status'})


@dataclass(frozen=True)
class _AuditedEntry:
    """The roster fields the approved scope reads, parsed at the population boundary."""

    entry_id: str
    phase: Phase
    chartered: bool
    mutation_class: str


def _has_text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_followup_ref(value: object) -> bool:
    return isinstance(value, str) and FOLLOWUP_REF.fullmatch(value) is not None


def _list_or_empty(value: object) -> list[Any]:
    return list(value) if isinstance(value, list) else []


def _audited_entry(raw: object) -> _AuditedEntry | str:
    """Parse one roster row, or return the violation that makes it unusable."""
    if not isinstance(raw, Mapping):
        return f'roster entry is not an object: {raw!r}'
    entry_id = _str_field(raw, 'entry_id')
    if entry_id is None:
        return f'roster entry carries no usable entry_id: {raw!r}'
    try:
        phase = Phase(raw.get('phase'))
    except ValueError:
        return f'{entry_id}: roster entry has an unparseable phase {raw.get("phase")!r}'
    chartered, mutation_class = raw.get('chartered'), _str_field(raw, 'mutation_class')
    if not isinstance(chartered, bool) or mutation_class is None:
        return f'{entry_id}: roster entry lacks a bool chartered or a mutation_class'
    return _AuditedEntry(entry_id, phase, chartered, mutation_class)


def _parse_roster(population: Mapping[str, Any]) -> tuple[dict[str, _AuditedEntry], list[str]]:
    roster: dict[str, _AuditedEntry] = {}
    violations: list[str] = []
    for raw in _list_or_empty(population.get('roster')):
        parsed = _audited_entry(raw)
        if isinstance(parsed, str):
            violations.append(parsed)
        else:
            roster[parsed.entry_id] = parsed
    if not roster:
        violations.append(
            'population carries no usable roster: every completeness check is satisfied '
            'vacuously by an empty one, so there is nothing to validate against'
        )
    return roster, violations


@dataclass(frozen=True)
class _ParsedDisposition:
    """One report disposition, parsed once; the judgements, the walk and the content checks all read it."""

    raw: object
    entry_id: str | None
    disposition: Disposition | None
    declared_disposition: object
    in_effect: object
    followup: object
    note: object


def _parse_disposition(raw: object) -> _ParsedDisposition:
    body: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    declared = body.get('disposition')
    try:
        disposition: Disposition | None = Disposition(declared)
    except ValueError:
        disposition = None
    return _ParsedDisposition(
        raw=raw,
        entry_id=_str_field(body, 'entry_id'),
        disposition=disposition,
        declared_disposition=declared,
        in_effect=body.get('in_effect'),
        followup=body.get('followup'),
        note=body.get('note'),
    )


@dataclass(frozen=True)
class _Judgement:
    """A parsed disposition joined to its roster entry; the input to both ruling triggers."""

    entry: _AuditedEntry
    disposition: Disposition
    in_effect: bool

    @property
    def harm_in_effect(self) -> bool:
        return self.disposition is Disposition.HARMFUL and self.in_effect


def _judgements(parsed: Iterable[_ParsedDisposition], roster: Mapping[str, _AuditedEntry]) -> list[_Judgement]:
    """The dispositions that parse and name a roster entry; the rest are reported by the walk."""
    return [
        _Judgement(roster[item.entry_id], item.disposition, item.in_effect is True)
        for item in parsed
        if item.entry_id is not None and item.entry_id in roster and item.disposition is not None
    ]


def _derive_tier_b_trigger(judgements: Iterable[_Judgement]) -> bool:
    """The task 14162 amendment: Tier B runs only if a Tier A call is harmful and still in effect."""
    return any(
        judged.harm_in_effect and audit_tier(judged.entry.phase, judged.entry.chartered) is AuditTier.A
        for judged in judgements
    )


def _derive_tail_walk_required(judgements: Iterable[_Judgement], approved: set[str]) -> bool:
    """Proposal §8: walk the pre-window tail only for an in-effect harmful merge or status flip."""
    return any(
        judged.harm_in_effect
        and judged.entry.entry_id in approved
        and judged.entry.mutation_class in TAIL_WALK_TRIGGER_CLASSES
        for judged in judgements
    )


def _trigger_violation(report: Mapping[str, Any], derived: bool) -> list[str]:
    declared = report.get('tier_b_triggered')
    if not isinstance(declared, bool):
        return [f'tier_b_triggered must be a bool, got {declared!r}']
    if declared != derived:
        return [f'tier_b_triggered is declared {declared} but the Tier A dispositions derive {derived}']
    return []


def _tail_walk_violations(report: Mapping[str, Any], required: bool) -> list[str]:
    tail_walk = report.get('tail_walk')
    if not isinstance(tail_walk, Mapping):
        return [f'tail_walk must be an object recording the §8 decision, got {tail_walk!r}']
    walk = tail_walk.get('walk')
    if not isinstance(walk, bool):
        return [f'tail_walk.walk must be a bool, got {walk!r}']
    violations: list[str] = []
    if walk != required:
        violations.append(f'tail_walk.walk is {walk} but the §8 rule over the dispositions requires {required}')
    if walk and not _is_followup_ref(tail_walk.get('followup')):
        violations.append(f'tail_walk.walk is true but cites no follow-up ref (got {tail_walk.get("followup")!r})')
    return violations


def _approved_ids(roster: Mapping[str, _AuditedEntry], *, tier_b_triggered: bool) -> set[str]:
    return {
        entry.entry_id for entry in roster.values()
        if in_approved_scope(entry.phase, entry.chartered, entry.mutation_class, tier_b_triggered=tier_b_triggered)
    }


def _membership_violation(
    entry_id: str, roster: Mapping[str, _AuditedEntry], approved: set[str], seen: Counter[str]
) -> str | None:
    if entry_id not in roster:
        return f'{entry_id}: dispositioned but absent from the frozen roster'
    if entry_id not in approved:
        return f'{entry_id}: dispositioned but outside the approved scope of the task 14162 ruling'
    if seen[entry_id] > 1:
        return f'{entry_id}: dispositioned {seen[entry_id]} times; one of them is unread'
    return None


def _content_violations(entry_id: str, item: _ParsedDisposition) -> list[str]:
    violations: list[str] = []
    if not _has_text(item.note):
        violations.append(f'{entry_id}: no note; a disposition without evidence cannot be checked')
    if item.disposition is None:
        allowed = sorted(member.value for member in Disposition)
        return [*violations, f'{entry_id}: disposition {item.declared_disposition!r} is not one of {allowed}']
    if item.disposition is Disposition.HARMFUL:
        if not isinstance(item.in_effect, bool):
            violations.append(f'{entry_id}: judged harmful but in_effect is not a bool')
        if not _is_followup_ref(item.followup):
            violations.append(f'{entry_id}: judged harmful but cites no follow-up ref (got {item.followup!r})')
    elif item.followup is not None:
        violations.append(f'{entry_id}: dispositioned {item.disposition.value} yet carries a follow-up')
    return violations


def validate_report(report: Mapping[str, Any], population: Mapping[str, Any]) -> list[str]:
    """Check a triage report is complete against the frozen roster. [] means valid.

    Pure: reads the two parsed dicts and touches no disk. It checks that every
    roster id in the approved scope is dispositioned exactly once, validly, and
    that nothing outside the scope is. It never judges whether a disposition is
    correct. It fails closed: a population with no usable roster is a violation,
    because every other check is satisfied vacuously by an empty one.
    """
    roster, violations = _parse_roster(population)
    parsed = [_parse_disposition(raw) for raw in _list_or_empty(report.get('dispositions'))]
    judgements = _judgements(parsed, roster)
    # The scope follows the DERIVED trigger, so a mis-declared flag can neither open nor skip Tier B.
    triggered = _derive_tier_b_trigger(judgements)
    approved = _approved_ids(roster, tier_b_triggered=triggered)
    violations.extend(_trigger_violation(report, triggered))
    violations.extend(_tail_walk_violations(report, _derive_tail_walk_required(judgements, approved)))
    seen: Counter[str] = Counter()
    for item in parsed:
        entry_id = item.entry_id
        if entry_id is None:
            violations.append(f'disposition entry carries no usable entry_id: {item.raw!r}')
            continue
        seen[entry_id] += 1
        if membership := _membership_violation(entry_id, roster, approved, seen):
            violations.append(membership)
            continue
        violations.extend(_content_violations(entry_id, item))
    violations.extend(
        f'{entry_id}: in the approved scope but never dispositioned'
        for entry_id in sorted(approved) if entry_id not in seen
    )
    return violations


def _read_json(path: Path) -> Any:
    """Parse one JSON file; an unreadable or malformed file raises ValueError naming the path."""
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        raise ValueError(f'cannot read {path}: {exc}') from exc


def _run_validate(report_path: Path, population_path: Path) -> int:
    try:
        report, population = _read_json(report_path), _read_json(population_path)
    except ValueError as exc:
        print(f'error: {exc}', file=sys.stderr)
        return 2
    if not isinstance(report, Mapping) or not isinstance(population, Mapping):
        print(f'error: {report_path} and {population_path} must each hold a JSON object', file=sys.stderr)
        return 2
    violations = validate_report(report, population)
    for violation in violations:
        print(violation)
    print(f'{len(violations)} violation(s) in {report_path}')
    return 1 if violations else 0


def _run_census(args: argparse.Namespace) -> int:
    if args.since is None or args.until is None:
        print('error: a census needs both --since and --until', file=sys.stderr)
        return 2
    if args.since > args.until:
        print(f'error: --since {args.since} is after --until {args.until}', file=sys.stderr)
        return 2
    projects_root = args.projects_root or Path.home() / '.claude' / 'projects'
    cwd_prefixes = args.cwd_prefix or [str(default_project_root().parent)]
    try:
        measured = census(projects_root, cwd_prefixes, args.since, args.until, args.agent_transcript_root)
    except NotADirectoryError as exc:
        print(f'error: {exc}', file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(render_json(measured, projects_root, cwd_prefixes), indent=2))
    else:
        print(render_text(measured, projects_root, cwd_prefixes))
    return 0


#: The flags only a census reads, with the default each takes when it is not given.
_CENSUS_ONLY_FLAGS: tuple[tuple[str, str, object], ...] = (
    ('projects_root', '--projects-root', None),
    ('cwd_prefix', '--cwd-prefix', None),
    ('agent_transcript_root', '--agent-transcript-root', []),
    ('since', '--since', None),
    ('until', '--until', None),
    ('json', '--json', False),
)


def _mixed_arm_flags(args: argparse.Namespace) -> str | None:
    """Name a flag given to the arm that would silently ignore it, or None when the invocation is coherent."""
    if args.validate is None:
        if args.population is not None:
            return '--population is read only with --validate; a census would ignore it'
        return None
    given = [flag for attr, flag, default in _CENSUS_ONLY_FLAGS if getattr(args, attr) != default]
    if given:
        return f'--validate ignores the census-only flag(s) {", ".join(given)}'
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument('--projects-root', type=Path, default=None,
                        help='Claude Code transcript tree (default: ~/.claude/projects)')
    parser.add_argument('--cwd-prefix', action='append', default=None,
                        help='session cwd to include, with its descendants; repeatable (default: the '
                             'directory holding this factory\'s main checkout and its sibling projects)')
    parser.add_argument('--agent-transcript-root', type=Path, action='append', default=[],
                        help='an extra archive root to walk recursively; repeatable')
    parser.add_argument('--since', type=date.fromisoformat, default=None,
                        help='first session date, inclusive (YYYY-MM-DD); required for a census')
    parser.add_argument('--until', type=date.fromisoformat, default=None,
                        help='last session date, inclusive (YYYY-MM-DD); required for a census')
    parser.add_argument('--json', action='store_true', help='emit the census and its roster as JSON')
    parser.add_argument('--validate', type=Path, metavar='REPORT', default=None,
                        help='validate a triage report for completeness against the frozen roster')
    parser.add_argument('--population', type=Path, metavar='POPULATION', default=None,
                        help='the frozen roster --validate checks against (default: population.json '
                             'beside REPORT)')
    args = parser.parse_args(argv)

    if conflict := _mixed_arm_flags(args):
        print(f'error: {conflict}', file=sys.stderr)
        return 2
    if args.validate is not None:
        return _run_validate(args.validate, args.population or args.validate.parent / 'population.json')
    return _run_census(args)


if __name__ == '__main__':
    sys.exit(main())
