"""Take what one finished attempt left in its workspace into a directory of verified copies.

The agent could write everything read here, so nothing in it is trusted: only
regular files that really lie inside the workspace are copied, within the
transport's limits, and each secret this process knows is replaced in the
workspace's own file before it is copied. Whatever cannot be taken costs its
kind of output an ``Omission`` that names it, never the capture.

Synchronous and blocking; a coroutine calls it on a worker thread. The attempt's
processes must be gone, or its files could change while they are read.
"""

from __future__ import annotations

import contextlib
import functools
import hashlib
import json
import os
import shutil
import stat
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Final

from shared.durability import durable_fsync
from shared.secret_env import secret_env_values
from shared.secret_redaction import Needle, RedactionError, redact_in_place, redaction_needles
from shared.transcript import transcript_path

from orchestrator.agent_protocol import Omission, OutputEntry, OutputKind, TransportPolicy, pins_of
from orchestrator.agent_transcripts import subagent_output, transcript_output
from orchestrator.agent_workspace import AgentWorkspace, WorkspaceRefused
from orchestrator.artifacts import MARKUP_OUTBOX

__all__ = ['CapturedOutputs', 'capture_outputs']

_COPY_BYTES: Final = 2**20
_MOST_PROBLEMS_TOLD: Final = 20


@dataclass(frozen=True)
class CapturedOutputs:
    """The copies made, and an account of every kind of output the attempt's profile returns."""

    entries: tuple[OutputEntry, ...]
    covered: tuple[OutputKind, ...]
    omissions: tuple[Omission, ...]
    head_sha: str
    """HEAD of the checkout; the dispatched tip if the checkout was too broken to say, which costs the verdict."""


class _Unusable(Exception):
    """One file, or a whole kind of output, cannot be taken; the message says which and why."""


@dataclass(frozen=True)
class _Candidate:
    """A file to take: where it is, what to call the copy, and the granted directory it must really be in."""

    source: Path
    name: str
    root: Path
    check: Callable[[Path], None] = lambda _copy: None
    """Raises ``_Unusable`` for a copy that must not be kept after all."""


@dataclass(frozen=True)
class _Checkout:
    """What the finished attempt did to the commit it was given."""

    head_sha: str
    objection: str | None
    """Why a verdict is not about the dispatched revision, or None if it is."""


def capture_outputs(
    workspace: AgentWorkspace, into: Path, *, policy: TransportPolicy, secrets: Mapping[str, str],
) -> CapturedOutputs:
    """Copy every kind of output *workspace*'s profile returns under *into*, which is emptied first.

    *secrets* are the values, by variable name, that no copy may hold, beside
    those of this process's own environment.
    """
    if into.exists():
        shutil.rmtree(into)
    into.mkdir(mode=0o700, parents=True)
    checkout = _examined(workspace)
    copier = _Copier(into, policy, redaction_needles({**secret_env_values(os.environ), **secrets}))
    entries: list[OutputEntry] = []
    omissions: list[Omission] = []
    for kind in _SOURCES:
        if kind not in workspace.profile.outputs:
            continue
        taken, problems = copier.take(kind, _SOURCES[kind](workspace, checkout))
        entries += taken
        if problems:
            omissions.append(Omission(kind=kind, reason=_summed_up(problems)))
    omitted = {omission.kind for omission in omissions}
    return CapturedOutputs(
        entries=tuple(entries), covered=tuple(sorted(workspace.profile.outputs - omitted)),
        omissions=tuple(omissions), head_sha=checkout.head_sha,
    )


def _examined(workspace: AgentWorkspace) -> _Checkout:
    tip = pins_of(workspace.spec).tip_sha
    try:
        head, changed = workspace.head_sha(), workspace.source_changes()
    except WorkspaceRefused as broken:
        return _Checkout(tip, f'the checkout can no longer be read: {broken}')
    if head != tip:
        return _Checkout(head, f'HEAD is {head}, not the dispatched {tip}')
    return _Checkout(head, f'the attempt changed tracked files: {", ".join(changed)}' if changed else None)


# --- Where each kind of output is ---


def _verdict(workspace: AgentWorkspace, checkout: _Checkout) -> Iterator[_Candidate]:
    role = workspace.profile.role.name
    source = workspace.artifacts.artifact_path(f'verdicts/{role}.json')
    if checkout.objection is not None:
        raise _Unusable(checkout.objection)
    if not os.path.lexists(source):
        raise _Unusable(f'{role} submitted no verdict')
    yield _Candidate(
        source, f'verdict/{role}.json', workspace.artifacts.task_root,
        check=functools.partial(_require_envelope_for, role),
    )


def _require_envelope_for(role: str, verdict: Path) -> None:
    try:
        envelope = json.loads(verdict.read_bytes())
    except (ValueError, RecursionError) as unreadable:
        raise _Unusable(f'the envelope is not JSON: {type(unreadable).__name__}') from None
    named = envelope.get('role') if isinstance(envelope, dict) else None
    if named != role:
        raise _Unusable(f'the envelope is for role {named!r}, not {role}')


def _transcript(workspace: AgentWorkspace, _checkout: _Checkout) -> Iterator[_Candidate]:
    session_id = str(workspace.spec.launch.session_id)
    transcript = transcript_path(workspace.config_dir, session_id)
    if transcript is None:
        raise _Unusable(f'session {session_id} left no transcript')
    yield _Candidate(transcript, transcript_output(session_id), workspace.worktree)
    for subagent in _jsonl_under(transcript.with_suffix('') / 'subagents'):
        yield _Candidate(subagent, subagent_output(session_id, subagent.name), workspace.worktree)


def _markup_outbox(workspace: AgentWorkspace, _checkout: _Checkout) -> Iterator[_Candidate]:
    outbox = workspace.artifacts.artifact_path(MARKUP_OUTBOX)
    for entry in _files_under(outbox):
        yield _Candidate(entry, f'markup_outbox/{entry.relative_to(outbox)}', workspace.artifacts.task_root)


def _pytest_record(workspace: AgentWorkspace, _checkout: _Checkout) -> Iterator[_Candidate]:
    for record_dir in workspace.record_dirs():
        for record in _jsonl_under(record_dir):
            yield _Candidate(record, f'pytest_record/{record_dir.name}/{record.name}', workspace.worktree)


#: In the order the limit on all files together is spent.
_SOURCES: Final[Mapping[OutputKind, Callable[[AgentWorkspace, _Checkout], Iterator[_Candidate]]]] = MappingProxyType({
    OutputKind.VERDICT: _verdict,
    OutputKind.TRANSCRIPT: _transcript,
    OutputKind.MARKUP_OUTBOX: _markup_outbox,
    OutputKind.PYTEST_RECORD: _pytest_record,
})


def _files_under(directory: Path) -> Iterator[Path]:
    """Everything under *directory* that is not a real directory, links to directories included, in name order."""
    if directory.is_symlink():
        yield directory
        return
    for parent, directories, files in os.walk(directory):
        directories.sort()
        links = [name for name in directories if os.path.islink(os.path.join(parent, name))]
        yield from (Path(parent, name) for name in sorted([*links, *files]))


def _jsonl_under(directory: Path) -> Iterator[Path]:
    """The JSONL files under *directory*, and every link, whatever it is called: it may hide one."""
    return (path for path in _files_under(directory) if path.suffix == '.jsonl' or path.is_symlink())


# --- The one copier ---


class _Copier:
    """Copies candidates of any kind into one directory, within one attempt's limits."""

    def __init__(self, into: Path, policy: TransportPolicy, needles: Sequence[Needle]) -> None:
        self._into = into
        self._policy = policy
        self._needles = needles
        self._left = policy.max_artifact_bytes

    def take(self, kind: OutputKind, candidates: Iterator[_Candidate]) -> tuple[list[OutputEntry], list[str]]:
        """The entries of the *candidates* that could be copied, and what was wrong with the others."""
        taken: list[OutputEntry] = []
        problems: list[str] = []
        try:
            for candidate in candidates:
                try:
                    taken.append(self._copy(kind, candidate))
                except (_Unusable, OSError, RedactionError, UnicodeError) as problem:
                    problems.append(f'{candidate.name}: {_told(problem)}')
        except (_Unusable, OSError) as problem:
            problems.append(_told(problem))
        return taken, problems

    def _copy(self, kind: OutputKind, candidate: _Candidate) -> OutputEntry:
        candidate.name.encode()
        with _opened(candidate) as file:
            self._require_room(os.fstat(file).st_size)
        redact_in_place(candidate.source, self._needles).raise_if_refused(candidate.source)
        target = self._into / candidate.name
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        digest, size = hashlib.sha256(), 0
        with _opened(candidate) as source:
            mode = stat.S_IMODE(os.fstat(source).st_mode) & 0o777
            with target.open('xb') as copy:
                while data := os.read(source, _COPY_BYTES):
                    copy.write(data)
                    digest.update(data)
                    size += len(data)
                copy.flush()
                os.fchmod(copy.fileno(), mode)
                durable_fsync(copy.fileno())
        try:
            candidate.check(target)
        except _Unusable:
            target.unlink()
            raise
        self._left -= size
        return OutputEntry(kind=kind, path=candidate.name, size=size, sha256=digest.hexdigest(), mode=mode)

    def _require_room(self, size: int) -> None:
        if size > self._policy.max_file_bytes:
            raise _Unusable(f'{size} bytes, over the limit of {self._policy.max_file_bytes} for one file')
        if size > self._left:
            raise _Unusable(f'{size} bytes, but only {self._left} are left of the limit for all files')


def _told(problem: Exception) -> str:
    return str(problem) if isinstance(problem, _Unusable) else f'{type(problem).__name__}: {problem}'


def _summed_up(problems: Sequence[str]) -> str:
    """*problems* as one reason: bounded, and in text the wire can carry whatever the agent called its files."""
    told, untold = problems[:_MOST_PROBLEMS_TOLD], problems[_MOST_PROBLEMS_TOLD:]
    reason = '; '.join([*told, *([f'and {len(untold)} more'] if untold else [])])
    return reason.encode('utf-8', 'replace').decode()


@contextlib.contextmanager
def _opened(candidate: _Candidate) -> Iterator[int]:
    """A descriptor on *candidate*, only if it is a regular file inside its root and no link leads to it."""
    if not candidate.source.parent.resolve().is_relative_to(candidate.root.resolve()):
        raise _Unusable('its directory leads out of the workspace')
    fd = os.open(candidate.source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise _Unusable('not a regular file')
        yield fd
    finally:
        os.close(fd)
