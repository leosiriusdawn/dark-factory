"""The transcripts of a remote attempt's session: what they are called on the wire, and where they belong here.

The worker names them with ``transcript_output`` and ``subagent_output``.
``restore_transcripts`` puts them where a session that ran on this machine
would have left them, so the readers and the archive need no second place to
look.
"""

from __future__ import annotations

import os
import shutil
import stat
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final

from shared.session.records import encode_cwd
from shared.transcript import transcript_path
from shared.transcript_archive import STAGING_SUFFIX, archive_task_transcripts

from orchestrator.agent_collection import CollectedAttempt, CollectedFile, ResultRefused
from orchestrator.agent_protocol import OutputKind

__all__ = ['RestoredTranscript', 'restore_transcripts', 'subagent_output', 'transcript_output']

_SUFFIX: Final = '.jsonl'


def transcript_output(session_id: str) -> str:
    """The output path of the transcript of *session_id* itself."""
    return f'transcript/{session_id}{_SUFFIX}'


def subagent_output(session_id: str, file_name: str) -> str:
    """The output path of the transcript *file_name* of one of its subagents."""
    return f'transcript/{session_id}/subagents/{file_name}'


@dataclass(frozen=True)
class RestoredTranscript:
    path: Path | None
    """The session's transcript on this machine.

    None if the worker could not capture it, or if there was no place for it
    here (see ``restore_transcripts``).
    """
    missing: str | None
    """What the worker could not capture of the session's transcripts, and why."""


def restore_transcripts(
    collected: CollectedAttempt, *, config_dir: Path | None, cwd: Path, archive_root: Path | None,
) -> RestoredTranscript:
    """Put the session of *collected* under *config_dir*, as if it had run in *cwd*, and archive it for its task.

    *config_dir* is None when the task's own is gone; then only the archive
    gains the session, by way of the directory of the stored result.
    *archive_root* is None while archival is off; then nothing is archived.
    With both None nothing is written.

    Synchronous and blocking. A transcript of the session that is already there
    is kept, because a session's transcript only grows. The session's own
    transcript is placed last, so one that is there means the restore was
    complete. ``ResultRefused`` for a transcript of anything but this session,
    before anything is written.
    """
    omission = collected.omission(OutputKind.TRANSCRIPT)
    missing = None if omission is None else omission.reason
    session_id = str(collected.session_id)
    own, subagents = _by_name(collected, session_id)
    if own is None:
        return RestoredTranscript(path=None, missing=missing or f'the worker sent no transcript of {session_id}')
    if config_dir is None:
        if archive_root is None:
            return RestoredTranscript(path=None, missing=missing)
        config_dir = collected.directory / 'sessions'
    if (live := transcript_path(config_dir, session_id)) is None:
        directory = config_dir / 'projects' / encode_cwd(str(cwd))
        for name, subagent in subagents.items():
            _place(subagent, directory / session_id / 'subagents' / name)
        live = directory / f'{session_id}{_SUFFIX}'
        _place(own, live)
    if archive_root is not None:
        archive_task_transcripts(config_dir, collected.identity.task_id, session_id, archive_root=archive_root)
    return RestoredTranscript(path=live, missing=missing)


def _by_name(collected: CollectedAttempt, session_id: str) -> tuple[CollectedFile | None, dict[str, CollectedFile]]:
    """The session's own transcript, and those of its subagents by their file names."""
    own: CollectedFile | None = None
    subagents: dict[str, CollectedFile] = {}
    for file in collected.files(OutputKind.TRANSCRIPT):
        name = PurePosixPath(file.entry.path)
        if file.entry.path == transcript_output(session_id):
            own = file
        elif name.suffix == _SUFFIX and file.entry.path == subagent_output(session_id, name.name):
            subagents[name.name] = file
        else:
            raise ResultRefused(f'{file.entry.path} is not a transcript of session {session_id}')
    return own, subagents


def _place(file: CollectedFile, target: Path) -> None:
    """Copy *file* to *target*, whole or not at all, with the mode it had on the worker but never unreadable here."""
    target.parent.mkdir(parents=True, exist_ok=True)
    staging = target.with_name(target.name + STAGING_SUFFIX)
    try:
        shutil.copyfile(file.path, staging)
        staging.chmod(file.entry.mode | stat.S_IRUSR | stat.S_IWUSR)
        os.replace(staging, target)
    except BaseException:
        staging.unlink(missing_ok=True)
        raise
