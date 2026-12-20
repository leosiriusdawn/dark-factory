"""The owner-only rule for a SQLite file that may hold note text, and every sibling SQLite keeps beside it.

Shared by ``services/triage_store.py::TriageStore`` and the audit ledger
(``maintenance/triage_audit_ledger.py``), so the one policy has one home.
"""

from __future__ import annotations

import os
import stat
from enum import StrEnum
from pathlib import Path

#: The files SQLite keeps beside the database; each can hold the same content.
SIBLING_SUFFIXES = ('-wal', '-shm', '-journal')


class PrivateFileFault(StrEnum):
    #: The file or a sibling is readable or writable by someone else, or is not ours.
    PERMISSIONS = 'permissions'
    #: The filesystem refused for another reason.
    STORAGE = 'storage'


class PrivateFileRefused(RuntimeError):
    """*path* cannot be held owner-only. The message names the fault and the cause's class only."""

    def __init__(self, kind: PrivateFileFault, cause: BaseException | None = None) -> None:
        self.kind = kind
        detail = '' if cause is None else f' ({type(cause).__name__})'
        super().__init__(f'private file: {kind.value}{detail}')


def owner_only(info: os.stat_result) -> bool:
    """Whether *info* is a regular file of ours that no group or other user can read or write."""
    return stat.S_ISREG(info.st_mode) and not info.st_mode & 0o077 and info.st_uid == os.geteuid()


def prepare_private_file(path: Path) -> None:
    """Create *path* owner-only, or refuse an existing one that is not, or a sibling beside it that is not.

    Blocking filesystem work: async callers reach it through ``asyncio.to_thread``.
    An existing file is never re-permissioned, so a copied or tampered file is
    surfaced rather than adopted. SQLite reuses an existing ``-wal``, ``-shm``
    or ``-journal`` as it finds it, so each one present is held to the same
    rule as the database.
    """
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        except FileExistsError:
            if not owner_only(os.lstat(path)):
                raise PrivateFileRefused(PrivateFileFault.PERMISSIONS) from None
        else:
            os.close(fd)
        for suffix in SIBLING_SUFFIXES:
            try:
                sibling = os.lstat(path.with_name(path.name + suffix))
            except FileNotFoundError:
                continue
            if not owner_only(sibling):
                raise PrivateFileRefused(PrivateFileFault.PERMISSIONS)
    except PermissionError as exc:
        raise PrivateFileRefused(PrivateFileFault.PERMISSIONS, exc) from exc
    except OSError as exc:
        raise PrivateFileRefused(PrivateFileFault.STORAGE, exc) from exc
