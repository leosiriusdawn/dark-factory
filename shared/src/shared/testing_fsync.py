"""A spy on ``os.fsync`` for the suites that assert what a durability selection fsyncs (task 13893).

:func:`shared.durability.durable_fsync` fsyncs unless a test session selects
SCRATCH. The shared, orchestrator and escalation suites each assert that, so
they share this one spy rather than keeping a copy each. It lives in the
shipped ``shared`` package for the same reason as :mod:`shared.testing_sockets`:
no suite's tests directory is importable from another's rootdir. Stdlib only.
"""

from __future__ import annotations

import os
import stat
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pytest

__all__ = [
    'FsyncRecorder',
    'record_fsyncs',
]


@dataclass
class FsyncRecorder:
    """Each fd handed to ``os.fsync`` while the spy is installed, in call order, and its kind: 'file' or 'dir'."""

    fds: list[int] = field(default_factory=list)
    kinds: list[str] = field(default_factory=list)


def record_fsyncs(monkeypatch: pytest.MonkeyPatch) -> FsyncRecorder:
    """Spy on ``os.fsync`` until *monkeypatch* undoes it; every call is recorded, then made for real."""
    recorder = FsyncRecorder()
    real_fsync = os.fsync

    def spy(fd: int) -> None:
        kind = 'dir' if stat.S_ISDIR(os.fstat(fd).st_mode) else 'file'
        recorder.fds.append(fd)
        recorder.kinds.append(kind)
        real_fsync(fd)

    monkeypatch.setattr(os, 'fsync', spy)
    return recorder
