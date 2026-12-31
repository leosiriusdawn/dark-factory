"""How a verify spec crosses ssh: as the first line of the verify ssh's stdin, ahead of the heartbeats.

An argv word cannot carry it: Linux refuses one of 128 KiB or more, and a spec has no
such bound (task 15705).
"""

from __future__ import annotations

import os
import select

#: The ``--spec`` value meaning "the first line of stdin".
SPEC_ON_STDIN = '-'

_READ_BYTES = 65_536


class SpecNotReceived(ValueError):
    """Stdin ended, or fell silent, before a whole spec line arrived."""


def spec_line(spec_json: str) -> bytes:
    """*spec_json* as the line :func:`read_spec_line` reads back; ValueError when it holds a newline."""
    if '\n' in spec_json:
        raise ValueError('a spec sent on stdin is one line, and this one holds a newline')
    return spec_json.encode('utf-8', 'surrogateescape') + b'\n'


def read_spec_line(read_fd: int = 0, *, timeout: float, select_fn=select.select, read_fn=os.read) -> str:
    """The first line of *read_fd*, waiting at most *timeout* seconds for each read.

    Reads the raw descriptor, because a buffered reader would swallow later heartbeats.
    Bytes that arrive with the newline are heartbeats, and are dropped: the watchdog that
    owns the descriptor next only needs the ones still to come.
    """
    chunks: list[bytes] = []
    while True:
        ready, _, _ = select_fn([read_fd], [], [], timeout)
        if not ready:
            raise SpecNotReceived(f'stdin was silent for {timeout}s after {_size(chunks)} bytes of the spec line')
        chunk = read_fn(read_fd, _READ_BYTES)
        if not chunk:
            raise SpecNotReceived(f'stdin closed after {_size(chunks)} bytes of the spec line')
        line_end, newline, _ = chunk.partition(b'\n')
        chunks.append(line_end)
        if newline:
            return b''.join(chunks).decode('utf-8', 'surrogateescape')


def _size(chunks: list[bytes]) -> int:
    return sum(len(chunk) for chunk in chunks)
