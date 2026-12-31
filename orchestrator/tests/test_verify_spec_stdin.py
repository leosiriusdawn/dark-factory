"""How a verify spec crosses ssh: as the first line of the verify ssh's stdin (task 15705)."""

from __future__ import annotations

import contextlib
import os
import threading
from collections.abc import Iterator

import pytest

from orchestrator.verify_cancel import HEARTBEAT_TOKEN
from orchestrator.verify_spec_stdin import SpecNotReceived, read_spec_line, spec_line

#: Long enough that only a hung read reaches it.
_NEVER_REACHED_SECS = 60.0


@pytest.fixture
def pipe() -> Iterator[tuple[int, int]]:
    read_fd, write_fd = os.pipe()
    yield read_fd, write_fd
    for fd in (read_fd, write_fd):
        with contextlib.suppress(OSError):
            os.close(fd)


def _write_all(fd: int, data: bytes) -> None:
    while data:
        data = data[os.write(fd, data):]


@pytest.mark.parametrize('text', [
    pytest.param('{"paths": "' + 'x' * 250_000 + '"}', id='larger than a pipe and an argv word'),
    pytest.param('{"path": "tests/tést_ünïcode.py"}', id='non-ascii'),
    pytest.param('{"path": "tests/caf\udce9.py"}', id='a file name that is not utf-8'),
])
def test_the_reader_returns_the_text_the_line_was_made_from(pipe, text):
    read_fd, write_fd = pipe
    writer = threading.Thread(target=_write_all, args=(write_fd, spec_line(text)), daemon=True)
    writer.start()

    # The write end is still open, as it is while the dispatcher goes on beating.
    assert read_spec_line(read_fd, timeout=_NEVER_REACHED_SECS) == text

    writer.join(_NEVER_REACHED_SECS)
    assert not writer.is_alive()


def test_beats_that_arrive_with_the_line_are_not_part_of_it(pipe):
    read_fd, write_fd = pipe
    os.write(write_fd, spec_line('{"a": 1}') + HEARTBEAT_TOKEN * 3)

    assert read_spec_line(read_fd, timeout=_NEVER_REACHED_SECS) == '{"a": 1}'


def test_a_beat_after_the_line_is_left_for_the_watchdog(pipe):
    read_fd, write_fd = pipe
    os.write(write_fd, spec_line('{"a": 1}'))
    read_spec_line(read_fd, timeout=_NEVER_REACHED_SECS)

    os.write(write_fd, HEARTBEAT_TOKEN)

    assert os.read(read_fd, 10) == HEARTBEAT_TOKEN


def test_stdin_closed_before_the_newline_is_refused_with_what_arrived(pipe):
    read_fd, write_fd = pipe
    os.write(write_fd, b'{"half":')
    os.close(write_fd)

    with pytest.raises(SpecNotReceived, match=r'\b8 bytes\b'):
        read_spec_line(read_fd, timeout=_NEVER_REACHED_SECS)


@pytest.mark.timing(reason='the read timeout is the behaviour under test, on a scripted select')
def test_a_silent_stdin_is_refused_naming_the_timeout(pipe):
    read_fd, _ = pipe
    waits: list[float] = []

    def never_ready(_read, _write, _error, timeout):
        waits.append(timeout)
        return [], [], []

    with pytest.raises(SpecNotReceived, match=r'12\.5'):
        read_spec_line(read_fd, timeout=12.5, select_fn=never_ready)

    assert waits == [12.5]


@pytest.mark.timing(reason='the read timeout is the behaviour under test, on a scripted select')
def test_the_timeout_bounds_each_read_and_not_the_whole_line():
    """A slow link that keeps delivering is never refused, however many reads the line takes."""
    chunks = [bytes([byte]) for byte in spec_line('{"slow": true}')]
    arriving = iter(chunks)
    waits: list[float] = []

    def always_ready(read, _write, _error, timeout):
        waits.append(timeout)
        return read, [], []

    text = read_spec_line(7, timeout=1.0, select_fn=always_ready, read_fn=lambda _fd, _size: next(arriving))

    assert text == '{"slow": true}'
    assert waits == [1.0] * len(chunks)


def test_a_text_holding_a_newline_is_no_line():
    with pytest.raises(ValueError, match='newline'):
        spec_line('{"a":\n1}')
