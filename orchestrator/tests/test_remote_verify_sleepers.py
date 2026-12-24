"""The remote verify sleepers are visible to pgrep -f by the time they are returned."""

import subprocess
import uuid
from pathlib import Path

import pytest
from _remote_verify_sleepers import stop, verify_sleeper

pytestmark = [
    pytest.mark.medium,
    pytest.mark.skipif(
        not Path('/proc/self/cmdline').exists(), reason='the published argv is read from /proc'
    ),
]


def test_a_verify_sleeper_has_published_its_argv_when_it_is_returned():
    children: list[subprocess.Popen] = []
    try:
        for iteration in range(30):
            rid = uuid.uuid4().hex
            child = verify_sleeper('verify-merge', rid)
            children.append(child)
            raw = Path(f'/proc/{child.pid}/cmdline').read_bytes()
            words = raw.split(b'\0')

            assert (b'--request-id', rid.encode()) in zip(words, words[1:], strict=False), (
                f'iteration {iteration}: pid {child.pid} cmdline read {raw[:200]!r}'
            )
    finally:
        stop(*children)
