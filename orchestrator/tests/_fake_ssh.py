"""A stand-in for ssh, first on PATH, for tests of what this workstation sends to a host.

It parses its command line as the client does and runs the remote command on
this machine, in a bare "host" environment, so git's own ssh transport and the
word quoting are real. A test can also have it answer in the host's place. No
host is contacted.
"""

from __future__ import annotations

import os
import shlex
from dataclasses import dataclass
from pathlib import Path

import pytest

__all__ = ['CONNECT_REFUSED', 'FakeSsh', 'executable', 'install_fake_ssh']

CONNECT_REFUSED = 'ssh: connect to host box port 22: Connection refused'

# One record per call, its words NUL-separated.  A line of refusals,
# "<rc> <message>", answers one call in the host's place.
_FAKE_SSH = r'''#!/usr/bin/env bash
set -eu
scene=@@SCENE@@
printf '%s\0' "$@" >> "$scene/ssh.log"
printf '\036' >> "$scene/ssh.log"
while [[ ${1:-} == -* ]]; do
	[[ $1 == -o ]] && shift
	shift
done
shift
if [[ -s $scene/refusals ]]; then
	read -r rc message < "$scene/refusals"
	sed -i 1d "$scene/refusals"
	echo "$message" >&2
	exit "$rc"
fi
cd "$scene/home"
exec env -i HOME="$scene/home" PATH="$scene/sysbin:/usr/local/bin:/usr/bin:/bin" bash -c "$*"
'''


@dataclass(frozen=True)
class FakeSsh:
    """What the installed ssh was asked, and what it answers; the host's own tools are in ``sysbin``."""

    root: Path

    @property
    def sysbin(self) -> Path:
        return self.root / 'sysbin'

    def refuse(self, *replies: tuple[int, str]) -> None:
        """Answer the next ssh calls with these exit statuses and stderr lines."""
        (self.root / 'refusals').write_text(''.join(f'{rc} {message}\n' for rc, message in replies))

    def calls(self) -> list[list[str]]:
        log = self.root / 'ssh.log'
        if not log.exists():
            return []
        return [call.split('\0')[:-1] for call in log.read_text().split('\036')[:-1]]


def executable(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)


def install_fake_ssh(root: Path, monkeypatch: pytest.MonkeyPatch) -> FakeSsh:
    """Put a fake ssh with its state under *root* first on PATH, and retry a refused push without a pause."""
    (root / 'home').mkdir(parents=True)
    executable(root / 'bin/ssh', _FAKE_SSH.replace('@@SCENE@@', shlex.quote(str(root))))
    monkeypatch.setenv('PATH', f'{root / "bin"}:{os.environ["PATH"]}')
    monkeypatch.setattr('orchestrator.gate_deployment.REFUSED_PUSH_RETRY_DELAY_SECS', 0.0)
    return FakeSsh(root)
