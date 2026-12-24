"""Live processes whose command line has a remote verify dispatch's shape, for pgrep-driven tests."""

import subprocess
import sys


def sleeper(*argv: str) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)', *argv])


def verify_sleeper(subcommand: str, request_id: str) -> subprocess.Popen:
    """A process whose command line has a dispatch's shape, its spec past 4096 bytes."""
    return sleeper(
        'orchestrator', subcommand, '--sha', 's', '--request-id', request_id,
        '--spec', 'x' * 9000,
    )


def stop(*children: subprocess.Popen) -> None:
    for child in children:
        child.kill()
        child.wait()
