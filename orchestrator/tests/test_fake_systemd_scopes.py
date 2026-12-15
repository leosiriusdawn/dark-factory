"""The fake systemd scopes' own contract (``_fake_systemd_scopes``).

The real-child scope tests wait on these helpers, so what they promise is pinned
here, through their public surface only.
"""
from __future__ import annotations

import contextlib
import os
import signal
import subprocess
from pathlib import Path

import pytest
from _fake_systemd_scopes import orphan_command, spawner_gate_release
from _verify_task_cli import wait_for_child, wait_for_exit

pytestmark = pytest.mark.medium


class TestSpawnerGateRelease:
    def test_a_released_spawner_stays_released_after_it_has_gone(self, tmp_path: Path) -> None:
        gate = tmp_path / 'spawner.gate'
        pidfile = tmp_path / 'orphan.pid'
        os.mkfifo(gate)
        release = spawner_gate_release(gate)
        assert release() is False

        spawner = subprocess.Popen(['/bin/sh', '-c', orphan_command(pidfile, spawner_gate=gate)])
        try:
            assert wait_for_child(spawner, release)
            assert wait_for_exit(spawner)
            assert release() is True
        finally:
            with contextlib.suppress(ProcessLookupError, OSError, ValueError):
                os.kill(int(pidfile.read_text()), signal.SIGKILL)
            if spawner.poll() is None:
                spawner.kill()
                spawner.wait()
