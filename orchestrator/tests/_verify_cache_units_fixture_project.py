"""The test-unit cache's fixture project (orchestrator/tests/_verify_units_fixture/) as host tests drive
it: a git copy of it, its target directory and TMPDIR outside it, a private store, and the fixed
environment its verify runs in. Shared by the open and begin host tests."""
from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import time
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Final

import df_verify_units
from df_child_trace import NotCompiled

from orchestrator.verify_cache.units import collector, journal
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.documents import TestUnitClass
from orchestrator.verify_cache.units.store import BuildRecording, TestUnitRecording, TestUnitStore

FIXTURE = Path(__file__).with_name('_verify_units_fixture')
#: The fixture's test programs, as begin and open name them, and each one's tests.
FIXTURE_TESTS: Final[Mapping[str, tuple[str, ...]]] = MappingProxyType({
    'fixture-core::reads_data@debug': ('reads_greeting',),
    'fixture-core@debug': ('tests::adds',),
    'fixture-tools@debug': ('tests::doubles',),
})
#: The variables the fixture's verify inherits, so one unit is started alike in every session.
INHERITED = ('PATH', 'HOME', 'CARGO_HOME', 'RUSTUP_HOME')
#: How long one verify of the fixture may take: a cold cargo build, then three traced units.
VERIFY_TIMEOUT_SECONDS = 600
#: How long stop waits for a session's collector to stop.
STOP_WAIT_SECONDS = 60
#: _verify_units_fixture/verify.py::BEGIN_ANSWERED, which the fixture's verify writes on stderr before
#: begin's answer; a drift leaves begin_answer finding no answer.
BEGIN_ANSWERED = 'verify.py: begin answered '


class FixtureProject:
    """The fixture project copied under *base*, and the sessions prepared on its private store."""

    def __init__(self, base: Path) -> None:
        self.checkout = base / 'fixture'
        shutil.copytree(FIXTURE, self.checkout, ignore=shutil.ignore_patterns('target'))
        for command in (['git', 'init', '--quiet'], ['git', 'add', '--all']):
            subprocess.run(command, cwd=self.checkout, check=True, capture_output=True)
        self.store = base / 'store'
        temp = base / 'tmp'
        temp.mkdir()
        self.env = {
            **{name: os.environ[name] for name in INHERITED if name in os.environ},
            'TMPDIR': str(temp), 'CARGO_TARGET_DIR': str(base / 'target'),
        }
        self.client = self._build(base / 'bin')
        self.sessions: list[Path] = []
        self._exports: dict[str, str] = {}

    @staticmethod
    def _build(directory: Path) -> str:
        built = df_verify_units.build(directory)
        assert not isinstance(built, NotCompiled), f'the client did not build here: {built.reason}'
        return str(built.path)

    def session(self, on: frozenset[TestUnitClass] = frozenset()) -> Path:
        prepared = df_verify_units.new_session(self.store, self.client, on=on, role='task')
        self.sessions.append(prepared.directory)
        self._exports = dict(prepared.exports)
        return prepared.directory

    def verify(self, extra: dict[str, str] | None = None, *, in_session: bool = True) -> subprocess.CompletedProcess[str]:
        session = self._exports if in_session else {}
        return subprocess.run(
            ['python3', 'verify.py'], cwd=self.checkout, env={**self.env, **(extra or {}), **session},
            capture_output=True, text=True, timeout=VERIFY_TIMEOUT_SECONDS, check=False,
        )

    def verified(self, on: frozenset[TestUnitClass] = frozenset(), extra: dict[str, str] | None = None) -> Path:
        session_dir = self.session(on)
        verified = self.verify(extra)
        assert verified.returncode == 0, (verified.stdout, verified.stderr)
        return session_dir

    def stored_runs(self, unit: str) -> tuple[TestUnitRecording, ...]:
        registry = TestUnitStore(self.store / df_verify_units.STORE_FILE)
        return asyncio.run(registry.recordings([unit])).get(unit, ())

    def stored_builds(self, program: str) -> tuple[BuildRecording, ...]:
        registry = TestUnitStore(self.store / df_verify_units.STORE_FILE)
        return asyncio.run(registry.build_recordings([program])).get(program, ())

    def stop(self) -> None:
        """Stops the collector of every session prepared that still has one."""
        for session_dir in self.sessions:
            if (session_dir / journal.SESSION_FILE).exists():
                collector.stop(session_dir, time.monotonic() + STOP_WAIT_SECONDS)


def read_report(session_dir: Path) -> docs.SessionReport:
    return docs.load_report((session_dir / journal.REPORT).read_bytes())


def begin_answer(verified: subprocess.CompletedProcess[str]) -> docs.BuildAnswer:
    """The one answer of begin a verify of the fixture wrote on stderr."""
    (answer,) = [line.removeprefix(BEGIN_ANSWERED) for line in verified.stderr.splitlines()
                 if line.startswith(BEGIN_ANSWERED)]
    return docs.load_build_answer(answer)
