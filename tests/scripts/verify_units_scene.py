"""The scene of the host tests that drive the test-unit cache by hand through the compiled client
(``df_verify_units_client.c``) and the real tracer, shared by the test files that do so: a git
checkout with a policy, a private store and the calls on it, and readers of what a session left.

A test file keeps thin fixtures of its own over build_client and scene_over, so no fixture is
imported.
"""
from __future__ import annotations

import asyncio
import contextlib
import io
import os
import shlex
import subprocess
import time
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from orchestrator.verify_cache.units import collector, journal, parts
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import store as store_module

import df_child_trace
import df_verify_units

#: How long one client call may take before the case calls it hung.
CALL_TIMEOUT_SECONDS = 120
#: How long a case waits for a signalled client, or a collector told to stop, before it calls it hung.
WAIT_SECONDS = 60

PROBE_SCRIPT = '''\
cat data.txt > /dev/null
ls sub > /dev/null
test -x scripts/probe.sh
test -e absent.txt || true
echo staged > "$TMPDIR/staged"
mv "$TMPDIR/staged" moved.txt
'''
READ_SCRIPT = 'cat data.txt sub/a.txt > /dev/null\n'


@dataclass(frozen=True)
class Built:
    client: Path
    shim: Path


def build_client(directory: Path) -> Built:
    """The client and the shim built into *directory*; an AssertionError naming why when this host
    cannot build them or has no tracer."""
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        status = df_verify_units.main(['--build', str(directory)])
    assert status == 0, f'the client did not build here: {printed.getvalue()}'
    client = Path(printed.getvalue().strip())
    shim = df_child_trace.build_shim(directory)
    assert isinstance(shim, df_child_trace.BuiltShim), f'the shim did not build here: {shim}'
    tracer = df_child_trace.probe_tracer(shim.path)
    assert isinstance(tracer, df_child_trace.Tracer), f'no tracer on this host: {tracer}'
    assert client.is_file() and os.access(client, os.X_OK), client
    return Built(client, shim.path)


@dataclass(frozen=True)
class Scene:
    """A git checkout with tracked files and a policy, a private store, and the TMPDIR units inherit."""

    built: Built
    checkout: Path
    store: Path
    temp: Path
    sessions: list[Path] = field(default_factory=list)

    def env(self, session: Mapping[str, str], extra: Mapping[str, str] | None = None) -> dict[str, str]:
        inherited = {name: value for name, value in os.environ.items()
                     if not name.startswith(df_verify_units.CLIENT_VARIABLE)}
        return {**inherited, 'TMPDIR': str(self.temp), **(extra or {}), **session}

    def call(
        self, arguments: Sequence[str], session: Mapping[str, str], extra: Mapping[str, str] | None = None,
        cwd: Path | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(self.built.client), *arguments], cwd=cwd or self.checkout, env=self.env(session, extra),
            capture_output=True, text=True, timeout=CALL_TIMEOUT_SECONDS, check=False,
        )

    def start(self, arguments: Sequence[str], session: Mapping[str, str]) -> subprocess.Popen[str]:
        """The client started in a session of its own, so a case can kill what it leaves behind."""
        return subprocess.Popen(
            [str(self.built.client), *arguments], cwd=self.checkout, env=self.env(session), stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, start_new_session=True,
        )

    def session(self, on: Sequence[str] = ()) -> dict[str, str]:
        made = self.call(['session', '--store', str(self.store), '--client', str(self.built.client),
                          *(argument for name in on for argument in ('--on', name))], {})
        assert made.returncode == 0, made.stderr
        exported: dict[str, str] = {}
        for line in made.stdout.splitlines():
            verb, assignment = shlex.split(line)
            assert verb == 'export', line
            name, _, value = assignment.partition('=')
            exported[name] = value
        self.sessions.append(session_dir_of(exported))
        return exported


@contextlib.contextmanager
def scene_over(tmp_path: Path, built: Built) -> Iterator[Scene]:
    """A Scene over *tmp_path*, whose sessions' collectors are stopped at the end."""
    checkout = tmp_path / 'w'
    (checkout / 'scripts').mkdir(parents=True)
    (checkout / 'sub').mkdir()
    (checkout / 'data.txt').write_text('the data\n')
    (checkout / 'sub' / 'a.txt').write_text('a\n')
    (checkout / 'scripts' / 'probe.sh').write_text(PROBE_SCRIPT)
    (checkout / 'scripts' / 'probe.sh').chmod(0o755)
    (checkout / 'scripts' / 'reads.sh').write_text(READ_SCRIPT)
    (checkout / 'scripts' / 'exits.sh').write_text('exit 7\n')
    (checkout / 'policy.toml').write_text('schema = "df.verify-policy/1"\n')
    for command in (['git', 'init', '--quiet'], ['git', 'add', '--all']):
        subprocess.run(command, cwd=checkout, check=True, capture_output=True)
    temp = tmp_path / 'tmp'
    temp.mkdir()
    made = Scene(built, checkout.resolve(), tmp_path / 'store', temp.resolve())
    try:
        yield made
    finally:
        for session_dir in made.sessions:
            if (session_dir / journal.SESSION_FILE).exists():
                collector.stop(session_dir, time.monotonic() + WAIT_SECONDS)


def run_arguments(
    unit: str, *argv: str, attempt: int = 1, extra: Sequence[str] = (), policy: str = 'policy.toml',
    unit_class: str = 'infra',
) -> list[str]:
    return ['run', '--class', unit_class, '--unit', unit, '--attempt', str(attempt), *extra, '--policy', policy,
            '--', *argv]


# --- what a session left ---------------------------------------------------------------------------


def session_dir_of(session: Mapping[str, str]) -> Path:
    return Path(session[df_verify_units.SESSION_VARIABLE])


def records_of(session: Mapping[str, str]) -> tuple[journal.Record, ...]:
    return journal.read_journal(session_dir_of(session))[0]


def entries_of(session: Mapping[str, str], unit: str) -> list[journal.Entered]:
    return [record for record in records_of(session) if isinstance(record, journal.Entered) and record.test_unit == unit]


def entered_of(session: Mapping[str, str], unit: str) -> journal.Entered:
    [entered] = entries_of(session, unit)
    return entered


def replays_of(session: Mapping[str, str], unit: str) -> list[journal.Replayed]:
    return [record for record in records_of(session) if isinstance(record, journal.Replayed) and record.test_unit == unit]


def faults_of(session: Mapping[str, str], unit: str) -> list[journal.Fault]:
    return [record for record in records_of(session) if isinstance(record, journal.Fault) and record.test_unit == unit]


def collected_of(session: Mapping[str, str]) -> dict[str, collector.CollectedUnit]:
    return {unit.test_unit: unit for unit in collector.load_collected(session_dir_of(session))}


def recording_of(unit: collector.CollectedUnit) -> docs.RecordedRun:
    """*unit* as a recording, whatever kept close from recording it."""
    assert unit.command is not None, unit
    return docs.RecordedRun(
        test_unit=unit.test_unit, unit_class=unit.unit_class, code=(), command=unit.command,
        launch=parts.RecordedLaunch(unit.command.start, files={}, facts={}), observations=unit.observations,
        outputs=unit.outputs, cpu_seconds=unit.cpu_seconds, wall_seconds=unit.wall_seconds, ran_at=unit.started_at,
    )


def report_of(session: Mapping[str, str]) -> docs.SessionReport:
    return docs.load_report((session_dir_of(session) / journal.REPORT).read_bytes())


def unit_report_of(session: Mapping[str, str], unit: str) -> docs.TestUnitReport:
    return next(entry for entry in report_of(session).units if entry.test_unit == unit)


def private_store_of(scene: Scene) -> store_module.TestUnitStore:
    return store_module.TestUnitStore(scene.store / df_verify_units.STORE_FILE)


def stored(scene: Scene, unit: str) -> tuple[store_module.TestUnitRecording, ...]:
    """The live recordings the scene's private store holds of *unit*."""
    return asyncio.run(private_store_of(scene).recordings([unit])).get(unit, ())


#: Linux's CLOCK_REALTIME_COARSE, which Python's time module does not name.
_CLOCK_REALTIME_COARSE = 5


def until_the_coarse_clock_passes_the_change_of(path: Path) -> None:
    """Returns once CLOCK_REALTIME_COARSE, the clock a unit's start is taken from, is past *path*'s
    st_ctime_ns: a unit started from now on starts after *path* last changed, so a shared observation
    of it holds."""
    changed = os.stat(path).st_ctime_ns
    while time.clock_gettime_ns(_CLOCK_REALTIME_COARSE) <= changed:
        os.sched_yield()
