"""The test-unit cache by hand, through the compiled client (``df_verify_units_client.c``) and the real
tracer: ``session --store``, then ``$DF_VERIFY_UNITS run ... -- argv`` per test process, then
``close --show`` (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B; boundary rows 6, 7,
8, 24 and the capture half of 28).

These cases also pin that the client and the Python modules agree on every file they share: the
client conf it reads (units/client_setup.py), the journal records and unit directory it writes
(units/journal.py, units/collector.py).

Every case needs cc and a working ptrace, so the whole file is cost class host. A host with no C
compiler, or with ptrace refused, FAILS here, naming why: it never skips.
"""
from __future__ import annotations

import contextlib
import io
import os
import shlex
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest
from orchestrator.verify_cache.units import collector

import df_child_trace
import df_verify_units

pytestmark = [pytest.mark.host, pytest.mark.whole_tree_guard]

#: How long one client call may take before the case calls it hung.
CALL_TIMEOUT_SECONDS = 120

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


@pytest.fixture(scope='module')
def built(tmp_path_factory: pytest.TempPathFactory) -> Built:
    directory = tmp_path_factory.mktemp('bin')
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

    def env(self, session: Mapping[str, str]) -> dict[str, str]:
        inherited = {name: value for name, value in os.environ.items()
                     if not name.startswith(df_verify_units.CLIENT_VARIABLE)}
        return {**inherited, 'TMPDIR': str(self.temp), **session}

    def call(self, arguments: Sequence[str], session: Mapping[str, str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(self.built.client), *arguments], cwd=self.checkout, env=self.env(session), capture_output=True,
            text=True, timeout=CALL_TIMEOUT_SECONDS, check=False,
        )

    def session(self) -> dict[str, str]:
        made = self.call(['session', '--store', str(self.store), '--client', str(self.built.client)], {})
        assert made.returncode == 0, made.stderr
        exported: dict[str, str] = {}
        for line in made.stdout.splitlines():
            verb, assignment = shlex.split(line)
            assert verb == 'export', line
            name, _, value = assignment.partition('=')
            exported[name] = value
        return exported


def _run_arguments(unit: str, *argv: str, attempt: int = 1, extra: Sequence[str] = ()) -> list[str]:
    return ['run', '--class', 'infra', '--unit', unit, '--attempt', str(attempt), *extra, '--policy', 'policy.toml',
            '--', *argv]


@pytest.fixture
def scene(tmp_path: Path, built: Built) -> Scene:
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
    return Scene(built, checkout.resolve(), tmp_path / 'store', temp.resolve())


def _unit_block(shown: str, unit: str) -> list[str]:
    """The line close prints for *unit*, and the indented lines --show prints under it."""
    lines = shown.splitlines()
    start = next(index for index, line in enumerate(lines) if line.startswith(f'{unit} '))
    end = next((index for index in range(start + 1, len(lines)) if not lines[index].startswith('  ')), len(lines))
    return lines[start:end]


def _collected(session: Mapping[str, str]) -> dict[str, collector.CollectedUnit]:
    session_dir = Path(session[df_verify_units.SESSION_VARIABLE])
    return {unit.test_unit: unit for unit in collector.load_collected(session_dir)}


def test_a_script_run_by_hand_prints_its_observations_its_writes_and_why_it_was_not_recorded(scene: Scene) -> None:
    session = scene.session()

    probed = scene.call(_run_arguments('scripts/probe.sh', 'sh', 'scripts/probe.sh'), session)
    read = scene.call(_run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)
    closed = scene.call(['close', '--show'], session)

    assert probed.returncode == 0, probed.stderr
    assert read.returncode == 0, read.stderr
    assert closed.returncode == 0, closed.stderr
    probe = _unit_block(closed.stdout, 'scripts/probe.sh')
    assert 'not recorded: ' in probe[0] and 'wrote_outside' in probe[0], probe[0]
    shown = probe[1:]
    for kind, path in (('tracked', 'data.txt'), ('directory', 'sub'), ('asked', 'scripts/probe.sh'),
                       ('absent', 'absent.txt')):
        assert any(line.startswith(f'  observation {kind} {path} ') for line in shown), (kind, path, shown)
    assert any(line.startswith('  write rename') and line.endswith(' moved.txt') for line in shown), shown
    reads = _unit_block(closed.stdout, 'scripts/reads.sh')
    assert reads[0].endswith(', recorded'), reads


def test_the_exit_status_is_the_tests_and_the_tracers_cpu_is_reported_apart(scene: Scene) -> None:
    session = scene.session()

    exited = scene.call(_run_arguments('scripts/exits.sh', 'sh', 'scripts/exits.sh'), session)
    read = scene.call(_run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)
    closed = scene.call(['close'], session)

    assert exited.returncode == 7, exited.stderr
    assert read.returncode == 0, read.stderr
    assert closed.returncode == 0, closed.stderr
    units = _collected(session)
    assert units['scripts/exits.sh'].exit_code == 7
    reads = units['scripts/reads.sh']
    assert reads.tracer_cpu_seconds is not None and reads.tracer_cpu_seconds > 0, reads
    assert reads.cpu_seconds > 0, reads
    [line] = _unit_block(closed.stdout, 'scripts/reads.sh')
    assert 'tracer cpu -' not in line and ', cpu ' in line, line


def test_a_second_run_in_a_prepared_session_starts_no_python(scene: Scene, tmp_path: Path) -> None:
    session = scene.session()
    first = scene.call(_run_arguments('scripts/reads.sh', 'sh', 'scripts/reads.sh'), session)
    assert first.returncode == 0, first.stderr
    execs = tmp_path / 'execs.trace'

    watched = subprocess.run(
        ['strace', '-f', '-qq', '-e', 'trace=execve', '-o', str(execs), str(scene.built.client),
         *_run_arguments('scripts/reads2.sh', 'sh', 'scripts/reads.sh')],
        cwd=scene.checkout, env=scene.env(session), capture_output=True, text=True, timeout=CALL_TIMEOUT_SECONDS,
        check=False,
    )

    scene.call(['close'], session)
    executed = [line for line in execs.read_text().splitlines() if 'execve(' in line]
    assert any(str(scene.built.client) in line for line in executed), (watched.stderr, executed)
    interpreters = {sys.executable, os.path.realpath(sys.executable)}
    assert not [line for line in executed if any(f'execve("{python}"' in line for python in interpreters)], executed
