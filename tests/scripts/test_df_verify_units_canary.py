"""The canary of a host (orchestrator/verify_cache/units/canary.py,
plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 The canary) through the compiled client and the
real tracer: it passes where observing, checking and classifying work, and fails naming what does not.

Every case needs cc and a working ptrace, so the whole file is cost class host, as
test_df_verify_units_run.py is.
"""
from __future__ import annotations

import dataclasses
import os
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path

import pytest
from orchestrator.verify_cache.units import (
    canary,
    client_setup,
    collector,
    decide,
    journal,
    observations,
)
from orchestrator.verify_cache.units import documents as docs
from verify_units_scene import (
    Built,
    Scene,
    build_client,
    report_of,
    run_arguments,
    scene_over,
    session_dir_of,
)

from df_child_trace import STRACE, Compiled, NotTracing, Tracer, compile_c

pytestmark = [pytest.mark.host, pytest.mark.whole_tree_guard]

FAILED, PASSED = docs.CanaryState.FAILED, docs.CanaryState.PASSED


@pytest.fixture(scope='module')
def built(tmp_path_factory: pytest.TempPathFactory) -> Built:
    return build_client(tmp_path_factory.mktemp('bin'))


@pytest.fixture
def directory(tmp_path: Path) -> Path:
    return tmp_path / 'session' / 'canary'


def _seams(built: Built) -> canary.Seams:
    return canary.Seams(shim=built.shim)


def _processes_naming(path: Path) -> list[str]:
    """The command line of every process of this host that names *path*."""
    found = []
    for entry in Path('/proc').iterdir():
        try:
            command = (entry / 'cmdline').read_bytes().replace(b'\0', b' ').decode(errors='replace')
        except OSError:
            continue
        if str(path) in command:
            found.append(command)
    return found


def test_it_passes_on_this_host_and_leaves_nothing_outside_its_directory(
    built: Built, directory: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    callers_session, callers_temp = tmp_path / 'callers', tmp_path / 'tmp'
    callers_session.mkdir()
    callers_temp.mkdir()
    for name, value in {
        docs.CLIENT_VARIABLE: '/the/callers/client', docs.SESSION_VARIABLE: str(callers_session), docs.ON_VARIABLE: 'rust',
        'TMPDIR': str(callers_temp),
    }.items():
        monkeypatch.setenv(name, value)
    before = dict(os.environ)

    ran = canary.run_canary(directory, built.client, _seams(built))

    assert ran == client_setup.CanaryRun(PASSED, None)
    assert dict(os.environ) == before
    assert list(callers_session.iterdir()) == list(callers_temp.iterdir()) == []
    assert _processes_naming(directory) == []
    assert canary.run_canary(directory, built.client, _seams(built)).state is PASSED, 'one cut off before is no hindrance'


def _first_answers() -> Callable[[observations.Checkout], observations.Ask]:
    """An asker for which nothing ever changes: whatever it answered first stays its answer."""
    kept: dict[tuple[object, str], observations.Asked | observations.NotAskable] = {}

    def ask_in(checkout: observations.Checkout) -> observations.Ask:
        real = decide.ask_in(checkout)
        return lambda kind, path: kept.setdefault((kind, path), real(kind, path))

    return ask_in


@pytest.mark.parametrize(('broken', 'says'), [
    (lambda seams: dataclasses.replace(seams, probe=lambda _shim: NotTracing('ptrace is refused here')), 'recorded'),
    (lambda seams: dataclasses.replace(seams, ask_in=_first_answers()), 'visible'),
    (lambda seams: dataclasses.replace(seams, session_lasts=timedelta(0)), 'unclassified'),
], ids=['no-tracer', 'no-change-is-seen', 'no-later-run-is-made'])
def test_it_fails_naming_the_half_that_failed(
    built: Built, directory: Path, broken: Callable[[canary.Seams], canary.Seams], says: str,
) -> None:
    ran = canary.run_canary(directory, built.client, broken(_seams(built)))

    assert ran.state is FAILED
    assert ran.why is not None and says in ran.why, ran


#: Preloaded into strace: between reaping the process it was given and writing that it exited, the tracer
#: stands still until the file DF_LET_GO exists. The client waits for that process alone, so it comes back.
_HELD_TRACER = r"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <sys/wait.h>
#include <unistd.h>

pid_t wait4(pid_t pid, int *status, int options, struct rusage *usage) {
    static pid_t given;
    pid_t (*real)(pid_t, int *, int, struct rusage *) = dlsym(RTLD_NEXT, "wait4");
    pid_t changed = real(pid, status, options, usage);
    if (given == 0 && changed > 0) given = changed;
    if (changed > 0 && changed == given && WIFEXITED(*status))
        while (access(DF_LET_GO, F_OK) != 0) usleep(1000);
    return changed;
}
"""


@pytest.mark.defect('followup:15453:canary-kills-its-tracer')
def test_a_tracer_still_writing_when_the_client_is_back_finishes_its_trace(
    built: Built, directory: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source, let_go = tmp_path / 'held.c', tmp_path / 'let-go'
    source.write_text(_HELD_TRACER)
    hold = compile_c(source, tmp_path, flags=('-shared', '-fPIC'), defines={'DF_LET_GO': str(let_go)}, suffix='.so',
                     libraries=('-ldl',))
    assert isinstance(hold, Compiled), hold
    held = Tracer(STRACE, Path(f'{hold.path}:{built.shim}'))
    look = collector.running_in_session
    found_running: list[tuple[int, ...]] = []

    def let_go_once_found_twice(sid: int) -> tuple[int, ...]:
        """The canary looks at the client's process session once the client is back. One that kills what
        it finds has done so by its second look."""
        running = look(sid)
        if running:
            found_running.append(running)
        if len(found_running) == 2:
            let_go.touch()
        return running

    monkeypatch.setattr(collector, 'running_in_session', let_go_once_found_twice)

    ran = canary.run_canary(directory, built.client, dataclasses.replace(_seams(built), probe=lambda _shim: held))

    assert ran == client_setup.CanaryRun(PASSED, None)
    assert let_go.exists()
    assert _processes_naming(directory) == []


def test_each_has_a_directory_of_its_own_and_a_client_that_ends_with_it(
    built: Built, directory: Path, tmp_path: Path,
) -> None:
    notes, told = tmp_path / 'notes', tmp_path / 'told'
    notes.write_text(f'#!/bin/sh\necho "$PWD ${docs.STARTER_VARIABLE}" >> {told}\n')
    notes.chmod(0o755)

    for _ in range(2):
        assert canary.run_canary(directory, notes, _seams(built)).state is FAILED

    (first, first_starter), (second, second_starter) = (line.split() for line in told.read_text().splitlines())
    assert first_starter == second_starter == str(os.getpid())
    assert first != second
    for checkout in (first, second):
        assert Path(checkout).is_relative_to(directory)
        assert Path(checkout).is_dir(), 'one that was cut off may still write there'


def test_a_client_that_cannot_be_started_fails_it(built: Built, directory: Path, tmp_path: Path) -> None:
    missing = tmp_path / 'no-client'

    ran = canary.run_canary(directory, missing, _seams(built))

    assert ran.state is FAILED
    assert ran.why is not None and str(missing) in ran.why


@pytest.mark.timing(reason='a canary that outlives its bound is stopped: the bound is the behaviour under test')
def test_a_client_that_does_not_come_back_is_stopped_with_its_processes(
    built: Built, directory: Path, tmp_path: Path,
) -> None:
    hangs, pids = tmp_path / 'hangs', tmp_path / 'pids'
    hangs.write_text(f'#!/bin/bash\nset -m\nsleep 1000 &\necho $! $$ > {pids}\nsleep 1000\n')
    hangs.chmod(0o755)

    ran = canary.run_canary(directory, hangs, dataclasses.replace(_seams(built), seconds=1.0))

    assert ran.state is FAILED
    assert ran.why is not None and 'did not finish' in ran.why
    assert not any(collector.process_running(int(pid)) for pid in pids.read_text().split())


def _first_run(scene: Scene) -> tuple[int, docs.SessionReport, str]:
    """The exit status of a unit that exits 7, run as the first call of a session the canary is due in,
    that session's report, and the faults close named."""
    session = scene.session()
    session_file = session_dir_of(session) / journal.SESSION_FILE
    due = dataclasses.replace(docs.load_session(session_file.read_bytes()), canary=docs.CanaryState.DUE)
    session_file.write_text(docs.dump_session(due))
    ran = scene.call(run_arguments('scripts/exits.sh', 'sh', 'scripts/exits.sh'), session)
    closed = scene.call(['close'], session)
    assert closed.returncode == 0, closed.stderr
    return ran.returncode, report_of(session), closed.stderr


def test_the_first_call_of_a_due_session_runs_it_and_then_its_unit(built: Built, tmp_path: Path) -> None:
    with scene_over(tmp_path, built) as scene:
        status, report, faults = _first_run(scene)

    assert (status, report.canary, faults) == (7, PASSED, '')
    [unit] = report.units
    assert unit.reason is docs.DecisionReason.NO_RECORDING


def test_where_no_tracer_starts_it_fails_and_the_unit_still_runs(tmp_path: Path) -> None:
    unloadable = build_client(tmp_path / 'bin')
    unloadable.shim.chmod(0o644)
    unloadable.shim.write_bytes(b'')
    with scene_over(tmp_path, unloadable) as scene:
        status, report, faults = _first_run(scene)

    assert (status, report.canary) == (7, FAILED)
    assert 'canary' in faults
    [unit] = report.units
    assert unit.reason is docs.DecisionReason.CANARY_FAILED
