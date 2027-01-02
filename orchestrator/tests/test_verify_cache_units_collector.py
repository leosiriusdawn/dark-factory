"""The test-unit cache's collector (``verify_cache.units.collector``): one ended unit's directory and
journal records turned into a CollectedUnit, with R3's verdict on whether it can be recorded.

Small cases on tmp_path: unit directories are laid out by _verify_cache_unit_dirs as the client lays
them out, over a checkout that is a plain directory with its TrackedTree written in the test.
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import threading
import time
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path, PurePosixPath
from typing import Any

import pytest
from _verify_cache_unit_dirs import (
    COMMAND,
    UnitSpec,
    ended_trace,
    held,
    write_later_run,
    write_unit,
)
from df_access_classes import TrackedTree

from orchestrator.verify_cache.units import collector, journal, observations, parts, tagged_fields
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import session as session_report

R = docs.NotRecordedReason
NOW = datetime(2026, 12, 25, 19, 0, tzinfo=UTC)
#: How long a collector serving on a real thread may take to answer before the test gives up: a hang
#: tripwire, far above any loaded host, since a passing run returns as soon as the collector answers.
_SERVING_WAIT_SECS = 60.0


def _session(*, retry: bool = False, canary: docs.CanaryState = docs.CanaryState.NOT_DUE) -> docs.Session:
    return docs.Session(
        role='task', retry=retry, warm_base=False, classes={docs.TestUnitClass.INFRA: docs.ClassState.LOG},
        pinned_units=frozenset(), pinned_programs=frozenset(), flake_debt=docs.FlakeDebt(True, frozenset()),
        spot_check=docs.SpotCheck(0.0, 'seed'), canary=canary, stop_at=NOW + timedelta(hours=24),
        recordings='recordings',
    )


@dataclass(frozen=True)
class _Scene:
    session_dir: Path
    root: Path
    unit_temp: Path
    checkout: observations.Checkout
    started_ns: int


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    root = tmp_path / 'w'
    root.mkdir()
    (root / 'data.txt').write_bytes(b'hello\n')
    session_dir = tmp_path / 'sessions' / 's1'
    (session_dir / journal.UNITS_DIR).mkdir(parents=True)
    checkout = observations.Checkout(
        root=PurePosixPath(root), git_common_dir=PurePosixPath(tmp_path / 'main.git'),
        tree=TrackedTree(frozenset({PurePosixPath('data.txt')}), frozenset()), object_format='sha1', ignore=(),
        second_roots=(),
    )
    (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(_session()))
    return _Scene(session_dir, root, tmp_path / f'{journal.UNIT_TEMP_PREFIX}1', checkout, time.time_ns())


def _read_data(scene: _Scene) -> bytes:
    return ended_trace(f'openat(AT_FDCWD<{scene.root}>, "data.txt", O_RDONLY) = 3<{scene.root}/data.txt>')


def _collect(
    scene: _Scene, spec: UnitSpec, *, retry: bool = False, canary: docs.CanaryState = docs.CanaryState.NOT_DUE,
) -> collector.CollectedUnit:
    entered, ended = write_unit(
        scene.session_dir, spec, started_ns=scene.started_ns, cwd=scene.root, unit_temp=scene.unit_temp,
    )
    assert ended is not None
    return collector.collect_unit(
        scene.session_dir, entered, ended, _session(retry=retry, canary=canary),
        observations.Moment(scene.checkout, observations.Asker(object_format='sha1')),
    )


class TestARecordableUnit:
    def test_a_traced_unit_that_passed_with_a_clean_final_trace_is_recordable(self, scene: _Scene) -> None:
        count = scene.root.parent / 'count'
        spec = UnitSpec(trace=_read_data(scene), outputs={str(count): b'counts: 3\n'})

        collected = _collect(scene, spec)

        assert collected.reasons == frozenset()
        assert collected.ended is docs.TestUnitEnding.PASSED
        assert [(item.kind, item.path) for item in collected.observations] == [(parts.ObservationKind.TRACKED, 'data.txt')]
        assert collected.writes == () and collected.live == ()
        assert collected.cpu_seconds == 0.5
        assert collected.tracer_cpu_seconds == pytest.approx(0.03)
        assert collected.wall_seconds == 1.25
        assert abs(collected.started_at.timestamp() - scene.started_ns / 1e9) < 1e-5
        assert collected.command == COMMAND
        assert COMMAND.start.env['TMPDIR'] == collector.UNIT_TEMP_PLACEHOLDER
        assert collected.outputs == (parts.RecordedOutput(collector.output_placeholder(1), b'counts: 3\n'),)

    def test_an_output_the_unit_never_wrote_is_not_recorded_as_one(self, scene: _Scene) -> None:
        collected = _collect(scene, UnitSpec(trace=_read_data(scene), outputs={str(scene.root.parent / 'n'): None}))

        assert collected.outputs == ()


class TestNotRecorded:
    @pytest.mark.parametrize(('spec', 'retry', 'reasons'), [
        (UnitSpec(exit_code=1), False, {R.FAILED}),
        (UnitSpec(exit_code=None, signal=15, stopped=True), False, {R.INCOMPLETE}),
        (UnitSpec(trace=b'200 exit_group(0) = ?\n'), False, {R.INCOMPLETE}),
        (UnitSpec(attempt=2, untraced_reason=journal.UntracedReason.LATER_ATTEMPT, trace=None, lock=False,
                  tracer_cpu=None), False, {R.LATER_ATTEMPT}),
        (UnitSpec(untraced_reason=journal.UntracedReason.RETRY, trace=None, lock=False, tracer_cpu=None), True,
         {R.RETRY}),
        (UnitSpec(untraced_reason=journal.UntracedReason.NEVER_TRACE, trace=None, lock=False, tracer_cpu=None), False,
         {R.NEVER_TRACE}),
        (UnitSpec(untraced_reason=journal.UntracedReason.NO_TRACER, trace=None, lock=False, tracer_cpu=None), False,
         {R.UNTRACED}),
        (UnitSpec(untraced_reason=journal.UntracedReason.OFFLINE, trace=None, lock=False, tracer_cpu=None), False,
         {R.OFFLINE}),
        (UnitSpec(untraced_mark=True, trace=None, lock=False, tracer_cpu=None), False, {R.UNTRACED}),
        (UnitSpec(trace=ended_trace('openat(AT_FDCWD</w>, "trunc')), False, {R.UNREADABLE_TRACE}),
        (UnitSpec(command=b'not a command'), False, {R.FAULT}),
    ], ids=['failed', 'stopped', 'pid-never-ended', 'later-attempt', 'retry', 'never-trace', 'no-tracer', 'offline',
            'strace-exec-failed', 'unparsed-line', 'unreadable-command'])
    def test_each_run_level_reason(self, scene: _Scene, spec: UnitSpec, retry: bool, reasons: set[R]) -> None:
        collected = _collect(scene, spec, retry=retry)

        assert collected.reasons == reasons

    def test_a_unit_that_passed_once_the_canary_failed(self, scene: _Scene) -> None:
        collected = _collect(scene, UnitSpec(trace=_read_data(scene)), canary=docs.CanaryState.FAILED)

        assert collected.reasons == {R.CANARY_FAILED}

    @pytest.mark.parametrize('untraced', ['NEVER_TRACE', 'OFFLINE'])
    def test_an_untraced_unit_is_still_collected_with_its_command_and_cpu_and_no_tracer_cpu(
        self, scene: _Scene, untraced: str,
    ) -> None:
        spec = UnitSpec(untraced_reason=journal.UntracedReason[untraced], trace=None, lock=False, tracer_cpu=None)

        collected = _collect(scene, spec)

        assert (collected.cpu_seconds, collected.tracer_cpu_seconds, collected.observations) == (0.5, None, ())
        assert collected.command == COMMAND

    def test_an_unreadable_command_is_a_fault_with_its_detail_and_no_command(self, scene: _Scene) -> None:
        collected = _collect(scene, UnitSpec(command=b'not a command'))

        assert collected.command is None and collected.fault

    def test_a_fault_observing_what_was_read_is_raised_not_called_the_units(self, scene: _Scene) -> None:
        def broken_open(path: str) -> Any:
            raise KeyError(path)
        reads = replace(observations.REAL_READS, open_bytes=broken_open)
        entered, ended = write_unit(
            scene.session_dir, UnitSpec(trace=_read_data(scene)), started_ns=scene.started_ns, cwd=scene.root,
            unit_temp=scene.unit_temp,
        )
        assert ended is not None

        with pytest.raises(KeyError):
            collector.collect_unit(
                scene.session_dir, entered, ended, _session(),
                observations.Moment(scene.checkout, observations.Asker(object_format='sha1', reads=reads)),
            )

    def test_observes_own_reasons_pass_through(self, scene: _Scene) -> None:
        made = f'openat(AT_FDCWD<{scene.root}>, "made.txt", O_WRONLY|O_CREAT|O_TRUNC, 0666) = 3<{scene.root}/made.txt>'

        collected = _collect(scene, UnitSpec(trace=ended_trace(made)))

        assert collected.reasons == {R.WROTE_OUTSIDE}
        assert collected.writes == (observations.UnitWrite('openat', 'made.txt'),)


def _kept(scene: _Scene, *units: collector.CollectedUnit) -> tuple[collector.CollectedUnit, ...]:
    """*units* dumped, then what load_collected gives of the session."""
    for unit in units:
        collector.dump_collected(scene.session_dir, unit)
    return collector.load_collected(scene.session_dir)


class TestTheCollectedDocument:
    def test_a_collected_unit_is_loaded_as_it_was_dumped(self, scene: _Scene) -> None:
        collected = _collect(scene, UnitSpec(trace=_read_data(scene), outputs={str(scene.root.parent / 'c'): b'3'}))

        assert _kept(scene, collected) == (collected,)

    def test_a_fault_is_loaded_as_it_was_dumped(self, scene: _Scene) -> None:
        collected = _collect(scene, UnitSpec(command=b'not a command'))

        assert _kept(scene, collected) == (collected,)

    def test_load_collected_returns_every_collected_unit_of_the_session(self, scene: _Scene) -> None:
        first = _collect(scene, UnitSpec(trace=_read_data(scene)))
        second = _collect(scene, UnitSpec(unit_dir='u-000002', test_unit='scripts/two.sh', exit_code=3))

        assert _kept(scene, first, second) == (first, second)

    def test_units_with_equal_observations_keep_one_set_of_them_and_load_sharing_it(self, scene: _Scene) -> None:
        first = _collect(scene, UnitSpec(trace=_read_data(scene)))
        second = _collect(scene, UnitSpec(unit_dir='u-000002', test_unit='scripts/two.sh', trace=_read_data(scene)))
        [observation] = first.observations

        loaded = _kept(scene, first, second)

        assert loaded == (first, second)
        assert loaded[0].observations is loaded[1].observations
        [kept] = (scene.session_dir / journal.OBSERVATION_SETS_DIR).iterdir()
        assert kept.read_text().count(observation.path) == 1
        for unit in (first, second):
            document = journal.unit_directory(scene.session_dir, unit.unit_dir) / journal.COLLECTED
            assert observation.path not in document.read_text()

    @pytest.mark.parametrize('damage', [Path.unlink, lambda path: path.write_text('{"not": "a set"}')],
                             ids=['missing', 'no-set'])
    def test_a_unit_whose_set_cannot_be_read_is_refused_naming_the_set(
        self, scene: _Scene, damage: Callable[[Path], object],
    ) -> None:
        _kept(scene, _collect(scene, UnitSpec(trace=_read_data(scene))))
        [kept] = (scene.session_dir / journal.OBSERVATION_SETS_DIR).iterdir()
        damage(kept)

        with pytest.raises(docs.DocumentError, match=kept.name):
            collector.load_collected(scene.session_dir)

    def test_a_document_with_an_unknown_key_is_refused(self, scene: _Scene) -> None:
        _kept(scene, _collect(scene, UnitSpec()))
        document = journal.unit_directory(scene.session_dir, 'u-000001') / journal.COLLECTED
        document.write_text(json.dumps({**json.loads(document.read_text()), 'colour': 'blue'}))

        with pytest.raises(docs.DocumentError, match='colour'):
            collector.load_collected(scene.session_dir)


class TestTheCommandFile:
    def test_a_rendered_command_reads_back_as_itself(self) -> None:
        assert collector.read_command(collector.render_command(COMMAND)) == COMMAND

    def test_an_unlimited_limit_and_an_empty_affinity_read_back(self) -> None:
        command = replace(COMMAND, start=replace(COMMAND.start, affinity=(), limits={'core': (None, None)}))

        assert collector.read_command(collector.render_command(command)) == command

    def test_the_start_directory_reads_back(self) -> None:
        command = replace(COMMAND, cwd=collector.CHECKOUT_PLACEHOLDER)

        assert collector.read_command(collector.render_command(command)).cwd == collector.CHECKOUT_PLACEHOLDER

    @pytest.mark.parametrize('times', [0, 2])
    def test_a_command_file_naming_its_start_directory_other_than_once_is_refused(self, times: int) -> None:
        rendered = collector.render_command(COMMAND)
        cwd_field = b'cwd\0' + os.fsencode(COMMAND.cwd) + b'\0'
        assert rendered.count(cwd_field) == 1, rendered
        changed = rendered.replace(cwd_field, cwd_field * times)

        with pytest.raises(tagged_fields.FieldsError, match='cwd'):
            collector.read_command(changed)


# --- the collector's life ---------------------------------------------------------------------------


class _Clock:
    """A clock that moves only when the collector pauses, plus what to do at each pause."""

    def __init__(self, at_pause: Any = None) -> None:
        self.now = 1000.0
        self.pauses = 0
        self._at_pause = at_pause

    def __call__(self) -> float:
        return self.now

    def pause(self, seconds: float) -> None:
        self.pauses += 1
        self.now += seconds
        if self._at_pause is not None:
            self._at_pause(self)


def _seams(scene: _Scene, ticking: _Clock | None = None, **changes: Any) -> collector.Seams:
    ticking = ticking or _Clock()
    fields: dict[str, Any] = {
        'clock': ticking, 'pause': ticking.pause, 'alive': lambda sid: True, 'running': lambda pid: False,
        'now': lambda: NOW, 'checkout_of': lambda session_dir, policy_key: scene.checkout,
    }
    fields.update(changes)
    return collector.Seams(**fields)


def _ended_unit(scene: _Scene, unit_dir: str = 'u-000001', **spec: Any) -> journal.Entered:
    entered, _ = write_unit(
        scene.session_dir, UnitSpec(**{'unit_dir': unit_dir, 'trace': _read_data(scene), **spec}),
        started_ns=scene.started_ns, cwd=scene.root, unit_temp=scene.unit_temp.with_name(f'{journal.UNIT_TEMP_PREFIX}{unit_dir}'),
    )
    return entered


def _first_use(scene: _Scene) -> None:
    journal.append(scene.session_dir, journal.FirstUse('h1', 4100, 4000, str(scene.root), NOW))


def _collected_dirs(scene: _Scene) -> list[str]:
    return [unit.unit_dir for unit in collector.load_collected(scene.session_dir)]


#: The line strace prints once the unit's process has exited, which a starved strace may not have
#: printed yet when the client journals the unit's end.
_EXITED = b'200 +++ exited with 0 +++\n'
#: Pid 200 clones pid 300, which runs sleep, then exits, leaving pid 300 behind.
_LEFT_RUNNING = b"""200 clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|SIGCHLD, child_tidptr=0x7ee60f314a10) = 300
300 execve("/bin/sleep", ["sleep", "100"], 0x7ffe /* 3 vars */) = 0
200 exit_group(0) = ?
200 +++ exited with 0 +++
"""
#: The same, pid 300 making no traced call: only the clone's result names it.
_LEFT_RUNNING_CLONE_ONLY = b"""200 clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|SIGCHLD, child_tidptr=0x7ee60f314a10) = 300
200 exit_group(0) = ?
200 +++ exited with 0 +++
"""


class TestSweep:
    def test_it_collects_each_ended_unit_with_a_final_trace_then_deletes_its_trace_and_temp(self, scene: _Scene) -> None:
        entered = _ended_unit(scene, outputs={str(scene.root.parent / 'count'): b'3'})
        unit = journal.unit_directory(scene.session_dir, entered.unit_dir)

        swept = collector.Collector(scene.session_dir, _seams(scene)).sweep()

        assert swept == collector.Swept(collected=1, pending=0)
        assert _collected_dirs(scene) == ['u-000001']
        assert not (unit / journal.TRACE).exists() and not Path(entered.unit_temp).exists()
        assert (unit / journal.COLLECTED).exists() and (unit / journal.OUTPUTS_DIR / '1').read_bytes() == b'3'

    @pytest.mark.parametrize(('ended', 'kept'), [
        ({'exit_code': 7, 'command_matched': True}, True),
        ({'exit_code': None, 'signal': 11, 'command_matched': True}, True),
        ({'exit_code': 0, 'command_matched': True}, False), ({'exit_code': 7, 'command_matched': None}, False),
        ({'exit_code': 7, 'command_matched': False}, False),
        ({'exit_code': 7, 'command_matched': True, 'stopped': True}, False),
    ], ids=['failed', 'died-of-a-signal', 'passed', 'held-nothing', 'command-differed', 'stopped-by-the-runner'])
    def test_it_keeps_the_trace_a_divergence_needs_that_of_a_unit_that_failed_though_its_recording_held(
        self, scene: _Scene, ended: dict[str, Any], kept: bool,
    ) -> None:
        entered = _ended_unit(scene, **ended)

        collector.Collector(scene.session_dir, _seams(scene)).sweep()

        unit = journal.unit_directory(scene.session_dir, entered.unit_dir)
        assert (unit / journal.COLLECTED).exists() and (unit / journal.TRACE).exists() is kept
        assert not Path(entered.unit_temp).exists()

    def test_a_later_runs_temp_is_deleted_by_the_sweep_that_reads_its_end_and_not_before(
        self, scene: _Scene, tmp_path: Path,
    ) -> None:
        entered = _ended_unit(scene, exit_code=7, command_matched=True)
        temps = [_later_run(scene, tmp_path, entered.unit_dir, number, ended=number == 1) for number in (1, 2)]
        serving = collector.Collector(scene.session_dir, _seams(scene))

        serving.sweep()
        after_the_first = [temp.exists() for temp in temps]
        journal.append(scene.session_dir, journal.LaterRunEnded(entered.unit_dir, 2, 7, None, False, 1.0))
        serving.sweep()

        assert after_the_first == [False, True]
        assert not temps[1].exists()
        assert (journal.later_run_directory(scene.session_dir, entered.unit_dir, 1) / journal.TRACE).exists()

    @pytest.mark.parametrize(('unprinted', 'running'), [
        (b'', lambda pid: pid == 200),
        (_EXITED, lambda pid: False),
    ], ids=['exit-printed-its-pid-reused', 'exit-not-yet-printed'])
    def test_a_held_trace_lock_over_no_process_still_running_is_waited_for_past_final_wait_until_released(
        self, scene: _Scene, unprinted: bytes, running: Callable[[int], bool],
    ) -> None:
        data = _read_data(scene)
        assert data.endswith(_EXITED), data
        entered = _ended_unit_with(scene, data.removesuffix(unprinted))
        unit = journal.unit_directory(scene.session_dir, entered.unit_dir)
        clock = _Clock()
        sweeping = collector.Collector(scene.session_dir, _seams(scene, clock, running=running))

        with held(unit / journal.TRACE_LOCK):
            waiting = sweeping.sweep()
            clock.now += 10 * collector.FINAL_WAIT_SECONDS
            still_waiting = sweeping.sweep()
            with open(unit / journal.TRACE, 'ab') as trace:
                trace.write(unprinted)
        released = sweeping.sweep()

        assert waiting == collector.Swept(collected=0, pending=1)
        assert still_waiting == collector.Swept(collected=0, pending=1)
        assert released == collector.Swept(collected=1, pending=0)
        [collected] = collector.load_collected(scene.session_dir)
        assert collected.reasons == frozenset()

    @pytest.mark.parametrize('trace', [_LEFT_RUNNING, _LEFT_RUNNING_CLONE_ONLY], ids=['own-line', 'clone-only'])
    def test_a_held_trace_lock_over_a_process_still_running_waits_final_wait_after_the_end_then_is_incomplete(
        self, scene: _Scene, trace: bytes,
    ) -> None:
        entered = _ended_unit_with(scene, trace)
        clock = _Clock()
        sweeping = collector.Collector(scene.session_dir, _seams(scene, clock, running=lambda pid: pid == 300))

        with held(journal.unit_directory(scene.session_dir, entered.unit_dir) / journal.TRACE_LOCK):
            waiting = sweeping.sweep()
            clock.now += collector.FINAL_WAIT_SECONDS
            late = sweeping.sweep()

        assert waiting == collector.Swept(collected=0, pending=1)
        assert late == collector.Swept(collected=1, pending=0)
        [unit] = collector.load_collected(scene.session_dir)
        assert docs.NotRecordedReason.INCOMPLETE in unit.reasons

    def test_a_held_trace_lock_over_a_trace_that_cannot_be_read_waits_final_wait_after_the_end_then_is_incomplete(
        self, scene: _Scene,
    ) -> None:
        entered = _ended_unit(scene)
        unit = journal.unit_directory(scene.session_dir, entered.unit_dir)
        (unit / journal.TRACE).unlink()
        clock = _Clock()
        sweeping = collector.Collector(scene.session_dir, _seams(scene, clock, running=lambda pid: False))

        with held(unit / journal.TRACE_LOCK):
            waiting = sweeping.sweep()
            clock.now += collector.FINAL_WAIT_SECONDS
            late = sweeping.sweep()

        assert waiting == collector.Swept(collected=0, pending=1)
        assert late == collector.Swept(collected=1, pending=0)
        [collected] = collector.load_collected(scene.session_dir)
        assert docs.NotRecordedReason.INCOMPLETE in collected.reasons

    def test_a_trace_that_grows_past_final_wait_to_name_a_process_still_running_is_then_incomplete(
        self, scene: _Scene,
    ) -> None:
        entered = _ended_unit(scene)
        unit = journal.unit_directory(scene.session_dir, entered.unit_dir)
        clock = _Clock()
        sweeping = collector.Collector(scene.session_dir, _seams(scene, clock, running=lambda pid: pid == 300))

        with held(unit / journal.TRACE_LOCK):
            sweeping.sweep()
            clock.now += collector.FINAL_WAIT_SECONDS
            waiting = sweeping.sweep()
            with open(unit / journal.TRACE, 'ab') as trace:
                trace.write(b'300 execve("/bin/sleep", ["sleep", "100"], 0x7ffe /* 3 vars */) = 0\n')
            late = sweeping.sweep()

        assert waiting == collector.Swept(collected=0, pending=1)
        assert late == collector.Swept(collected=1, pending=0)
        [collected] = collector.load_collected(scene.session_dir)
        assert docs.NotRecordedReason.INCOMPLETE in collected.reasons

    def test_a_journal_line_that_is_no_record_is_skipped_and_the_units_around_it_are_collected(
        self, scene: _Scene,
    ) -> None:
        _ended_unit(scene, 'u-000001')
        with open(scene.session_dir / journal.JOURNAL, 'a') as handle:
            handle.write('{"record":"ent{"record":"exploded"}\n')
        _ended_unit(scene, 'u-000002')

        swept = collector.Collector(scene.session_dir, _seams(scene)).sweep()

        assert swept == collector.Swept(collected=2, pending=0)
        assert _collected_dirs(scene) == ['u-000001', 'u-000002']

    @pytest.mark.parametrize(('sweeps', 'listings'), [((2,), 1), ((1, 1), 2)], ids=['one-sweep', 'two-sweeps'])
    def test_a_directory_two_units_listed_is_listed_once_a_sweep(
        self, scene: _Scene, sweeps: tuple[int, ...], listings: int,
    ) -> None:
        listed: list[str] = []

        def list_entries(path: str) -> list[tuple[str, str]]:
            listed.append(path)
            return observations.REAL_READS.list_entries(path)

        def make_asker(object_format: str) -> observations.Asker:
            reads = replace(observations.REAL_READS, list_entries=list_entries)
            return observations.Asker(object_format=object_format, reads=reads)

        sweeping = collector.Collector(scene.session_dir, _seams(scene, make_asker=make_asker))
        unit_dirs = iter(('u-000001', 'u-000002'))

        for ending in sweeps:
            for _ in range(ending):
                _ended_unit(scene, next(unit_dirs), trace=ended_trace(f'getdents64(3<{scene.root}>, [], 32768) = 0'))
            assert sweeping.sweep() == collector.Swept(collected=ending, pending=0)

        assert listed == [str(scene.root)] * listings
        first, second = collector.load_collected(scene.session_dir)
        assert [(item.kind, item.path) for item in first.observations] == [(parts.ObservationKind.DIRECTORY, '.')]
        assert first.observations == second.observations

    def test_a_unit_whose_tracer_lets_go_during_a_sweep_is_left_to_the_next_one(self, scene: _Scene) -> None:
        _ended_unit(scene, 'u-000001', policy_key='policy-1')
        later = _ended_unit(scene, 'u-000002', policy_key='policy-2')

        with ExitStack() as tracer:
            tracer.enter_context(held(journal.unit_directory(scene.session_dir, later.unit_dir) / journal.TRACE_LOCK))

            def checkout_of(session_dir: Path, policy_key: str) -> observations.Checkout:
                tracer.close()
                return scene.checkout

            sweeping = collector.Collector(scene.session_dir, _seams(scene, checkout_of=checkout_of))
            first = sweeping.sweep()
            after_first = _collected_dirs(scene)
            second = sweeping.sweep()

        assert (first, after_first) == (collector.Swept(collected=1, pending=1), ['u-000001'])
        assert second == collector.Swept(collected=1, pending=0)

    def test_an_entered_unit_with_no_end_is_left_as_it_is(self, scene: _Scene) -> None:
        write_unit(scene.session_dir, UnitSpec(), started_ns=scene.started_ns, cwd=scene.root,
                   unit_temp=scene.unit_temp, ended=False)

        assert collector.Collector(scene.session_dir, _seams(scene)).sweep() == collector.Swept(0, 0)
        assert _collected_dirs(scene) == []


@dataclass(frozen=True)
class _Temps:
    """The temporary directories of units that never ended: *own*, named as the client names one, and
    *others*, which a journal names but no client made: a relative one, and one of another name."""

    own: Path
    others: tuple[Path, ...]

    def deleted_but_the_others(self) -> bool:
        return not self.own.exists() and all(other.is_dir() for other in self.others)

    def untouched(self) -> bool:
        return self.own.is_dir() and all(other.is_dir() for other in self.others)


def _later_run(scene: _Scene, tmp_path: Path, unit_dir: str, number: int, *, ended: bool) -> Path:
    """A later run of the unit in *unit_dir*, and the temporary directory it was given."""
    temp = tmp_path / f'{journal.UNIT_TEMP_PREFIX}later-{unit_dir}-{number}'
    temp.mkdir()
    write_later_run(scene.session_dir, unit_dir, number, ended=ended, unit_temp=str(temp))
    return temp


@pytest.fixture
def unended_later(scene: _Scene, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Temps:
    """The temporary directory of a later run whose client was killed, and two that no client made."""
    monkeypatch.chdir(tmp_path)
    own = _later_run(scene, tmp_path, 'u-later-0', 1, ended=False)
    relative, unprefixed = Path(f'{journal.UNIT_TEMP_PREFIX}relative-later'), tmp_path / 'somebody-elses-files'
    for index, temp in enumerate((relative, unprefixed), start=1):
        temp.mkdir()
        write_later_run(scene.session_dir, f'u-later-{index}', 1, ended=False, unit_temp=str(temp))
    return _Temps(own, (tmp_path / relative, unprefixed))


@pytest.fixture
def unended(scene: _Scene, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Temps:
    monkeypatch.chdir(tmp_path)
    own = tmp_path / f'{journal.UNIT_TEMP_PREFIX}unended'
    relative, unprefixed = Path(f'{journal.UNIT_TEMP_PREFIX}relative'), tmp_path / 'somebodys-files'
    for index, temp in enumerate((own, relative, unprefixed)):
        write_unit(scene.session_dir, UnitSpec(unit_dir=f'u-unended-{index}', test_unit=f'scripts/unended-{index}.sh'),
                   started_ns=scene.started_ns, cwd=scene.root, unit_temp=temp, ended=False)
    return _Temps(own, (tmp_path / relative, unprefixed))


class TestServe:
    def test_it_holds_the_lock_while_serving_and_returns_once_told_to_stop(self, scene: _Scene) -> None:
        running: list[bool] = []

        def at_pause(clock: _Clock) -> None:
            running.append(journal.collector_running(scene.session_dir))
            (scene.session_dir / journal.COLLECTOR_STOP).touch()

        served = collector.Collector(scene.session_dir, _seams(scene, _Clock(at_pause))).serve()

        assert served is collector.Served.STOPPED
        assert running == [True] and not journal.collector_running(scene.session_dir)

    def test_a_second_serve_returns_at_once_while_the_lock_is_held(self, scene: _Scene) -> None:
        clock = _Clock()

        with held(scene.session_dir / journal.COLLECTOR_LOCK):
            served = collector.Collector(scene.session_dir, _seams(scene, clock)).serve()

        assert served is collector.Served.HELD

    def test_it_ends_by_itself_when_no_live_process_carries_the_first_uses_session_id(self, scene: _Scene) -> None:
        _first_use(scene)
        write_unit(scene.session_dir, UnitSpec(), started_ns=scene.started_ns, cwd=scene.root,
                   unit_temp=scene.unit_temp, ended=False)
        asked: list[int] = []

        def alive(sid: int) -> bool:
            asked.append(sid)
            return False

        served = collector.Collector(scene.session_dir, _seams(scene, alive=alive)).serve()

        assert served is collector.Served.ABANDONED and asked == [4000]
        assert collector.read_ending(scene.session_dir) is docs.SessionEnding.ABANDONED
        records, _ = journal.read_journal(scene.session_dir)
        assert [entered.unit_dir for entered in journal.units_without_end(records)] == ['u-000001']

    def test_it_asks_whether_the_session_lives_only_once_every_alive_check(self, scene: _Scene) -> None:
        _first_use(scene)
        asked: list[float] = []

        def at_pause(clock: _Clock) -> None:
            if clock.now - start > 2.5 * collector.ALIVE_CHECK_SECONDS:
                (scene.session_dir / journal.COLLECTOR_STOP).touch()
        ticking = _Clock(at_pause)
        start = ticking.now

        def alive(sid: int) -> bool:
            asked.append(ticking.now - start)
            return True

        served = collector.Collector(scene.session_dir, _seams(scene, ticking, alive=alive)).serve()

        assert served is collector.Served.STOPPED
        assert ticking.pauses > len(asked) == 3
        assert asked[0] == 0 and all(later - earlier >= collector.ALIVE_CHECK_SECONDS
                                     for earlier, later in pairwise(asked))

    def test_it_ends_by_itself_once_the_sessions_stop_at_has_passed(self, scene: _Scene) -> None:
        _first_use(scene)

        served = collector.Collector(scene.session_dir, _seams(scene, now=lambda: NOW + timedelta(hours=25))).serve()

        assert served is collector.Served.ABANDONED

    @pytest.mark.defect('followup:12929:65dd1f52e0496e2c')
    def test_told_to_stop_in_the_middle_of_a_sweep_it_lets_go_and_stop_collects_every_unit_left(
        self, scene: _Scene,
    ) -> None:
        units = ('u-000001', 'u-000002', 'u-000003')
        for index, unit_dir in enumerate(units):
            _ended_unit(scene, unit_dir, test_unit=f'scripts/{unit_dir}.sh', policy_key=f'policy-{index}')

        def checkout_of(session_dir: Path, policy_key: str) -> observations.Checkout:
            (session_dir / journal.COLLECTOR_STOP).touch()
            return scene.checkout

        seams = _seams(scene, checkout_of=checkout_of)

        served = collector.Collector(scene.session_dir, seams).serve()

        assert served is collector.Served.STOPPED
        assert _collected_dirs(scene) == [units[0]]
        assert not journal.collector_running(scene.session_dir)

        stopped = collector.stop(scene.session_dir, seams.clock(), seams)

        assert stopped == collector.Drained()
        report = session_report.build_report(scene.session_dir, _report_seams(scene))
        assert report.complete
        assert sorted(run.test_unit for run in report.recordings) == [f'scripts/{unit_dir}.sh' for unit_dir in units]


    @pytest.mark.parametrize('ending', [
        {'alive': lambda sid: False}, {'now': lambda: NOW + timedelta(hours=25)},
    ], ids=['its-process-tree-gone', 'its-stop-at-passed'])
    def test_ending_by_itself_it_deletes_the_temps_of_the_units_it_never_collected(
        self, scene: _Scene, unended: _Temps, ending: dict[str, Any],
    ) -> None:
        _first_use(scene)
        traced = _ended_unit(scene)

        with held(journal.unit_directory(scene.session_dir, traced.unit_dir) / journal.TRACE_LOCK):
            served = collector.Collector(scene.session_dir, _seams(scene, **ending)).serve()

        assert served is collector.Served.ABANDONED
        assert collector.read_ending(scene.session_dir) is docs.SessionEnding.ABANDONED
        assert not Path(traced.unit_temp).exists() and unended.deleted_but_the_others()
        assert _collected_dirs(scene) == []

    def test_ending_by_itself_it_deletes_the_temp_of_a_later_run_that_never_ended(
        self, scene: _Scene, unended_later: _Temps,
    ) -> None:
        _first_use(scene)

        assert collector.Collector(scene.session_dir, _seams(scene, alive=lambda sid: False)).serve() \
            is collector.Served.ABANDONED

        assert unended_later.deleted_but_the_others()

    def test_a_session_directory_removed_between_two_sweeps_ends_it(self, scene: _Scene, unended: _Temps) -> None:
        def at_pause(clock: _Clock) -> None:
            assert clock.pauses == 1, 'it serves on after its session directory is gone'
            shutil.rmtree(scene.session_dir)

        _first_use(scene)

        served = collector.Collector(scene.session_dir, _seams(scene, _Clock(at_pause))).serve()

        assert served is collector.Served.ABANDONED
        assert not scene.session_dir.exists() and unended.deleted_but_the_others()

    def test_a_session_directory_removed_with_a_unit_in_hand_ends_it(self, scene: _Scene, unended: _Temps) -> None:
        in_hand = _ended_unit(scene)

        def checkout_of(session_dir: Path, policy_key: str) -> observations.Checkout:
            shutil.rmtree(session_dir)
            return scene.checkout

        served = collector.Collector(scene.session_dir, _seams(scene, checkout_of=checkout_of)).serve()

        assert served is collector.Served.ABANDONED
        assert not scene.session_dir.exists()
        assert not Path(in_hand.unit_temp).exists() and unended.deleted_but_the_others()

    def test_an_error_while_the_session_is_still_there_is_raised_and_deletes_no_temp(
        self, scene: _Scene, unended: _Temps,
    ) -> None:
        in_hand = _ended_unit(scene)
        (scene.session_dir / journal.OBSERVATION_SETS_DIR).write_text('a file where a directory belongs')

        with pytest.raises(OSError):
            collector.Collector(scene.session_dir, _seams(scene)).serve()

        assert Path(in_hand.unit_temp).is_dir() and unended.untouched()

    def test_told_to_stop_it_deletes_no_temp_of_a_unit_that_may_still_run(
        self, scene: _Scene, unended: _Temps,
    ) -> None:
        def at_pause(clock: _Clock) -> None:
            (scene.session_dir / journal.COLLECTOR_STOP).touch()

        served = collector.Collector(scene.session_dir, _seams(scene, _Clock(at_pause))).serve()

        assert served is collector.Served.STOPPED and unended.untouched()


def _report_seams(scene: _Scene) -> session_report.Seams:
    moment = observations.Moment(scene.checkout, observations.Asker(object_format='sha1'))
    return session_report.Seams(ask=lambda session_dir, policy_key: moment.ask_stored)


class TestDrain:
    def test_with_no_collector_running_it_collects_in_process(self, scene: _Scene) -> None:
        _ended_unit(scene)
        seams = _seams(scene)

        drained = collector.drain(scene.session_dir, seams.clock() + 5, seams)

        assert drained == collector.Drained()
        assert _collected_dirs(scene) == ['u-000001']

    def test_with_a_collector_serving_it_goes_through_the_drain_request(self, scene: _Scene) -> None:
        _first_use(scene)
        real_time = {'clock': time.monotonic, 'pause': collector.REAL_SEAMS.pause}
        serving_paused = threading.Event()

        def serving_pause(seconds: float) -> None:
            serving_paused.set()
            collector.REAL_SEAMS.pause(seconds)

        serving = collector.Collector(scene.session_dir, _seams(scene, clock=time.monotonic, pause=serving_pause))
        thread = threading.Thread(target=serving.serve)
        thread.start()
        try:
            assert serving_paused.wait(_SERVING_WAIT_SECS)
            _ended_unit(scene)

            drained = collector.drain(scene.session_dir, time.monotonic() + _SERVING_WAIT_SECS, _seams(scene, **real_time))
        finally:
            (scene.session_dir / journal.COLLECTOR_STOP).touch()
            thread.join(_SERVING_WAIT_SECS)

        assert drained == collector.Drained()
        assert (scene.session_dir / journal.DRAIN_DONE).exists()
        assert _collected_dirs(scene) == ['u-000001']

    def test_a_unit_that_ends_after_the_call_does_not_hold_up_an_in_process_drain(self, scene: _Scene) -> None:
        before = _ended_unit(scene, 'u-000001')
        with ExitStack() as first_lock, ExitStack() as later_lock:
            first_lock.enter_context(held(journal.unit_directory(scene.session_dir, before.unit_dir) / journal.TRACE_LOCK))

            def at_pause(clock: _Clock) -> None:
                if clock.pauses == 1:
                    later = _ended_unit(scene, 'u-000002')
                    later_lock.enter_context(
                        held(journal.unit_directory(scene.session_dir, later.unit_dir) / journal.TRACE_LOCK))
                    first_lock.close()
            seams = _seams(scene, _Clock(at_pause))

            drained = collector.drain(scene.session_dir, seams.clock() + 0.5 * collector.FINAL_WAIT_SECONDS, seams)

        assert drained == collector.Drained()
        assert _collected_dirs(scene) == ['u-000001']

    def test_a_serving_collector_answers_once_the_units_ended_before_the_call_are_collected(
        self, scene: _Scene,
    ) -> None:
        _first_use(scene)
        before = _ended_unit(scene, 'u-000001')
        serving_paused = threading.Event()

        def serving_pause(seconds: float) -> None:
            serving_paused.set()
            collector.REAL_SEAMS.pause(seconds)

        later: list[journal.Entered] = []
        with ExitStack() as first_lock, ExitStack() as later_lock:
            first_lock.enter_context(held(journal.unit_directory(scene.session_dir, before.unit_dir) / journal.TRACE_LOCK))

            def drain_pause(seconds: float) -> None:
                if not later:
                    later.append(_ended_unit(scene, 'u-000002'))
                    later_lock.enter_context(
                        held(journal.unit_directory(scene.session_dir, later[0].unit_dir) / journal.TRACE_LOCK))
                    first_lock.close()
                collector.REAL_SEAMS.pause(seconds)

            frozen = _seams(scene, clock=lambda: 1000.0, pause=serving_pause)
            thread = threading.Thread(target=collector.Collector(scene.session_dir, frozen).serve)
            thread.start()
            try:
                assert serving_paused.wait(_SERVING_WAIT_SECS)
                drained = collector.drain(scene.session_dir, time.monotonic() + _SERVING_WAIT_SECS,
                                          _seams(scene, clock=time.monotonic, pause=drain_pause))
            finally:
                (scene.session_dir / journal.COLLECTOR_STOP).touch()
                thread.join(_SERVING_WAIT_SECS)

        assert drained == collector.Drained()
        assert _collected_dirs(scene) == ['u-000001']

    def test_a_drain_past_its_deadline_is_late(self, scene: _Scene) -> None:
        _ended_unit(scene)
        seams = _seams(scene)

        with held(scene.session_dir / journal.COLLECTOR_LOCK):
            drained = collector.drain(scene.session_dir, seams.clock() + 1, seams)

        assert isinstance(drained, collector.Late)


class TestStop:
    def test_stop_ends_serve_then_collects_a_unit_that_ended_after_its_last_sweep(self, scene: _Scene) -> None:
        def at_pause(clock: _Clock) -> None:
            _ended_unit(scene)
            (scene.session_dir / journal.COLLECTOR_STOP).touch()

        served = collector.Collector(scene.session_dir, _seams(scene, _Clock(at_pause))).serve()
        uncollected = _collected_dirs(scene)
        seams = _seams(scene)

        stopped = collector.stop(scene.session_dir, seams.clock() + 5, seams)

        assert (served, uncollected, stopped) == (collector.Served.STOPPED, [], collector.Drained())
        assert _collected_dirs(scene) == ['u-000001']

    def test_stop_deletes_the_temp_of_a_unit_that_never_ended(self, scene: _Scene, unended: _Temps) -> None:
        collected = _ended_unit(scene)
        seams = _seams(scene)

        stopped = collector.stop(scene.session_dir, seams.clock() + 5, seams)

        assert stopped == collector.Drained() and _collected_dirs(scene) == [collected.unit_dir]
        assert unended.deleted_but_the_others()

    def test_stop_deletes_the_temp_of_a_later_run_that_never_ended(self, scene: _Scene, unended_later: _Temps) -> None:
        seams = _seams(scene)

        assert collector.stop(scene.session_dir, seams.clock() + 5, seams) == collector.Drained()

        assert unended_later.deleted_but_the_others()

    def test_a_session_no_collector_reads_any_longer_has_its_later_runs_temps_deleted(
        self, scene: _Scene, unended_later: _Temps,
    ) -> None:
        collector.delete_unit_temps(scene.session_dir)

        assert unended_later.deleted_but_the_others()

    def test_a_late_stop_deletes_the_temps_of_every_unit_left(self, scene: _Scene, unended: _Temps) -> None:
        uncollected = _ended_unit(scene)
        seams = _seams(scene)

        with held(scene.session_dir / journal.COLLECTOR_LOCK):
            stopped = collector.stop(scene.session_dir, seams.clock() + 1, seams)

        assert isinstance(stopped, collector.Late) and _collected_dirs(scene) == []
        assert not Path(uncollected.unit_temp).exists() and unended.deleted_but_the_others()
        unit = journal.unit_directory(scene.session_dir, uncollected.unit_dir)
        assert (unit / journal.TRACE).exists(), 'the trace of a unit nobody read is evidence, and stays'

    def test_stop_while_a_collector_never_lets_go_is_late(self, scene: _Scene) -> None:
        seams = _seams(scene)

        with held(scene.session_dir / journal.COLLECTOR_LOCK):
            stopped = collector.stop(scene.session_dir, seams.clock() + 1, seams)

        assert isinstance(stopped, collector.Late)
        assert (scene.session_dir / journal.COLLECTOR_STOP).exists()

    def test_stop_while_a_tracer_never_lets_go_of_a_tree_with_nothing_running_is_late_at_its_deadline(
        self, scene: _Scene,
    ) -> None:
        entered = _ended_unit(scene)
        _, offset = journal.read_lines(scene.session_dir)
        seams = _seams(scene, running=lambda pid: False)
        deadline = seams.clock() + 2 * collector.FINAL_WAIT_SECONDS

        with held(journal.unit_directory(scene.session_dir, entered.unit_dir) / journal.TRACE_LOCK):
            stopped = collector.stop(scene.session_dir, deadline, seams)

        assert stopped == collector.Late(f'1 units that ended before byte {offset} still had no final trace')
        assert seams.clock() >= deadline
        assert _collected_dirs(scene) == []


def _process(proc: Path, pid: int, sid: int, *, state: str = 'S') -> None:
    """A /proc entry for *pid* in session *sid* and in *state*, its name holding the ') ' its parser
    must skip."""
    (proc / str(pid)).mkdir(parents=True)
    (proc / str(pid) / 'stat').write_text(f'{pid} (odd) name) {state} 1 {pid} {sid} 0 -1 4194560\n')


class TestSessionAlive:
    def test_a_session_whose_leader_lives_is_alive(self, tmp_path: Path) -> None:
        _process(tmp_path, 4000, 4000)

        assert collector.session_alive(4000, proc=tmp_path)

    def test_a_session_whose_leader_is_gone_is_alive_while_another_member_lives(self, tmp_path: Path) -> None:
        _process(tmp_path, 4100, 4000)

        assert collector.session_alive(4000, proc=tmp_path)

    def test_a_leader_pid_reused_in_another_session_is_not_the_session(self, tmp_path: Path) -> None:
        _process(tmp_path, 4000, 77)
        _process(tmp_path, 4200, 77)

        assert not collector.session_alive(4000, proc=tmp_path)

    def test_a_session_with_no_process_left_is_not_alive(self, tmp_path: Path) -> None:
        (tmp_path / 'self').mkdir()

        assert not collector.session_alive(4000, proc=tmp_path)


class TestProcessRunning:
    @pytest.mark.parametrize(('state', 'running'), [('S', True), ('R', True), ('Z', False), ('X', False)],
                             ids=['sleeping', 'running', 'zombie', 'dead'])
    def test_a_listed_process_runs_unless_it_is_a_zombie_or_dead(
        self, tmp_path: Path, state: str, running: bool,
    ) -> None:
        _process(tmp_path, 300, 4000, state=state)

        assert collector.process_running(300, proc=tmp_path) is running

    def test_a_pid_with_no_proc_entry_is_not_running(self, tmp_path: Path) -> None:
        (tmp_path / 'self').mkdir()

        assert not collector.process_running(300, proc=tmp_path)


class TestThePassesPrograms:
    def test_a_unit_executing_a_program_an_opened_pass_names_observes_it_by_content_identity(
        self, scene: _Scene,
    ) -> None:
        program = scene.root / 'target' / 'debug' / 'app'
        program.parent.mkdir(parents=True)
        shutil.copyfile(os.path.realpath(sys.executable), program)
        journal.append(scene.session_dir, journal.Opened(NOW, 'debug.json', (str(program),)))
        trace = ended_trace(f'execve("{program}", ["app"], 0x7ffe /* 3 vars */) = 0')
        _ended_unit_with(scene, trace)

        collector.Collector(scene.session_dir, _seams(scene)).sweep()

        [unit] = collector.load_collected(scene.session_dir)
        assert [(item.kind, item.path) for item in unit.observations] == [
            (parts.ObservationKind.PROGRAM, 'target/debug/app'),
        ]


def _ended_unit_with(scene: _Scene, trace: bytes) -> journal.Entered:
    entered, _ = write_unit(
        scene.session_dir, UnitSpec(trace=trace), started_ns=scene.started_ns, cwd=scene.root,
        unit_temp=scene.unit_temp,
    )
    return entered
