"""The test-unit cache's collector (``verify_cache.units.collector``): one ended unit's directory and
journal records turned into a CollectedUnit, with R3's verdict on whether it can be recorded.

Small cases on tmp_path: unit directories are laid out by _verify_cache_unit_dirs as the client lays
them out, over a checkout that is a plain directory with its TrackedTree written in the test.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath
from typing import Any

import pytest
from _verify_cache_unit_dirs import COMMAND, UnitSpec, ended_trace, write_unit
from df_access_classes import TrackedTree

from orchestrator.verify_cache.units import collector, journal, observations
from orchestrator.verify_cache.units import documents as docs

R = docs.NotRecordedReason
NOW = datetime(2026, 12, 25, 19, 0, tzinfo=UTC)


def _session(*, retry: bool = False) -> docs.Session:
    return docs.Session(
        role='task', retry=retry, warm_base=False, classes={docs.TestUnitClass.INFRA: docs.ClassState.LOG},
        pinned_units=frozenset(), pinned_programs=frozenset(), flake_debt=docs.FlakeDebt(True, frozenset()),
        spot_check=docs.SpotCheck(0.0, 'seed'), canary_due=False, stop_at=NOW + timedelta(hours=24),
        recordings='recordings',
    )


@dataclass(frozen=True)
class _Scene:
    session_dir: Path
    root: Path
    unit_temp: Path
    checkout: collector.Checkout
    started_ns: int


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    root = tmp_path / 'w'
    root.mkdir()
    (root / 'data.txt').write_bytes(b'hello\n')
    session_dir = tmp_path / 'sessions' / 's1'
    (session_dir / journal.UNITS_DIR).mkdir(parents=True)
    checkout = collector.Checkout(
        root=PurePosixPath(root), git_common_dir=PurePosixPath(tmp_path / 'main.git'),
        tree=TrackedTree(frozenset({PurePosixPath('data.txt')}), frozenset()), object_format='sha1', ignore=(),
        second_roots=(),
    )
    return _Scene(session_dir, root, tmp_path / 'unit-tmp', checkout, time.time_ns())


def _read_data(scene: _Scene) -> bytes:
    return ended_trace(f'openat(AT_FDCWD<{scene.root}>, "data.txt", O_RDONLY) = 3<{scene.root}/data.txt>')


def _collect(scene: _Scene, spec: UnitSpec, *, retry: bool = False) -> collector.CollectedUnit:
    entered, ended = write_unit(
        scene.session_dir, spec, started_ns=scene.started_ns, cwd=scene.root, unit_temp=scene.unit_temp,
    )
    assert ended is not None
    return collector.collect_unit(
        scene.session_dir, entered, ended, _session(retry=retry), scene.checkout,
        observations.Asker(object_format='sha1'),
    )


class TestARecordableUnit:
    def test_a_traced_unit_that_passed_with_a_clean_final_trace_is_recordable(self, scene: _Scene) -> None:
        count = scene.root.parent / 'count'
        spec = UnitSpec(trace=_read_data(scene), outputs={str(count): b'counts: 3\n'})

        collected = _collect(scene, spec)

        assert collected.reasons == frozenset()
        assert collected.ended is docs.TestUnitEnding.PASSED
        assert [(item.kind, item.path) for item in collected.observations] == [(docs.ObservationKind.TRACKED, 'data.txt')]
        assert collected.writes == () and collected.live == ()
        assert collected.cpu_seconds == 0.5
        assert collected.tracer_cpu_seconds == pytest.approx(0.03)
        assert collected.wall_seconds == 1.25
        assert abs(collected.started_at.timestamp() - scene.started_ns / 1e9) < 1e-5
        assert collected.command == COMMAND
        assert collected.command.start.env['TMPDIR'] == collector.UNIT_TEMP_PLACEHOLDER
        assert collected.outputs == (docs.RecordedOutput(collector.output_placeholder(1), b'counts: 3\n'),)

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
        (UnitSpec(untraced_mark=True, trace=None, lock=False, tracer_cpu=None), False, {R.UNTRACED}),
        (UnitSpec(trace=ended_trace('openat(AT_FDCWD</w>, "trunc')), False, {R.UNREADABLE_TRACE}),
        (UnitSpec(command=b'not a command'), False, {R.FAULT}),
    ], ids=['failed', 'stopped', 'pid-never-ended', 'later-attempt', 'retry', 'never-trace', 'no-tracer',
            'strace-exec-failed', 'unparsed-line', 'unreadable-command'])
    def test_each_run_level_reason(self, scene: _Scene, spec: UnitSpec, retry: bool, reasons: set[R]) -> None:
        collected = _collect(scene, spec, retry=retry)

        assert collected.reasons == reasons

    def test_an_untraced_unit_is_still_collected_with_its_cpu_and_no_tracer_cpu(self, scene: _Scene) -> None:
        spec = UnitSpec(untraced_reason=journal.UntracedReason.NEVER_TRACE, trace=None, lock=False, tracer_cpu=None)

        collected = _collect(scene, spec)

        assert (collected.cpu_seconds, collected.tracer_cpu_seconds, collected.observations) == (0.5, None, ())

    def test_an_unreadable_command_is_a_fault_with_its_detail_and_no_command(self, scene: _Scene) -> None:
        collected = _collect(scene, UnitSpec(command=b'not a command'))

        assert collected.command is None and collected.fault

    def test_observes_own_reasons_pass_through(self, scene: _Scene) -> None:
        made = f'openat(AT_FDCWD<{scene.root}>, "made.txt", O_WRONLY|O_CREAT|O_TRUNC, 0666) = 3<{scene.root}/made.txt>'

        collected = _collect(scene, UnitSpec(trace=ended_trace(made)))

        assert collected.reasons == {R.WROTE_OUTSIDE}
        assert collected.writes == (observations.UnitWrite('openat', 'made.txt'),)


class TestTheCollectedDocument:
    def test_a_collected_unit_round_trips_through_the_wire(self, scene: _Scene) -> None:
        collected = _collect(scene, UnitSpec(trace=_read_data(scene), outputs={str(scene.root.parent / 'c'): b'3'}))

        assert collector.CollectedUnit.from_wire(collected.to_wire()) == collected

    def test_a_fault_round_trips_through_the_wire(self, scene: _Scene) -> None:
        collected = _collect(scene, UnitSpec(command=b'not a command'))

        assert collector.CollectedUnit.from_wire(collected.to_wire()) == collected

    def test_load_collected_returns_every_collected_unit_of_the_session(self, scene: _Scene) -> None:
        first = _collect(scene, UnitSpec(trace=_read_data(scene)))
        second = _collect(scene, UnitSpec(unit_dir='u-000002', test_unit='scripts/two.sh', exit_code=3))
        for collected in (first, second):
            collector.dump_collected(scene.session_dir, collected)

        assert collector.load_collected(scene.session_dir) == (first, second)

    def test_a_wire_document_with_an_unknown_key_is_refused(self, scene: _Scene) -> None:
        wire: dict[str, Any] = {**_collect(scene, UnitSpec()).to_wire(), 'colour': 'blue'}

        with pytest.raises((TypeError, ValueError), match='colour'):
            collector.CollectedUnit.from_wire(wire)


class TestTheCommandFile:
    def test_a_rendered_command_reads_back_as_itself(self) -> None:
        assert collector.read_command(collector.render_command(COMMAND)) == COMMAND

    def test_an_unlimited_limit_and_an_empty_affinity_read_back(self) -> None:
        command = replace(COMMAND, start=replace(COMMAND.start, affinity=(), limits={'core': (None, None)}))

        assert collector.read_command(collector.render_command(command)) == command
