"""A unit that fails although its recording held, through the compiled client and the real tracer on a
private store: run again at once, classified at close, evicted and pinned
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.6; boundary rows 9a, 11, 12, 25 and the second
half of 28).

The hidden input is the size of data.txt, read with stat: a recording keeps the type and mode of a
path the test only asked about, not its size, so it still holds after an edit. Each case records its
unit in one session, edits data.txt, and runs it in a second.

Every case needs cc and a working ptrace, so the whole file is cost class host, as
test_df_verify_units_run.py is.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import os
import signal
import stat
import subprocess
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest
from orchestrator.verify_cache.units import collector, decide, journal
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.pins import Pin
from verify_units_scene import (
    CALL_TIMEOUT_SECONDS,
    WAIT_SECONDS,
    Built,
    Scene,
    build_client,
    collected_of,
    entered_of,
    entries_of,
    faults_of,
    private_store_of,
    recording_of,
    records_of,
    replays_of,
    report_of,
    run_arguments,
    scene_over,
    session_dir_of,
    stored,
    unit_report_of,
    until_the_coarse_clock_passes_the_change_of,
)

from df_child_trace import program_started

pytestmark = [pytest.mark.host, pytest.mark.whole_tree_guard]

K, LR = docs.DivergenceKind, docs.LaterRunOutcome
UNIT = 'scripts/size.sh'


@pytest.fixture(scope='module')
def built(tmp_path_factory: pytest.TempPathFactory) -> Built:
    return build_client(tmp_path_factory.mktemp('bin'))


@pytest.fixture
def scene(tmp_path: Path, built: Built) -> Iterator[Scene]:
    with scene_over(tmp_path, built) as made:
        yield made


@dataclass(frozen=True)
class Hidden:
    """A unit that passes while data.txt has the size it was recorded at. Otherwise it adds a line to
    *marks*, sets n to how many times it did, and goes on as *failing* says, with *more* as $2 and on."""

    marks: Path
    failing: str
    more: tuple[str, ...] = ()
    outputs: tuple[Path, ...] = ()

    def arguments(self, *, attempt: int = 1, limit: float | None = None, unit_class: str = 'infra', unit: str = UNIT) -> list[str]:
        script = ('if [ "$(stat -c %s data.txt)" = 9 ]; then exit 0; fi; '
                  f'echo ran >> "$1"; n=$(wc -l < "$1"); {self.failing}')
        extra = [option for output in self.outputs for option in ('--output', str(output))]
        if limit is not None:
            extra += ['--limit', str(limit)]
        return run_arguments(unit, 'sh', '-c', script, 'sh', str(self.marks), *self.more, attempt=attempt, extra=extra,
                             unit_class=unit_class)

    @property
    def times_failed(self) -> int:
        return len(self.marks.read_text().splitlines())


def _hidden(tmp_path: Path, failing: str, *more: Path, outputs: tuple[Path, ...] = ()) -> Hidden:
    return Hidden(tmp_path / 'marks', failing, tuple(str(path) for path in more), outputs)


def _recorded(scene: Scene, arguments: Sequence[str], unit: str = UNIT) -> dict[str, str]:
    """*unit* run once and recorded in the private store, in a session now closed."""
    session = scene.session()
    ran = scene.call(arguments, session)
    assert ran.returncode == 0, ran.stderr
    _closed(scene, session)
    assert len(stored(scene, unit)) == 1, unit_report_of(session, unit)
    return session


def _then_edited(scene: Scene, hidden: Hidden) -> dict[str, str]:
    """A new session in which *hidden*'s recording holds and its test fails."""
    _recorded(scene, hidden.arguments())
    (scene.checkout / 'data.txt').write_text('the data, edited\n')
    return scene.session()


def _closed(scene: Scene, session: Mapping[str, str]) -> str:
    closed = scene.call(['close'], session)
    assert closed.returncode == 0, closed.stderr
    return closed.stdout


def _divergence(session: Mapping[str, str]) -> docs.Divergence:
    [divergence] = report_of(session).divergences
    return divergence


def _granted(session: Mapping[str, str]) -> list[journal.LaterRunGranted]:
    return [run for run in journal.later_run_records(session_dir_of(session)) if isinstance(run, journal.LaterRunGranted)]


def _pins(scene: Scene) -> tuple[Pin, ...]:
    return asyncio.run(private_store_of(scene).pins())


def _later_directory(session: Mapping[str, str], number: int, unit: str = UNIT) -> Path:
    return journal.later_run_directory(session_dir_of(session), entered_of(session, unit).unit_dir, number)


#: Continues a failing Hidden whose $2 is the pids file and $3 an output: it writes the output, and from
#: its second failure on starts three background trees, one plain, one through timeout and one through
#: setsid, which each give their command a process group of its own. Each is a shell with a sleeping
#: child and adds both pids to the file; the script goes on once all three said so over a FIFO.
OUTPUT_THEN_TREES = r'''echo "run $n" > "$3"; [ "$n" = 1 ] && exit 7
tree='sleep 600 & echo "$$ $!" >> "$0"; echo up > "$1"; wait'
up="$TMPDIR/up"; mkfifo "$up"; exec 3<>"$up"
sh -c "$tree" "$2" "$up" & timeout 300 sh -c "$tree" "$2" "$up" & setsid sh -c "$tree" "$2" "$up" &
read said <&3; read said <&3; read said <&3
'''


@dataclass(frozen=True)
class Trees:
    """A unit that failed once and whose later runs each started OUTPUT_THEN_TREES' trees: its output, the
    file naming their processes, and the session it runs in."""

    hidden: Hidden
    output: Path
    pids: Path
    session: dict[str, str]


def _with_trees(scene: Scene, tmp_path: Path, then: str, *more: Path) -> Trees:
    """*then* is what a later run does once its trees are up, with *more* as $4 and on."""
    output, pids = tmp_path / 'one.txt', tmp_path / 'pids'
    hidden = _hidden(tmp_path, OUTPUT_THEN_TREES + then, pids, output, *more, outputs=(output,))
    return Trees(hidden, output, pids, _then_edited(scene, hidden))


def _none_running(trees: Trees) -> None:
    """Asserts that the six processes each later run named are all gone."""
    named = [int(pid) for pid in trees.pids.read_text().split()]
    later_runs = trees.hidden.times_failed - 1
    assert later_runs >= 1 and len(named) == 6 * later_runs, (later_runs, named)
    assert [pid for pid in named if collector.process_running(pid)] == []


class TestClassified:
    def test_a_missed_input_fails_again_and_is_evicted_pinned_and_never_replayed(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        hidden = _hidden(tmp_path, 'exit 7')
        session = _then_edited(scene, hidden)

        ran = scene.call(hidden.arguments(), session)
        printed = _closed(scene, session)

        assert ran.returncode == 7, ran.stderr
        assert hidden.times_failed == 3
        assert f'divergence missed_input {UNIT}, later runs: failed failed' in printed.splitlines(), printed
        kinds = [type(record) for record in records_of(session)]
        assert kinds.index(journal.Ended) < kinds.index(journal.LaterRunGranted), kinds
        divergence = _divergence(session)
        assert (divergence.kind, divergence.later_runs) == (K.MISSED_INPUT, (LR.FAILED, LR.FAILED))
        assert divergence.recorded_observations and divergence.run_observations
        assert stored(scene, UNIT) == ()
        assert [(pin.subject, pin.divergence, pin.task) for pin in _pins(scene)] == [(UNIT, K.MISSED_INPUT, None)]
        following = scene.session(on=['infra'])
        assert scene.call(hidden.arguments(), following).returncode == 7
        _closed(scene, following)
        assert replays_of(following, UNIT) == [] and _granted(following) == []
        assert unit_report_of(following, UNIT).reason is docs.DecisionReason.PINNED

    def test_a_held_unit_of_an_unobserved_class_is_run_again_observed_and_classified(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        hidden = _hidden(tmp_path, 'exit 7')
        session = _then_edited(scene, hidden)
        session_file = session_dir_of(session) / journal.SESSION_FILE
        session_file.write_text(docs.dump_session(dataclasses.replace(
            docs.load_session(session_file.read_bytes()), unobserved_classes=frozenset({docs.TestUnitClass.INFRA}))))

        ran = scene.call(hidden.arguments(), session)
        _closed(scene, session)

        assert ran.returncode == 7, ran.stderr
        assert entered_of(session, UNIT).untraced_reason is journal.UntracedReason.OFFLINE
        assert program_started(_later_directory(session, 1) / journal.TRACE)
        divergence = _divergence(session)
        assert (divergence.kind, divergence.later_runs) == (K.MISSED_INPUT, (LR.FAILED, LR.FAILED))
        assert stored(scene, UNIT) == ()
        assert [(pin.subject, pin.divergence) for pin in _pins(scene)] == [(UNIT, K.MISSED_INPUT)]

    def test_a_pinned_unit_recorded_again_is_compared_though_it_does_not_replay(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        hidden = _hidden(tmp_path, 'exit 7')
        session = _then_edited(scene, hidden)
        scene.call(hidden.arguments(), session)
        _closed(scene, session)
        (scene.checkout / 'data.txt').write_text('9 bytes.\n')
        _recorded(scene, hidden.arguments())

        following = scene.session(on=['infra'])
        ran = scene.call(hidden.arguments(), following)
        _closed(scene, following)

        assert ran.returncode == 0, ran.stderr
        assert replays_of(following, UNIT) == [] and entered_of(following, UNIT).command_matched is True
        unit = unit_report_of(following, UNIT)
        assert unit.reason is docs.DecisionReason.PINNED and unit.checked
        [pin] = _pins(scene)
        assert pin.history.held_at is not None

    def test_an_unstable_result_fails_once_then_passes_and_run_still_returns_the_failure(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        hidden = _hidden(tmp_path, '[ "$n" -gt 1 ]')
        session = _then_edited(scene, hidden)

        ran = scene.call(hidden.arguments(), session)
        _closed(scene, session)

        assert ran.returncode == 1, ran.stderr
        divergence = _divergence(session)
        assert (divergence.kind, divergence.later_runs) == (K.UNSTABLE_RESULT, (LR.PASSED, LR.PASSED))
        assert unit_report_of(session, UNIT).ended is docs.TestUnitEnding.FAILED

    def test_without_the_time_for_three_runs_none_starts_and_it_is_unclassified(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        hidden = _hidden(tmp_path, 'exit 7')
        session = _then_edited(scene, hidden)

        ran = scene.call(hidden.arguments(limit=1), session)
        _closed(scene, session)

        assert ran.returncode == 7, ran.stderr
        assert hidden.times_failed == 1 and _granted(session) == []
        assert (_divergence(session).kind, _divergence(session).later_runs) == (K.UNCLASSIFIED, ())

    def test_a_test_that_can_no_longer_be_started_is_unclassified(self, scene: Scene) -> None:
        unit, script = 'scripts/gone.sh', scene.checkout / 'scripts' / 'gone.sh'
        script.write_text('#!/bin/sh\nif [ "$(stat -c %s data.txt)" = 9 ]; then exit 0; fi\nrm "$0"\nexit 7\n')
        script.chmod(0o755)
        subprocess.run(['git', 'add', str(script)], cwd=scene.checkout, check=True, capture_output=True)
        arguments = run_arguments(unit, 'scripts/gone.sh')
        _recorded(scene, arguments, unit)
        (scene.checkout / 'data.txt').write_text('the data, edited\n')
        session = scene.session()

        ran = scene.call(arguments, session)
        _closed(scene, session)

        assert ran.returncode == 7, ran.stderr
        divergence = _divergence(session)
        assert (divergence.kind, divergence.later_runs) == (K.UNCLASSIFIED, (LR.NOT_STARTED,) * 3)

    def test_a_unit_that_dies_of_a_signal_is_run_again_and_run_dies_of_the_first(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        hidden = _hidden(tmp_path, '[ "$n" -gt 1 ] && kill -KILL $$; kill -SEGV $$')
        session = _then_edited(scene, hidden)

        ran = scene.call(hidden.arguments(), session)
        _closed(scene, session)

        assert ran.returncode == -signal.SIGSEGV, ran.stderr
        assert (_divergence(session).kind, _divergence(session).later_runs) == (K.MISSED_INPUT, (LR.FAILED, LR.FAILED))

    def test_a_replay_a_shared_path_voided_is_pinned_and_the_next_verify_runs_it_and_is_not_void(
        self, scene: Scene,
    ) -> None:
        unit, untracked = 'scripts/shared.sh', scene.checkout / 'untracked.txt'
        untracked.write_text('before\n')
        until_the_coarse_clock_passes_the_change_of(untracked)
        arguments = run_arguments(unit, 'sh', '-c', 'cat data.txt untracked.txt > /dev/null')
        _recorded(scene, arguments, unit)
        voided = scene.session(on=['infra'])
        assert scene.call(arguments, voided).returncode == 0
        assert len(replays_of(voided, unit)) == 1
        untracked.write_text('after\n')
        _closed(scene, voided)

        until_the_coarse_clock_passes_the_change_of(untracked)
        following = scene.session(on=['infra'])
        assert scene.call(arguments, following).returncode == 0
        _closed(scene, following)

        assert report_of(voided).void and _divergence(voided).kind is K.SHARED_PATH
        assert [(pin.subject, pin.divergence) for pin in _pins(scene)] == [(unit, K.SHARED_PATH)]
        assert unit_report_of(following, unit).reason is docs.DecisionReason.PINNED
        assert replays_of(following, unit) == [] and not report_of(following).void


class TestWhatTheCallerFinds:
    def test_the_outputs_are_those_the_first_failure_left(self, scene: Scene, tmp_path: Path) -> None:
        outputs = tmp_path / 'one.txt', tmp_path / 'two.txt'
        failing = ('echo "run $n" > "$2"; [ "$n" -gt 1 ] && echo extra > "$3"; '
                   '[ "$n" = 1 ] && chmod 640 "$2" && touch -d @1000000000 "$2"; exit 7')
        hidden = _hidden(tmp_path, failing, *outputs, outputs=outputs)
        session = _then_edited(scene, hidden)

        ran = scene.call(hidden.arguments(), session)
        _closed(scene, session)

        assert ran.returncode == 7, ran.stderr
        assert hidden.times_failed == 3
        one, two = outputs
        assert one.read_text() == 'run 1\n'
        assert (stat.S_IMODE(one.stat().st_mode), one.stat().st_mtime) == (0o640, 1_000_000_000)
        assert not two.exists()
        assert {path.name for path in tmp_path.glob('*.txt*')} == {'one.txt'}, 'nothing set aside is left behind'

    def test_a_later_run_neither_sees_nor_removes_what_the_first_failure_left(self, scene: Scene, tmp_path: Path) -> None:
        directory = tmp_path / 'out'
        directory.mkdir()
        output = directory / 'result.txt'
        hidden = _hidden(tmp_path, 'ls -A "$3"; rm -f "$3"/*; echo "run $n" > "$2"; exit 7', output, directory,
                         outputs=(output,))
        session = _then_edited(scene, hidden)

        ran = scene.call(hidden.arguments(), session)

        assert ran.returncode == 7, ran.stderr
        listed = [(_later_directory(session, run.number) / journal.LATER_OUTPUT).read_text() for run in _granted(session)]
        assert listed == ['', '']
        assert output.read_text() == 'run 1\n' and list(directory.iterdir()) == [output]
        assert faults_of(session, UNIT) == []

    def test_an_output_whose_directory_a_later_run_removed_is_a_fault(self, scene: Scene, tmp_path: Path) -> None:
        directory = tmp_path / 'out'
        directory.mkdir()
        output = directory / 'result.txt'
        hidden = _hidden(tmp_path, '[ "$n" -gt 1 ] && rm -rf "$3"; echo "run $n" > "$2"; exit 7', output, directory,
                         outputs=(output,))
        session = _then_edited(scene, hidden)

        ran = scene.call(hidden.arguments(), session)

        assert ran.returncode == 7, ran.stderr
        assert len(_granted(session)) == 2 and not output.exists()
        [fault] = faults_of(session, UNIT)
        assert 'cannot be put back' in fault.reason

    def test_an_output_is_not_touched_when_no_later_run_is_made(self, scene: Scene, tmp_path: Path) -> None:
        output = tmp_path / 'one.txt'
        hidden = _hidden(tmp_path, 'echo "run $n" > "$2"; stat -c %i "$2"; exit 7', output, outputs=(output,))
        session = _then_edited(scene, hidden)

        ran = scene.call(hidden.arguments(limit=1), session)

        assert ran.returncode == 7, ran.stderr
        assert _granted(session) == []
        assert output.read_text() == 'run 1\n' and ran.stdout == f'{output.stat().st_ino}\n'

    def test_a_later_run_is_traced_in_a_temporary_directory_of_its_own_and_its_output_is_kept_apart(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        hidden = _hidden(tmp_path, 'echo "$n in $TMPDIR"; echo "$n complains" >&2; exit 7')
        session = _then_edited(scene, hidden)

        ran = scene.call(hidden.arguments(), session)
        temps = [granted.unit_temp for granted in _granted(session)]
        first = entered_of(session, UNIT).unit_temp
        _closed(scene, session)

        assert ran.stdout == f'1 in {first}\n'
        assert '1 complains' in ran.stderr and '2 complains' not in ran.stderr and '3 complains' not in ran.stderr
        assert len({first, *temps}) == 3
        assert not any(Path(temp).exists() for temp in (first, *temps))
        for number, temp in enumerate(temps, start=1):
            directory = _later_directory(session, number)
            assert program_started(directory / journal.TRACE)
            assert (directory / journal.LATER_OUTPUT).read_text() == f'{number + 1} in {temp}\n{number + 1} complains\n'

    @pytest.mark.defect('review:15451:d85ee20ea9f1')
    @pytest.mark.timing(reason='a later run that outlives its share is stopped: the share is the behaviour under test')
    def test_later_runs_that_hang_are_stopped_at_their_share_with_every_process_they_started(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        trees = _with_trees(scene, tmp_path, 'sleep 600')

        ran = scene.call(trees.hidden.arguments(), trees.session)
        _none_running(trees)
        _closed(scene, trees.session)

        assert ran.returncode == 7, ran.stderr
        divergence = _divergence(trees.session)
        assert (divergence.kind, divergence.later_runs) == (K.UNCLASSIFIED, (LR.STOPPED,) * 3)
        assert trees.output.read_text() == 'run 1\n'

    @pytest.mark.defect('review:15451:d85ee20ea9f1')
    def test_later_runs_that_end_by_themselves_leave_no_process_they_started(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        trees = _with_trees(scene, tmp_path, 'exit 7')

        ran = scene.call(trees.hidden.arguments(), trees.session)
        _none_running(trees)
        _closed(scene, trees.session)

        assert ran.returncode == 7, ran.stderr
        divergence = _divergence(trees.session)
        assert (divergence.kind, divergence.later_runs) == (K.MISSED_INPUT, (LR.FAILED, LR.FAILED))
        assert trees.output.read_text() == 'run 1\n'

    def test_a_later_run_that_kills_its_tracer_leaves_no_process_and_is_no_fault(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        trees = _with_trees(
            scene, tmp_path, r"""kill -KILL "$(sed -n 's/^TracerPid:[[:space:]]*//p' /proc/$$/status)"; exit 7""")

        ran = scene.call(trees.hidden.arguments(), trees.session)

        _none_running(trees)
        assert ran.returncode == 7, ran.stderr
        assert faults_of(trees.session, UNIT) == []

    @pytest.mark.defect('review:15451:d85ee20ea9f1')
    def test_a_signal_to_the_client_during_a_later_run_ends_it_with_the_first_failures_status(
        self, scene: Scene, tmp_path: Path,
    ) -> None:
        ready = tmp_path / 'ready'
        os.mkfifo(ready)
        trees = _with_trees(scene, tmp_path, 'echo ready > "$4"; sleep 600', ready)
        client = scene.start(trees.hidden.arguments(), trees.session)
        try:
            assert ready.read_text() == 'ready\n'
            client.send_signal(signal.SIGTERM)
            client.wait(timeout=WAIT_SECONDS)
            _none_running(trees)
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(client.pid, signal.SIGKILL)
            client.communicate()
        _closed(scene, trees.session)

        assert client.returncode == 7
        assert trees.output.read_text() == 'run 1\n'
        divergence = _divergence(trees.session)
        assert (divergence.kind, divergence.later_runs) == (K.UNCLASSIFIED, (LR.STOPPED,))


class TestWhatIsNotRunAgain:
    def _failed_once(self, hidden: Hidden, session: Mapping[str, str]) -> None:
        assert hidden.times_failed == 1
        assert _granted(session) == []

    def test_a_unit_that_held_nothing(self, scene: Scene, tmp_path: Path) -> None:
        hidden = _hidden(tmp_path, 'exit 7')
        (scene.checkout / 'data.txt').write_text('the data, edited\n')
        session = scene.session()

        assert scene.call(hidden.arguments(), session).returncode == 7

        self._failed_once(hidden, session)

    def test_a_second_attempt(self, scene: Scene, tmp_path: Path) -> None:
        hidden = _hidden(tmp_path, 'exit 7')
        session = _then_edited(scene, hidden)

        assert scene.call(hidden.arguments(attempt=2), session).returncode == 7

        self._failed_once(hidden, session)

    def test_a_unit_whose_command_differed(self, scene: Scene, tmp_path: Path) -> None:
        hidden = _hidden(tmp_path, 'exit 7')
        session = _then_edited(scene, hidden)

        assert scene.call(hidden.arguments(), session, extra={'DF_TEST_VARIABLE': 'new'}).returncode == 7

        assert entered_of(session, UNIT).command_matched is False
        self._failed_once(hidden, session)

    def test_a_unit_whose_output_cannot_be_copied(self, scene: Scene, tmp_path: Path) -> None:
        output = tmp_path / 'result'
        hidden = _hidden(tmp_path, 'mkdir "$2"; exit 7', output, outputs=(output,))
        session = _then_edited(scene, hidden)

        assert scene.call(hidden.arguments(), session).returncode == 7

        self._failed_once(hidden, session)
        assert len(faults_of(session, UNIT)) == 1 and output.is_dir()

    def test_a_unit_whose_client_was_started_with_a_child_of_its_own(
        self, scene: Scene, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Such a child, a job of the shell that became the client, cannot be told from a later run's."""
        monkeypatch.setenv('PWD', str(scene.checkout))  # as the shell below corrects it, before it starts the client
        hidden, job = _hidden(tmp_path, 'exit 7'), tmp_path / 'job'
        session = _then_edited(scene, hidden)
        with_a_job = 'sleep 600 > /dev/null 2>&1 & echo $! > "$0"; exec "$@"'
        try:
            ran = subprocess.run(
                ['sh', '-c', with_a_job, str(job), str(scene.built.client), *hidden.arguments()], cwd=scene.checkout,
                env=scene.env(session), capture_output=True, text=True, timeout=CALL_TIMEOUT_SECONDS, check=False,
            )

            assert ran.returncode == 7, ran.stderr
            assert entered_of(session, UNIT).command_matched is True
            self._failed_once(hidden, session)
            assert len(faults_of(session, UNIT)) == 1
            assert collector.process_running(int(job.read_text()))
        finally:
            os.kill(int(job.read_text()), signal.SIGKILL)

    def test_a_unit_the_client_was_told_to_stop(self, scene: Scene, tmp_path: Path) -> None:
        hidden = _hidden(tmp_path, 'echo ready; exec sleep 600')
        session = _then_edited(scene, hidden)
        client = scene.start(hidden.arguments(), session)
        try:
            assert client.stdout is not None and client.stdout.readline() == 'ready\n'
            client.send_signal(signal.SIGTERM)
            client.wait(timeout=WAIT_SECONDS)
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(client.pid, signal.SIGKILL)
            client.communicate()

        assert client.returncode == -signal.SIGTERM
        assert entered_of(session, UNIT).command_matched is True
        self._failed_once(hidden, session)


def test_a_rust_unit_decided_at_open_is_run_again_too(scene: Scene, tmp_path: Path) -> None:
    unit, hidden = 'fixture::reads@debug$size', _hidden(tmp_path, 'exit 7')
    arguments = hidden.arguments(unit_class='rust', unit=unit)
    first = scene.session()
    assert scene.call(arguments, first).returncode == 0
    _closed(scene, first)
    held = docs.CitedRun(docs.Citation(1, 1), recording_of(collected_of(first)[unit]))
    (scene.checkout / 'data.txt').write_text('the data, edited\n')
    session = scene.session()
    decide.write_decision(session_dir_of(session), decide.Decided(
        unit, docs.TestUnitClass.RUST, docs.TestUnitDecision.WOULD_REPLAY, docs.DecisionReason.HELD, held))

    ran = scene.call(arguments, session)

    assert ran.returncode == 7, ran.stderr
    assert len(entries_of(session, unit)) == 1 and len(_granted(session)) == 2
    assert hidden.times_failed == 3
