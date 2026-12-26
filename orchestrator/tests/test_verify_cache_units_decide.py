"""One decision per unit (A8.4 Which process does this, R5, R10), and the directory the client reads
it from. Observations are asked through a fake ask; no client runs."""
from __future__ import annotations

import json
import shutil
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import timedelta
from pathlib import Path, PurePosixPath
from typing import Any

import pytest
from _verify_cache_test_units import NOW, PROGRAM, run, rust_unit, session
from df_access_classes import TrackedTree

from orchestrator.verify_cache.units import client_setup, collector, decide, journal, tagged_fields
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.documents import (
    ClassState,
    DecisionReason,
    ObservationKind,
    TestUnitClass,
    TestUnitDecision,
)
from orchestrator.verify_cache.units.observations import Asked, Asker, NotAskable

_UNIT = rust_unit('beam::cantilever')
_INFRA = 'scripts/probe.sh'
_OBSERVATION = docs.Observation(ObservationKind.TRACKED, 'data/beam.json', 'answer-1')


def _cited(recording_id: int, *, hours_ago: int = 0, test_unit: str = _UNIT,
           unit_class: TestUnitClass = TestUnitClass.RUST, code: tuple[str, ...] = ('identity-1',)) -> docs.CitedRun:
    recorded = run(test_unit, unit_class=unit_class, ran_at=NOW - timedelta(hours=hours_ago),
                   observations=(_OBSERVATION,), code=code)
    return docs.CitedRun(docs.Citation(recording_id, 7), recorded)


def _holding(*recording_ids: int):
    return lambda recorded: any(recorded is candidate.run for candidate in _CANDIDATES if
                                candidate.cites.recording_id in recording_ids)


_CANDIDATES = tuple(_cited(recording_id, hours_ago=recording_id) for recording_id in range(1, 7))


def _decide(
    candidates: tuple[docs.CitedRun, ...] = _CANDIDATES, holds: Callable[[docs.RecordedRun], bool] = lambda _run: True,
    **given: Any,
) -> decide.Decided:
    return decide.decide(TestUnitClass.RUST, _UNIT, session(**given), candidates, holds)


class TestDecide:
    def test_a_retry_session_runs_every_unit(self) -> None:
        decided = _decide(retry=True)

        assert (decided.decision, decided.reason, decided.held) == (TestUnitDecision.RUN, DecisionReason.RETRY, None)

    @pytest.mark.parametrize('given', [{'pinned_units': frozenset({_UNIT})}, {'pinned_programs': frozenset({PROGRAM})}])
    def test_a_pinned_unit_or_a_unit_of_a_pinned_program_runs(self, given: Mapping[str, Any]) -> None:
        assert _decide(**given).reason is DecisionReason.PINNED

    def test_unreadable_flake_debt_runs_every_unit(self) -> None:
        decided = _decide(flake_debt=docs.FlakeDebt(False, frozenset()))

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.FLAKE_DEBT_UNREADABLE)

    def test_a_unit_in_flake_debt_runs(self) -> None:
        assert _decide(flake_debt=docs.FlakeDebt(True, frozenset({_UNIT}))).reason is DecisionReason.FLAKE_DEBT

    def test_retry_comes_before_a_pin_and_a_pin_before_flake_debt(self) -> None:
        assert _decide(retry=True, pinned_units=frozenset({_UNIT})).reason is DecisionReason.RETRY
        assert _decide(pinned_units=frozenset({_UNIT}), flake_debt=docs.FlakeDebt(False, frozenset())).reason \
            is DecisionReason.PINNED

    def test_no_candidate_runs_for_want_of_a_recording(self) -> None:
        assert _decide(()).reason is DecisionReason.NO_RECORDING

    def test_candidates_none_of_which_holds_run_as_not_held(self) -> None:
        decided = _decide(holds=lambda _run: False)

        assert (decided.decision, decided.reason, decided.held) == (TestUnitDecision.RUN, DecisionReason.NOT_HELD, None)

    def test_a_holding_candidate_replays_when_the_class_is_on_and_would_in_log(self) -> None:
        on = _decide(holds=_holding(3), classes={TestUnitClass.RUST: ClassState.ON})
        log = _decide(holds=_holding(3), classes={TestUnitClass.RUST: ClassState.LOG})

        assert (on.decision, on.reason) == (TestUnitDecision.REPLAY, DecisionReason.HELD)
        assert (log.decision, log.reason) == (TestUnitDecision.WOULD_REPLAY, DecisionReason.HELD)
        assert on.held is not None and on.held.cites.recording_id == 3

    def test_the_most_recent_holding_candidate_is_held_whatever_the_order_given(self) -> None:
        decided = _decide(tuple(reversed(_CANDIDATES)), holds=_holding(2, 3))

        assert decided.held is not None and decided.held.cites.recording_id == 2

    def test_at_most_the_most_recent_recordings_per_unit_are_tried(self) -> None:
        tried: list[int] = []

        def holds(recorded: docs.RecordedRun) -> bool:
            tried.append(next(c.cites.recording_id for c in _CANDIDATES if c.run is recorded))
            return False

        _decide(holds=holds)

        assert tried == [1, 2, 3, 4]
        assert _decide(holds=_holding(5, 6)).reason is DecisionReason.NOT_HELD


def _ask(answers: Mapping[tuple[ObservationKind, str], Asked | NotAskable]):
    return lambda kind, path: answers[(kind, path)]


class TestHolds:
    def test_equal_code_and_equal_answers_hold(self) -> None:
        recorded = _cited(1).run

        assert decide.holds(recorded, ('identity-1',), _ask({(ObservationKind.TRACKED, 'data/beam.json'): Asked('answer-1', 1)}))

    def test_other_code_does_not_hold(self) -> None:
        recorded = _cited(1).run

        assert not decide.holds(recorded, ('identity-2',), _ask({(ObservationKind.TRACKED, 'data/beam.json'): Asked('answer-1', 1)}))

    def test_another_answer_does_not_hold(self) -> None:
        recorded = _cited(1).run

        assert not decide.holds(recorded, ('identity-1',), _ask({(ObservationKind.TRACKED, 'data/beam.json'): Asked('answer-2', 1)}))

    def test_a_question_with_no_answer_does_not_hold(self) -> None:
        recorded = _cited(1).run
        not_askable = NotAskable(docs.NotRecordedReason.UNRESOLVED_PATH, 'gone')

        assert not decide.holds(recorded, ('identity-1',), _ask({(ObservationKind.TRACKED, 'data/beam.json'): not_askable}))


def _decided(decision: TestUnitDecision, cited: docs.CitedRun | None = None) -> decide.Decided:
    reason = DecisionReason.NOT_HELD if decision is TestUnitDecision.RUN else DecisionReason.HELD
    held = None if decision is TestUnitDecision.RUN else (cited or _cited(1))
    return decide.Decided(_UNIT, TestUnitClass.RUST, decision, reason, held)


_HELD_ARITY = {'unit': 1, 'decision': 1, 'output': 1}


class TestDecisionDirectory:
    def test_the_decision_reads_back_as_written(self, tmp_path: Path) -> None:
        for decision in TestUnitDecision:
            session_dir = tmp_path / decision.value
            decided = _decided(decision)

            decide.write_decision(session_dir, decided)

            assert decide.read_decision(session_dir, _UNIT) == decided

    def test_a_replay_holds_its_descriptor_its_command_and_its_outputs(self, tmp_path: Path) -> None:
        cited = _cited(1)

        decide.write_decision(tmp_path, _decided(TestUnitDecision.REPLAY, cited))

        directory = tmp_path / journal.DECIDED_DIR / decide.decision_key(_UNIT)
        held = tagged_fields.decode((directory / journal.HELD).read_bytes(), decide.HELD_VERSION, _HELD_ARITY, 'held')
        assert held == (('unit', (_UNIT.encode(),)), ('decision', (b'replay',)), ('output', (b'1',)))
        assert (directory / journal.HELD_COMMAND).read_bytes() == collector.render_command(cited.run.command)
        assert (directory / journal.OUTPUTS_DIR / '1').read_bytes() == cited.run.outputs[0].content

    def test_a_would_be_replay_has_no_outputs(self, tmp_path: Path) -> None:
        decide.write_decision(tmp_path, _decided(TestUnitDecision.WOULD_REPLAY))

        directory = tmp_path / journal.DECIDED_DIR / decide.decision_key(_UNIT)
        assert (directory / journal.HELD).is_file() and (directory / journal.HELD_COMMAND).is_file()
        assert not (directory / journal.OUTPUTS_DIR).exists()

    def test_a_run_has_its_decision_alone(self, tmp_path: Path) -> None:
        decide.write_decision(tmp_path, _decided(TestUnitDecision.RUN))

        directory = tmp_path / journal.DECIDED_DIR / decide.decision_key(_UNIT)
        assert sorted(path.name for path in directory.iterdir()) == [journal.DECISION]

    def test_the_directory_appears_whole_under_its_key_alone(self, tmp_path: Path) -> None:
        decide.write_decision(tmp_path, _decided(TestUnitDecision.REPLAY))

        assert [path.name for path in (tmp_path / journal.DECIDED_DIR).iterdir()] == [decide.decision_key(_UNIT)]

    def test_the_key_is_the_fnv1a_hash_the_client_computes(self) -> None:
        assert decide.decision_key(_UNIT) == client_setup.fnv1a_hex(_UNIT.encode())
        assert client_setup.fnv1a_hex(b'') == 'cbf29ce484222325'

    def test_a_second_unit_whose_key_is_taken_is_refused_naming_both(self, tmp_path: Path) -> None:
        decide.write_decision(tmp_path, _decided(TestUnitDecision.RUN))
        other = decide.Decided(rust_unit('beam::plate'), TestUnitClass.RUST, TestUnitDecision.RUN,
                               DecisionReason.NO_RECORDING, None)
        decided_dir = tmp_path / journal.DECIDED_DIR
        shutil.copytree(decided_dir / decide.decision_key(_UNIT), decided_dir / decide.decision_key(other.test_unit))

        with pytest.raises(ValueError) as refused:
            decide.write_decision(tmp_path, other)
        with pytest.raises(ValueError) as unread:
            decide.read_decision(tmp_path, other.test_unit)

        for message in (str(refused.value), str(unread.value)):
            assert _UNIT in message and other.test_unit in message

    def test_a_decision_that_cannot_be_typed_is_refused_as_a_document(self, tmp_path: Path) -> None:
        decide.write_decision(tmp_path, _decided(TestUnitDecision.RUN))
        decision = tmp_path / journal.DECIDED_DIR / decide.decision_key(_UNIT) / journal.DECISION
        decision.write_text(json.dumps({**json.loads(decision.read_text()), 'decision': 7}))

        with pytest.raises(docs.DocumentError) as refused:
            decide.read_decision(tmp_path, _UNIT)

        assert 'decision' in str(refused.value)


def _session_dir(tmp_path: Path, recordings: docs.SessionRecordings | None) -> Path:
    session_dir = tmp_path / 'session'
    session_dir.mkdir()
    path = session_dir / 'recordings'
    if recordings is not None:
        decide.write_recordings(path, recordings)
    given = session(classes={TestUnitClass.INFRA: ClassState.ON}, recordings=str(path))
    (session_dir / journal.SESSION_FILE).write_text(docs.dump_session(given))
    return session_dir


def _checkout(root: Path) -> collector.Checkout:
    return collector.Checkout(
        root=PurePosixPath(root), git_common_dir=PurePosixPath(root / '.git'),
        tree=TrackedTree(frozenset({PurePosixPath('data/beam.json')}), frozenset()),
        object_format='sha1', ignore=(), second_roots=(),
    )


class TestDecideAtRun:
    def _recordings(self, root: Path) -> docs.SessionRecordings:
        answer = Asker(object_format='sha1').ask(ObservationKind.TRACKED, str(root / 'data/beam.json'),
                                                 _checkout(root).roots)
        assert isinstance(answer, Asked)
        cited = _cited(1, test_unit=_INFRA, unit_class=TestUnitClass.INFRA, code=())
        observed = replace(cited.run, observations=(replace(_OBSERVATION, answer=answer.answer),))
        return docs.SessionRecordings((replace(cited, run=observed),), ())

    @pytest.fixture
    def root(self, tmp_path: Path) -> Path:
        root = tmp_path / 'checkout'
        (root / 'data').mkdir(parents=True)
        (root / 'data/beam.json').write_text('{"span": 3}\n')
        return root

    def test_a_holding_recording_is_decided_and_written(self, tmp_path: Path, root: Path) -> None:
        session_dir = _session_dir(tmp_path, self._recordings(root))

        decided = decide.decide_at_run(session_dir, TestUnitClass.INFRA, _INFRA, _checkout(root))

        assert (decided.decision, decided.reason) == (TestUnitDecision.REPLAY, DecisionReason.HELD)
        assert decide.read_decision(session_dir, _INFRA) == decided

    def test_a_changed_input_runs_as_not_held(self, tmp_path: Path, root: Path) -> None:
        session_dir = _session_dir(tmp_path, self._recordings(root))
        (root / 'data/beam.json').write_text('{"span": 4}\n')

        assert decide.decide_at_run(session_dir, TestUnitClass.INFRA, _INFRA, _checkout(root)).reason \
            is DecisionReason.NOT_HELD

    def test_recordings_with_no_slices_run_as_a_fault(self, tmp_path: Path, root: Path) -> None:
        session_dir = _session_dir(tmp_path, None)
        (session_dir / 'recordings').write_text(docs.dump_recordings(self._recordings(root)))

        decided = decide.decide_at_run(session_dir, TestUnitClass.INFRA, _INFRA, _checkout(root))

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.FAULT)
        assert decide.read_decision(session_dir, _INFRA) == decided

    def test_an_unreadable_slice_runs_as_a_fault(self, tmp_path: Path, root: Path) -> None:
        session_dir = _session_dir(tmp_path, self._recordings(root))
        (session_dir / f'recordings{decide.SLICES_SUFFIX}' / decide.decision_key(_INFRA)).write_text('{"schema": 1}')

        decided = decide.decide_at_run(session_dir, TestUnitClass.INFRA, _INFRA, _checkout(root))

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.FAULT)

    def test_a_unit_is_decided_from_its_own_slice_without_reading_the_whole_file(
        self, tmp_path: Path, root: Path,
    ) -> None:
        session_dir = _session_dir(tmp_path, self._recordings(root))
        (session_dir / 'recordings').write_text('not the recordings')

        decided = decide.decide_at_run(session_dir, TestUnitClass.INFRA, _INFRA, _checkout(root))

        assert (decided.decision, decided.reason) == (TestUnitDecision.REPLAY, DecisionReason.HELD)

    def test_a_unit_with_no_run_under_its_key_has_no_recording(self, tmp_path: Path, root: Path) -> None:
        session_dir = _session_dir(tmp_path, self._recordings(root))

        decided = decide.decide_at_run(session_dir, TestUnitClass.INFRA, 'scripts/other.sh', _checkout(root))

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.NO_RECORDING)


class TestWriteRecordings:
    def test_each_unit_decided_at_run_gets_a_slice_of_its_runs_and_a_rust_unit_none(self, tmp_path: Path) -> None:
        infra = (_cited(1, test_unit=_INFRA, unit_class=TestUnitClass.INFRA, code=()),
                 _cited(2, hours_ago=1, test_unit=_INFRA, unit_class=TestUnitClass.INFRA, code=()))
        gui = _cited(3, test_unit='gui/window.spec', unit_class=TestUnitClass.GUI, code=())
        recordings = docs.SessionRecordings((*infra, gui, _cited(4)), ())
        path = tmp_path / 'recordings'

        decide.write_recordings(path, recordings)

        slices = tmp_path / f'recordings{decide.SLICES_SUFFIX}'
        assert docs.load_recordings(path.read_bytes()) == recordings
        assert sorted(entry.name for entry in slices.iterdir()) == sorted(
            decide.decision_key(unit) for unit in (_INFRA, 'gui/window.spec'))
        assert docs.load_recordings((slices / decide.decision_key(_INFRA)).read_bytes()).runs == infra

    def test_writing_again_replaces_the_slices(self, tmp_path: Path) -> None:
        path = tmp_path / 'recordings'
        decide.write_recordings(path, docs.SessionRecordings(
            (_cited(1, test_unit=_INFRA, unit_class=TestUnitClass.INFRA, code=()),), ()))

        decide.write_recordings(path, docs.SessionRecordings((), ()))

        assert list((tmp_path / f'recordings{decide.SLICES_SUFFIX}').iterdir()) == []


_UNDECIDED_DEFECT = 'review:15447:1c39b008daf8'


class TestUndecided:
    @pytest.mark.defect(_UNDECIDED_DEFECT)
    @pytest.mark.parametrize(('unit_class', 'test_unit'), [(TestUnitClass.INFRA, _INFRA), (TestUnitClass.RUST, _UNIT)])
    def test_in_a_retry_session_a_unit_no_call_decided_ran_for_retry(
        self, unit_class: TestUnitClass, test_unit: str,
    ) -> None:
        decided = decide.undecided(unit_class, test_unit, session(retry=True))

        assert decided == decide.Decided(test_unit, unit_class, TestUnitDecision.RUN, DecisionReason.RETRY, None)

    @pytest.mark.defect(_UNDECIDED_DEFECT)
    def test_a_pinned_unit_no_call_decided_ran_as_pinned(self) -> None:
        decided = decide.undecided(TestUnitClass.INFRA, _INFRA, session(pinned_units=frozenset({_INFRA})))

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.PINNED)

    @pytest.mark.defect(_UNDECIDED_DEFECT)
    def test_otherwise_a_unit_no_call_decided_ran_undecided(self) -> None:
        decided = decide.undecided(TestUnitClass.INFRA, _INFRA, session())

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.UNDECIDED)
