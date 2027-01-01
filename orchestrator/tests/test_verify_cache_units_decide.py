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

from orchestrator.verify_cache.units import (
    client_setup,
    collector,
    decide,
    journal,
    parts,
    tagged_fields,
)
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.documents import (
    ClassState,
    DecisionReason,
    TestUnitClass,
    TestUnitDecision,
)
from orchestrator.verify_cache.units.observations import Asked, Asker, Checkout, NotAskable
from orchestrator.verify_cache.units.parts import ObservationKind

_UNIT = rust_unit('beam::cantilever')
_INFRA = 'scripts/probe.sh'
_OBSERVATION = parts.Observation(ObservationKind.TRACKED, 'data/beam.json', 'answer-1')


_WhyNot = Callable[[docs.CitedRun], 'decide.NotHeld | None']


def _cited(recording_id: int, *, hours_ago: int = 0, test_unit: str = _UNIT,
           unit_class: TestUnitClass = TestUnitClass.RUST, code: tuple[str, ...] = ('identity-1',)) -> docs.CitedRun:
    recorded = run(test_unit, unit_class=unit_class, ran_at=NOW - timedelta(hours=hours_ago),
                   observations=(_OBSERVATION,), code=code)
    return docs.CitedRun(docs.Citation(recording_id, 7), recorded)


def _holding(*recording_ids: int) -> _WhyNot:
    """The recordings *recording_ids* hold; every other names an observation of its own."""
    return lambda cited: None if cited.cites.recording_id in recording_ids else decide.NotHeld(
        _seen_by(cited.cites.recording_id))


def _seen_by(recording_id: int) -> docs.Unheld:
    return docs.Unheld(ObservationKind.FILE, f'seen-by-{recording_id}')


_CANDIDATES = tuple(_cited(recording_id, hours_ago=recording_id) for recording_id in range(1, 7))


def _decide(
    candidates: tuple[docs.CitedRun, ...] = _CANDIDATES, why_not: _WhyNot = lambda _cited: None, **given: Any,
) -> decide.Decided:
    return decide.decide(TestUnitClass.RUST, _UNIT, session(**given), candidates, why_not)


class TestDecide:
    def test_a_retry_session_runs_every_unit(self) -> None:
        decided = _decide(retry=True)

        assert (decided.decision, decided.reason, decided.held) == (TestUnitDecision.RUN, DecisionReason.RETRY, None)

    @pytest.mark.parametrize('given', [{}, {'pinned_units': frozenset({_UNIT})}], ids=['held', 'pinned'])
    def test_once_its_canary_failed_a_session_runs_every_unit_and_compares_none(self, given: Mapping[str, Any]) -> None:
        decided = _decide(canary=docs.CanaryState.FAILED, classes={TestUnitClass.RUST: ClassState.ON}, **given)

        assert (decided.decision, decided.reason, decided.held) == (
            TestUnitDecision.RUN, DecisionReason.CANARY_FAILED, None)

    @pytest.mark.parametrize('given', [{'pinned_units': frozenset({_UNIT})}, {'pinned_programs': frozenset({PROGRAM})}])
    def test_a_pinned_unit_or_a_unit_of_a_pinned_program_runs(self, given: Mapping[str, Any]) -> None:
        decided = _decide(why_not=_holding(3), **given)

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.PINNED)
        assert decided.held is not None and decided.held.cites.recording_id == 3, 'it is compared all the same'

    @pytest.mark.parametrize('candidates', [_CANDIDATES, ()], ids=['none-holding', 'no-recording'])
    def test_a_pinned_unit_none_of_whose_recordings_holds_runs_pinned_holding_nothing(
        self, candidates: tuple[docs.CitedRun, ...],
    ) -> None:
        decided = _decide(candidates, why_not=_holding(), pinned_units=frozenset({_UNIT}))

        assert decided == decide.Decided(
            _UNIT, TestUnitClass.RUST, TestUnitDecision.RUN, DecisionReason.PINNED, None, None)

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

    def test_candidates_none_of_which_holds_run_as_not_held_naming_what_the_most_recent_saw(self) -> None:
        decided = _decide(tuple(reversed(_CANDIDATES)), why_not=_holding())

        assert (decided.decision, decided.reason, decided.held) == (TestUnitDecision.RUN, DecisionReason.NOT_HELD, None)
        assert decided.unheld == _seen_by(1)

    def test_a_recording_no_observation_kept_from_holding_names_nothing(self) -> None:
        decided = _decide(_CANDIDATES[:2], why_not=lambda cited: decide.NotHeld(
            None if cited.cites.recording_id == 1 else _seen_by(cited.cites.recording_id)))

        assert (decided.reason, decided.unheld) == (DecisionReason.NOT_HELD, None)

    def test_a_decision_that_holds_or_runs_for_any_other_reason_names_nothing(self) -> None:
        for decided in (_decide(why_not=_holding(3)), _decide(why_not=_holding(), retry=True), _decide(())):
            assert decided.unheld is None, decided

    @pytest.mark.parametrize('reason', sorted(set(DecisionReason) - {DecisionReason.HELD, *docs.RUN_AND_COMPARED}))
    def test_a_recording_held_by_a_unit_that_runs_and_is_not_compared_is_refused(self, reason: DecisionReason) -> None:
        with pytest.raises(ValueError, match=reason.value):
            decide.Decided(_UNIT, TestUnitClass.RUST, TestUnitDecision.RUN, reason, _cited(1))

    def test_a_replay_holding_no_recording_is_refused(self) -> None:
        with pytest.raises(ValueError, match='replay'):
            decide.Decided(_UNIT, TestUnitClass.RUST, TestUnitDecision.REPLAY, DecisionReason.HELD, None)

    @pytest.mark.parametrize('reason', [DecisionReason.NO_RECORDING, DecisionReason.RETRY])
    def test_what_did_not_hold_with_another_reason_is_refused(self, reason: DecisionReason) -> None:
        with pytest.raises(ValueError, match='seen-by-1'):
            decide.Decided(_UNIT, TestUnitClass.RUST, TestUnitDecision.RUN, reason, None, _seen_by(1))

    def test_a_holding_candidate_replays_when_the_class_is_on_and_would_in_log(self) -> None:
        on = _decide(why_not=_holding(3), classes={TestUnitClass.RUST: ClassState.ON})
        log = _decide(why_not=_holding(3), classes={TestUnitClass.RUST: ClassState.LOG})

        assert (on.decision, on.reason) == (TestUnitDecision.REPLAY, DecisionReason.HELD)
        assert (log.decision, log.reason) == (TestUnitDecision.WOULD_REPLAY, DecisionReason.HELD)
        assert on.held is not None and on.held.cites.recording_id == 3

    def test_the_most_recent_holding_candidate_is_held_whatever_the_order_given(self) -> None:
        decided = _decide(tuple(reversed(_CANDIDATES)), why_not=_holding(2, 3))

        assert decided.held is not None and decided.held.cites.recording_id == 2

    def test_at_most_the_most_recent_recordings_per_unit_are_tried(self) -> None:
        tried: list[int] = []

        def why_not(cited: docs.CitedRun) -> decide.NotHeld | None:
            tried.append(cited.cites.recording_id)
            return decide.NotHeld(None)

        _decide(why_not=why_not)

        assert tried == [1, 2, 3, 4]
        assert _decide(why_not=_holding(5, 6)).reason is DecisionReason.NOT_HELD


_ONLY_INFRA = {TestUnitClass.INFRA: ClassState.LOG}
_RUST_ANYWAY = {
    'retry': True, 'canary': docs.CanaryState.FAILED, 'pinned_units': frozenset({_UNIT}),
    'flake_debt': docs.FlakeDebt(False, frozenset()),
}


class TestAClassTheSessionDoesNotList:
    """A class whose switch is off is absent from the session's classes: its units run, untraced and unrecorded."""

    def test_its_unit_runs_class_off_though_a_recording_holds(self) -> None:
        decided = _decide(classes=_ONLY_INFRA)

        assert (decided.decision, decided.reason, decided.held) == (
            TestUnitDecision.RUN, DecisionReason.CLASS_OFF, None,
        )

    def test_a_session_listing_no_class_runs_every_unit_class_off(self) -> None:
        assert _decide(classes={}).reason is DecisionReason.CLASS_OFF

    def test_class_off_comes_before_retry_pins_and_flake_debt(self) -> None:
        assert _decide(classes=_ONLY_INFRA, **_RUST_ANYWAY).reason is DecisionReason.CLASS_OFF

    def test_a_faulted_or_undecided_unit_of_it_ran_class_off(self) -> None:
        given = session(classes=_ONLY_INFRA, **_RUST_ANYWAY)
        expected = decide.Decided(_UNIT, TestUnitClass.RUST, TestUnitDecision.RUN, DecisionReason.CLASS_OFF, None)

        assert decide.faulted(TestUnitClass.RUST, _UNIT, given) == expected
        assert decide.undecided(TestUnitClass.RUST, _UNIT, given) == expected

    @pytest.mark.parametrize('state', [ClassState.LOG, ClassState.ON])
    def test_a_listed_class_decides_as_before(self, state: ClassState) -> None:
        listed = {TestUnitClass.RUST: state}

        assert _decide(why_not=_holding(3), classes=listed).reason is DecisionReason.HELD
        assert _decide(classes=listed, retry=True).reason is DecisionReason.RETRY
        assert decide.faulted(TestUnitClass.RUST, _UNIT, session(classes=listed)).reason is DecisionReason.FAULT
        assert decide.undecided(TestUnitClass.RUST, _UNIT, session(classes=listed)).reason is DecisionReason.UNDECIDED


def _ask(answers: Mapping[tuple[ObservationKind, str], Asked | NotAskable]):
    return lambda kind, path: answers[(kind, path)]


_DATA = (ObservationKind.TRACKED, 'data/beam.json')
_LIBRARY = parts.Observation(ObservationKind.ABSENT, 'target/debug/libfoo.so', 'absent')
_STORED = {_DATA: Asked('answer-1', 1), (_LIBRARY.kind, _LIBRARY.path): Asked('absent', None)}


def _why_not_held(
    changes: Mapping[tuple[ObservationKind, str], Asked | NotAskable], code: tuple[str, ...] = ('identity-1',),
) -> decide.NotHeld | None:
    """Why a recording of code identity-1 that observed the data file, then the library's absence,
    does not hold when its questions answer as stored but for *changes*."""
    recorded = replace(_cited(1).run, observations=parts.ObservationSet((_OBSERVATION, _LIBRARY)))
    return decide.why_not_held(recorded, code, decide.Changes(_ask({**_STORED, **changes})).first)


class TestWhyNotHeld:
    def test_equal_code_and_equal_answers_hold(self) -> None:
        assert _why_not_held({}) is None

    def test_the_first_observation_in_stored_order_that_answers_differently_is_named(self) -> None:
        library_only = _why_not_held({(_LIBRARY.kind, _LIBRARY.path): Asked('present', 1)})
        both = _why_not_held({_DATA: Asked('answer-2', 1), (_LIBRARY.kind, _LIBRARY.path): Asked('present', 1)})

        assert library_only == decide.NotHeld(docs.Unheld(ObservationKind.ABSENT, 'target/debug/libfoo.so'))
        assert both == decide.NotHeld(docs.Unheld(ObservationKind.TRACKED, 'data/beam.json'))

    def test_a_question_with_no_answer_names_itself(self) -> None:
        not_askable = NotAskable(docs.NotRecordedReason.UNRESOLVED_PATH, 'gone')

        assert _why_not_held({_DATA: not_askable}) == decide.NotHeld(docs.Unheld(*_DATA))

    @pytest.mark.parametrize('argv0', ['@DF_CHECKOUT@/target/debug/deps/units-0123', 'target/debug/deps/units-0123'])
    def test_other_code_names_the_program_the_recordings_command_ran(self, argv0: str) -> None:
        recorded = _cited(1).run
        recorded = replace(recorded, command=replace(recorded.command, argv=(argv0, '--exact')))

        assert decide.why_not_held(recorded, ('identity-2',), decide.Changes(_ask(_STORED)).first) == decide.NotHeld(
            docs.Unheld(ObservationKind.PROGRAM, 'target/debug/deps/units-0123'))


class TestChanges:
    def test_equal_sets_are_judged_once_and_another_set_again(self) -> None:
        asked: list[str] = []

        def ask(kind: ObservationKind, path: str) -> Asked | NotAskable:
            asked.append(path)
            return _STORED[(kind, path)]

        changes = decide.Changes(ask)
        both = (_OBSERVATION, _LIBRARY)
        present = replace(_LIBRARY, answer='present')

        assert [changes.first(parts.ObservationSet(both)) for _ in range(2)] == [None, None]
        assert asked == [_OBSERVATION.path, _LIBRARY.path]
        assert changes.first(parts.ObservationSet((present, _OBSERVATION))) == present
        assert asked == [_OBSERVATION.path, _LIBRARY.path, _LIBRARY.path]


def _decided(decision: TestUnitDecision, cited: docs.CitedRun | None = None) -> decide.Decided:
    reason = DecisionReason.NOT_HELD if decision is TestUnitDecision.RUN else DecisionReason.HELD
    held = None if decision is TestUnitDecision.RUN else (cited or _cited(1))
    unheld = docs.Unheld(*_DATA) if decision is TestUnitDecision.RUN else None
    return decide.Decided(_UNIT, TestUnitClass.RUST, decision, reason, held, unheld)


def _recordings(*cited: docs.CitedRun) -> docs.SessionRecordings:
    return docs.SessionRecordings(cited or (_cited(1),), ())


def _read_back(session_dir: Path, test_unit: str = _UNIT, *cited: docs.CitedRun) -> decide.Decided:
    """*test_unit*'s decision, the session's recordings being *cited*, or else the one _decided holds."""
    return decide.read_decision(session_dir, test_unit, _recordings(*cited).cited_run)


_HELD_ARITY = {'unit': 1, 'decision': 1, 'output': 1}
_PINNED = decide.Decided(_UNIT, TestUnitClass.RUST, TestUnitDecision.RUN, DecisionReason.PINNED, _cited(1))


class TestDecisionDirectory:
    def test_the_decision_reads_back_as_written(self, tmp_path: Path) -> None:
        for decision in TestUnitDecision:
            session_dir = tmp_path / decision.value
            decided = _decided(decision)

            decide.write_decision(session_dir, decided)

            assert _read_back(session_dir) == decided

    @pytest.mark.parametrize('decision', [TestUnitDecision.REPLAY, TestUnitDecision.WOULD_REPLAY])
    def test_a_held_decision_cites_its_recording_and_repeats_nothing_of_it(
        self, tmp_path: Path, decision: TestUnitDecision,
    ) -> None:
        decide.write_decision(tmp_path, _decided(decision))

        text = (tmp_path / journal.DECIDED_DIR / decide.decision_key(_UNIT) / journal.DECISION).read_text()

        assert json.loads(text)['held'] == {'recording_id': 1, 'evidence_event_id': 7}
        assert _OBSERVATION.answer not in text and _OBSERVATION.path not in text

    def test_a_decision_citing_a_recording_the_session_does_not_hold_is_refused_naming_it(self, tmp_path: Path) -> None:
        decide.write_decision(tmp_path, _decided(TestUnitDecision.REPLAY, _cited(41)))

        with pytest.raises(docs.DocumentError, match='41'):
            _read_back(tmp_path)

    @pytest.mark.parametrize('decision', [TestUnitDecision.REPLAY, TestUnitDecision.WOULD_REPLAY])
    def test_a_write_that_fails_part_way_leaves_no_descriptor_to_replay_from(
        self, tmp_path: Path, decision: TestUnitDecision,
    ) -> None:
        cited = _cited(1)
        broken = replace(cited, run=replace(cited.run, outputs=(parts.RecordedOutput('no placeholder', b'x'),)))

        with pytest.raises(ValueError, match='no placeholder'):
            decide.write_decision(tmp_path, _decided(decision, broken))

        assert not (tmp_path / journal.DECIDED_DIR / decide.decision_key(_UNIT) / journal.HELD).exists()

    def test_a_second_write_of_a_unit_keeps_its_first_decision(self, tmp_path: Path) -> None:
        first = _decided(TestUnitDecision.REPLAY)
        decide.write_decision(tmp_path, first)

        decide.write_decision(tmp_path, _decided(TestUnitDecision.RUN))

        assert _read_back(tmp_path) == first

    @pytest.mark.parametrize('left', [None, 0, 20], ids=['no-decision', 'empty-decision', 'truncated-decision'])
    def test_a_unit_whose_write_was_cut_short_is_decided_again(self, tmp_path: Path, left: int | None) -> None:
        directory = tmp_path / journal.DECIDED_DIR / decide.decision_key(_UNIT)
        directory.mkdir(parents=True)
        if left is not None:
            whole = json.dumps(_decided(TestUnitDecision.RUN).to_wire(), sort_keys=True)
            (directory / journal.DECISION).write_text(whole[:left])
        second = _decided(TestUnitDecision.REPLAY)

        decide.write_decision(tmp_path, second)

        assert _read_back(tmp_path) == second
        assert (directory / journal.HELD).is_file()

    def test_a_pinned_unit_that_holds_has_its_command_and_a_descriptor_to_run_and_no_outputs(
        self, tmp_path: Path,
    ) -> None:
        decide.write_decision(tmp_path, _PINNED)

        directory = tmp_path / journal.DECIDED_DIR / decide.decision_key(_UNIT)
        held = tagged_fields.decode((directory / journal.HELD).read_bytes(), decide.HELD_VERSION, _HELD_ARITY, 'held')
        assert ('decision', (b'run',)) in held
        assert (directory / journal.HELD_COMMAND).read_bytes() == collector.render_command(_cited(1).run.command)
        assert not (directory / journal.OUTPUTS_DIR).exists()
        assert _read_back(tmp_path) == _PINNED

    @pytest.mark.parametrize(('decided', 'seconds'), [
        (_PINNED, _cited(1).run.wall_seconds),
        (_decided(TestUnitDecision.WOULD_REPLAY), _cited(1).run.wall_seconds), (_decided(TestUnitDecision.RUN), None),
    ], ids=['pinned', 'would-replay', 'not-held'])
    def test_the_recorded_seconds_are_read_from_the_decision_alone(
        self, tmp_path: Path, decided: decide.Decided, seconds: float | None,
    ) -> None:
        decide.write_decision(tmp_path, decided)

        assert decide.recorded_seconds(tmp_path, _UNIT) == seconds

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

    def test_the_decided_directory_holds_the_units_key_and_nothing_else(self, tmp_path: Path) -> None:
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
            _read_back(tmp_path, other.test_unit)

        for message in (str(refused.value), str(unread.value)):
            assert _UNIT in message and other.test_unit in message

    def test_a_decision_that_cannot_be_typed_is_refused_as_a_document(self, tmp_path: Path) -> None:
        decide.write_decision(tmp_path, _decided(TestUnitDecision.RUN))
        decision = tmp_path / journal.DECIDED_DIR / decide.decision_key(_UNIT) / journal.DECISION
        decision.write_text(json.dumps({**json.loads(decision.read_text()), 'decision': 7}))

        with pytest.raises(docs.DocumentError) as refused:
            _read_back(tmp_path)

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


def _checkout(root: Path) -> Checkout:
    return Checkout(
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
        observed = replace(cited.run, observations=parts.ObservationSet((replace(_OBSERVATION, answer=answer.answer),)))
        return docs.SessionRecordings((replace(cited, run=observed),), ())

    @pytest.fixture
    def root(self, tmp_path: Path) -> Path:
        root = tmp_path / 'checkout'
        (root / 'data').mkdir(parents=True)
        (root / 'data/beam.json').write_text('{"span": 3}\n')
        return root

    def test_a_holding_recording_is_decided_and_written(self, tmp_path: Path, root: Path) -> None:
        recordings = self._recordings(root)
        session_dir = _session_dir(tmp_path, recordings)

        decided = decide.decide_at_run(session_dir, TestUnitClass.INFRA, _INFRA, _checkout(root))

        assert (decided.decision, decided.reason) == (TestUnitDecision.REPLAY, DecisionReason.HELD)
        assert _read_back(session_dir, _INFRA, *recordings.runs) == decided

    def test_a_changed_input_runs_as_not_held(self, tmp_path: Path, root: Path) -> None:
        session_dir = _session_dir(tmp_path, self._recordings(root))
        (root / 'data/beam.json').write_text('{"span": 4}\n')

        decided = decide.decide_at_run(session_dir, TestUnitClass.INFRA, _INFRA, _checkout(root))

        assert (decided.reason, decided.unheld) == (DecisionReason.NOT_HELD, docs.Unheld(*_DATA))

    def test_recordings_with_no_slices_run_as_a_fault(self, tmp_path: Path, root: Path) -> None:
        session_dir = _session_dir(tmp_path, None)
        (session_dir / 'recordings').write_text(docs.dump_recordings(self._recordings(root)))

        decided = decide.decide_at_run(session_dir, TestUnitClass.INFRA, _INFRA, _checkout(root))

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.FAULT)
        assert _read_back(session_dir, _INFRA) == decided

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
_EVERY_CLASS = {member: ClassState.LOG for member in TestUnitClass}


class TestUndecided:
    @pytest.mark.defect(_UNDECIDED_DEFECT)
    @pytest.mark.parametrize(('unit_class', 'test_unit'), [(TestUnitClass.INFRA, _INFRA), (TestUnitClass.RUST, _UNIT)])
    def test_in_a_retry_session_a_unit_no_call_decided_ran_for_retry(
        self, unit_class: TestUnitClass, test_unit: str,
    ) -> None:
        decided = decide.undecided(unit_class, test_unit, session(retry=True, classes=_EVERY_CLASS))

        assert decided == decide.Decided(test_unit, unit_class, TestUnitDecision.RUN, DecisionReason.RETRY, None)

    def test_once_the_canary_failed_a_unit_no_call_decided_ran_for_that(self) -> None:
        given = session(canary=docs.CanaryState.FAILED, classes=_EVERY_CLASS)

        assert decide.undecided(TestUnitClass.INFRA, _INFRA, given).reason is DecisionReason.CANARY_FAILED

    @pytest.mark.defect(_UNDECIDED_DEFECT)
    def test_a_pinned_unit_no_call_decided_ran_as_pinned(self) -> None:
        decided = decide.undecided(
            TestUnitClass.INFRA, _INFRA, session(pinned_units=frozenset({_INFRA}), classes=_EVERY_CLASS),
        )

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.PINNED)

    @pytest.mark.defect(_UNDECIDED_DEFECT)
    def test_otherwise_a_unit_no_call_decided_ran_undecided(self) -> None:
        decided = decide.undecided(TestUnitClass.INFRA, _INFRA, session(classes=_EVERY_CLASS))

        assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.UNDECIDED)
