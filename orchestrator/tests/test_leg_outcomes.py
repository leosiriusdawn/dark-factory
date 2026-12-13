"""Contract of orchestrator/src/orchestrator/leg_outcomes.py: a remote leg's per-test outcomes, on the wire and into the store."""

from __future__ import annotations

import dataclasses
import json
import logging
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import pytest
from shared.project_layout import verify_outcomes_db

from orchestrator.leg_outcomes import (
    LegOutcomes,
    leg_outcomes_from_wire,
    record_remote_leg_outcomes,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_outcome_store import (
    NodeExecution,
    NodeTotals,
    Outcome,
    RunIdentity,
    Stage,
    new_run_key,
    node_totals,
    non_passing,
    run_identity,
)
from orchestrator.verify_runner import result_from_json, result_to_json

pytestmark = pytest.mark.medium

_AT = datetime(2026, 12, 12, 4, 0, tzinfo=UTC)
_DAY = _AT.date()
_FILE = 'mod/tests/test_x.py'
_PASS = NodeExecution(f'{_FILE}::test_passes', Outcome.PASS, 0.25)
_SKIP = NodeExecution(f'{_FILE}::test_skips', Outcome.SKIP, 0.0)
_FAIL = NodeExecution(f'{_FILE}::test_fails', Outcome.FAIL, 0.5, 'AssertionError', 'assert 1 == 2')
_ERROR = NodeExecution(f'{_FILE}::test_errors', Outcome.ERROR, 0.125, 'RuntimeError', 'RuntimeError: setup broke')
_LOGGER = 'orchestrator.leg_outcomes'


def _leg(leg: str = 'mod', segment: str | None = None) -> LegOutcomes:
    return LegOutcomes.of(leg, segment, [_PASS, _SKIP, _FAIL, _ERROR])


def _remote_run() -> RunIdentity:
    return RunIdentity(
        run_key=new_run_key(), stage=Stage.TASK, runner='laptop', task_id='t1', attempt=2,
        sha='a' * 40, base_sha='b' * 40, chain_task_ids=None, dispatch_reason='remote',
    )


class TestOf:
    def test_splits_executions_into_pairs_and_non_passing_rows(self) -> None:
        outcomes = _leg()

        assert (outcomes.leg, outcomes.segment) == ('mod', None)
        assert outcomes.passed == ((_PASS.node_id, 0.25),)
        assert outcomes.skipped == ((_SKIP.node_id, 0.0),)
        assert outcomes.non_passing == (_FAIL, _ERROR)

    def test_executions_gives_back_every_execution_unchanged(self) -> None:
        assert Counter(_leg().executions()) == Counter([_PASS, _SKIP, _FAIL, _ERROR])


class TestInvariants:
    def test_a_pass_among_the_non_passing_rows_is_refused_naming_the_field_and_value(self) -> None:
        with pytest.raises(ValueError, match=r"non_passing.*test_passes"):
            LegOutcomes('mod', None, passed=(), skipped=(), non_passing=(_PASS,))

    def test_an_empty_leg_is_refused_naming_the_field(self) -> None:
        with pytest.raises(ValueError, match=r"leg.*''"):
            LegOutcomes('', None, passed=(), skipped=(), non_passing=())

    @pytest.mark.parametrize('pair', [('', 0.1), (_PASS.node_id, -1.0), (_PASS.node_id, float('nan'))])
    def test_a_bad_pair_is_refused_naming_the_field(self, pair: tuple[str, float]) -> None:
        with pytest.raises(ValueError, match='passed'):
            LegOutcomes('mod', None, passed=(pair,), skipped=(), non_passing=())


class TestWireShape:
    @pytest.mark.parametrize('segment', [None, 'seg-2'])
    def test_round_trips_through_asdict(self, segment: str | None) -> None:
        outcomes = _leg(segment=segment)
        assert LegOutcomes.from_wire(dataclasses.asdict(outcomes)) == outcomes

    @pytest.mark.parametrize('segment', [None, 'seg-2'])
    def test_round_trips_through_json(self, segment: str | None) -> None:
        outcomes = _leg(segment=segment)
        assert LegOutcomes.from_wire(json.loads(json.dumps(dataclasses.asdict(outcomes)))) == outcomes


def _wire(outcomes: LegOutcomes) -> dict[str, object]:
    return json.loads(json.dumps(dataclasses.asdict(outcomes)))


def _without(raw: dict[str, object], key: str) -> dict[str, object]:
    return {k: v for k, v in raw.items() if k != key}


class TestFromWireNeverRaises:
    @pytest.mark.parametrize(
        'raw',
        [
            pytest.param({'leg': 'mod'}, id='not-a-list'),
            pytest.param([_without(_wire(_leg()), 'passed')], id='leg-missing-passed'),
            pytest.param([{**_wire(_leg()), 'passed': [['x::y', 'slow']]}], id='pair-seconds-not-a-number'),
            pytest.param([{**_wire(_leg()), 'passed': [[3, 0.1]]}], id='pair-node-not-a-string'),
            pytest.param([{**_wire(_leg()), 'passed': [['x::y', True]]}], id='pair-seconds-a-bool'),
            pytest.param(
                [{**_wire(_leg()), 'non_passing': [{**dataclasses.asdict(_FAIL), 'outcome': 'flaked'}]}],
                id='unknown-outcome',
            ),
        ],
    )
    def test_a_malformed_payload_is_none_with_one_warning(
        self, raw: object, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            assert leg_outcomes_from_wire(raw) is None
        assert [r.levelno for r in caplog.records if r.name == _LOGGER] == [logging.WARNING]

    def test_a_well_formed_list_is_the_typed_tuple(self) -> None:
        legs = (_leg('mod'), _leg('shared', 'seg-1'))
        assert leg_outcomes_from_wire([_wire(leg) for leg in legs]) == legs


class TestRecordRemoteLegOutcomes:
    def test_records_each_leg_under_its_own_leg_and_segment(self, tmp_path: Path) -> None:
        db = verify_outcomes_db(tmp_path)
        run = _remote_run()
        legs = (_leg('mod'), LegOutcomes.of('shared', 'seg-1', [_PASS]))

        record_remote_leg_outcomes(db, run, legs, recorded_at=_AT)

        assert run_identity(db, run.run_key) == run
        assert node_totals(db, _PASS.node_id, since=_DAY, until=_DAY) == [
            NodeTotals(Stage.TASK, 'laptop', 'mod', executions=1, failures=0, errors=0, skips=0, seconds=0.25),
            NodeTotals(Stage.TASK, 'laptop', 'shared', executions=1, failures=0, errors=0, skips=0, seconds=0.25),
        ]
        rows = non_passing(db, since=_AT, until=_AT)
        assert rows is not None
        assert [(r.run_key, r.leg, r.segment, r.node_id, r.outcome, r.exc_type, r.message) for r in rows] == [
            (run.run_key, 'mod', None, _FAIL.node_id, Outcome.FAIL, 'AssertionError', 'assert 1 == 2'),
            (run.run_key, 'mod', None, _ERROR.node_id, Outcome.ERROR, 'RuntimeError', 'RuntimeError: setup broke'),
        ]

    def test_no_outcomes_writes_nothing_and_warns_once_naming_the_run(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        db = verify_outcomes_db(tmp_path)
        run = _remote_run()

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            record_remote_leg_outcomes(db, run, None, recorded_at=_AT)

        (warning,) = [r for r in caplog.records if r.name == _LOGGER]
        assert warning.levelno == logging.WARNING
        message = warning.getMessage()
        assert run.run_key in message and 'laptop' in message and 'a' * 40 in message
        assert run_identity(db, run.run_key) is None

    def test_no_legs_writes_nothing_and_warns_nothing(self, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
        db = verify_outcomes_db(tmp_path)
        run = _remote_run()

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            record_remote_leg_outcomes(db, run, (), recorded_at=_AT)

        assert [r for r in caplog.records if r.name == _LOGGER] == []
        assert run_identity(db, run.run_key) is None

    @pytest.mark.parametrize('outcomes', [None, (_leg(),)], ids=['no-outcomes', 'one-leg'])
    def test_an_unopenable_store_never_raises(self, tmp_path: Path, outcomes: tuple[LegOutcomes, ...] | None) -> None:
        db = verify_outcomes_db(tmp_path)
        db.mkdir(parents=True)

        record_remote_leg_outcomes(db, _remote_run(), outcomes, recorded_at=_AT)


def _verdict(leg_outcomes: tuple[LegOutcomes, ...] | None = None) -> VerifyResult:
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output='', summary='red', leg_outcomes=leg_outcomes,
    )


class TestOnTheVerifyResultWire:
    def test_leg_outcomes_cross_typed_and_equal(self) -> None:
        legs = (_leg('mod', 'seg-1'),)

        parsed = result_from_json(result_to_json(_verdict(leg_outcomes=legs)))

        assert parsed.leg_outcomes == legs
        assert all(isinstance(leg, LegOutcomes) for leg in parsed.leg_outcomes or ())

    def test_a_malformed_payload_costs_only_the_outcomes(self, caplog: pytest.LogCaptureFixture) -> None:
        wire = json.loads(result_to_json(_verdict()))
        wire['leg_outcomes'] = [{'leg': 'mod'}]

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            parsed = result_from_json(json.dumps(wire))

        assert (parsed.passed, parsed.summary, parsed.leg_outcomes) == (False, 'red', None)
        assert [r.levelno for r in caplog.records if r.name == _LOGGER] == [logging.WARNING]

    def test_a_payload_without_the_key_parses_with_none(self) -> None:
        wire = json.loads(result_to_json(_verdict()))
        wire.pop('leg_outcomes', None)

        assert result_from_json(json.dumps(wire)).leg_outcomes is None

    def test_no_legs_cross_as_no_legs_not_as_none(self) -> None:
        assert result_from_json(result_to_json(_verdict(leg_outcomes=()))).leg_outcomes == ()
