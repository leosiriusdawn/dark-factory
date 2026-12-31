"""The verdict-facts wire types: round trip, decode errors, construction invariants.

plans/merge-pool-batches-prd.md §6.2. A reader decodes a ``merge_observation``
row's facts with ``VerdictFacts.from_event_data``; an unknown enum value or a
missing field raises a decode error naming the field path and the value.
"""

from __future__ import annotations

import json

import pytest

from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    MergeEvidenceDecodeError,
    MergeEvidenceViolation,
    NoEvidence,
    ScanBlocker,
    VerdictFacts,
)

_TEST = Check(CheckKind.TEST, None, 'orchestrator/tests/test_a.py::test_x')
_LINT = Check(CheckKind.LINT, 'orchestrator', None)
_TYPE = Check(CheckKind.TYPE, 'shared', None)
_MEMBER = Check(CheckKind.RUN_ALL_MEMBER, None, 'test_boom.sh')


def _pass() -> VerdictFacts:
    return VerdictFacts(Evidence.PASS, None, None, 12.5, 'laptop')


def _none(reason: NoEvidence) -> VerdictFacts:
    return VerdictFacts(Evidence.NONE, reason, None, 3.0, 'local')


def _red(blocker: ScanBlocker | None, *, complete: bool) -> VerdictFacts:
    failing = FailingChecks((_TEST, _LINT, _TYPE, _MEMBER), complete, blocker)
    return VerdictFacts(Evidence.RED, None, failing, 40.25, 'workstation')


def _round_trip_cases() -> list[VerdictFacts]:
    cases = [_pass()]
    cases += [_none(reason) for reason in NoEvidence]
    for blocker in [*ScanBlocker, None]:
        cases += [_red(blocker, complete=True), _red(blocker, complete=False)]
    return cases


@pytest.mark.parametrize('facts', _round_trip_cases(), ids=repr)
def test_facts_round_trip_through_json_native_event_data(facts: VerdictFacts) -> None:
    data = facts.to_event_data()

    decoded = VerdictFacts.from_event_data(json.loads(json.dumps(data)))

    assert decoded == facts


def test_event_data_uses_lower_case_enum_values() -> None:
    assert _none(NoEvidence.TIMED_OUT).to_event_data() == {
        'evidence': 'none',
        'no_evidence': 'timed_out',
        'failing': None,
        'duration_secs': 3.0,
        'host': 'local',
    }
    red = _red(ScanBlocker.UNSCOPED_GATE, complete=False).to_event_data()
    assert red['evidence'] == 'red'
    assert red['failing'] == {
        'checks': [
            {'kind': 'test', 'module': None, 'test_id': _TEST.test_id},
            {'kind': 'lint', 'module': 'orchestrator', 'test_id': None},
            {'kind': 'type', 'module': 'shared', 'test_id': None},
            {'kind': 'run_all_member', 'module': None, 'test_id': 'test_boom.sh'},
        ],
        'complete': False,
        'blocker': 'unscoped_gate',
    }
    assert [type(v) for v in red['failing']['checks'][0].values()] == [str, type(None), str]


def test_every_enum_wire_value_is_lower_case_snake() -> None:
    for enum in (Evidence, NoEvidence, CheckKind, ScanBlocker):
        for member in enum:
            assert member.value == member.name.lower()


def test_a_red_no_member_command_can_run_has_its_own_wire_value() -> None:
    assert ScanBlocker.NO_MEMBER_COMMAND.value == 'no_member_command'


def _red_data() -> dict:
    return _red(ScanBlocker.NO_IDS, complete=True).to_event_data()


def _set(data: dict, path: tuple[str | int, ...], value: object) -> dict:
    target = data
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return data


@pytest.mark.parametrize(
    ('data', 'path', 'field', 'value'),
    [
        (_pass().to_event_data(), ('evidence',), 'evidence', 'MAYBE'),
        (_none(NoEvidence.INFRA).to_event_data(), ('no_evidence',), 'no_evidence', 'MAYBE'),
        (_red_data(), ('failing', 'blocker'), 'failing.blocker', 'MAYBE'),
        pytest.param(_red_data(), ('failing', 'blocker'), 'failing.blocker', 'leg_red', id='retired_leg_red'),
        (_red_data(), ('failing', 'checks', 0, 'kind'), 'failing.checks[0].kind', 'MAYBE'),
        (_red_data(), ('failing', 'checks', 2, 'kind'), 'failing.checks[2].kind', 'MAYBE'),
    ],
)
def test_unknown_enum_value_names_its_field_and_value(
    data: dict, path: tuple[str | int, ...], field: str, value: str
) -> None:
    with pytest.raises(MergeEvidenceDecodeError) as raised:
        VerdictFacts.from_event_data(_set(data, path, value))

    assert raised.value.field == field
    assert raised.value.value == value
    assert field in str(raised.value)
    assert value in str(raised.value)


@pytest.mark.parametrize(
    ('path', 'field'),
    [
        (('host',), 'host'),
        (('duration_secs',), 'duration_secs'),
        (('failing', 'complete'), 'failing.complete'),
        (('failing', 'checks', 1, 'module'), 'failing.checks[1].module'),
    ],
)
def test_missing_field_names_its_path(path: tuple[str | int, ...], field: str) -> None:
    data = _red_data()
    target = data
    for key in path[:-1]:
        target = target[key]
    del target[path[-1]]

    with pytest.raises(MergeEvidenceDecodeError) as raised:
        VerdictFacts.from_event_data(data)

    assert raised.value.field == field
    assert field in str(raised.value)


@pytest.mark.parametrize(
    ('path', 'bad', 'field'),
    [
        (('duration_secs',), 'slow', 'duration_secs'),
        (('duration_secs',), True, 'duration_secs'),
        (('host',), 7, 'host'),
        (('failing', 'complete'), 'yes', 'failing.complete'),
        (('failing', 'checks'), 'not a list', 'failing.checks'),
        (('failing',), ['not', 'a', 'mapping'], 'failing'),
    ],
)
def test_ill_typed_field_names_its_path_and_value(
    path: tuple[str | int, ...], bad: object, field: str
) -> None:
    with pytest.raises(MergeEvidenceDecodeError) as raised:
        VerdictFacts.from_event_data(_set(_red_data(), path, bad))

    assert raised.value.field == field
    assert raised.value.value == bad


def test_a_non_mapping_row_is_a_decode_error() -> None:
    with pytest.raises(MergeEvidenceDecodeError) as raised:
        VerdictFacts.from_event_data(['pass'])

    assert raised.value.field == '<row>'
    assert raised.value.value == ['pass']


def _violation(build) -> MergeEvidenceViolation:
    with pytest.raises(MergeEvidenceViolation) as raised:
        build()
    return raised.value


_FAILING = FailingChecks((_TEST,), True, None)


@pytest.mark.parametrize(
    ('build', 'invariant', 'shown'),
    [
        (lambda: VerdictFacts(Evidence.NONE, None, None, 1.0, 'h'), 'no_evidence', 'none'),
        (
            lambda: VerdictFacts(Evidence.PASS, NoEvidence.INFRA, None, 1.0, 'h'),
            'no_evidence',
            'infra',
        ),
        (
            lambda: VerdictFacts(Evidence.RED, NoEvidence.TIMED_OUT, _FAILING, 1.0, 'h'),
            'no_evidence',
            'timed_out',
        ),
        (lambda: VerdictFacts(Evidence.RED, None, None, 1.0, 'h'), 'failing', 'red'),
        (lambda: VerdictFacts(Evidence.PASS, None, _FAILING, 1.0, 'h'), 'failing', 'pass'),
        (
            lambda: VerdictFacts(Evidence.NONE, NoEvidence.TRIVIAL, _FAILING, 1.0, 'h'),
            'failing',
            'none',
        ),
        (lambda: Check(CheckKind.TEST, None, None), 'test_id', 'test'),
        (lambda: Check(CheckKind.TEST, 'orchestrator', 'a.py::t'), 'module', 'orchestrator'),
        (lambda: Check(CheckKind.LINT, 'orchestrator', 'a.py::t'), 'test_id', 'a.py::t'),
        (lambda: Check(CheckKind.TYPE, None, None), 'module', 'type'),
        (lambda: Check(CheckKind.LINT, None, None), 'module', 'lint'),
        (lambda: Check(CheckKind.RUN_ALL_MEMBER, None, None), 'test_id', 'run_all_member'),
        (lambda: Check(CheckKind.RUN_ALL_MEMBER, 'orchestrator', 'test_boom.sh'), 'module', 'orchestrator'),
    ],
)
def test_construction_invariants_name_the_invariant_and_values(
    build, invariant: str, shown: str
) -> None:
    violation = _violation(build)

    assert violation.invariant == invariant
    assert invariant in str(violation)
    assert shown in str(violation)


def test_decode_enforces_the_construction_invariants() -> None:
    data = _red_data()
    data['failing'] = None

    violation = _violation(lambda: VerdictFacts.from_event_data(data))

    assert violation.invariant == 'failing'


def test_decode_of_a_check_enforces_its_invariant() -> None:
    data = _red_data()
    data['failing']['checks'][0]['test_id'] = None

    assert _violation(lambda: VerdictFacts.from_event_data(data)).invariant == 'test_id'
