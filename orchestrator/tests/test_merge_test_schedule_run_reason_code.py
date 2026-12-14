"""The per-file run-reason code of the `schedule` block (plans/rotating-merge-test-schedule-prd.md section 14)."""

from __future__ import annotations

import itertools

import pytest

from orchestrator.merge_test_schedule.model import RunReason
from orchestrator.merge_test_schedule.plan import (
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    enumeration_digest,
)
from orchestrator.merge_test_schedule.run_reason_code import (
    FileRunCode,
    decode_run_reasons,
    encode_run_reasons,
)

VALUE_EXTRAS = tuple(itertools.product((False, True), repeat=2))
VOCABULARY = (
    *(FileRunCode(reason) for reason in RunReason),
    FileRunCode(None),
    *(FileRunCode(RunReason.VALUE, bound_due=bound, rotation_turn=turn) for bound, turn in VALUE_EXTRAS),
)
ENUMERATION = ('tests/test_c.py', 'tests/test_a.py', 'pkg/tests/test_b.py')


def test_every_code_in_the_vocabulary_is_one_distinct_character() -> None:
    characters = [encode_run_reasons([code]) for code in set(VOCABULARY)]

    assert all(len(character) == 1 for character in characters)
    assert len(set(characters)) == len(characters) == 13


@pytest.mark.parametrize('reason', [reason for reason in RunReason if reason is not RunReason.VALUE] + [None])
@pytest.mark.parametrize(('bound', 'turn'), [(True, False), (False, True), (True, True)])
def test_extras_are_refused_on_a_reason_other_than_value(reason: RunReason | None, bound: bool, turn: bool) -> None:
    with pytest.raises(ValueError, match='bound_due') as raised:
        FileRunCode(reason, bound_due=bound, rotation_turn=turn)

    assert str(reason) in str(raised.value)
    assert 'rotation_turn' in str(raised.value)


def test_a_code_round_trips_over_the_sorted_enumeration() -> None:
    ordered = sorted(ENUMERATION)
    codes = [FileRunCode(RunReason.CHANGED), FileRunCode(None), FileRunCode(RunReason.VALUE, rotation_turn=True)]

    decoded = decode_run_reasons(encode_run_reasons(codes), enumeration_digest(ENUMERATION), ENUMERATION)

    assert decoded == dict(zip(ordered, codes, strict=True))


def test_a_digest_of_another_enumeration_is_a_mismatch_naming_both() -> None:
    written_over = enumeration_digest(['tests/test_other.py'])
    code = encode_run_reasons([FileRunCode(None)] * len(ENUMERATION))

    decoded = decode_run_reasons(code, written_over, ENUMERATION)

    assert isinstance(decoded, ScheduleUnavailable)
    assert decoded.reason is ScheduleUnavailableReason.ENUMERATION_MISMATCH
    assert written_over in decoded.detail
    assert enumeration_digest(ENUMERATION) in decoded.detail


def test_a_code_of_the_wrong_length_is_a_mismatch_naming_the_length() -> None:
    code = encode_run_reasons([FileRunCode(None)] * (len(ENUMERATION) + 1))

    decoded = decode_run_reasons(code, enumeration_digest(ENUMERATION), ENUMERATION)

    assert isinstance(decoded, ScheduleUnavailable)
    assert decoded.reason is ScheduleUnavailableReason.ENUMERATION_MISMATCH
    assert str(len(ENUMERATION) + 1) in decoded.detail
    assert str(len(ENUMERATION)) in decoded.detail


def test_a_character_outside_the_vocabulary_is_a_mismatch_naming_it() -> None:
    known = {encode_run_reasons([code]) for code in VOCABULARY}
    stranger = next(character for character in '~!#%&*' if character not in known)
    code = encode_run_reasons([FileRunCode(None)] * (len(ENUMERATION) - 1)) + stranger

    decoded = decode_run_reasons(code, enumeration_digest(ENUMERATION), ENUMERATION)

    assert isinstance(decoded, ScheduleUnavailable)
    assert decoded.reason is ScheduleUnavailableReason.ENUMERATION_MISMATCH
    assert repr(stranger) in decoded.detail


def test_a_tree_sized_enumeration_encodes_to_one_character_per_file() -> None:
    enumeration = [f'tests/test_{index:04d}.py' for index in range(3246)]
    codes = [VOCABULARY[index % len(VOCABULARY)] for index in range(len(enumeration))]

    code = encode_run_reasons(codes)

    assert len(code) == 3246
    assert decode_run_reasons(code, enumeration_digest(enumeration), enumeration) == dict(
        zip(sorted(enumeration), codes, strict=True)
    )
