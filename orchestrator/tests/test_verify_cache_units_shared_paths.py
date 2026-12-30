"""Tests that write for each other (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4): which
observations lie in a shared place, the instant a session's earlier tests could have written them
from, and what a recheck at close finds no longer holds."""
from __future__ import annotations

from datetime import UTC, datetime

import pytest

from orchestrator.verify_cache.units import journal
from orchestrator.verify_cache.units.documents import NotRecordedReason, TestUnitClass
from orchestrator.verify_cache.units.observations import Asked, NotAskable
from orchestrator.verify_cache.units.parts import Observation, ObservationKind
from orchestrator.verify_cache.units.shared_paths import (
    SharedPlaces,
    is_shared,
    recheck,
    recheck_replayed,
    thresholds_ns,
)

K = ObservationKind
PLACES = SharedPlaces(units_temp_base='/scratch/units')
AT = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)


@pytest.mark.parametrize(('kind', 'path'), [
    (K.FILE, 'untracked.txt'),
    (K.FILE, 'target/debug/out.json'),
    (K.PROGRAM, 'target/debug/deps/harness-0123'),
    (K.DIRECTORY, 'target/debug'),
    (K.TREE, 'generated'),
    (K.ABSENT, 'target/debug/stamp'),
    (K.FILE, '/tmp/shared.json'),
    (K.ABSENT, '/tmp'),
    (K.FILE, '/scratch/units/df-unit-abc123/left.txt'),
])
def test_a_path_another_test_could_have_written_is_shared(kind: ObservationKind, path: str) -> None:
    assert is_shared(Observation(kind, path, 'answer'), PLACES)


@pytest.mark.parametrize(('kind', 'path'), [
    (K.TRACKED, 'src/lib.rs'),
    (K.FILE, '/usr/lib/x86_64-linux-gnu/libc.so.6'),
    (K.FILE, '/tmpfiles/not-tmp.txt'),
    (K.FILE, '/scratch/unitsother/x'),
])
def test_a_tracked_file_and_a_host_library_are_not_shared(kind: ObservationKind, path: str) -> None:
    assert not is_shared(Observation(kind, path, 'answer'), PLACES)


def _entered(unit_dir: str, started_ns: int) -> journal.Entered:
    return journal.Entered(
        test_unit=f'scripts/{unit_dir}.sh', unit_class=TestUnitClass.INFRA, attempt=1, limit_seconds=None,
        unit_dir=unit_dir, policy_key='0' * 16, untraced_reason=None, started_ns=started_ns, pid=1, cwd='/w',
        unit_temp=f'/scratch/units/df-unit-{unit_dir}',
    )


def _opened(name: str) -> journal.Opened:
    return journal.Opened(at=AT, pass_name=name, programs=())


def test_the_threshold_is_the_first_unit_entered_after_the_last_open_before_the_unit() -> None:
    records = (
        _entered('u-a', 100), _opened('pass-1'), _entered('u-b', 300), _entered('u-c', 200),
        _opened('pass-2'), _entered('u-d', 150), _entered('u-e', 500),
    )

    assert thresholds_ns(records) == {'u-a': 100, 'u-b': 300, 'u-c': 300, 'u-d': 150, 'u-e': 150}


def test_with_no_open_before_it_the_threshold_is_the_sessions_first_unit() -> None:
    records = (_entered('u-a', 400), _entered('u-b', 100), _opened('pass-1'), _entered('u-c', 900))

    thresholds = thresholds_ns(records)

    assert (thresholds['u-a'], thresholds['u-b'], thresholds['u-c']) == (400, 400, 900)


def test_a_unit_the_journal_never_entered_has_no_threshold() -> None:
    assert 'u-x' not in thresholds_ns((_entered('u-a', 1),))


def test_a_unit_entered_again_keeps_the_threshold_of_its_first_entry() -> None:
    records = (_entered('u-a', 100), _opened('pass-1'), _entered('u-b', 300), _entered('u-a', 400))

    assert thresholds_ns(records)['u-a'] == 100


def _ask(answers: dict[str, Asked | NotAskable]):
    return lambda kind, path: answers[path]


THRESHOLD = 1_000


def test_a_recording_to_be_holds_where_no_earlier_test_could_have_written() -> None:
    before = Observation(K.FILE, 'before.txt', 'h1')
    absent = Observation(K.ABSENT, '/tmp/never', 'absent')
    ask = _ask({'before.txt': Asked('h1', THRESHOLD - 1), '/tmp/never': Asked('absent', None)})

    assert recheck((before, absent), ask, THRESHOLD) == ()


def test_a_changed_answer_or_one_written_at_or_after_the_threshold_does_not_hold() -> None:
    changed = Observation(K.FILE, 'changed.txt', 'h1')
    written = Observation(K.FILE, 'written.txt', 'h2')
    late = Observation(K.FILE, 'late.txt', 'h3')
    gone = Observation(K.FILE, 'gone.txt', 'h4')
    ask = _ask({
        'changed.txt': Asked('h9', 1), 'written.txt': Asked('h2', THRESHOLD), 'late.txt': Asked('h3', THRESHOLD + 5),
        'gone.txt': NotAskable(NotRecordedReason.FAULT, 'gone'),
    })

    assert recheck((changed, written, late, gone), ask, THRESHOLD) == (changed, written, late, gone)


def test_an_equal_answer_whose_read_was_not_settled_does_not_hold() -> None:
    unsettled = Observation(K.FILE, 'moving.txt', 'h1')

    assert recheck((unsettled,), _ask({'moving.txt': Asked('h1', None)}), THRESHOLD) == (unsettled,)


def test_a_replayed_units_observations_are_compared_by_answer_alone() -> None:
    late = Observation(K.FILE, 'late.txt', 'h3')
    changed = Observation(K.FILE, 'changed.txt', 'h1')
    ask = _ask({'late.txt': Asked('h3', THRESHOLD + 5), 'changed.txt': Asked('h2', 1)})

    assert recheck_replayed((late, changed), ask) == (changed,)
