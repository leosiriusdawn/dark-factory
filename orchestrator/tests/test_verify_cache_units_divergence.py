"""The table of divergences (units/divergence.py; plans/verify-result-cache-prd-a8-recorded-runs.md A8.6,
boundary rows 11, 12 and 25): what a unit's first attempt, the recording it held and its later runs say."""
from __future__ import annotations

from datetime import timedelta

import pytest
from _verify_cache_test_units import NOW, run, rust_unit

from orchestrator.verify_cache.units import collector, divergence, parts
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.documents import LaterRunOutcome as O

K, E, P = docs.DivergenceKind, docs.TestUnitEnding, parts.ObservationKind
_UNIT = rust_unit('beam::cantilever')
_DATA = parts.Observation(P.TRACKED, 'data/beam.json', 'blob:1f 100644')
_LIBRARY = parts.Observation(P.FILE, '/usr/lib/libhwloc.so', 'sha256:aa')
_ASKED = parts.Observation(P.ASKED, 'data/plate.json', 'file 100644')
_READ_AFTER_ASKING = parts.Observation(P.TRACKED, 'data/plate.json', 'blob:2e 100644')
_HELD = run(_UNIT, observations=(_DATA, _LIBRARY, _ASKED))


def _attempt(ended: docs.TestUnitEnding, *observations: parts.Observation, traced: bool = True) -> collector.CollectedUnit:
    """The unit's first attempt, which *ended* so and observed what its recording did, or *observations*."""
    return collector.CollectedUnit(
        test_unit=_UNIT, unit_class=docs.TestUnitClass.RUST, unit_dir='u-000001', attempt=1, ended=ended,
        exit_code=0 if ended is E.PASSED else 7, signal=None, started_at=NOW + timedelta(hours=1), wall_seconds=1.0,
        cpu_seconds=0.5, tracer_cpu_seconds=0.1 if traced else None, command=_HELD.command, outputs=(),
        observations=parts.ObservationSet((observations or tuple(_HELD.observations)) if traced else ()),
        writes=(), live=(), reasons=frozenset() if traced else frozenset({docs.NotRecordedReason.UNTRACED}), fault=None,
    )


@pytest.mark.parametrize(('later', 'kind'), [
    ((O.FAILED, O.FAILED), K.MISSED_INPUT), ((O.FAILED, O.PASSED, O.FAILED), K.MISSED_INPUT),
    ((O.PASSED, O.PASSED), K.UNSTABLE_RESULT), ((O.PASSED, O.STOPPED, O.PASSED), K.UNSTABLE_RESULT),
    ((O.FAILED, O.PASSED, O.STOPPED), K.UNCLASSIFIED), ((), K.UNCLASSIFIED), ((O.FAILED,), K.UNCLASSIFIED),
    ((O.NOT_STARTED, O.NOT_STARTED, O.NOT_STARTED), K.UNCLASSIFIED),
])
def test_a_held_unit_that_failed_is_labelled_by_what_two_later_runs_agree_on(
    later: tuple[O, ...], kind: docs.DivergenceKind,
):
    failed = _attempt(E.FAILED)

    assert divergence.after_first_attempt(failed, _HELD, later) == docs.Divergence(
        kind, _UNIT, docs.TestUnitClass.RUST, _HELD.observations, failed.observations, later,
    )


def test_a_failed_attempt_that_was_not_traced_has_no_observations_of_its_own():
    found = divergence.after_first_attempt(_attempt(E.FAILED, traced=False), _HELD, ())

    assert found is not None
    assert (found.recorded_observations, found.run_observations) == (_HELD.observations, None)


@pytest.mark.parametrize('read', [
    parts.Observation(P.TRACKED, 'data/new.json', 'blob:3a 100644'), parts.Observation(P.FILE, '/etc/hosts', 'sha256:bb'),
    parts.Observation(P.PROGRAM, '/usr/bin/git', 'sha256:cc'), parts.Observation(P.BYTECODE, '__pycache__/m.pyc', 'x'),
    _READ_AFTER_ASKING,
], ids=lambda read: f'{read.kind.value} {read.path}')
def test_a_held_unit_that_passed_and_read_content_its_recording_does_not_name_is_unstable(read: parts.Observation):
    passed = _attempt(E.PASSED, *_HELD.observations, read)

    assert divergence.after_first_attempt(passed, _HELD, ()) == docs.Divergence(
        K.UNSTABLE_OBSERVATIONS, _UNIT, docs.TestUnitClass.RUST, _HELD.observations, passed.observations, (),
    )
    assert divergence.content_not_named(_HELD.observations, passed.observations) == (read,)


@pytest.mark.parametrize('observations', [
    tuple(_HELD.observations), (_DATA,),
    (_DATA, _LIBRARY, parts.Observation(P.ASKED, 'data/new.json', 'file 100644'),
     parts.Observation(P.DIRECTORY, 'data', 'sha256:dd'), parts.Observation(P.ABSENT, 'data/none.json', 'absent')),
], ids=['the-same', 'fewer', 'more-that-read-no-content'])
def test_a_held_unit_that_passed_and_read_no_other_content_diverged_in_nothing(
    observations: tuple[parts.Observation, ...],
):
    assert divergence.after_first_attempt(_attempt(E.PASSED, *observations), _HELD, ()) is None


@pytest.mark.parametrize('ended', [E.STOPPED, E.UNENDED])
def test_a_unit_the_runner_stopped_or_that_never_ended_says_nothing(ended: docs.TestUnitEnding):
    assert divergence.after_first_attempt(_attempt(ended), _HELD, ()) is None


def test_a_replay_whose_shared_path_changed_has_what_was_recorded_and_no_run():
    assert divergence.of_replay(_HELD) == docs.Divergence(
        K.SHARED_PATH, _UNIT, docs.TestUnitClass.RUST, _HELD.observations, None, (),
    )
