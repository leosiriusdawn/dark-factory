"""The divergences between a recording and what really happened
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.6), read from what a unit's first attempt observed,
the recording it held, and how its later runs ended (later_runs.py):

- missed input: it failed, and two later runs failed too: something the test reads was not observed;
- unstable result: it failed, and two later runs passed: the test itself is unstable;
- unclassified: it failed, and the later runs did not settle it;
- unstable observations: it passed, but read the content of a file its recording has no content of;
- shared path: it replayed, or its program was left out, and an answer about a place verifies can write
  had changed by the end.

The sixth kind is of a program, not of a unit, and read from its build (leave_out.py says which are
compared):

- wrong build: a build recording held, the program was built anyway, and its content or tests differed.

A kind is a working label, not a proof: a random test can fail three times. So each divergence keeps
the evidence it was read from beside it (INV-2), and nothing here changes a verdict: the unit's first
failure is its result.
"""
from __future__ import annotations

from collections.abc import Iterable
from functools import lru_cache
from typing import Final

from orchestrator.verify_cache.units.collector import CollectedUnit
from orchestrator.verify_cache.units.documents import (
    BuildOutcome,
    Divergence,
    DivergenceKind,
    LaterRunOutcome,
    OutcomesDiffer,
    RecordedBuild,
    RecordedRun,
    TestUnitEnding,
)
from orchestrator.verify_cache.units.later_runs import agreed
from orchestrator.verify_cache.units.parts import Observation, ObservationKind, ObservationSet

#: The observations that read what is in a file; the rest ask about a path, or list or miss it.
_CONTENT_KINDS: Final = frozenset({
    ObservationKind.TRACKED, ObservationKind.FILE, ObservationKind.PROGRAM, ObservationKind.BYTECODE,
})


#: What a held unit's failure is when two of its later runs ended so.
_FAILED_THEN: Final = {
    LaterRunOutcome.FAILED: DivergenceKind.MISSED_INPUT, LaterRunOutcome.PASSED: DivergenceKind.UNSTABLE_RESULT,
}
#: How many observation sets' content paths are kept. A pass has tens of thousands of units, most of
#: which share a set with others of their program.
_KEPT_SETS: Final = 1024


def after_first_attempt(
    attempt: CollectedUnit, held: RecordedRun, later_runs: tuple[LaterRunOutcome, ...],
) -> Divergence | None:
    """What *attempt*, the first of a unit whose recording *held* and whose command was the recorded one,
    shows about that recording, *later_runs* being how its later runs ended; None when it bore the
    recording out, or ended in a way that says nothing."""
    if attempt.ended is TestUnitEnding.FAILED:
        side = agreed(later_runs)
        kind = DivergenceKind.UNCLASSIFIED if side is None else _FAILED_THEN[side]
    elif attempt.ended is TestUnitEnding.PASSED and content_not_named(held.observations, attempt.observations):
        kind = DivergenceKind.UNSTABLE_OBSERVATIONS
    else:
        return None
    return Divergence(
        kind, attempt.test_unit, attempt.unit_class, held.observations, attempt.observations or None, later_runs,
    )


def of_replay(held: RecordedRun) -> Divergence:
    """The divergence of a unit that replayed *held*, a shared answer of which had changed by the end."""
    return Divergence(DivergenceKind.SHARED_PATH, held.test_unit, held.unit_class, held.observations, None)


def after_build(
    outcome: BuildOutcome, inputs: ObservationSet | None, held: Iterable[RecordedBuild],
) -> Divergence | None:
    """What a build that came out as *outcome*, of *inputs* (None: not given), shows about the recordings
    of it that *held*: the first of them it differs from is the evidence. None when it bore them all out."""
    differing = next((recorded for recorded in held if recorded.outcome != outcome), None)
    if differing is None:
        return None
    return Divergence(
        DivergenceKind.WRONG_BUILD, differing.program, differing.unit_class, differing.inputs, inputs,
        outcomes=OutcomesDiffer(differing.outcome, outcome),
    )


def content_not_named(recorded: ObservationSet, ran: ObservationSet) -> tuple[Observation, ...]:
    """Each observation of *ran* that read the content of a file *recorded* has no content of."""
    named = _content_paths(recorded)
    if _content_paths(ran) <= named:
        return ()
    return tuple(observation for observation in ran
                 if observation.kind in _CONTENT_KINDS and observation.path not in named)


@lru_cache(maxsize=_KEPT_SETS)
def _content_paths(observations: ObservationSet) -> frozenset[str]:
    return frozenset(observation.path for observation in observations if observation.kind in _CONTENT_KINDS)
