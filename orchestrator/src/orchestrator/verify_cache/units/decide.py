"""One decision per test unit, with its one reason, and the directory that hands it to the client
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 Which process does this, R5, R10).

decide gives a unit its decision from the session and the unit's recordings: the most recent
RECORDINGS_PER_UNIT are tried, and the first that holds is the one held. A recording holds when its
code is the code now and every observation, asked again, answers as it did; when none holds, the
decision names what first kept the most recent one from holding. A unit that runs for one of
documents.RUN_AND_COMPARED holds its recording too, so its run is compared with it (A8.6).

A unit's decision lives in <session>/decided/<decision_key(unit)>/, whose files are written in this
order:

- decision.json, the Decided, which read_decision reads; it cites the recording it holds, which the
  session's recordings keep, and says how long that recording's run took, which recorded_seconds
  reads without them;
- when it holds a recording, ``command``: collector.render_command of that recording's command, the
  bytes the client compares with the command it renders;
- for a replay, outputs/<n>: each recorded output's content;
- when it holds a recording, ``held``: the descriptor in tagged_fields framing under HELD_VERSION,
  naming the unit, the decision and the index of each recorded output.

A pass has tens of thousands of these, so each file is created in place, with no staging directory
and no rename. A write cut short is still safe for both that may read it. Nothing replays without
the descriptor, which is written last and ends with the framing's end tag, and the client runs a
unit whose descriptor is missing or lacks it. A later write of the unit, as a second open makes,
takes a decision.json that is missing or cannot be typed for no decision, and writes every file
again.

df_verify_units_client.c is the held descriptor's one reader in C. open decides every unit of
DECIDED_AT_OPEN; the client asks decide_at_run, through ``df_verify_units.py decide``, for a unit of
any other class before its first attempt in a session that does not run everything. undecided names what a
unit no call decided ran as.

Each decide_at_run is a Python of its own, so it reads its unit's slice of the recordings alone:
write_recordings puts, beside the session's recordings file, one df.verify-recordings/1 document
per decision key holding the runs of every unit of a class decided at run under that key.
"""
from __future__ import annotations

import json
import os
import shutil
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, TypeAlias

from orchestrator.verify_cache.units import journal, tagged_fields
from orchestrator.verify_cache.units.client_setup import fnv1a_hex
from orchestrator.verify_cache.units.collector import (
    CHECKOUT_PLACEHOLDER,
    output_index,
    render_command,
)
from orchestrator.verify_cache.units.documents import (
    RUN_AND_COMPARED,
    Citation,
    CitedRun,
    ClassState,
    DecisionReason,
    DocumentError,
    RecordedRun,
    Session,
    SessionRecordings,
    TestUnitClass,
    TestUnitDecision,
    Unheld,
    dump_recordings,
    load_recordings,
    load_session,
    loaded,
    require_test_unit,
    rust_unit_program,
)
from orchestrator.verify_cache.units.fields import Fields
from orchestrator.verify_cache.units.observations import (
    Ask,
    Asker,
    Checkout,
    Moment,
    answers_as_stored,
)
from orchestrator.verify_cache.units.parts import Observation, ObservationKind, ObservationSet
from orchestrator.verify_cache.units.store import RECORDINGS_PER_UNIT
from orchestrator.verify_cache.wire import typed_field, wire_fields

HELD_VERSION: Final = b'df-verify-units-held/1\n'
#: The class whose units open decides for a whole pass; every other class is decided at run.
DECIDED_AT_OPEN: Final = TestUnitClass.RUST
_UNIT, _DECISION, _OUTPUT = 'unit', 'decision', 'output'
_HOLDING: Final = frozenset({TestUnitDecision.REPLAY, TestUnitDecision.WOULD_REPLAY})
_DECIDED_KEYS: Final = frozenset({
    'test_unit', 'class', 'decision', 'reason', 'held', 'recorded_seconds', 'unheld',
})
#: Finds a run of the session's recordings by the id of its recording (SessionRecordings.cited_run).
FindRun: TypeAlias = Callable[[int], CitedRun | None]
#: Beside a recordings file, the directory of its slices, one per decision key.
SLICES_SUFFIX: Final = '.units'


@dataclass(frozen=True)
class NotHeld:
    """A recording does not hold, for *first*; None when no observation shows what kept it from it."""

    first: Unheld | None


@dataclass(frozen=True)
class Decided:
    """What was decided for one unit and why, the recording held for a replay or would-be replay or
    to compare a run with, and, when none held, what first kept the most recent one from holding, as
    far as it shows."""

    test_unit: str
    unit_class: TestUnitClass
    decision: TestUnitDecision
    reason: DecisionReason
    held: CitedRun | None
    unheld: Unheld | None = None

    def __post_init__(self) -> None:
        require_test_unit(self.unit_class, self.test_unit, 'decided.test_unit')
        holding = self.decision in _HOLDING
        if holding != (self.reason is DecisionReason.HELD) or (holding and self.held is None):
            raise ValueError(
                f'unit {self.test_unit!r}: decision {self.decision} with reason {self.reason}; a replay or '
                'would-be replay alone is held, and holds a recording',
            )
        if self.held is not None and not (holding or self.reason in RUN_AND_COMPARED):
            raise ValueError(f'unit {self.test_unit!r}: reason {self.reason} holds a recording; a unit that runs '
                             f'holds one to compare its run with only for {sorted(RUN_AND_COMPARED)}')
        if self.unheld is not None and self.reason is not DecisionReason.NOT_HELD:
            raise ValueError(f'unit {self.test_unit!r}: reason {self.reason} with {self.unheld}; only a unit none '
                             'of whose recordings held names what kept one from holding')

    def to_wire(self) -> dict[str, Any]:
        return {
            'test_unit': self.test_unit, 'class': self.unit_class.value, 'decision': self.decision.value,
            'reason': self.reason.value, 'held': None if self.held is None else self.held.cites.to_wire(),
            'recorded_seconds': None if self.held is None else self.held.run.wall_seconds,
            'unheld': None if self.unheld is None else self.unheld.to_wire(),
        }

    @classmethod
    def from_wire(cls, raw: object, cited_run: FindRun, where: str = 'decided') -> Decided:
        fields = wire_fields(raw, _DECIDED_KEYS, where)
        held, unheld = fields['held'], fields['unheld']
        return cls(
            test_unit=typed_field(fields, 'test_unit', str, where),
            unit_class=TestUnitClass(typed_field(fields, 'class', str, where)),
            decision=TestUnitDecision(typed_field(fields, 'decision', str, where)),
            reason=DecisionReason(typed_field(fields, 'reason', str, where)),
            held=None if held is None else _held_run(Citation.from_wire(held, f'{where}.held'), cited_run, where),
            unheld=None if unheld is None else Unheld.from_wire(unheld, f'{where}.unheld'),
        )


def _held_run(cites: Citation, cited_run: FindRun, where: str) -> CitedRun:
    found = cited_run(cites.recording_id)
    if found is None or found.cites != cites:
        raise ValueError(f"{where} cites the recording {cites.recording_id}, which is not among the session's")
    return found


def decide(
    unit_class: TestUnitClass, test_unit: str, session: Session, candidates: Sequence[CitedRun],
    why_not: Callable[[CitedRun], NotHeld | None],
) -> Decided:
    """*test_unit*'s decision. It runs, in this order, when the session does not list its class, in a
    session that runs everything (Session.runs_everything), when it or its program is pinned, when the flake debt is unreadable, when it is in debt, with no recording, and when no
    recording tried holds; otherwise it replays when its class is on, and would replay in log. One
    that runs for a reason of RUN_AND_COMPARED holds the recording that would have been held.
    *why_not* says why a recording does not hold, None when it does."""
    reason = _ran_because(unit_class, test_unit, session)
    if reason is not None and reason not in RUN_AND_COMPARED:
        return Decided(test_unit, unit_class, TestUnitDecision.RUN, reason, None)
    held, unheld = _first_that_holds(candidates, why_not)
    if reason is not None:
        return Decided(test_unit, unit_class, TestUnitDecision.RUN, reason, held)
    if held is not None:
        on = session.classes.get(unit_class) is ClassState.ON
        decision = TestUnitDecision.REPLAY if on else TestUnitDecision.WOULD_REPLAY
        return Decided(test_unit, unit_class, decision, DecisionReason.HELD, held)
    if not candidates:
        return Decided(test_unit, unit_class, TestUnitDecision.RUN, DecisionReason.NO_RECORDING, None)
    return Decided(test_unit, unit_class, TestUnitDecision.RUN, DecisionReason.NOT_HELD, None, unheld)


def _first_that_holds(
    candidates: Sequence[CitedRun], why_not: Callable[[CitedRun], NotHeld | None],
) -> tuple[CitedRun | None, Unheld | None]:
    """The first of the RECORDINGS_PER_UNIT most recent of *candidates* that holds, and what first kept
    the most recent of them from holding."""
    tried = sorted(candidates, key=lambda candidate: candidate.run.ran_at, reverse=True)[:RECORDINGS_PER_UNIT]
    unheld: Unheld | None = None
    for candidate in tried:
        kept_from_holding = why_not(candidate)
        if kept_from_holding is None:
            return candidate, None
        if candidate is tried[0]:
            unheld = kept_from_holding.first
    return None, unheld


def faulted(unit_class: TestUnitClass, test_unit: str, session: Session) -> Decided:
    """The decision of a unit whose recordings or code could not be read: it runs, for the first
    reason that runs it whatever its recordings, or else as a fault."""
    reason = _ran_because(unit_class, test_unit, session) or DecisionReason.FAULT
    return Decided(test_unit, unit_class, TestUnitDecision.RUN, reason, None)


def undecided(unit_class: TestUnitClass, test_unit: str, session: Session) -> Decided:
    """The decision of a unit no call decided: it runs for the first reason that runs it whatever its
    recordings, or else as undecided. The client asks no decision in a session that runs everything, so
    every such unit there ran for that."""
    reason = _ran_because(unit_class, test_unit, session) or DecisionReason.UNDECIDED
    return Decided(test_unit, unit_class, TestUnitDecision.RUN, reason, None)


def _ran_because(unit_class: TestUnitClass, test_unit: str, session: Session) -> DecisionReason | None:
    """Why the session runs *test_unit* whatever its recordings, if it does."""
    if unit_class not in session.classes:
        return DecisionReason.CLASS_OFF
    if session.runs_everything is not None:
        return session.runs_everything
    pinned_program = unit_class is TestUnitClass.RUST and rust_unit_program(test_unit) in session.pinned_programs
    if test_unit in session.pinned_units or pinned_program:
        return DecisionReason.PINNED
    if not session.flake_debt.readable:
        return DecisionReason.FLAKE_DEBT_UNREADABLE
    if test_unit in session.flake_debt.units:
        return DecisionReason.FLAKE_DEBT
    return None


class Changes:
    """What no longer answers *ask* as it was stored, each distinct set of observations judged once,
    since the units of one binary mostly share theirs."""

    def __init__(self, ask: Ask) -> None:
        self._ask = ask
        self._first: dict[ObservationSet, Observation | None] = {}

    def first(self, observations: ObservationSet) -> Observation | None:
        """The first of *observations*, in their order, that no longer answers; None when each does."""
        if observations not in self._first:
            self._first[observations] = next(
                (item for item in observations if not answers_as_stored(item, self._ask)), None)
        return self._first[observations]


def why_not_held(
    run: RecordedRun, code: Sequence[str], first_change: Callable[[ObservationSet], Observation | None],
) -> NotHeld | None:
    """None when *run* holds: its code is *code* (a Rust unit's program identity now, () for a class
    decided at run) and *first_change* finds none among its observations. Otherwise what did not: for
    other code the program the run's command names, else that observation."""
    if run.code != tuple(code):
        return NotHeld(Unheld(ObservationKind.PROGRAM, run.command.argv[0].removeprefix(f'{CHECKOUT_PLACEHOLDER}/')))
    changed = first_change(run.observations)
    return None if changed is None else NotHeld(Unheld(changed.kind, changed.path))


def decision_key(test_unit: str) -> str:
    """The name of *test_unit*'s decision directory: the hash of its id the client computes."""
    return fnv1a_hex(os.fsencode(test_unit))


def write_decision(session_dir: Path, decided: Decided) -> None:
    """Writes *decided*'s directory. A unit already decided keeps its first decision, and one whose
    write was cut short is written again; another unit already holding the key is refused with
    ValueError naming both."""
    target = session_dir / journal.DECIDED_DIR / decision_key(decided.test_unit)
    try:
        target.mkdir(parents=True)
    except FileExistsError:
        holder = _unit_decided_in(target)
        if holder == decided.test_unit:
            return
        if holder is not None:
            raise ValueError(
                f'the decision key {target.name} of {decided.test_unit!r} is already that of {holder!r}') from None
    _write_files(target, decided)


def read_decision(session_dir: Path, test_unit: str, cited_run: FindRun) -> Decided:
    """*test_unit*'s decision as write_decision wrote it, its held run found through *cited_run*,
    which gives a run of the session's recordings by its recording's id. DocumentError for a decision
    that cannot be typed, one that cites a recording the session does not have included."""
    directory = session_dir / journal.DECIDED_DIR / decision_key(test_unit)
    text = (directory / journal.DECISION).read_text()
    decided = loaded(
        f'decision {directory}', lambda: Decided.from_wire(json.loads(text), cited_run, str(directory)))
    if decided.test_unit != test_unit:
        raise ValueError(f'the decision under the key of {test_unit!r} is that of {decided.test_unit!r}')
    return decided


def recorded_seconds(session_dir: Path, test_unit: str) -> float | None:
    """How long the run of the recording *test_unit*'s decision holds took, None when it holds none, from
    the decision alone: the session's recordings are too large for a call made at each failure.
    OSError or DocumentError for a decision that cannot be read."""
    directory = session_dir / journal.DECIDED_DIR / decision_key(test_unit)
    where = f'decision {directory}'
    text = (directory / journal.DECISION).read_text()
    return loaded(where, lambda: Fields(json.loads(text), where, _DECIDED_KEYS).optional_number('recorded_seconds'))


def session_recordings(session: Session) -> SessionRecordings | None:
    """The recordings *session* may replay from; None when their file cannot be read."""
    try:
        return load_recordings(Path(session.recordings).read_bytes())
    except (OSError, DocumentError):
        return None


def write_recordings(path: Path, recordings: SessionRecordings) -> None:
    """Writes *recordings* at *path* and, in place of any slices beside it, the slice of each
    decision key that a unit of a class decided at run has a run under."""
    path.write_text(dump_recordings(recordings))
    slices = _slices(path)
    shutil.rmtree(slices, ignore_errors=True)
    slices.mkdir()
    by_key: dict[str, list[CitedRun]] = {}
    for cited in recordings.runs:
        if cited.run.unit_class is not DECIDED_AT_OPEN:
            by_key.setdefault(decision_key(cited.run.test_unit), []).append(cited)
    for key, runs in by_key.items():
        (slices / key).write_text(dump_recordings(SessionRecordings(tuple(runs), ())))


def ask_in(checkout: Checkout) -> Ask:
    """How an observation is asked again in *checkout* as it is now."""
    return Moment(checkout, Asker(object_format=checkout.object_format)).ask_stored


def decide_at_run(
    session_dir: Path, unit_class: TestUnitClass, test_unit: str, checkout: Checkout, *,
    ask_in: Callable[[Checkout], Ask] = ask_in,
) -> Decided:
    """Decides *test_unit*, of a class decided when it runs, from its slice of the session's
    recordings, and writes its decision. Such a unit's recordings have no code. Recordings with no
    slices, or a slice that cannot be read, run it as a fault, unless an earlier reason runs it
    anyway. A unit of DECIDED_AT_OPEN is refused. *ask_in* asks an observation again in *checkout*."""
    if unit_class is DECIDED_AT_OPEN:
        raise ValueError(f'unit {test_unit!r}: the {unit_class} class is decided at open, not at run')
    session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
    try:
        candidates = _slice_runs(Path(session.recordings), test_unit)
    except (OSError, DocumentError):
        decided = faulted(unit_class, test_unit, session)
    else:
        changes = Changes(ask_in(checkout))
        decided = decide(
            unit_class, test_unit, session, candidates, lambda cited: why_not_held(cited.run, (), changes.first),
        )
    write_decision(session_dir, decided)
    return decided


def _slices(recordings: Path) -> Path:
    return recordings.with_name(recordings.name + SLICES_SUFFIX)


def _slice_runs(recordings: Path, test_unit: str) -> tuple[CitedRun, ...]:
    """*test_unit*'s runs from its slice: none when no run is under its key. OSError when the
    recordings have no slices."""
    slices = _slices(recordings)
    if not slices.is_dir():
        raise FileNotFoundError(f'the recordings {recordings} have no slices at {slices}')
    try:
        text = (slices / decision_key(test_unit)).read_bytes()
    except FileNotFoundError:
        return ()
    return load_recordings(text).runs_of(test_unit)


def _write_files(directory: Path, decided: Decided) -> None:
    (directory / journal.DECISION).write_text(json.dumps(decided.to_wire(), sort_keys=True))
    if decided.held is None:
        return
    held = decided.held.run
    (directory / journal.HELD_COMMAND).write_bytes(render_command(held.command))
    if decided.decision is TestUnitDecision.REPLAY:
        outputs = directory / journal.OUTPUTS_DIR
        outputs.mkdir()
        for output in held.outputs:
            (outputs / str(output_index(output.placeholder))).write_bytes(output.content)
    (directory / journal.HELD).write_bytes(_held_descriptor(decided.test_unit, decided.decision, held))


def _held_descriptor(test_unit: str, decision: TestUnitDecision, held: RecordedRun) -> bytes:
    return tagged_fields.encode(HELD_VERSION, (
        (_UNIT, [os.fsencode(test_unit)]),
        (_DECISION, [decision.value.encode()]),
        *((_OUTPUT, [str(output_index(output.placeholder)).encode()]) for output in held.outputs),
    ))


def _unit_decided_in(target: Path) -> str | None:
    """The unit whose decision *target* holds; None when the write of it was cut short."""
    where = f'decision {target}'
    try:
        text = (target / journal.DECISION).read_text()
        return loaded(where, lambda: typed_field(
            wire_fields(json.loads(text), _DECIDED_KEYS, where), 'test_unit', str, where))
    except (FileNotFoundError, DocumentError):
        return None
