"""One decision per test unit, with its one reason, and the directory that hands it to the client
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 Which process does this, R5, R10).

decide gives a unit its decision from the session and the unit's recordings: the most recent
RECORDINGS_PER_UNIT are tried, and the first that holds is the one held. A recording holds when its
code is the code now and every observation, asked again, answers as it did.

A unit's decision lives in <session>/decided/<decision_key(unit)>/, renamed into place whole, so a
reader sees a whole decision or none:

- decision.json, the Decided, which read_decision reads;
- for a replay or a would-be replay, ``held``: the descriptor in tagged_fields framing under
  HELD_VERSION, naming the unit, the decision and the index of each recorded output, and
  ``command``: collector.render_command of the held recording's command, the bytes the client
  compares with the command it renders;
- for a replay, outputs/<n>: each recorded output's content.

df_verify_units_client.c is the held descriptor's one reader in C. open decides every unit of
DECIDED_AT_OPEN; the client asks decide_at_run, through ``df_verify_units.py decide``, for a unit of
any other class before its first attempt in a session that is not a retry. undecided names what a
unit no call decided ran as.
"""
from __future__ import annotations

import json
import os
import shutil
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, TypeAlias

from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.units import journal, tagged_fields
from orchestrator.verify_cache.units.client_setup import fnv1a_hex
from orchestrator.verify_cache.units.collector import Checkout, output_index, render_command
from orchestrator.verify_cache.units.documents import (
    CitedRun,
    ClassState,
    DecisionReason,
    DocumentError,
    ObservationKind,
    RecordedRun,
    Session,
    TestUnitClass,
    TestUnitDecision,
    load_recordings,
    load_session,
    require_test_unit,
    rust_unit_program,
)
from orchestrator.verify_cache.units.observations import Asked, Asker, NotAskable
from orchestrator.verify_cache.units.store import RECORDINGS_PER_UNIT
from orchestrator.verify_cache.wire import typed_field, wire_fields

HELD_VERSION: Final = b'df-verify-units-held/1\n'
#: The class whose units open decides for a whole pass; every other class is decided at run.
DECIDED_AT_OPEN: Final = TestUnitClass.RUST
_UNIT, _DECISION, _OUTPUT = 'unit', 'decision', 'output'
_HOLDING: Final = frozenset({TestUnitDecision.REPLAY, TestUnitDecision.WOULD_REPLAY})
_DECIDED_KEYS: Final = frozenset({'test_unit', 'class', 'decision', 'reason', 'held'})

#: Asks one stored observation again: its kind and its path as stored.
Ask: TypeAlias = Callable[[ObservationKind, str], Asked | NotAskable]


@dataclass(frozen=True)
class Decided:
    """What was decided for one unit and why, and the recording held for a replay or would-be replay."""

    test_unit: str
    unit_class: TestUnitClass
    decision: TestUnitDecision
    reason: DecisionReason
    held: CitedRun | None

    def __post_init__(self) -> None:
        require_test_unit(self.unit_class, self.test_unit, 'decided.test_unit')
        holding = self.decision in _HOLDING
        if holding != (self.reason is DecisionReason.HELD) or holding != (self.held is not None):
            raise ValueError(
                f'unit {self.test_unit!r}: decision {self.decision} with reason {self.reason}; a replay or '
                'would-be replay alone is held, and holds a recording',
            )

    def to_wire(self) -> dict[str, Any]:
        return {
            'test_unit': self.test_unit, 'class': self.unit_class.value, 'decision': self.decision.value,
            'reason': self.reason.value, 'held': None if self.held is None else self.held.to_wire(),
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'decided') -> Decided:
        fields = wire_fields(raw, _DECIDED_KEYS, where)
        held = fields['held']
        return cls(
            test_unit=typed_field(fields, 'test_unit', str, where),
            unit_class=TestUnitClass(typed_field(fields, 'class', str, where)),
            decision=TestUnitDecision(typed_field(fields, 'decision', str, where)),
            reason=DecisionReason(typed_field(fields, 'reason', str, where)),
            held=None if held is None else CitedRun.from_wire(held, f'{where}.held'),
        )


def decide(
    unit_class: TestUnitClass, test_unit: str, session: Session, candidates: Sequence[CitedRun],
    holds: Callable[[RecordedRun], bool],
) -> Decided:
    """*test_unit*'s decision. It runs, in this order, in a retry session, when it or its program
    is pinned, when the flake debt is unreadable, when it is in debt, with no recording, and when no
    recording tried holds; otherwise it replays when its class is on, and would replay in log."""
    reason = _ran_because(unit_class, test_unit, session)
    if reason is None and not candidates:
        reason = DecisionReason.NO_RECORDING
    if reason is not None:
        return Decided(test_unit, unit_class, TestUnitDecision.RUN, reason, None)
    tried = sorted(candidates, key=lambda candidate: candidate.run.ran_at, reverse=True)[:RECORDINGS_PER_UNIT]
    held = next((candidate for candidate in tried if holds(candidate.run)), None)
    if held is None:
        return Decided(test_unit, unit_class, TestUnitDecision.RUN, DecisionReason.NOT_HELD, None)
    on = session.classes.get(unit_class) is ClassState.ON
    decision = TestUnitDecision.REPLAY if on else TestUnitDecision.WOULD_REPLAY
    return Decided(test_unit, unit_class, decision, DecisionReason.HELD, held)


def faulted(unit_class: TestUnitClass, test_unit: str, session: Session) -> Decided:
    """The decision of a unit whose recordings or code could not be read: it runs, for the first
    reason that runs it whatever its recordings, or else as a fault."""
    reason = _ran_because(unit_class, test_unit, session) or DecisionReason.FAULT
    return Decided(test_unit, unit_class, TestUnitDecision.RUN, reason, None)


def undecided(unit_class: TestUnitClass, test_unit: str, session: Session) -> Decided:
    """The decision of a unit no call decided: it runs for the first reason that runs it whatever its
    recordings, or else as undecided. The client asks no decision in a retry session, so every such
    unit there ran for RETRY."""
    reason = _ran_because(unit_class, test_unit, session) or DecisionReason.UNDECIDED
    return Decided(test_unit, unit_class, TestUnitDecision.RUN, reason, None)


def _ran_because(unit_class: TestUnitClass, test_unit: str, session: Session) -> DecisionReason | None:
    """Why the session runs *test_unit* whatever its recordings, if it does."""
    if session.retry:
        return DecisionReason.RETRY
    pinned_program = unit_class is TestUnitClass.RUST and rust_unit_program(test_unit) in session.pinned_programs
    if test_unit in session.pinned_units or pinned_program:
        return DecisionReason.PINNED
    if not session.flake_debt.readable:
        return DecisionReason.FLAKE_DEBT_UNREADABLE
    if test_unit in session.flake_debt.units:
        return DecisionReason.FLAKE_DEBT
    return None


def holds(run: RecordedRun, code: Sequence[str], ask: Ask) -> bool:
    """Whether *run* holds: its code is *code* (a Rust unit's program identity now, () for a class
    decided at run) and every observation asked again answers as it did."""
    return run.code == tuple(code) and all(
        _answers(ask(observation.kind, observation.path), observation.answer) for observation in run.observations
    )


def _answers(asked: Asked | NotAskable, answer: str) -> bool:
    return isinstance(asked, Asked) and asked.answer == answer


def real_ask(checkout: Checkout, asker: Asker) -> Ask:
    """Asks a stored observation again in *checkout*, at the path it is stored under."""
    roots = checkout.roots
    return lambda kind, stored: asker.ask(kind, roots.asked(stored), roots)


def decision_key(test_unit: str) -> str:
    """The name of *test_unit*'s decision directory: the hash of its id the client computes."""
    return fnv1a_hex(os.fsencode(test_unit))


def write_decision(session_dir: Path, decided: Decided) -> None:
    """Writes *decided*'s directory whole. A unit already decided keeps its first decision; another
    unit already holding the key is refused with ValueError naming both."""
    decided_dir = session_dir / journal.DECIDED_DIR
    decided_dir.mkdir(parents=True, exist_ok=True)
    target = decided_dir / decision_key(decided.test_unit)
    if target.exists():
        _require_own(target, decided)
        return
    staging = Path(tempfile.mkdtemp(prefix=f'.{target.name}.', dir=decided_dir))
    try:
        _write_files(staging, decided)
        os.rename(staging, target)
    except OSError:
        shutil.rmtree(staging, ignore_errors=True)
        if not target.exists():
            raise
        _require_own(target, decided)


def read_decision(session_dir: Path, test_unit: str) -> Decided:
    """*test_unit*'s decision as write_decision wrote it."""
    decided = _read(session_dir / journal.DECIDED_DIR / decision_key(test_unit))
    if decided.test_unit != test_unit:
        raise ValueError(f'the decision under the key of {test_unit!r} is that of {decided.test_unit!r}')
    return decided


def decide_at_run(session_dir: Path, unit_class: TestUnitClass, test_unit: str, checkout: Checkout) -> Decided:
    """Decides *test_unit*, of a class decided when it runs, from the session's recordings file, and
    writes its decision. Such a unit's recordings have no code. An unreadable recordings file runs it
    as a fault, unless an earlier reason runs it anyway. A unit of DECIDED_AT_OPEN is refused."""
    if unit_class is DECIDED_AT_OPEN:
        raise ValueError(f'unit {test_unit!r}: the {unit_class} class is decided at open, not at run')
    session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
    try:
        recordings = load_recordings(Path(session.recordings).read_bytes())
    except (OSError, DocumentError):
        decided = faulted(unit_class, test_unit, session)
    else:
        ask = real_ask(checkout, Asker(object_format=checkout.object_format))
        decided = decide(unit_class, test_unit, session, recordings.runs_of(test_unit), lambda run: holds(run, (), ask))
    write_decision(session_dir, decided)
    return decided


def _write_files(directory: Path, decided: Decided) -> None:
    atomic_write_text(directory / journal.DECISION, _dumped(decided.to_wire()))
    if decided.held is None:
        return
    held = decided.held.run
    (directory / journal.HELD).write_bytes(_held_descriptor(decided.test_unit, decided.decision, held))
    (directory / journal.HELD_COMMAND).write_bytes(render_command(held.command))
    if decided.decision is not TestUnitDecision.REPLAY:
        return
    outputs = directory / journal.OUTPUTS_DIR
    outputs.mkdir()
    for output in held.outputs:
        (outputs / str(output_index(output.placeholder))).write_bytes(output.content)


def _held_descriptor(test_unit: str, decision: TestUnitDecision, held: RecordedRun) -> bytes:
    return tagged_fields.encode(HELD_VERSION, (
        (_UNIT, [os.fsencode(test_unit)]),
        (_DECISION, [decision.value.encode()]),
        *((_OUTPUT, [str(output_index(output.placeholder)).encode()]) for output in held.outputs),
    ))


def _require_own(target: Path, decided: Decided) -> None:
    taken = _read(target)
    if taken.test_unit != decided.test_unit:
        raise ValueError(
            f'the decision key {target.name} of {decided.test_unit!r} is already that of {taken.test_unit!r}',
        )


def _read(directory: Path) -> Decided:
    return Decided.from_wire(json.loads((directory / journal.DECISION).read_text()), str(directory))


def _dumped(wire: Mapping[str, Any]) -> str:
    return json.dumps(wire, sort_keys=True)
