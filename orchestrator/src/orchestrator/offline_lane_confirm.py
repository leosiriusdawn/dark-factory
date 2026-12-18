"""The confirm of a red offline-lane pass, and the typed outcome it ends in.

A red pass ends in exactly one of ``Outage``, ``Confirmed`` or ``Unconfirmable``
(PRD ``plans/offline-lane-red-path-prd.md`` §5.2).  ``confirm`` decides between
the last two from the pass's detect record and one confirm sub-run.  It narrows
to the detection's failing tests in one of two ways: a command declaring
``confirm_appends_ids`` is run with those tests' ids appended as arguments, and a
structured pytest command is narrowed by the lane and run serially.  Any other
command is re-run whole and the two runs intersected.  The numeric leg's outcome
comes from its confirm alone: the ids it prints, and the tests reify's outcome
record says it cleared or left inconclusive.

A generic command's failing ids must keep their bracket pairs balanced.  When
the lane narrows a pytest command itself they must also survive narrowing and
re-parsing, and each must be a failing node of the detection's junit report
where that report can say, because a parametrize id holding whitespace and a
bracket can still balance after the output parse truncates it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import shlex
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

from shared.verify_admission import nice_prefix

from orchestrator.offline_lane_records import (
    FIRST_LINE_MAX_CHARS,
    EndedBy,
    Leg,
    ProbeResult,
    RunRecord,
)
from orchestrator.offline_lane_runs import (
    INFRA_SCOPE,
    RUN_ALL_INFRA_SCRIPT,
    RUN_OFFLINE_DEEP_SCRIPT,
    ConfirmRunner,
    Launched,
    OutputFormat,
    command_cwd,
    junit_failing_node_ids,
)
from orchestrator.verify import (
    FailureKind,
    PytestFailure,
    _serial_confirm_pytest_str,
    _with_junitxml_str,
    _with_pytest_timeout_str,
    node_ids_of,
    reproduced_failures,
)
from orchestrator.verify_cmd import ToolKind, VerifyCmd, parse_config_command, render, scope_to

if TYPE_CHECKING:
    from orchestrator.config import LaneCommand

CONFIRM_TEST_TIMEOUT_SECS = 300
NUMERIC_CONFIRM_IDS_EXIT = 100
NUMERIC_CONFIRM_REFUSED_EXIT = 64
# reify's outcome record of a numeric confirm that exited 0 or 100, relative to
# the worktree: the default of reify's REIFY_VERIFY_CONFIRM_OUTCOME knob (reify
# scripts/reify_verify/confirm.py module docstring, reify task 12226).
NUMERIC_CONFIRM_OUTCOME_RECORD = 'target/reify-confirm-failed-outcome.json'

# Markers of reify verify.sh's usage()/error text (task 5308): a whole line that
# is exactly ``Usage:`` or ``Options:``, or a ``verify.sh: ERROR`` banner.
# run-offline-deep.sh merges stderr into stdout, so a malformed invocation
# floods the numeric confirm's id list with this text.
_VERIFY_USAGE_MARKER_RE = re.compile(r'^\s*(?:Usage|Options):\s*$|^\s*verify\.sh:\s*ERROR\b')
# reify's refusal of a numeric confirm (reify scripts/reify_verify/confirm.py
# module docstring, reify task 12226).  verify.sh's usage errors also exit 64,
# so this line, not the exit, identifies a refusal.
_REIFY_CONFIRM_REFUSED_RE = re.compile(r'^\s*verify\.sh: ERROR — confirm refused: (?P<reason>.*?)\s*$')
# An import failure's exception line (task 14066): at column 0 as Python's
# top-level traceback prints it, or behind pytest's ``E   `` prefix as a
# conftest that cannot load prints it (rc=4, with no FAILED or ERROR line).
_IMPORT_ERROR_LINE_RE = re.compile(r'^(?:E   )?((?:ModuleNotFoundError|ImportError): .*?)\s*$')

_T = TypeVar('_T')

logger = logging.getLogger(__name__)


class ConfirmMode(StrEnum):
    NARROWED = 'narrowed'
    INTERSECTED = 'intersected'
    LEG_NATIVE = 'leg_native'


class UnconfirmableReason(StrEnum):
    NO_DETECT_RECORD = 'no_detect_record'
    DETECT_SIGNAL_ENDED = 'detect_signal_ended'
    DETECT_TIMED_OUT = 'detect_timed_out'
    DETECT_RED_NAMED_NO_TEST = 'detect_red_named_no_test'
    DETECT_IMPORT_ERROR = 'detect_import_error'
    ID_FAILED_ROUND_TRIP = 'id_failed_round_trip'
    CONFIRM_SIGNAL_ENDED = 'confirm_signal_ended'
    CONFIRM_TIMED_OUT = 'confirm_timed_out'
    CONFIRM_EXITED_NONZERO_NAMING_NO_TEST = 'confirm_exited_nonzero_naming_no_test'
    NUMERIC_EXIT = 'numeric_exit'
    USAGE_TEXT = 'usage_text'
    CONFIRM_REFUSED = 'confirm_refused'


_UNFINISHED_DETECT: Mapping[str, UnconfirmableReason] = {
    EndedBy.SIGNAL: UnconfirmableReason.DETECT_SIGNAL_ENDED,
    EndedBy.TIMEOUT: UnconfirmableReason.DETECT_TIMED_OUT,
}
_UNFINISHED_CONFIRM: Mapping[str, UnconfirmableReason] = {
    EndedBy.SIGNAL: UnconfirmableReason.CONFIRM_SIGNAL_ENDED,
    EndedBy.TIMEOUT: UnconfirmableReason.CONFIRM_TIMED_OUT,
}


@dataclass(frozen=True)
class Confirmed:
    """``reproduced``, ``cleared`` and ``inconclusive`` partition the detection's failing nodes, in detection order.

    LEG_NATIVE is the exception: ``reproduced`` is what the confirm printed; ``cleared`` and
    ``inconclusive`` are what reify's outcome record names, empty without one.
    """

    mode: ConfirmMode
    reproduced: tuple[str, ...]
    cleared: tuple[str, ...]
    inconclusive: tuple[str, ...]


@dataclass(frozen=True)
class Unconfirmable:
    reason: UnconfirmableReason
    detail: str


@dataclass(frozen=True)
class Outage:
    probe: ProbeResult


PassOutcome = Outage | Confirmed | Unconfirmable


def _unfinished(record: RunRecord, reasons: Mapping[str, UnconfirmableReason]) -> Unconfirmable | None:
    """Why *record* is no evidence at all, when its run was cut off rather than ending on its own."""
    reason = reasons.get(record.ended_by)
    return None if reason is None else Unconfirmable(reason, str(record.returncode))


def outcome_to_json(outcome: PassOutcome) -> dict[str, Any]:
    match outcome:
        case Confirmed():
            return {
                'arm': 'confirmed',
                'mode': outcome.mode.value,
                'reproduced': list(outcome.reproduced),
                'cleared': list(outcome.cleared),
                'inconclusive': list(outcome.inconclusive),
            }
        case Unconfirmable():
            return {'arm': 'unconfirmable', 'reason': outcome.reason.value, 'detail': outcome.detail}
        case Outage():
            return {'arm': 'outage', 'probe': asdict(outcome.probe)}


def _field(payload: Mapping[str, Any], key: str, expected: type[_T], subject: str = 'pass outcome') -> _T:
    value = payload.get(key)
    if not isinstance(value, expected):
        raise ValueError(f'{subject} {key!r} must be {expected.__name__}, got {value!r}')
    return value


def _nodes(payload: Mapping[str, Any], key: str, subject: str = 'pass outcome') -> tuple[str, ...]:
    nodes = _field(payload, key, list, subject)
    if not all(isinstance(node, str) for node in nodes):
        raise ValueError(f'{subject} {key!r} must list strings')
    return tuple(nodes)


def outcome_from_json(payload: Mapping[str, Any]) -> PassOutcome:
    """The inverse of :func:`outcome_to_json`; ``ValueError`` on a malformed payload."""
    match _field(payload, 'arm', str):
        case 'confirmed':
            return Confirmed(
                ConfirmMode(_field(payload, 'mode', str)),
                _nodes(payload, 'reproduced'),
                _nodes(payload, 'cleared'),
                _nodes(payload, 'inconclusive'),
            )
        case 'unconfirmable':
            return Unconfirmable(
                UnconfirmableReason(_field(payload, 'reason', str)), _field(payload, 'detail', str),
            )
        case 'outage':
            return Outage(ProbeResult.from_json(payload.get('probe')))
        case arm:
            raise ValueError(f'unknown pass outcome arm {arm!r}')


@dataclass(frozen=True)
class ConfirmTarget:
    """What a pass confirms: a generic lane command, or one of the two legacy legs."""

    leg: Leg
    worktree: Path
    command: LaneCommand | None

    def __post_init__(self) -> None:
        if (self.leg is Leg.GENERIC) != (self.command is not None):
            raise ValueError(f'a {self.leg} confirm target takes a command exactly when it is generic')

    @classmethod
    def generic(cls, command: LaneCommand, worktree: Path) -> ConfirmTarget:
        return cls(Leg.GENERIC, worktree, command)

    @classmethod
    def numeric(cls, worktree: Path) -> ConfirmTarget:
        return cls(Leg.NUMERIC, worktree, None)

    @classmethod
    def infra(cls, worktree: Path) -> ConfirmTarget:
        return cls(Leg.INFRA, worktree, None)


class Narrowing(StrEnum):
    APPENDED_IDS = 'appended_ids'
    PYTEST = 'pytest'
    NONE = 'none'


def _narrowable(parsed: VerifyCmd) -> bool:
    return parsed.tool is ToolKind.PYTEST and parsed.raw is None


def narrowing(cmd: LaneCommand) -> Narrowing:
    """How a confirm of *cmd* narrows to the detection's failing tests; the command's own declaration wins."""
    if cmd.confirm_appends_ids:
        return Narrowing.APPENDED_IDS
    if _narrowable(parse_config_command(cmd.command)):
        return Narrowing.PYTEST
    return Narrowing.NONE


def appended_ids_argv(cmd: LaneCommand, ids: Sequence[str]) -> tuple[str, ...]:
    """*cmd* run with each of *ids* appended as its own argument, so no id is shell-quoted or length-capped."""
    return ('sh', '-c', f'{cmd.command} "$@"', 'sh', *ids)


def _narrowed(cmd: LaneCommand, ids: Sequence[str]) -> str:
    return render(scope_to(parse_config_command(cmd.command), list(ids)))


def serial_confirm_command(
    cmd: LaneCommand, ids: Sequence[str], *, invocation_dir: Path, junit_path: Path,
) -> str:
    """The narrowed confirm of *ids*: serial, with a per-test timeout, writing junit to *junit_path*."""
    narrowed = _narrowed(cmd, ids)
    serial = _serial_confirm_pytest_str(narrowed, invocation_dir=invocation_dir) or narrowed
    timed = _with_pytest_timeout_str(serial, CONFIRM_TEST_TIMEOUT_SECS, invocation_dir=invocation_dir) or serial
    return _with_junitxml_str(timed, str(junit_path)) or timed


def reproduce_line(cmd: LaneCommand, ids: Sequence[str]) -> str | None:
    """The line a person runs to reproduce *ids* of *cmd*; ``None`` when *cmd* cannot be narrowed."""
    match narrowing(cmd):
        case Narrowing.APPENDED_IDS:
            return f'cd {shlex.quote(cmd.cwd)} && {cmd.command} {shlex.join(ids)}'
        case Narrowing.PYTEST:
            return f'cd {shlex.quote(cmd.cwd)} && {_narrowed(cmd, ids)}'
        case Narrowing.NONE:
            return None


def confirm_mode(cmd: LaneCommand, detect: RunRecord) -> ConfirmMode:
    if narrowing(cmd) is not Narrowing.NONE and detect.ids_available:
        return ConfirmMode.NARROWED
    return ConfirmMode.INTERSECTED


_BRACKET_DEPTH = {'[': 1, ']': -1}


def _brackets_balance(node_id: str) -> bool:
    depth = 0
    for char in node_id:
        depth += _BRACKET_DEPTH.get(char, 0)
        if depth < 0:
            return False
    return depth == 0


def _first_unbalanced(ids: Sequence[str]) -> str | None:
    return next((node_id for node_id in ids if not _brackets_balance(node_id)), None)


def round_trip_failure(cmd: LaneCommand, ids: Sequence[str]) -> str | None:
    """The first of *ids* that does not survive narrowing *cmd* to it and re-parsing; ``None`` when all do."""
    parsed = parse_config_command(cmd.command)
    for node_id in ids:
        reparsed = parse_config_command(render(scope_to(parsed, [node_id])))
        if not _brackets_balance(node_id) or reparsed.targets != (node_id,):
            return node_id
    return None


async def _first_not_failing_in_junit(ids: Sequence[str], detect: RunRecord, cwd: Path) -> str | None:
    """The first of *ids* *detect*'s junit report does not name as failing; ``None`` if it names all or cannot say."""
    if detect.junit_path is None:
        return None
    failing = await asyncio.to_thread(junit_failing_node_ids, Path(detect.junit_path), cwd)
    if failing is None:
        return None
    return next((node_id for node_id in ids if node_id not in failing), None)


def _first_import_error_line(output_path: Path) -> str | None:
    """The first import-error exception line in *output_path*, capped; read line by line, as detect logs reach a gigabyte."""
    with output_path.open(encoding='utf-8', errors='replace') as output:
        for line in output:
            match = _IMPORT_ERROR_LINE_RE.match(line)
            if match is not None:
                return match.group(1)[:FIRST_LINE_MAX_CHARS]
    return None


async def _named_no_test(detect: RunRecord) -> Unconfirmable:
    """Why a red detection naming no test is unconfirmable, naming the import error it printed when it printed one."""
    output_path = Path(detect.output_path)
    try:
        line = await asyncio.to_thread(_first_import_error_line, output_path)
    except OSError as exc:
        logger.warning(
            'offline-lane: %s detect run head=%s: could not read %s for an import error: %s',
            detect.command, detect.head[:12], output_path, exc,
        )
        line = None
    if line is None:
        return Unconfirmable(UnconfirmableReason.DETECT_RED_NAMED_NO_TEST, str(detect.returncode))
    return Unconfirmable(UnconfirmableReason.DETECT_IMPORT_ERROR, f'exit {detect.returncode}: {line}')


def _as_pytest_failures(record: RunRecord) -> tuple[PytestFailure, ...]:
    return tuple(
        PytestFailure(failure.node, FailureKind(failure.kind), failure.first_line)
        for failure in record.failures
    )


class _Verdict(StrEnum):
    REPRODUCED = 'reproduced'
    CLEARED = 'cleared'
    INCONCLUSIVE = 'inconclusive'


class InconclusiveReason(StrEnum):
    CONFIRM_KIND_DIFFERS = 'confirm_kind_differs'
    CONFIRM_DID_NOT_PASS = 'confirm_did_not_pass'
    CONFIRM_SESSION_INCOMPLETE = 'confirm_session_incomplete'


def inconclusive_reason(node: str, rerun: RunRecord) -> InconclusiveReason | None:
    """Why *rerun* leaves *node*, which it did not reproduce, inconclusive; ``None`` when it clears it."""
    if any(failure.node == node for failure in rerun.failures):
        return InconclusiveReason.CONFIRM_KIND_DIFFERS
    if rerun.outcomes is not None:
        return None if rerun.outcomes.get(node) == 'passed' else InconclusiveReason.CONFIRM_DID_NOT_PASS
    return None if rerun.session_complete else InconclusiveReason.CONFIRM_SESSION_INCOMPLETE


def _verdict(node: str, reproduced: set[str], rerun: RunRecord) -> _Verdict:
    if node in reproduced:
        return _Verdict.REPRODUCED
    return _Verdict.CLEARED if inconclusive_reason(node, rerun) is None else _Verdict.INCONCLUSIVE


def _nodes_with(verdicts: Mapping[str, _Verdict], wanted: _Verdict) -> tuple[str, ...]:
    return tuple(node for node, verdict in verdicts.items() if verdict is wanted)


def partition(
    detect: RunRecord, rerun: RunRecord,
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """``(reproduced, cleared, inconclusive)`` over *detect*'s failing nodes, in detection order.

    Reproduced: *rerun* fails the node with a compatible kind
    (``orchestrator/src/orchestrator/verify.py::reproduced_failures``).
    Otherwise, where *rerun* has per-test evidence, the node is cleared only when
    that evidence says it passed: a skip, or no entry at all (pytest stopped the
    session before running it), is inconclusive.  Without per-test evidence it is
    cleared when *rerun* completed its session, else inconclusive.  A node *rerun*
    names with an incompatible kind is inconclusive.
    """
    original = _as_pytest_failures(detect)
    reproduced = {f.node_id for f in reproduced_failures(original, _as_pytest_failures(rerun))}
    verdicts = {node: _verdict(node, reproduced, rerun) for node in node_ids_of(original)}
    return (
        _nodes_with(verdicts, _Verdict.REPRODUCED),
        _nodes_with(verdicts, _Verdict.CLEARED),
        _nodes_with(verdicts, _Verdict.INCONCLUSIVE),
    )


def _compared(mode: ConfirmMode, detect: RunRecord, rerun: RunRecord) -> Confirmed | Unconfirmable:
    unfinished = _unfinished(rerun, _UNFINISHED_CONFIRM)
    if unfinished is not None:
        return unfinished
    if rerun.returncode != 0 and not rerun.failures:
        return Unconfirmable(
            UnconfirmableReason.CONFIRM_EXITED_NONZERO_NAMING_NO_TEST, str(rerun.returncode),
        )
    reproduced, cleared, inconclusive = partition(detect, rerun)
    return Confirmed(mode, reproduced, cleared, inconclusive)


@dataclass(frozen=True)
class _ConfirmPlan:
    """A generic command's confirm sub-run, and the first detected id that forbids launching it."""

    refused_id: str | None
    argv: tuple[str, ...]
    junit_path: Path | None


async def _confirm_plan(
    cmd: LaneCommand, form: Narrowing, ids: Sequence[str], detect: RunRecord, run_cwd: Path, junit_path: Path,
) -> _ConfirmPlan:
    match form:
        case Narrowing.APPENDED_IDS:
            return _ConfirmPlan(_first_unbalanced(ids), appended_ids_argv(cmd, ids), None)
        case Narrowing.PYTEST:
            refused_id = round_trip_failure(cmd, ids) or await _first_not_failing_in_junit(ids, detect, run_cwd)
            command = serial_confirm_command(cmd, ids, invocation_dir=run_cwd, junit_path=junit_path)
            return _ConfirmPlan(refused_id, ('sh', '-c', command), junit_path)
        case Narrowing.NONE:
            command = _serial_confirm_pytest_str(cmd.command, invocation_dir=run_cwd) or cmd.command
            return _ConfirmPlan(_first_unbalanced(ids), ('sh', '-c', command), None)


async def _confirm_generic(
    cmd: LaneCommand, worktree: Path, detect: RunRecord, runner: ConfirmRunner,
) -> Confirmed | Unconfirmable:
    run_cwd = command_cwd(worktree, cmd)
    mode = confirm_mode(cmd, detect)
    form = narrowing(cmd) if mode is ConfirmMode.NARROWED else Narrowing.NONE
    ids = node_ids_of(_as_pytest_failures(detect))
    plan = await _confirm_plan(cmd, form, ids, detect, run_cwd, runner.junit_path)
    if plan.refused_id is not None:
        return Unconfirmable(UnconfirmableReason.ID_FAILED_ROUND_TRIP, plan.refused_id)
    launched = await runner(
        plan.argv,
        cwd=run_cwd,
        output_format=OutputFormat.PYTEST,
        junit_path=plan.junit_path,
        nice=nice_prefix('background'),
    )
    return _compared(mode, detect, launched.record)


def _usage_marker(text: str) -> str | None:
    return next(
        (line.strip() for line in text.splitlines() if _VERIFY_USAGE_MARKER_RE.search(line)), None,
    )


def _refusal_reason(text: str) -> str | None:
    """What reify's first ``confirm refused:`` line in *text* says it refused, capped; ``None`` without one."""
    for line in text.splitlines():
        match = _REIFY_CONFIRM_REFUSED_RE.search(line)
        if match is not None:
            return match.group('reason')[:FIRST_LINE_MAX_CHARS]
    return None


def _printed_ids(text: str) -> tuple[str, ...]:
    return tuple(line.strip() for line in text.splitlines() if line.strip())


@dataclass(frozen=True)
class _RecordNamed:
    """The tests reify's outcome record says a numeric confirm cleared and left inconclusive."""

    cleared: tuple[str, ...] = ()
    inconclusive: tuple[str, ...] = ()


def _emptied_record_slot(path: Path) -> bool:
    """Remove a record an earlier confirm left at *path*; whether the slot is now empty.

    Without this an older reify, which writes no record, would be credited with a newer one's.
    """
    try:
        path.unlink()
    except FileNotFoundError:
        return True
    except OSError as exc:
        logger.warning(
            'offline-lane: numeric confirm: could not remove the stale outcome record %s, so none is read: %s',
            path, exc,
        )
        return False
    return True


def _read_record(path: Path) -> _RecordNamed:
    """What reify's outcome record at *path* names; empty when there is none or it is malformed.

    An older reify writes no record, so ``cleared`` and ``inconclusive`` stay empty and the
    outcome is exactly what it was before the record existed; the ledger then records the
    unnamed clear as before (``offline_lane_ledger.py::_confirmed``).
    """
    subject = 'reify outcome record'
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
        if not isinstance(payload, dict):
            raise ValueError(f'{subject} must be a JSON object, got {type(payload).__name__}')
        return _RecordNamed(_nodes(payload, 'cleared', subject), _nodes(payload, 'inconclusive', subject))
    except FileNotFoundError:
        return _RecordNamed()
    except (OSError, ValueError) as exc:
        logger.warning('offline-lane: numeric confirm: ignoring the outcome record %s: %s', path, exc)
        return _RecordNamed()


def _numeric_unconfirmable(launched: Launched) -> Unconfirmable | None:
    """Why the numeric confirm *launched* confirms nothing; ``None`` when the confirm ended by exit 0 or NUMERIC_CONFIRM_IDS_EXIT with no refusal or usage text."""
    record = launched.record
    unfinished = _unfinished(record, _UNFINISHED_CONFIRM)
    if unfinished is not None:
        return unfinished
    refused = _refusal_reason(launched.text) if record.returncode == NUMERIC_CONFIRM_REFUSED_EXIT else None
    if refused is not None:
        return Unconfirmable(UnconfirmableReason.CONFIRM_REFUSED, refused)
    marker = _usage_marker(launched.text)
    if marker is not None:
        return Unconfirmable(UnconfirmableReason.USAGE_TEXT, marker)
    if record.returncode in (0, NUMERIC_CONFIRM_IDS_EXIT):
        return None
    return Unconfirmable(UnconfirmableReason.NUMERIC_EXIT, str(record.returncode))


async def _confirm_numeric(worktree: Path, runner: ConfirmRunner) -> Confirmed | Unconfirmable:
    record_path = worktree / NUMERIC_CONFIRM_OUTCOME_RECORD
    slot_empty = await asyncio.to_thread(_emptied_record_slot, record_path)
    launched = await runner(
        [RUN_OFFLINE_DEEP_SCRIPT, '--test-threads=1', '--confirm-failed'],
        cwd=worktree,
        output_format=OutputFormat.OPAQUE,
        junit_path=None,
        nice=nice_prefix('background'),
    )
    unconfirmable = _numeric_unconfirmable(launched)
    if unconfirmable is not None:
        return unconfirmable
    named = await asyncio.to_thread(_read_record, record_path) if slot_empty else _RecordNamed()
    printed = _printed_ids(launched.text) if launched.record.returncode == NUMERIC_CONFIRM_IDS_EXIT else ()
    return Confirmed(ConfirmMode.LEG_NATIVE, printed, named.cleared, named.inconclusive)


async def _confirm_infra(
    worktree: Path, detect: RunRecord, runner: ConfirmRunner,
) -> Confirmed | Unconfirmable:
    launched = await runner(
        [RUN_ALL_INFRA_SCRIPT, '--scope', INFRA_SCOPE],
        cwd=worktree,
        output_format=OutputFormat.INFRA,
        junit_path=None,
        nice=(),
    )
    return _compared(ConfirmMode.INTERSECTED, detect, launched.record)


async def confirm(
    target: ConfirmTarget, detect: RunRecord | None, runner: ConfirmRunner,
) -> Confirmed | Unconfirmable:
    """Confirm a red pass of *target* whose detection left *detect*, running one confirm through *runner*."""
    if detect is None:
        return Unconfirmable(UnconfirmableReason.NO_DETECT_RECORD, '')
    unfinished = _unfinished(detect, _UNFINISHED_DETECT)
    if unfinished is not None:
        return unfinished
    if target.leg is not Leg.NUMERIC and not detect.failures:
        return await _named_no_test(detect)
    if target.command is not None:
        return await _confirm_generic(target.command, target.worktree, detect, runner)
    if target.leg is Leg.NUMERIC:
        return await _confirm_numeric(target.worktree, runner)
    return await _confirm_infra(target.worktree, detect, runner)

