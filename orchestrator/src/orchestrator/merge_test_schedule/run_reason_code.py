"""The per-file run-reason code a merge verify's `schedule` block carries, one character per enumerated file.

It is the seam of plans/rotating-merge-test-schedule-prd.md section 14: task 12427's record.py encodes through
it and the verify cache's stage-1 report decodes through it, so the table of characters has this one home.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from orchestrator.merge_test_schedule.model import RunReason
from orchestrator.merge_test_schedule.plan import (
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    enumeration_digest,
)

RUN_REASONS_FIELD = 'run_reasons'
"""The `schedule` block's key holding the code; the block's `enumeration_digest` names what it was written over."""


@dataclass(frozen=True)
class FileRunCode:
    """A file's run reason at one dispatch, or None when it was left out; a VALUE file also says whether it was
    bound-due and whether it was on its rotation turn, because the planner decides VALUE before testing either."""

    reason: RunReason | None
    bound_due: bool = False
    rotation_turn: bool = False

    def __post_init__(self) -> None:
        if self.reason is not RunReason.VALUE and (self.bound_due or self.rotation_turn):
            raise ValueError(
                f'only a {RunReason.VALUE} file carries bound_due or rotation_turn; reason {self.reason} '
                f'has bound_due={self.bound_due}, rotation_turn={self.rotation_turn}'
            )


_CHARACTER: Mapping[FileRunCode, str] = MappingProxyType({
    FileRunCode(None): '-',
    FileRunCode(RunReason.CHANGED): 'c',
    FileRunCode(RunReason.HELPER_CHANGED): 'h',
    FileRunCode(RunReason.GATE_ONLY): 'g',
    FileRunCode(RunReason.FULL_BREADTH): 'f',
    FileRunCode(RunReason.MUST_RUN): 'm',
    FileRunCode(RunReason.NO_COVERAGE): 'n',
    FileRunCode(RunReason.BOUND): 'b',
    FileRunCode(RunReason.ROTATION): 'r',
    FileRunCode(RunReason.VALUE): 'v',
    FileRunCode(RunReason.VALUE, bound_due=True): 'B',
    FileRunCode(RunReason.VALUE, rotation_turn=True): 'R',
    FileRunCode(RunReason.VALUE, bound_due=True, rotation_turn=True): 'X',
})
_CODE: Mapping[str, FileRunCode] = MappingProxyType({character: code for code, character in _CHARACTER.items()})


def encode_run_reasons(codes: Iterable[FileRunCode]) -> str:
    """The code for *codes* laid over the sorted enumeration, one character per file."""
    return ''.join(_CHARACTER[code] for code in codes)


def decode_run_reasons(
    code: str, digest: str, enumeration: Sequence[str]
) -> Mapping[str, FileRunCode] | ScheduleUnavailable:
    """Each enumerated file's FileRunCode, checked by the digest of the enumeration the code was written over."""
    actual = enumeration_digest(enumeration)
    if actual != digest:
        return _mismatch(f'run reasons were written over enumeration {digest}, this enumeration is {actual}')
    ordered = sorted(enumeration)
    if len(code) != len(ordered):
        return _mismatch(f'run reasons hold {len(code)} characters for an enumeration of {len(ordered)} files')
    unknown = next((character for character in code if character not in _CODE), None)
    if unknown is not None:
        return _mismatch(f'run reasons hold {unknown!r}, which is no file run code')
    return MappingProxyType({path: _CODE[character] for path, character in zip(ordered, code, strict=True)})


def _mismatch(detail: str) -> ScheduleUnavailable:
    return ScheduleUnavailable(ScheduleUnavailableReason.ENUMERATION_MISMATCH, detail)
