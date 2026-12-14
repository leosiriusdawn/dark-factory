"""The stage-1 report's section states, and how the report prints each.

A section is measured, or says why not: nothing produced its input, no observed pass is usable, its work is not
yet keyed, its input could not be read, the figures failed for another reason (writing what they keep, say), or the
report could not read what the passes wrote. STATE_TEXT is the one
home of that prose, and the typed figure states below carry what each state prints beside it. Imports nothing of the stage-1 package, so both the report and its figures print states from
here without importing each other.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType


class SectionState(StrEnum):
    """A section's state as the run record holds it; STATE_TEXT is how the report prints it."""

    NO_PRODUCER = 'no_producer'
    NO_USABLE_PASS = 'no_usable_pass'
    NOT_YET_KEYED = 'not_yet_keyed'
    INPUT_UNREADABLE = 'input_unreadable'
    FIGURES_FAILED = 'figures_failed'
    MEASURED = 'measured'
    COULD_NOT_READ = 'could_not_read'


STATE_TEXT: Mapping[SectionState, str] = MappingProxyType({
    SectionState.NO_PRODUCER: 'no producer has written here',
    SectionState.NO_USABLE_PASS: 'no observed pass is usable',
    SectionState.NOT_YET_KEYED: 'not yet keyed; work remains',
    SectionState.INPUT_UNREADABLE: 'could not read its input',
    SectionState.FIGURES_FAILED: 'could not measure the figures',
    SectionState.MEASURED: 'measured',
    SectionState.COULD_NOT_READ: 'could not read what the passes wrote',
})


@dataclass(frozen=True)
class Unproduced:
    """No producer has written what the figure reads; *source* names what is missing."""

    source: str


@dataclass(frozen=True)
class NoUsablePass:
    """Observed passes exist but none is usable; *reasons* are the newest observed pass's."""

    reasons: tuple[str, ...]


@dataclass(frozen=True)
class NotYetKeyed:
    """The figure's work remains and none of it is done."""


@dataclass(frozen=True)
class InputUnreadable:
    """The figure's input, named by *source*, could not be read."""

    source: str
    error: str


FigureState = Unproduced | NoUsablePass | NotYetKeyed | InputUnreadable


def section_state(figure: object) -> SectionState:
    """The state a figure's section is in: one of FigureState's, or measured."""
    match figure:
        case Unproduced():
            return SectionState.NO_PRODUCER
        case NoUsablePass():
            return SectionState.NO_USABLE_PASS
        case NotYetKeyed():
            return SectionState.NOT_YET_KEYED
        case InputUnreadable():
            return SectionState.INPUT_UNREADABLE
        case _:
            return SectionState.MEASURED


def state_lines(state: FigureState) -> Iterator[str]:
    """How the report prints a figure in *state*: its STATE_TEXT and what the state carries."""
    match state:
        case Unproduced(source=source):
            yield f'  {STATE_TEXT[SectionState.NO_PRODUCER]}: {source}'
        case NoUsablePass(reasons=reasons):
            yield f'  {STATE_TEXT[SectionState.NO_USABLE_PASS]}; the newest observed pass:'
            yield from (f'    {reason}' for reason in reasons)
        case NotYetKeyed():
            yield f'  {STATE_TEXT[SectionState.NOT_YET_KEYED]}'
        case InputUnreadable(source=source, error=error):
            yield f'  {STATE_TEXT[SectionState.INPUT_UNREADABLE]}: {source}: {error}'
