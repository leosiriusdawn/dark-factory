"""The stage-1 report's section states, and how the report prints each.

A section is measured, or says why not: nothing produced its input, no observed pass is usable, its work is not
yet keyed, its input could not be read, the figures failed for another reason (writing what they keep, say), or the
report could not read what the passes wrote. STATE_TEXT is the one
home of that prose. Imports nothing of the stage-1 package, so both the report and its figures print states from
here without importing each other.
"""

from __future__ import annotations

from collections.abc import Mapping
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
