"""The live reading of a declared task relation."""

from enum import StrEnum


class Reading(StrEnum):
    """What a declared relation means now, given the task's live status."""

    BLOCKER_CLEARED = 'blocker cleared'
    BLOCKER_WITHDRAWN = 'blocker withdrawn'
    BLOCKER_OPEN = 'blocker open'
    FIX_LANDED = 'fix landed'
    FIX_ABANDONED = 'fix abandoned'
    FIX_NOT_LANDED = 'fix not landed'
