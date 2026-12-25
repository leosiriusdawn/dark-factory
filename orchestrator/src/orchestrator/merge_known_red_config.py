"""The ``merge_known_red`` config section: the known-red book's mode, control budget and caps.

Contract: plans/rotating-merge-test-schedule-prd.md §6.11; every leaf is hot-reloadable (§13 item 1).
"""
from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, field_validator


class KnownRedMode(StrEnum):
    """What the known-red book may do; in every mode the book is built and its tick keeps its record.

    off: no root control runs, nothing is armed, covered or released; the tick still re-reads the
    tables, expires, replaces owners and files due fix tasks for entries already recorded.
    log: as off, and every red verify's root control runs and is recorded; nothing is armed.
    on: act on the book.
    """

    OFF = 'off'
    LOG = 'log'
    ON = 'on'


class MergeKnownRedConfig(BaseModel):
    """The known-red book (PRD §6.6, §6.7); mode off changes nothing about any merge verify."""

    model_config = ConfigDict(extra='forbid')

    mode: KnownRedMode = Field(
        default=KnownRedMode.OFF,
        description=(
            "off: no control, arm, cover or release; log: also run and record each red verify's root control; "
            'on: act.'
        ),
    )
    root_control_budget_secs: float = Field(
        default=600, gt=0, description='Wall-clock budget of one control run of the red checks on the root commit.',
    )
    release_cap: int = Field(
        default=2, ge=1, description='Times one merge request may be released past known-red checks.',
    )
    max_red_hours: float = Field(
        default=24, gt=0, description='Hours an entry may stay open before it expires and files an L2.',
    )
    arm_storm_files: int = Field(
        default=10, ge=1,
        description='Root-control arms of more than this many distinct files in 24 hours start the storm guard.',
    )
    search: bool = Field(default=True, description='True searches main for the landing that caused a known red.')
    search_tree_budget_secs: float = Field(
        default=600, gt=0, description='Wall-clock budget of one tree run in the causing-landing search.',
    )
    fix_filing_wait_secs: float = Field(
        default=900, ge=0, description='Seconds the book waits for the search before it files the fix task.',
    )

    @field_validator('mode', mode='before')
    @classmethod
    def _yaml_bare_words(cls, raw: object) -> object:
        # YAML 1.1 reads a bare off/on as a boolean.
        if raw is False:
            return KnownRedMode.OFF.value
        if raw is True:
            return KnownRedMode.ON.value
        return raw
