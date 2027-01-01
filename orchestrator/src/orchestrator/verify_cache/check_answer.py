"""What a check a predicate task runs can answer, and the exit status that says it."""

from __future__ import annotations

import os
from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType


class CheckAnswer(StrEnum):
    PASS = 'pass'
    NOT_YET = 'not yet'
    UNREADABLE = 'unreadable'


CHECK_EXITS: Mapping[CheckAnswer, int] = MappingProxyType({
    CheckAnswer.PASS: 0,
    CheckAnswer.NOT_YET: os.EX_TEMPFAIL,
    CheckAnswer.UNREADABLE: 1,
})
