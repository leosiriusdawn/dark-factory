"""The values a plan.json step's ``type`` and ``status`` keys take."""

from __future__ import annotations

from enum import StrEnum


class StepType(StrEnum):
    """A TDD step's kind, stored under the step's ``type`` key."""

    TEST = 'test'
    IMPL = 'impl'


class StepStatus(StrEnum):
    """A step's progress, stored under its ``status`` key: added pending, marked done once committed."""

    PENDING = 'pending'
    DONE = 'done'
