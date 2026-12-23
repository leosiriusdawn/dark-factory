"""Record which module calls the escalation queue's two write entry points.

This is PRD ``plans/review-all-s1-one-escalation-filing-entry-point-prd.md``
boundary row 20's recorder: a test wraps ``EscalationQueue.submit`` and
``EscalationQueue.submit_resolved`` with :func:`record_submit_callers`, drives
a converted filer, and asserts on the module names recorded.  Every caller it
records for a converted filer must be ``escalation.filing``, the one filing
entry point; any other module name means that filer still writes around it.
"""

from __future__ import annotations

import functools
import inspect
from collections.abc import Callable
from typing import Any

import pytest
from escalation.queue import EscalationQueue


def _recording(real: Callable[..., Any], callers: list[str]) -> Callable[..., Any]:
    @functools.wraps(real)
    def wrapper(self: EscalationQueue, *args: Any, **kwargs: Any) -> Any:
        frame = inspect.currentframe()
        caller = frame.f_back if frame is not None else None
        callers.append(caller.f_globals['__name__'] if caller is not None else '<unknown>')
        return real(self, *args, **kwargs)

    return wrapper


def record_submit_callers(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Wrap both queue write entry points; return the list their immediate callers' module names land in."""
    callers: list[str] = []
    monkeypatch.setattr(EscalationQueue, 'submit', _recording(EscalationQueue.submit, callers))
    monkeypatch.setattr(
        EscalationQueue, 'submit_resolved', _recording(EscalationQueue.submit_resolved, callers),
    )
    return callers
