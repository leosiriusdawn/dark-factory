"""Record which module writes each new escalation record.

``record_submit_callers(monkeypatch)`` wraps the two PUBLIC record-creating
methods of :class:`escalation.queue.EscalationQueue` -- ``submit`` and
``submit_resolved`` -- so that every call appends the calling module's
``__name__`` to the returned list and then delegates to the original.  A
filer that files through the one entry point shows up as
``'escalation.filing'``; any other module name is a write that bypassed it
(PRD ``plans/review-all-s1-one-escalation-filing-entry-point-prd.md``,
boundary row 20's mechanism).

A uniquely-named sibling support module rather than a fixture, like
``_filing_tools.py``: a test file never imports from another test file, and
the recorder is a plain callable over the test's own ``monkeypatch``.
"""

from __future__ import annotations

import functools
import inspect
from collections.abc import Callable
from typing import Any

import pytest

from escalation.queue import EscalationQueue


def _caller_module() -> str:
    """The ``__name__`` of the module that called the wrapped queue method."""
    frame = inspect.currentframe()
    try:
        # _caller_module <- the wrapper <- the caller.
        caller = frame.f_back.f_back if frame is not None and frame.f_back is not None else None
        return '<unknown>' if caller is None else str(caller.f_globals.get('__name__', '<unknown>'))
    finally:
        del frame


def _recording(original: Callable[..., Any], callers: list[str]) -> Callable[..., Any]:
    @functools.wraps(original)
    def wrapper(self: EscalationQueue, *args: Any, **kwargs: Any) -> Any:
        callers.append(_caller_module())
        return original(self, *args, **kwargs)

    return wrapper


def record_submit_callers(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Patch ``EscalationQueue.submit`` / ``submit_resolved``; return the list of calling modules."""
    callers: list[str] = []
    for name in ('submit', 'submit_resolved'):
        monkeypatch.setattr(EscalationQueue, name, _recording(getattr(EscalationQueue, name), callers))
    return callers
