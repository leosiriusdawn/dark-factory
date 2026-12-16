"""Detect a resumed dispatch that sent different system-prompt bytes than its
session's first recorded dispatch (task 4944).

It compares the ``sysprompt_sha`` stamps on ``invocations`` rows; the stamp is
``shared/src/shared/sysprompt_digest.py::sysprompt_sha``.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum


class CharterVerdict(StrEnum):
    """What comparing one resumed dispatch with its session's origin concluded."""

    KEPT = 'kept'
    SWAPPED = 'swapped'
    NO_PRIOR_DISPATCH = 'no_prior_dispatch'
    UNSTAMPED = 'unstamped'
    NO_SESSION_ID = 'no_session_id'

    @property
    def verified(self) -> bool:
        """True when the comparison could be made, whatever it found."""
        return self in (CharterVerdict.KEPT, CharterVerdict.SWAPPED)


@dataclass(frozen=True)
class SessionDispatch:
    """One ``invocations`` row: one CLI process that received system-prompt bytes.

    ``row_id`` is the ``invocations.id`` primary key, not the
    ``invocations.invocation_id`` column that links one call's attempts.
    """

    row_id: int
    role: str
    task_id: str | None
    session_id: str | None
    resumed: bool
    sysprompt_sha: str | None
    completed_at: str


@dataclass(frozen=True)
class ResumeCheck:
    """A resumed dispatch, the stamp it was expected to carry, and the verdict."""

    dispatch: SessionDispatch
    expected_sha: str | None
    verdict: CharterVerdict


def check_resumes(dispatches: Iterable[SessionDispatch]) -> list[ResumeCheck]:
    """Classify every resumed dispatch against its session's first dispatch.

    A session's first dispatch is its lowest ``row_id`` (insertion order).
    Returns the checks in ``row_id`` order; fresh dispatches yield none.
    """
    sessions: dict[str, list[SessionDispatch]] = defaultdict(list)
    checks: list[ResumeCheck] = []
    for dispatch in dispatches:
        if dispatch.session_id is not None:
            sessions[dispatch.session_id].append(dispatch)
        elif dispatch.resumed:
            checks.append(
                ResumeCheck(dispatch, None, CharterVerdict.NO_SESSION_ID)
            )
    for rows in sessions.values():
        checks.extend(_check_session(rows))
    return sorted(checks, key=lambda check: check.dispatch.row_id)


def _check_session(rows: list[SessionDispatch]) -> list[ResumeCheck]:
    first, *later = sorted(rows, key=lambda row: row.row_id)
    checks = []
    if first.resumed:
        checks.append(ResumeCheck(first, None, CharterVerdict.NO_PRIOR_DISPATCH))
    for row in later:
        if row.resumed:
            verdict = _compare(first.sysprompt_sha, row.sysprompt_sha)
            checks.append(ResumeCheck(row, first.sysprompt_sha, verdict))
    return checks


def _compare(expected: str | None, sent: str | None) -> CharterVerdict:
    if expected is None or sent is None:
        return CharterVerdict.UNSTAMPED
    return CharterVerdict.KEPT if expected == sent else CharterVerdict.SWAPPED
