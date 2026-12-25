"""The known-red fix task's text: the search's findings as the book's note, and the brief the book files.

Contract: plans/rotating-merge-test-schedule-prd.md §6.8 and D10 (the task's text is complete at filing and the
fix goes forward). Pure: the note is written once, handed to ``KnownRedBook.note_search_done``, and never parsed
back.
"""
from __future__ import annotations

from collections.abc import Sequence

from orchestrator.merge_lane.causing_landing import Candidate, LandingSearch
from orchestrator.merge_lane.known_red import KnownRed, plain_brief
from orchestrator.merge_test_schedule.leaks import LeakClass

_CLEARING = (
    'The entry clears only when a landing whose merge verify runs these tests and they pass reaches main. '
    'Marking this task done clears nothing: a done task clears nothing in the book.'
)
_FORWARD = 'Fix forward: make these tests pass on main, in the code or in the tests.'


def _range(search: LandingSearch) -> str:
    return (
        f'{search.last_green_sha or "unknown"}..{search.first_red_sha} '
        f'({len(search.candidates)} advances of main searched)'
    )


def _landing(cause: Candidate) -> str:
    if cause.via_lane and cause.task_id is not None:
        return f'landing {cause.sha} of task {cause.task_id}'
    return f'{cause.sha}, a direct commit to main that came through no task'


def _paragraph(search: LandingSearch, cls: LeakClass) -> str:
    head = f'{search.file}: leak class {cls.name}.'
    if cls is LeakClass.ENVIRONMENT:
        return (
            f'{head} The check fails on the last green commit {search.last_green_sha} run now, so the cause is the '
            'environment or another repository, not a landing.'
        )
    if search.cause is None:
        reason = 'none' if search.unsettled_reason is None else search.unsettled_reason.name
        return (
            f'{head} The search named no causing landing (reason {reason}); the break lies within that range: '
            f'{_range(search)}.'
        )
    return f'{head} The causing landing is {_landing(search.cause)}, found over {_range(search)}.'


def search_note(findings: Sequence[tuple[LandingSearch, LeakClass]]) -> str:
    """One paragraph per searched file of an episode: its class and its causing landing or the range it lies in."""
    return '\n\n'.join(_paragraph(search, cls) for search, cls in findings)


def _unfinished(entries: Sequence[KnownRed]) -> str:
    first = entries[0] if entries else None
    span = 'unknown' if first is None else f'{first.last_green_sha or "unknown"}..{first.first_red_sha}'
    return f'The search for the causing landing had not ended at filing; the break lies within {span}.'


def compose_brief(entries: Sequence[KnownRed], note: str | None) -> str:
    """The fix task's brief (a ``known_red.BriefComposer``): the plain brief, the search's note, how it clears."""
    return '\n\n'.join((plain_brief(entries, None), note or _unfinished(entries), _CLEARING, _FORWARD))
