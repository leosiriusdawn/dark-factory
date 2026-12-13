"""Renders a debugger briefing's '# Base Staleness' section from orchestrator/src/orchestrator/base_staleness.py::BaseStaleness."""

from __future__ import annotations

from collections.abc import Sequence

from orchestrator.base_staleness import UNMEASURED_DISTANCE, BaseStaleness

BASE_STALENESS_HEADING = '# Base Staleness'
REBASE_DELIVERED_HEADING = '## Delivered by a rebase'
RESTART_DELIVERED_HEADING = '## Delivered only by an orchestrator restart'

_REBASE_DELIVERED_LEAD = (
    'Main changed these verify-harness files since your base. Verify reads them from this '
    'worktree, and the orchestrator rebases onto main before each verify:'
)
_RESTART_DELIVERED_LEAD = (
    "Main changed these verify-harness files since your base. Verify takes module commands "
    "from the orchestrator's config loaded at its start, so neither a rebase nor an edit on "
    'this branch delivers them. If a main commit that changed one of them fixes the failure, '
    'escalate naming that commit instead of re-fixing it:'
)


def _distance(distance_commits: int) -> str:
    if distance_commits == UNMEASURED_DISTANCE:
        return 'behind main'
    noun = 'commit' if distance_commits == 1 else 'commits'
    return f'{distance_commits} {noun} behind main'


def _overview(staleness: BaseStaleness) -> str:
    return (
        f'The verify ran on base `{staleness.base}`, {_distance(staleness.distance_commits)} '
        f'(`{staleness.main}`). Main may already carry a fix, so before deriving one, run '
        f'`git log --oneline {staleness.base}..{staleness.main} -- <paths the failures name>`.'
    )


def _file_block(heading: str, lead: str, paths: Sequence[str]) -> tuple[str, ...]:
    if not paths:
        return ()
    listing = '\n'.join(f'- `{path}`' for path in paths)
    return (heading, f'{lead}\n{listing}')


def render_base_staleness_section(staleness: BaseStaleness | None) -> str:
    if staleness is None:
        return ''
    blocks = (
        BASE_STALENESS_HEADING,
        _overview(staleness),
        *_file_block(
            REBASE_DELIVERED_HEADING, _REBASE_DELIVERED_LEAD,
            staleness.harness_files_rebase_delivers,
        ),
        *_file_block(
            RESTART_DELIVERED_HEADING, _RESTART_DELIVERED_LEAD,
            staleness.harness_files_restart_delivers,
        ),
    )
    return '\n\n'.join(blocks) + '\n\n'
