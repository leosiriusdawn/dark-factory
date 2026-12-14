"""The capstone's anchor and its progress (plans/verify-result-cache-prd-a7-per-test.md A7.10, A7.22).

The anchor is the day the home switch landed on main, or 21 days after observation went live there, whichever is
first. Both days come from main's first-parent history, never from the store: a day is the UTC date of the
committer date of the commit that landed the change on main, which for a merged branch is its merge commit.
Observation went live on the first such commit whose parsed config holds the observe lane entry; a search for diff
lines naming it (``-G``, not ``-S``, which misses a commit that keeps the name's count) only chooses the
candidates, because a comment can name the entry before it lands.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from enum import StrEnum
from pathlib import Path

import yaml
from shared.git_async import run_git

from orchestrator.verify_cache.observation_store import StoredPass, Usable, observed_usability
from orchestrator.verify_cache.stage1.home_switch import HOME_SWITCH_GUARD, holds_home_switch
from orchestrator.verify_cache.tree_objects import (
    GIT_READ_TIMEOUT_SECS,
    TreeReadError,
    blob_text,
    tree_of,
)

OBSERVE_ENTRY = 'verify-cache-observe'
CONFIG_FILE = 'dark-factory-orchestrator.yaml'
ANCHOR_AFTER_LIVE = timedelta(days=21)
CAPSTONE_WAIT = timedelta(days=14)
CAPSTONE_PASSES = 10


class AnchorKind(StrEnum):
    HOME_SWITCH = 'home-switch'
    AFTER_OBSERVATION_LIVE = 'after-observation-live'


@dataclass(frozen=True)
class SwitchDay:
    """The commit on main that landed a switch, and its day."""

    commit: str
    day: date


@dataclass(frozen=True)
class CapstoneAnchor:
    """The anchor's day and which switch gave it, with each switch's landing when it has landed."""

    day: date
    kind: AnchorKind
    home_switch: SwitchDay | None
    observation_live: SwitchDay | None

    @property
    def start(self) -> datetime:
        """The anchor day's 00:00 UTC: 'since the anchor' means at or after it."""
        return datetime.combine(self.day, time(), UTC)

    @property
    def both_switches_in(self) -> bool:
        """Whether the data since the anchor were taken with both the home and the observation switches in."""
        return self.kind is AnchorKind.HOME_SWITCH and self.observation_live is not None


@dataclass(frozen=True)
class NoAnchor:
    reason: str


@dataclass(frozen=True)
class AnchorUnreadable:
    error: str


AnchorAnswer = CapstoneAnchor | NoAnchor | AnchorUnreadable


async def find_capstone_anchor(repo: Path, main_ref: str) -> AnchorAnswer:
    """The capstone's anchor on *main_ref* in *repo*: unreadable when git cannot answer a read."""
    try:
        home = await _first_landing(repo, main_ref, ['--', HOME_SWITCH_GUARD], holds_home_switch)
        live = await _first_landing(repo, main_ref, ['-G', OBSERVE_ENTRY, '--', CONFIG_FILE], _holds_observe_entry)
    except TreeReadError as exc:
        return AnchorUnreadable(str(exc))
    candidates = [
        *([] if home is None else [(home.day, AnchorKind.HOME_SWITCH)]),
        *([] if live is None else [(live.day + ANCHOR_AFTER_LIVE, AnchorKind.AFTER_OBSERVATION_LIVE)]),
    ]
    if not candidates:
        return NoAnchor(f'neither the home switch nor the {OBSERVE_ENTRY} lane entry has landed on {main_ref}')
    day, kind = min(candidates, key=lambda candidate: candidate[0])
    return CapstoneAnchor(day, kind, home, live)


async def _first_landing(
    repo: Path, main_ref: str, selection: Sequence[str], holds: Callable[[Path, str], Awaitable[bool]],
) -> SwitchDay | None:
    """The oldest first-parent commit of *main_ref* that *selection* names and whose tree *holds* the switch."""
    argv = ['git', 'log', '--first-parent', '--reverse', '--format=%H %cI', main_ref, *selection]
    try:
        result = await run_git(argv, cwd=repo, timeout=GIT_READ_TIMEOUT_SECS)
    except (OSError, UnicodeDecodeError) as exc:
        raise TreeReadError(f'{" ".join(argv)} could not run in {repo}: {exc}') from exc
    if not result.ok:
        raise TreeReadError(f'{" ".join(argv)} failed in {repo} (rc={result.returncode}): {result.stderr[-400:]}')
    for line in filter(None, result.stdout.splitlines()):
        commit, _, committed = line.partition(' ')
        if await holds(repo, commit):
            return SwitchDay(commit, datetime.fromisoformat(committed).astimezone(UTC).date())
    return None


async def _holds_observe_entry(repo: Path, commit: str) -> bool:
    """Whether *commit*'s parsed config holds a git.offline_lane_commands entry named OBSERVE_ENTRY."""
    text = await blob_text(repo, await tree_of(repo, commit), CONFIG_FILE)
    try:
        config = None if text is None else yaml.safe_load(text)
    except yaml.YAMLError:
        return False
    git = config.get('git') if isinstance(config, dict) else None
    entries = git.get('offline_lane_commands') if isinstance(git, dict) else None
    return isinstance(entries, list) and any(
        isinstance(entry, dict) and entry.get('name') == OBSERVE_ENTRY for entry in entries
    )


@dataclass(frozen=True)
class CapstoneProgress:
    """Whether the capstone is due: CAPSTONE_WAIT gone since the anchor's start and CAPSTONE_PASSES usable
    observed passes started at or after it."""

    anchor: CapstoneAnchor
    due: datetime
    passes_since: int
    ready: bool


def capstone_progress(anchor: CapstoneAnchor, passes: Sequence[StoredPass], now: datetime) -> CapstoneProgress:
    since = sum(
        1 for stored in passes
        if stored.record.started_at >= anchor.start and isinstance(observed_usability(stored.record), Usable)
    )
    due = anchor.start + CAPSTONE_WAIT
    return CapstoneProgress(anchor, due, since, now >= due and since >= CAPSTONE_PASSES)


def anchor_line(anchor: AnchorAnswer) -> str:
    """The report's line: which anchor applies, and whether its data were taken with both switches in."""
    match anchor:
        case NoAnchor(reason=reason):
            return f'Capstone anchor: no anchor yet; {reason}'
        case AnchorUnreadable(error=error):
            return f'Capstone anchor: could not read main: {error}'
        case CapstoneAnchor(day=day, kind=AnchorKind.HOME_SWITCH, home_switch=home):
            assert home is not None
            which = f'the day the home switch landed ({home.commit})'
        case CapstoneAnchor(day=day, observation_live=live):
            assert live is not None
            which = f'{ANCHOR_AFTER_LIVE.days} days after observation went live on {live.day} ({live.commit})'
    taken = 'taken' if anchor.both_switches_in else 'not taken'
    return f'Capstone anchor: {day}, {which}; its data {taken} with both test-environment switches in'
