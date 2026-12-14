"""How far a task branch's base trails main, what main changed since, and which of those are verify-harness files.

``measure_base_staleness`` is the one answer to "is this base behind main?": the
verify loop briefs its debugger from it, and
``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._inter_iteration_rebase``
rebases only when it says so.

A rebase delivers ``pyproject.toml``, because verify reads it from the worktree. A
module ``orchestrator.yaml`` arrives only on an orchestrator restart, because the task
verify's module commands come from the snapshot ``orchestrator/src/orchestrator/config.py::load_config``
takes once at start.

``UNMEASURED_DISTANCE`` names the -1 that
``orchestrator/src/orchestrator/git_ops.py::GitOps.get_rebase_distance`` returns
when it cannot count.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Protocol

REBASE_DELIVERED_HARNESS_FILENAME = 'pyproject.toml'
RESTART_DELIVERED_HARNESS_FILENAME = 'orchestrator.yaml'
UNMEASURED_DISTANCE = -1


class MainHistory(Protocol):
    async def get_main_sha(self) -> str: ...

    async def is_ancestor(self, ancestor: str, descendant: str) -> bool: ...

    async def get_changed_files(self, from_sha: str, to_sha: str) -> list[str]: ...

    async def get_rebase_distance(self, old_base: str, new_base: str) -> int: ...


def _check_base_staleness(staleness: BaseStaleness) -> None:
    base, main, distance_commits = staleness.base, staleness.main, staleness.distance_commits
    if not base or not main:
        raise ValueError(
            f'BaseStaleness needs both shas: base={base!r}, main={main!r}'
        )
    if base == main:
        raise ValueError(f'BaseStaleness needs a base behind main, both are {base!r}')
    if distance_commits != UNMEASURED_DISTANCE and distance_commits < 1:
        raise ValueError(
            f'BaseStaleness distance_commits must be {UNMEASURED_DISTANCE} (unmeasured) '
            f'or at least 1, got {distance_commits}'
        )
    unchanged_harness_files = sorted(
        set(staleness.harness_files_rebase_delivers + staleness.harness_files_restart_delivers)
        - set(staleness.changed_files)
    )
    if unchanged_harness_files:
        raise ValueError(
            f'BaseStaleness harness files must be among changed_files, '
            f'these are not: {unchanged_harness_files}'
        )


@dataclass(frozen=True)
class BaseStaleness:
    base: str
    main: str
    distance_commits: int
    changed_files: tuple[str, ...] = ()
    harness_files_rebase_delivers: tuple[str, ...] = ()
    harness_files_restart_delivers: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _check_base_staleness(self)

    @property
    def rebase_changes_verify_harness(self) -> bool:
        return bool(self.harness_files_rebase_delivers)


def _matching(changed: set[str], candidates: Iterable[str]) -> tuple[str, ...]:
    return tuple(sorted(changed.intersection(candidates)))


def classify_base_staleness(
    *,
    base: str,
    main: str,
    distance_commits: int,
    changed_files: Iterable[str],
    module_prefixes: Iterable[str],
) -> BaseStaleness:
    changed_in_order = tuple(changed_files)
    changed = set(changed_in_order)
    prefixes = list(module_prefixes)
    return BaseStaleness(
        base=base,
        main=main,
        distance_commits=distance_commits,
        changed_files=changed_in_order,
        harness_files_rebase_delivers=_matching(
            changed,
            [REBASE_DELIVERED_HARNESS_FILENAME]
            + [f'{prefix}/{REBASE_DELIVERED_HARNESS_FILENAME}' for prefix in prefixes],
        ),
        harness_files_restart_delivers=_matching(
            changed,
            [f'{prefix}/{RESTART_DELIVERED_HARNESS_FILENAME}' for prefix in prefixes],
        ),
    )


async def measure_base_staleness(
    git: MainHistory, base: str, module_prefixes: Iterable[str],
) -> BaseStaleness | None:
    """*base*'s staleness against current main; None when *base* is unknown, off main's history, or main has no commit it lacks."""
    if not base:
        return None
    main = await git.get_main_sha()
    if main == base or not await git.is_ancestor(base, main):
        return None
    distance_commits = await git.get_rebase_distance(base, main)
    if distance_commits == 0:
        return None
    return classify_base_staleness(
        base=base,
        main=main,
        distance_commits=distance_commits,
        changed_files=await git.get_changed_files(base, main),
        module_prefixes=module_prefixes,
    )
