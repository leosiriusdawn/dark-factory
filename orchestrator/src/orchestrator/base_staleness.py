"""How far the base a task verify ran on trails main, and which verify-harness files main changed since.

A rebase delivers ``pyproject.toml``, because verify reads it from the worktree. A
module ``orchestrator.yaml`` arrives only on an orchestrator restart, because the task
verify's module commands come from the snapshot ``orchestrator/src/orchestrator/config.py::load_config``
takes once at start.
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


def _check_base_staleness(base: str, main: str, distance_commits: int) -> None:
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


@dataclass(frozen=True)
class BaseStaleness:
    base: str
    main: str
    distance_commits: int
    harness_files_rebase_delivers: tuple[str, ...] = ()
    harness_files_restart_delivers: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _check_base_staleness(self.base, self.main, self.distance_commits)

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
    changed = set(changed_files)
    prefixes = list(module_prefixes)
    return BaseStaleness(
        base=base,
        main=main,
        distance_commits=distance_commits,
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
    """*base*'s staleness against current main; None when it is unknown, current, or off main's history."""
    if not base:
        return None
    main = await git.get_main_sha()
    if main == base or not await git.is_ancestor(base, main):
        return None
    return classify_base_staleness(
        base=base,
        main=main,
        distance_commits=await git.get_rebase_distance(base, main),
        changed_files=await git.get_changed_files(base, main),
        module_prefixes=module_prefixes,
    )
