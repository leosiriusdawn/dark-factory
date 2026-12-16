"""scripts/legibility/landing_route.py — choose, once per run, how a legibility
run lands its writes for its project.

:func:`open_write_landing` reads ``cfg.landing`` and yields either a
:class:`WriteLanding` (the root the run reads its tracked legibility files from
and writes its outputs into, how it commits them, and how it rolls back a
write that did not land) or a :class:`LandingSkipped` naming why this run must
not write at all.

- ``direct``: the root is the main checkout, the commit is the injected
  committer (``unlanded.commit_only`` by default), the roll back is
  ``unlanded.roll_back`` there.
- ``merge_queue``: a run that finds an earlier legibility landing of its
  project still in flight skips; otherwise the root is a generation worktree
  of main's tip (``queue_landing.open_generation_tree``), the commit lands
  through the queue (``queue_landing.land``), and the roll back
  (``queue_landing.roll_back``) quarantines from that worktree, so the main
  checkout is never written. A roll back there that cannot complete keeps the
  worktree for recovery and names it in ``Rollback.left_in``.
"""
from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

from legibility import queue_landing, unlanded
from legibility.config import LandingRoute, LegibilityConfig


@dataclass(frozen=True)
class WriteLanding:
    """Where a run writes its tracked legibility files, and how they land."""

    root: Path
    commit: Callable[[Sequence[str], str], unlanded.CommitResult]
    roll_back: Callable[[Sequence[str]], unlanded.Rollback]


@dataclass(frozen=True)
class LandingSkipped:
    """This run must not write: *reason* says why."""

    reason: str


@contextlib.contextmanager
def open_write_landing(
    cfg: LegibilityConfig,
    *,
    label: str,
    committer: Callable[..., unlanded.CommitResult] = unlanded.commit_only,
) -> Iterator[WriteLanding | LandingSkipped]:
    """The landing *cfg*'s route gives this run; *label* names its
    quarantine dirs."""
    project_root = Path(cfg.project_root)

    def roll_back_in(root: Path) -> Callable[[Sequence[str]], unlanded.Rollback]:
        return lambda paths: unlanded.roll_back(
            root, paths, project_id=cfg.project_id, label=label,
        )

    match cfg.landing:
        case LandingRoute.DIRECT:
            yield WriteLanding(
                root=project_root,
                commit=lambda paths, message: committer(cfg.project_root, paths, message),
                roll_back=roll_back_in(project_root),
            )
        case LandingRoute.MERGE_QUEUE:
            with _queue_landing(cfg, project_root, label=label) as landing:
                yield landing


@contextlib.contextmanager
def _queue_landing(
    cfg: LegibilityConfig, project_root: Path, *, label: str,
) -> Iterator[WriteLanding | LandingSkipped]:
    in_flight = queue_landing.in_flight(project_root, cfg.project_id, port=cfg.escalation_port)
    if in_flight:
        yield LandingSkipped(
            f'an earlier legibility landing of {cfg.project_id} may still land: '
            f'{", ".join(in_flight)}',
        )
        return
    try:
        opened = queue_landing.open_generation_tree(project_root)
        tree = opened.__enter__()
    except queue_landing.GenerationTreeUnavailable as exc:
        yield LandingSkipped(f'could not prepare a generation worktree: {exc.reason}')
        return
    with contextlib.ExitStack() as stack:
        stack.push(opened)
        yield WriteLanding(
            root=tree.root,
            commit=lambda paths, message: queue_landing.land(
                project_root, tree, paths, message,
                project_id=cfg.project_id, port=cfg.escalation_port,
            ),
            roll_back=lambda paths: queue_landing.roll_back(
                tree, paths, project_id=cfg.project_id, label=label,
            ),
        )
