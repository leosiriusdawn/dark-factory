"""scripts/legibility/landing_route.py — choose, once per run, how a legibility
run lands its writes for its project.

:func:`open_write_landing` reads ``cfg.landing`` and yields either a
:class:`WriteLanding` (the root the run reads its tracked legibility files from
and writes its outputs into, how it commits them, and how it rolls back a
write that did not land, and the landing gate the census runs before it
commits) or a :class:`LandingSkipped` naming why this run must not write at
all: :class:`SkipCause` tells a benign in-flight skip from a fault.

- ``direct``: the root is the main checkout, the commit is the injected
  committer (``unlanded.commit_only`` by default), the roll back is
  ``unlanded.roll_back`` there, and the gate is the configured
  ``census.landing_gate`` run in the checkout.
- ``merge_queue``: a run that finds an earlier legibility landing of its
  project still in flight skips (``SkipCause.IN_FLIGHT``), and one that cannot
  prepare a generation worktree skips as a fault
  (``SkipCause.NO_GENERATION_TREE``); otherwise the root is a generation
  worktree of main's tip (``queue_landing.open_generation_tree``), the commit
  lands through the queue (``queue_landing.land``), and the roll back
  (``queue_landing.roll_back``) quarantines from that worktree, so the main
  checkout is never written. A roll back there that cannot complete keeps the
  worktree for recovery and names it in ``Rollback.left_in``. The gate is not
  run here: the worktree has no venv, and the target's merge gate verifies
  the landing (``GateStatus.MERGE_QUEUE``).
"""
from __future__ import annotations

import contextlib
import enum
import functools
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

from legibility import landing_gate, queue_landing, unlanded
from legibility.config import LandingRoute, LegibilityConfig


@dataclass(frozen=True)
class WriteLanding:
    """Where a run writes its tracked legibility files, how they land, and
    the landing gate the census runs before it commits them."""

    root: Path
    commit: Callable[[Sequence[str], str], unlanded.CommitResult]
    roll_back: Callable[[Sequence[str]], unlanded.Rollback]
    gate: Callable[[], landing_gate.GateVerdict]


class SkipCause(enum.StrEnum):
    """Why a run must not write."""

    IN_FLIGHT = 'in_flight'
    """Benign and transient: an earlier legibility landing of the project
    may still land."""
    NO_GENERATION_TREE = 'no_generation_tree'
    """A fault: main is missing or the generation worktree could not be
    added."""


@dataclass(frozen=True)
class LandingSkipped:
    """This run must not write, for *cause*; *reason* says why in full."""

    cause: SkipCause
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
    match cfg.landing:
        case LandingRoute.DIRECT:
            yield WriteLanding(
                root=project_root,
                commit=lambda paths, message: committer(cfg.project_root, paths, message),
                roll_back=lambda paths: unlanded.roll_back(
                    project_root, paths, project_id=cfg.project_id, label=label,
                ),
                gate=functools.partial(
                    landing_gate.run_gate, project_root, cfg.census.landing_gate,
                ),
            )
        case LandingRoute.MERGE_QUEUE:
            with _queue_landing(cfg, project_root, label=label) as landing:
                yield landing


def _merge_gate_verifies() -> landing_gate.GateVerdict:
    return landing_gate.GateVerdict(landing_gate.GateStatus.MERGE_QUEUE)


@contextlib.contextmanager
def _queue_landing(
    cfg: LegibilityConfig, project_root: Path, *, label: str,
) -> Iterator[WriteLanding | LandingSkipped]:
    in_flight = queue_landing.in_flight(project_root, cfg.project_id, port=cfg.escalation_port)
    if in_flight:
        yield LandingSkipped(
            SkipCause.IN_FLIGHT,
            f'an earlier legibility landing of {cfg.project_id} may still land: '
            f'{", ".join(in_flight)}',
        )
        return
    with contextlib.ExitStack() as stack:
        try:
            tree = stack.enter_context(queue_landing.open_generation_tree(project_root))
        except queue_landing.GenerationTreeUnavailable as exc:
            unavailable = exc.reason
        else:
            unavailable = None
        # Yielded outside the except block, so a raise in the run's body is
        # not chained onto the worktree failure.
        if unavailable is not None:
            yield LandingSkipped(
                SkipCause.NO_GENERATION_TREE,
                f'could not prepare a generation worktree: {unavailable}',
            )
            return
        yield WriteLanding(
            root=tree.root,
            commit=lambda paths, message: queue_landing.land(
                project_root, tree, paths, message,
                project_id=cfg.project_id, port=cfg.escalation_port,
            ),
            roll_back=lambda paths: queue_landing.roll_back(
                tree, paths, project_id=cfg.project_id, label=label,
            ),
            gate=_merge_gate_verifies,
        )
