"""Which in-flight entries a passing verify's tested tree provably contains (task 10995).

Containment is commit identity on ``InflightEntry.tree``
(plans/merge-pool-batches-prd.md §6.1 tree): an entry ahead is contained when
the tree holds its successor base as a built-on member's merge commit.
"""

from __future__ import annotations

import enum
from collections.abc import Sequence

from orchestrator.merge_lane.pipeline_items import InflightEntry, InflightVerifyResult
from orchestrator.merge_lane.remerge_base import entry_successor_base
from orchestrator.merge_lane.suspension import resolved_with_shutdown
from orchestrator.merge_lane.tested_tree import TestedTree
from orchestrator.merge_lane.types import MergeOutcome

__all__ = [
    'LANDED_STATUSES',
    'built_on_commits',
    'contained_entries',
    'entries_to_adopt',
    'run_rests_on_main',
    'settled_without_landing',
]


def _built_on_stack(tree: TestedTree) -> tuple[str, ...]:
    """The built-on members' merge commits, in land order."""
    return tuple(member.merge_commit for member in tree.members if not member.own)


def built_on_commits(tree: TestedTree) -> frozenset[str]:
    """The merge commits of *tree*'s built-on members: what it holds of the entries it was built on."""
    return frozenset(_built_on_stack(tree))


def run_rests_on_main(tree: TestedTree, run: Sequence[InflightEntry], main_sha: str) -> bool:
    """Whether main sits on *tree*'s stack at or above the base *run*'s oldest entry was merged onto, so no built-on member below the run left the lane without landing (task 12922)."""
    main = main_sha.strip()
    if not run or not main or tree.root_commit is None:
        return False
    stack = (tree.root_commit, *_built_on_stack(tree))
    base = run[0].item.base_sha.strip()
    if main not in stack or base not in stack:
        return False
    return stack.index(main) >= stack.index(base)


def contained_entries(
    tree: TestedTree, ahead: Sequence[InflightEntry],
) -> tuple[InflightEntry, ...]:
    """The newest run of *ahead* (oldest first) whose successor bases *tree* holds.

    Walked newest to oldest: a passthrough is skipped, and the first entry
    the tree does not hold ends the run.
    """
    held = built_on_commits(tree)
    run: list[InflightEntry] = []
    for entry in reversed(ahead):
        base = entry_successor_base(entry)
        if base is None:
            continue
        if base not in held:
            break
        run.append(entry)
    return tuple(reversed(run))


class _Claim(enum.Enum):
    ADOPT = 'adopt'
    KEEP = 'keep'
    REFUSE = 'refuse'


#: The outcome statuses of a request that landed.
LANDED_STATUSES = frozenset({'done', 'already_merged'})


def settled_without_landing(entry: InflightEntry) -> MergeOutcome | None:
    """The outcome that settled *entry*'s request without landing it, else None.

    A request stop() answered with the shutdown outcome is suspended, not
    settled, so it may still land."""
    future = entry.item.request.result
    if not future.done() or future.cancelled() or future.exception() is not None:
        return None
    if resolved_with_shutdown(future) or future.result().status in LANDED_STATUSES:
        return None
    return future.result()


def _delivered(entry: InflightEntry) -> _Claim | None:
    """KEEP a delivered landing, REFUSE any other delivery, None while undelivered.

    Read off the request alone: a terminal verify path resolves the request
    before its task finishes unwinding."""
    future = entry.item.request.result
    if not future.done():
        return None
    if future.cancelled() or future.exception() is not None:
        return _Claim.REFUSE
    return _Claim.KEEP if future.result().status in LANDED_STATUSES else _Claim.REFUSE


def _claim(entry: InflightEntry) -> _Claim:
    """ADOPT an undecided or undelivered-red entry; KEEP one already decided
    on its own pass, a vouch or a landing; REFUSE one whose finalize will fail."""
    task = entry.verify_task
    if entry.vacated:
        return _Claim.REFUSE
    if entry.lands_on_vouch or task is None:
        return _Claim.KEEP
    delivered = _delivered(entry)
    if delivered is not None:
        return delivered
    if not task.done():
        return _Claim.ADOPT
    if task.cancelled() or task.exception() is not None:
        return _Claim.REFUSE
    result = task.result()
    if not isinstance(result, InflightVerifyResult) or result.status is not None:
        return _Claim.REFUSE
    return _Claim.KEEP if result.outcome is None else _Claim.ADOPT


def entries_to_adopt(contained: Sequence[InflightEntry]) -> tuple[InflightEntry, ...]:
    """The entries of *contained* a green verify lands on its verdict, in order;
    none at all when any of them is vacated, delivered or its verify broke."""
    claims = [(entry, _claim(entry)) for entry in contained]
    if any(claim is _Claim.REFUSE for _, claim in claims):
        return ()
    return tuple(entry for entry, claim in claims if claim is _Claim.ADOPT)
