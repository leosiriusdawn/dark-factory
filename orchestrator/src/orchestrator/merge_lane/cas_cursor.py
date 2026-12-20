"""One landing's position in its CAS loop, and the one retry budget it spends.

The train and single-branch CAS loops both carry a :class:`CasCursor` from
the verified merge commit to the commit that lands.  Every lost CAS and
every rebase spends one retry from the same budget, and the re-verify gate
of a rebased tip always measures main's delta from the base the candidate
was verified on (:meth:`CasCursor.span_to`), never from the main the last
advance was handed (task 6232).

This module is the bottom stratum of the merge lane's CAS core: it imports
nothing from the lane.  The drivers that emit rows over it live in
``merge_lane/cas_loop.py``.
"""
from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from orchestrator.git_ops import AdvanceOutcome


class RebasedTip(NamedTuple):
    """The SHA fields of a ``'rebased_pending_reverify'`` advance, narrowed to ``str``."""

    rebased_sha: str
    rebased_from: str
    """The ``expected_main`` that advance was handed, not necessarily the
    base the tree was verified on (see :meth:`CasCursor.span_to`)."""
    rebased_onto: str


def rebased_tip(adv: AdvanceOutcome, task_id: str) -> RebasedTip:
    """Narrow the SHA fields ``advance_main`` always sets on a rebased_pending_reverify."""
    if adv.advanced_sha is None or adv.rebased_from is None or adv.rebased_onto is None:
        raise AssertionError(
            f'advance_main returned rebased_pending_reverify '
            f'without SHA fields (task {task_id})'
        )
    return RebasedTip(adv.advanced_sha, adv.rebased_from, adv.rebased_onto)


@dataclasses.dataclass(frozen=True)
class GateSpan:
    """The four SHAs the re-verify gate of a rebased tip judges."""

    verified_merge_sha: str
    """The merge commit whose tree was verified."""
    rebased_from: str
    """The main that verification is anchored on: main's delta starts here."""
    rebased_onto: str
    """The main the tip was rebased onto: main's delta ends here."""
    merge_sha: str
    """The rebased tip the gate clears or re-verifies."""


@dataclasses.dataclass(frozen=True)
class CasCursor:
    """Where one landing stands in its CAS loop."""

    sha: str
    """The candidate commit the next advance tries to land."""
    verified_base: str
    """The main the candidate's tree was verified on.  It moves only when a
    re-verify gate clears a rebased tip."""
    expected_main: str
    """The main the next advance's CAS expects."""
    spent: int = 0
    """Retries spent so far, by lost CASes and rebases together."""

    def __post_init__(self) -> None:
        if self.spent < 0:
            raise ValueError(f'a CAS cursor cannot have spent {self.spent} retries')

    @classmethod
    def start(cls, sha: str, *, verified_on: str, spent: int = 0) -> CasCursor:
        """A cursor for *sha*, verified on *verified_on*, which the first advance expects."""
        return cls(sha=sha, verified_base=verified_on, expected_main=verified_on, spent=spent)

    def spend(self, budget: int) -> CasCursor | CasExhausted:
        """Spend one retry, or report the budget exhausted on this attempt."""
        if self.spent >= budget:
            return CasExhausted(self)
        return dataclasses.replace(self, spent=self.spent + 1)

    def lost_to(self, main_sha: str) -> CasCursor:
        """The same candidate, after a lost CAS, expecting the re-read *main_sha*."""
        return dataclasses.replace(self, expected_main=main_sha)

    def span_to(self, tip: RebasedTip) -> GateSpan:
        """The gate span for *tip*, anchored at the verified base, not *tip*'s echo."""
        return GateSpan(
            verified_merge_sha=self.sha,
            rebased_from=self.verified_base,
            rebased_onto=tip.rebased_onto,
            merge_sha=tip.rebased_sha,
        )

    def cleared_onto(self, tip: RebasedTip) -> CasCursor:
        """The cursor after a gate cleared *tip*: it is now the verified candidate."""
        return dataclasses.replace(
            self,
            sha=tip.rebased_sha,
            verified_base=tip.rebased_onto,
            expected_main=tip.rebased_onto,
        )


@dataclasses.dataclass(frozen=True)
class CasExhausted:
    """A landing whose next CAS attempt is over the retry budget."""

    cursor: CasCursor
    """The cursor as it stood when the budget ran out."""

    @property
    def attempt(self) -> int:
        """The attempt the budget refused."""
        return self.cursor.spent + 1
