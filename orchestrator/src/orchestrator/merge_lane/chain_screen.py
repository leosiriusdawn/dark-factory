"""The chain-tip merge screen's site logic: where a built deep chain is cut.

plans/merge-pre-verify-screen-prd.md decision 7 ("Chain links") and C7: the
chain tip is screened before its verify, and a red tip is bisected to the first
link whose cumulative prefix fails. The chain is cut before that link, which
gets no outcome here: its own per-item screen judges it later. How a prefix is
screened is the port's business (``merge_lane/screen.py::MergeScreen``); this
module imports nothing from ``screen`` or ``worker``.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, Protocol

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

PrefixStatus = Literal['pass', 'finding', 'error']


@dataclass(frozen=True)
class PrefixVerdict:
    """One screen of one cumulative prefix; ``check_ids`` names a ``finding``'s red checks."""

    status: PrefixStatus
    check_ids: frozenset[str] = frozenset()
    causes: tuple[str, ...] = ()


#: Screens the tree at a link's sha, restricted to the named checks (``None``: every check).
PrefixScreen = Callable[[str, frozenset[str] | None], Awaitable[PrefixVerdict]]


@dataclass(frozen=True)
class KeepChain:
    """Verify the chain as built."""


@dataclass(frozen=True)
class TruncateChain:
    """Verify only the first ``keep`` links; ``check_ids`` are the checks the tip failed."""

    keep: int
    check_ids: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.keep < 0:
            raise ValueError(f'a truncation keeps zero or more links, not {self.keep}')


ChainScreenDecision = KeepChain | TruncateChain

KEEP_CHAIN = KeepChain()


@dataclass(frozen=True)
class ChainSearch:
    """What :func:`search_chain` concluded, and how many screens it took."""

    status: Literal['pass', 'truncate', 'error']
    screens: int
    decision: ChainScreenDecision
    causes: tuple[str, ...] = ()


async def search_chain(links: Sequence[tuple[str, str]], screen: PrefixScreen) -> ChainSearch:
    """Screen the tip of *links* ``(task_id, sha)`` and, when red, find where to cut.

    At most ``1 + ceil(log2(len(links)))`` screens. The chain base is assumed
    clean, never screened: were it red, every prefix fails and the cut keeps
    nothing. An error on any screen keeps the whole chain, because a cut from
    incomplete evidence could drop clean links or keep the culprit.
    """
    tip = await screen(links[-1][1], None)
    if tip.status == 'error':
        return ChainSearch('error', 1, KEEP_CHAIN, tip.causes)
    if tip.status == 'pass':
        return ChainSearch('pass', 1, KEEP_CHAIN)
    screens = 1
    clean, red = 0, len(links)
    while red - clean > 1:
        middle = (clean + red) // 2
        prefix = await screen(links[middle - 1][1], tip.check_ids)
        screens += 1
        if prefix.status == 'error':
            return ChainSearch('error', screens, KEEP_CHAIN, prefix.causes)
        if prefix.status == 'finding':
            red = middle
        else:
            clean = middle
    return ChainSearch('truncate', screens, TruncateChain(clean, tuple(sorted(tip.check_ids))))


class ChainScreenPort(Protocol):
    async def screen_chain(
        self, *, task_id: str, base_sha: str, links: tuple[tuple[str, str], ...],
        config: OrchestratorConfig,
    ) -> ChainScreenDecision: ...
