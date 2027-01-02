"""The chain-tip merge screen's site logic: where a built deep chain is cut.

plans/merge-pre-verify-screen-prd.md decision 7 ("Chain links") and C7: the
chain tip is screened before its verify, and a red tip is bisected to the first
link whose cumulative prefix fails. The chain is cut before that link, which
gets no outcome here: its own per-item screen judges it later. How a prefix is
screened is the port's business (``merge_lane/screen.py::MergeScreen``); this
module imports nothing from ``screen`` or ``worker``.
"""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal, Protocol

from orchestrator.git_run import run_in_worktree_triple
from orchestrator.merge_lane.liveness import release_chain_build_lane
from orchestrator.merge_lane.pipeline_items import ChainResult
from orchestrator.teardown import complete_despite_cancellation

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig
    from orchestrator.git_ops import GitOps

logger = logging.getLogger('orchestrator.merge_lane')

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


async def screened_chain(
    port: ChainScreenPort | None, git_ops: GitOps, *, task_id: str, base_sha: str,
    chain: ChainResult | None, config: OrchestratorConfig,
) -> ChainResult | None:
    """The part of the built *chain* the dispatch of *task_id* should verify.

    None is the adjacent verify, with *chain*'s lane released; any other result
    still holds it. A fault in *port* keeps the chain as built (PRD decision 8);
    a cancellation releases the lane and propagates.
    """
    if port is None or chain is None:
        return chain
    try:
        decision = await _decision_or_keep(port, task_id, base_sha, chain, config)
        if isinstance(decision, KeepChain):
            return chain
        kept = await _truncated(chain, decision, task_id)
    except BaseException:
        await _release_lane(git_ops, chain)
        raise
    if kept is None:
        await _release_lane(git_ops, chain)
    return kept


async def _decision_or_keep(
    port: ChainScreenPort, task_id: str, base_sha: str, chain: ChainResult, config: OrchestratorConfig,
) -> ChainScreenDecision:
    try:
        return await port.screen_chain(
            task_id=task_id, base_sha=base_sha, links=tuple(chain.links), config=config,
        )
    except Exception:
        logger.warning(
            'chain screen for task %s at tip %s raised; the chain is verified as built',
            task_id, chain.tip, exc_info=True,
        )
        return KEEP_CHAIN


async def _truncated(chain: ChainResult, cut: TruncateChain, task_id: str) -> ChainResult | None:
    """*chain* cut to its first ``cut.keep`` links, its lane reset to the last of them.

    None when no link is kept or the lane cannot be reset.
    """
    keep = cut.keep
    dropped = chain.links[keep][0]
    logger.info(
        'chain screen for task %s keeps %d of %d links, cut before %s (%s)',
        task_id, keep, len(chain.links), dropped, ', '.join(cut.check_ids),
    )
    if keep == 0:
        return None
    tip = chain.links[keep - 1][1]
    assert chain.lane is not None, 'a chain with links holds its lane'
    if not await _reset_lane(chain.lane, tip):
        return None
    return dataclasses.replace(
        chain, links=chain.links[:keep], tip=tip,
        truncated_at=dropped, truncated_reason='screen_failed',
        link_request_ids=chain.link_request_ids[:keep], link_tips=chain.link_tips[:keep],
    )


async def _reset_lane(lane: Path, sha: str) -> bool:
    try:
        rc, _, error = await run_in_worktree_triple(['git', 'reset', '--hard', sha], lane)
    except Exception as exc:
        rc, error = -1, f'{type(exc).__name__}: {exc}'
    if rc != 0:
        logger.warning(
            'chain screen could not reset lane %s to %s; the dispatch takes the adjacent verify: %s',
            lane.name, sha, error.strip(),
        )
    return rc == 0


async def _release_lane(git_ops: GitOps, chain: ChainResult) -> None:
    await complete_despite_cancellation(
        release_chain_build_lane(git_ops, chain.lane, warm=chain.lane_warm),
    )
