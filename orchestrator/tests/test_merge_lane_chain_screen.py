"""The chain-tip merge screen's site logic, through ``orchestrator.merge_lane.chain_screen``.

plans/merge-pre-verify-screen-prd.md decision 7 ("Chain links") and C7: a red
chain tip is bisected, within 1 + ceil(log2 links) screens, to the first link
whose cumulative prefix fails, and the chain is cut before it.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import pytest
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT

from orchestrator.merge_lane.chain_screen import (
    KEEP_CHAIN,
    PrefixVerdict,
    TruncateChain,
    search_chain,
)

pytestmark = [pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT), pytest.mark.medium]

CLEAN = frozenset({'clean'})


def _links(count: int) -> tuple[tuple[str, str], ...]:
    return tuple((f'l{i}', f's{i}') for i in range(1, count + 1))


@dataclass
class ScriptedPrefixes:
    """A PrefixScreen over ``_links``: each check fails from its culprit link on."""

    culprits: dict[str, int] = field(default_factory=dict)
    errors: frozenset[str] = frozenset()
    calls: list[tuple[str, frozenset[str] | None]] = field(default_factory=list)

    async def __call__(self, sha: str, only: frozenset[str] | None) -> PrefixVerdict:
        self.calls.append((sha, only))
        if sha in self.errors:
            return PrefixVerdict('error', causes=('boom',))
        position = int(sha.removeprefix('s'))
        found = frozenset(
            check for check, culprit in self.culprits.items()
            if position >= culprit and (only is None or check in only)
        )
        return PrefixVerdict('finding', check_ids=found) if found else PrefixVerdict('pass')


# ---------------------------------------------------------------------------
# search_chain: the bounded culprit search


@pytest.mark.asyncio
async def test_a_clean_tip_keeps_the_chain_after_one_screen() -> None:
    screen = ScriptedPrefixes()

    search = await search_chain(_links(5), screen)

    assert (search.status, search.decision, search.screens) == ('pass', KEEP_CHAIN, 1)
    assert screen.calls == [('s5', None)]


@pytest.mark.asyncio
async def test_an_erroring_tip_keeps_the_chain() -> None:
    screen = ScriptedPrefixes(errors=frozenset({'s5'}))

    search = await search_chain(_links(5), screen)

    assert (search.status, search.decision, search.screens) == ('error', KEEP_CHAIN, 1)
    assert search.causes == ('boom',)


@pytest.mark.asyncio
async def test_a_five_link_chain_is_cut_before_its_defective_third_link() -> None:
    screen = ScriptedPrefixes({'clean': 3})

    search = await search_chain(_links(5), screen)

    assert search.status == 'truncate'
    assert search.decision == TruncateChain(keep=2, check_ids=('clean',))
    assert search.screens == 3
    assert screen.calls == [('s5', None), ('s2', CLEAN), ('s3', CLEAN)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('count', 'culprit'), [(n, k) for n in range(1, 7) for k in range(1, n + 1)],
)
async def test_every_culprit_is_found_within_the_screen_bound(count: int, culprit: int) -> None:
    screen = ScriptedPrefixes({'clean': culprit})

    search = await search_chain(_links(count), screen)

    assert search.decision == TruncateChain(keep=culprit - 1, check_ids=('clean',))
    assert search.screens == len(screen.calls) <= 1 + math.ceil(math.log2(count))


@pytest.mark.asyncio
async def test_an_erroring_prefix_keeps_the_chain() -> None:
    screen = ScriptedPrefixes({'clean': 3}, errors=frozenset({'s3'}))

    search = await search_chain(_links(5), screen)

    assert (search.status, search.decision, search.screens) == ('error', KEEP_CHAIN, 3)
    assert search.causes == ('boom',)


@pytest.mark.asyncio
async def test_the_first_link_red_on_any_tip_finding_is_the_culprit() -> None:
    screen = ScriptedPrefixes({'clean': 4, 'other': 2})

    search = await search_chain(_links(5), screen)

    assert search.decision == TruncateChain(keep=1, check_ids=('clean', 'other'))
    assert {only for _, only in screen.calls[1:]} == {frozenset({'clean', 'other'})}


@pytest.mark.asyncio
async def test_a_check_the_tip_did_not_find_is_never_screened_again() -> None:
    async def healed_by_the_tip(sha: str, only: frozenset[str] | None) -> PrefixVerdict:
        red = {'s1': {'healed'}, 's2': {'healed'}, 's3': {'healed', 'clean'}, 's4': {'clean'}, 's5': {'clean'}}
        found = frozenset(red[sha] if only is None else red[sha] & only)
        return PrefixVerdict('finding', check_ids=found) if found else PrefixVerdict('pass')

    search = await search_chain(_links(5), healed_by_the_tip)

    assert search.decision == TruncateChain(keep=2, check_ids=('clean',))


def test_a_truncation_cannot_keep_a_negative_count() -> None:
    with pytest.raises(ValueError, match='-1'):
        TruncateChain(keep=-1, check_ids=('clean',))
