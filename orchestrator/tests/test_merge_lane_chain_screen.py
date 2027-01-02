"""The chain-tip merge screen's site logic, through ``orchestrator.merge_lane.chain_screen``.

plans/merge-pre-verify-screen-prd.md decision 7 ("Chain links") and C7: a red
chain tip is bisected, within 1 + ceil(log2 links) screens, to the first link
whose cumulative prefix fails, and the chain is cut before it. The search runs
on scripted verdicts; applying a decision runs on a chain built in real git, in
a lane acquired as the build acquires it.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import math
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

import pytest
import pytest_asyncio
from _git_fixtures import _git, seed_repo
from _merge_lane_fakes import lane_scene_config
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT, git_env_with_ceiling
from _screen_fixtures import git_ops as git_ops
from _screen_fixtures import head, lane_git_config

from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.chain_screen import (
    KEEP_CHAIN,
    ChainScreenDecision,
    PrefixVerdict,
    TruncateChain,
    screened_chain,
    search_chain,
)
from orchestrator.merge_lane.liveness import acquire_chain_build_lane
from orchestrator.merge_lane.pipeline_items import ChainResult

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


# ---------------------------------------------------------------------------
# screened_chain: applying the decision to a built chain

ABSENT_SHA = '0123456789' * 4


@dataclass(frozen=True)
class PortCall:
    task_id: str
    base_sha: str
    links: tuple[tuple[str, str], ...]


@dataclass
class ScriptedPort:
    """A ChainScreenPort that records each call and answers *answer*, or raises it."""

    answer: ChainScreenDecision | BaseException
    calls: list[PortCall] = field(default_factory=list)

    async def screen_chain(
        self, *, task_id: str, base_sha: str, links: tuple[tuple[str, str], ...],
        config: OrchestratorConfig,
    ) -> ChainScreenDecision:
        self.calls.append(PortCall(task_id, base_sha, links))
        if isinstance(self.answer, BaseException):
            raise self.answer
        return self.answer


@dataclass(frozen=True)
class BuiltScene:
    """A five-link chain built in its own lane on *base*."""

    git_ops: GitOps
    config: OrchestratorConfig
    base: str
    chain: ChainResult

    @property
    def lane(self) -> Path:
        assert self.chain.lane is not None
        return self.chain.lane

    def lane_is_registered(self) -> bool:
        repo = self.git_ops.project_root
        listing = subprocess.run(
            ['git', 'worktree', 'list', '--porcelain'], cwd=repo, env=git_env_with_ceiling(repo),
            check=True, capture_output=True, text=True,
        ).stdout
        return f'worktree {self.lane}' in listing.splitlines()

    async def screened(self, port: ScriptedPort | None, chain: ChainResult | None) -> ChainResult | None:
        return await screened_chain(
            port, self.git_ops, task_id='head', base_sha=self.base, chain=chain, config=self.config,
        )


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest_asyncio.fixture
async def built(repo: Path, git_ops: GitOps) -> BuiltScene:
    config = lane_scene_config(repo, lane_git_config())
    base = head(repo)
    lane, warm = await acquire_chain_build_lane(git_ops, config, base, verify_is_local=False)
    assert lane is not None
    links = []
    for i in range(1, 6):
        (lane / f'l{i}.txt').write_text(f'{i}\n')
        _git(lane, 'add', f'l{i}.txt')
        _git(lane, 'commit', '-q', '-m', f'link {i}')
        links.append((f'l{i}', head(lane)))
    return BuiltScene(git_ops, config, base, ChainResult(
        links=links, tip=links[-1][1], lane=lane, lane_warm=warm, build_ms=7,
        link_request_ids=tuple(f'r{i}' for i in range(1, 6)),
        link_tips=tuple(f't{i}' for i in range(1, 6)),
    ))


def _cut_to_two(chain: ChainResult) -> ChainResult:
    return dataclasses.replace(
        chain, links=chain.links[:2], tip=chain.links[1][1],
        truncated_at='l3', truncated_reason='screen_failed',
        link_request_ids=('r1', 'r2'), link_tips=('t1', 't2'),
    )


def _warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records
        if r.name == 'orchestrator.merge_lane' and r.levelno >= logging.WARNING
    ]


@pytest.mark.asyncio
async def test_a_truncation_resets_the_lane_to_the_last_kept_link(
    built: BuiltScene, caplog: pytest.LogCaptureFixture,
) -> None:
    port = ScriptedPort(TruncateChain(keep=2, check_ids=('clean',)))

    result = await built.screened(port, built.chain)

    assert result == _cut_to_two(built.chain)
    assert head(built.lane) == built.chain.links[1][1]
    assert not (built.lane / 'l3.txt').exists()
    assert port.calls == [PortCall('head', built.base, tuple(built.chain.links))]
    assert _warnings(caplog) == [], 'a screen truncation is benign'


@pytest.mark.asyncio
async def test_a_screen_truncation_replaces_a_later_build_truncation(built: BuiltScene) -> None:
    conflicted = dataclasses.replace(built.chain, truncated_reason='conflict', truncated_at='l6')
    port = ScriptedPort(TruncateChain(keep=2, check_ids=('clean',)))

    assert await built.screened(port, conflicted) == _cut_to_two(built.chain)


@pytest.mark.asyncio
async def test_a_kept_chain_is_returned_as_built(built: BuiltScene) -> None:
    assert await built.screened(ScriptedPort(KEEP_CHAIN), built.chain) is built.chain
    assert head(built.lane) == built.chain.tip


@pytest.mark.asyncio
async def test_keeping_no_link_releases_the_lane_for_the_adjacent_verify(built: BuiltScene) -> None:
    port = ScriptedPort(TruncateChain(keep=0, check_ids=('clean',)))

    assert await built.screened(port, built.chain) is None
    assert not built.lane_is_registered()


@pytest.mark.asyncio
async def test_no_port_or_no_chain_passes_through(built: BuiltScene) -> None:
    port = ScriptedPort(TruncateChain(keep=0, check_ids=('clean',)))

    assert await built.screened(None, built.chain) is built.chain
    assert await built.screened(port, None) is None
    assert port.calls == []


@pytest.mark.asyncio
async def test_a_raising_port_keeps_the_chain_loudly(
    built: BuiltScene, caplog: pytest.LogCaptureFixture,
) -> None:
    result = await built.screened(ScriptedPort(RuntimeError('screen exploded')), built.chain)

    assert result is built.chain
    assert head(built.lane) == built.chain.tip
    [warning] = _warnings(caplog)
    assert warning.exc_info is not None


@pytest.mark.asyncio
async def test_a_cancelled_screen_releases_the_lane_and_stays_cancelled(built: BuiltScene) -> None:
    with pytest.raises(asyncio.CancelledError):
        await built.screened(ScriptedPort(asyncio.CancelledError()), built.chain)
    assert not built.lane_is_registered()


@pytest.mark.asyncio
async def test_a_lane_that_cannot_be_reset_is_released_not_verified(
    built: BuiltScene, caplog: pytest.LogCaptureFixture,
) -> None:
    links = list(built.chain.links)
    links[1] = ('l2', ABSENT_SHA)
    port = ScriptedPort(TruncateChain(keep=2, check_ids=('clean',)))

    assert await built.screened(port, dataclasses.replace(built.chain, links=links)) is None
    assert not built.lane_is_registered()
    assert any(ABSENT_SHA in record.getMessage() for record in _warnings(caplog))


@pytest.mark.asyncio
async def test_a_vanished_lane_falls_back_to_the_adjacent_verify(
    built: BuiltScene, caplog: pytest.LogCaptureFixture,
) -> None:
    shutil.rmtree(built.lane)
    port = ScriptedPort(TruncateChain(keep=2, check_ids=('clean',)))

    assert await built.screened(port, built.chain) is None
    assert any(built.chain.links[1][1] in record.getMessage() for record in _warnings(caplog))
