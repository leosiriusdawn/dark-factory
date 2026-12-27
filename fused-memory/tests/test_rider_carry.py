"""The observe arm of ``apply_rider_verdicts``: the one writer of ``metadata.rider_ledger`` (plans/followup-riders-prd.md §4.4).

Driven over a real ``SqliteTaskBackend`` and ``TaskInterceptor`` (``_pack_sweep_fixtures.sweep_world``),
through the interceptor method and through the MCP verb.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _pack_sweep_fixtures import SweepWorld, item_record, sweep_world
from shared.rider_ledger import (
    OfferedRider,
    RiderApplied,
    RiderApplyResult,
    RiderDecline,
    RiderMode,
    RiderOutcome,
    RiderSkip,
    RiderVerdictKind,
)
from shared.task_metadata import parse_metadata
from shared.task_metadata_wire import coerce_task_metadata

from fused_memory.middleware.rider_carry import RiderModeNotDelivered
from fused_memory.server.tools import create_mcp_server

HOST = 4242


def _accept(rider_id: int, rank: int = 1) -> OfferedRider:
    return OfferedRider(rider_id=rider_id, rank=rank, verdict=RiderVerdictKind.ACCEPT)


def _decline(rider_id: int, rank: int = 1, reason: RiderDecline = RiderDecline.DIFFERENT_INTENT) -> OfferedRider:
    return OfferedRider(rider_id=rider_id, rank=rank, verdict=RiderVerdictKind.DECLINE, reason=reason)


@pytest.fixture(autouse=True)
def passthrough_main_checkout(monkeypatch: pytest.MonkeyPatch) -> None:
    """The world's project root is not a git checkout; resolve it to itself, as test_tools_claimant.py does."""
    monkeypatch.setattr('fused_memory.server.tools.resolve_main_checkout', lambda p: str(p))


async def _metadata(world: SweepWorld, task_id: int) -> dict[str, Any]:
    metadata = coerce_task_metadata((await world.row(task_id)).get('metadata'))
    assert metadata is not None
    return metadata


async def _seed_riders(world: SweepWorld, *metadata: dict[str, Any]) -> list[int]:
    ids = []
    for index, extra in enumerate(metadata):
        files = (f'pr/rider_{index}.py',)
        ids.append(await world.seed(
            f'Rider {index}', parent=501, files=files,
            metadata={'followup_items': [item_record(f'r{index}', parent=501, files=files)], **extra},
        ))
    await world.hold_all()
    return ids


async def _apply(world: SweepWorld, offers: list[OfferedRider], mode: RiderMode = RiderMode.OBSERVE) -> RiderApplyResult:
    return await world.interceptor.apply_rider_verdicts(world.root, host_id=HOST, offers=offers, mode=mode)


@pytest.mark.asyncio
async def test_each_offer_is_recorded_on_its_ledger(tmp_path: Path) -> None:
    async with sweep_world(tmp_path) as world:
        r1, r2 = await _seed_riders(world, {}, {})
        before = await _metadata(world, r1)

        result = await _apply(world, [OfferedRider(rider_id=r1, rank=1), OfferedRider(rider_id=r2, rank=2)])

        assert result == RiderApplyResult(
            host_id=HOST,
            outcomes=(
                RiderOutcome(rider_id=r1, applied=RiderApplied.OFFERED, reason=None),
                RiderOutcome(rider_id=r2, applied=RiderApplied.OFFERED, reason=None),
            ),
        )
        after = await _metadata(world, r1)
        ledger = after['rider_ledger']
        assert ledger['offers'] == 1
        assert ledger['last_host'] == HOST
        assert datetime.fromisoformat(ledger['last_offered_at']).utcoffset() is not None
        assert {key: value for key, value in after.items() if key != 'rider_ledger'} == before
        _, warnings = parse_metadata(after, direction='read')
        assert warnings == []
        assert (await _metadata(world, r2))['rider_ledger']['offers'] == 1


@pytest.mark.asyncio
async def test_a_second_offer_counts_on_and_keeps_the_declines(tmp_path: Path) -> None:
    async with sweep_world(tmp_path) as world:
        (r1,) = await _seed_riders(world, {'rider_ledger': {'declines': 3, 'last_decline_reason': 'too_large'}})

        await _apply(world, [OfferedRider(rider_id=r1, rank=1)])
        await _apply(world, [OfferedRider(rider_id=r1, rank=1)])

        ledger = (await _metadata(world, r1))['rider_ledger']
        assert ledger['offers'] == 2
        assert ledger['declines'] == 3
        assert ledger['last_decline_reason'] == 'too_large'


@pytest.mark.asyncio
async def test_an_unknown_rider_is_skipped_and_the_rest_are_written(tmp_path: Path) -> None:
    async with sweep_world(tmp_path) as world:
        (r1,) = await _seed_riders(world, {})

        result = await _apply(world, [OfferedRider(rider_id=999999, rank=1), OfferedRider(rider_id=r1, rank=2)])

        assert result.outcomes == (
            RiderOutcome(rider_id=999999, applied=RiderApplied.SKIPPED, reason=RiderSkip.NOT_FOUND),
            RiderOutcome(rider_id=r1, applied=RiderApplied.OFFERED, reason=None),
        )
        assert (await _metadata(world, r1))['rider_ledger']['offers'] == 1


@pytest.mark.asyncio
async def test_a_malformed_ledger_is_skipped_and_left_alone(tmp_path: Path) -> None:
    async with sweep_world(tmp_path) as world:
        (r1,) = await _seed_riders(world, {'rider_ledger': {'offers': 'many'}})
        before = await world.row(r1)

        result = await _apply(world, [OfferedRider(rider_id=r1, rank=1)])

        assert result.outcomes == (
            RiderOutcome(rider_id=r1, applied=RiderApplied.SKIPPED, reason=RiderSkip.LEDGER_MALFORMED),
        )
        assert await world.row(r1) == before


def _without_ledger(row: dict[str, Any]) -> dict[str, Any]:
    """*row* without its ``rider_ledger`` and the write time every write moves."""
    metadata = coerce_task_metadata(row.get('metadata')) or {}
    kept = {key: value for key, value in metadata.items() if key != 'rider_ledger'}
    return {**{key: value for key, value in row.items() if key != 'updatedAt'}, 'metadata': kept}


@pytest.mark.asyncio
async def test_a_shadow_verdict_counts_the_offer_and_nothing_else(tmp_path: Path) -> None:
    async with sweep_world(tmp_path) as world:
        host = await world.seed('Host', parent=9, files=('pr/host.py',), priority='high')
        r1, r2 = await _seed_riders(world, {'rider_ledger': {'declines': 3}}, {})
        before = {task_id: await world.row(task_id) for task_id in (host, r1, r2)}

        result = await world.interceptor.apply_rider_verdicts(
            world.root, host_id=host, mode=RiderMode.SHADOW,
            offers=[_accept(r1), _decline(r2, 2), _decline(999999, 3, RiderDecline.NO_VERDICT)],
        )

        assert result == RiderApplyResult(host_id=host, outcomes=(
            RiderOutcome(rider_id=r1, applied=RiderApplied.SHADOW),
            RiderOutcome(rider_id=r2, applied=RiderApplied.SHADOW),
            RiderOutcome(rider_id=999999, applied=RiderApplied.SKIPPED, reason=RiderSkip.NOT_FOUND),
        ))
        assert await world.row(host) == before[host]
        for rider, declines in ((r1, 3), (r2, 0)):
            after = await world.row(rider)
            assert _without_ledger(after) == _without_ledger(before[rider])
            ledger = (await _metadata(world, rider))['rider_ledger']
            assert (ledger['offers'], ledger['declines'], ledger['last_host']) == (1, declines, host)
            assert datetime.fromisoformat(ledger['last_offered_at']).utcoffset() is not None
            assert 'last_decline_reason' not in ledger


@pytest.mark.asyncio
async def test_an_undelivered_mode_is_refused_and_writes_nothing(tmp_path: Path) -> None:
    async with sweep_world(tmp_path) as world:
        (r1,) = await _seed_riders(world, {})
        before = await world.row_hash()

        with pytest.raises(RiderModeNotDelivered, match='8439'):
            await _apply(world, [OfferedRider(rider_id=r1, rank=1)], mode=RiderMode.OFFER)

        assert await world.row_hash() == before


@pytest.mark.asyncio
async def test_concurrent_applies_for_one_rider_both_count(tmp_path: Path) -> None:
    async with sweep_world(tmp_path) as world:
        (r1,) = await _seed_riders(world, {})

        await asyncio.gather(
            _apply(world, [OfferedRider(rider_id=r1, rank=1)]),
            _apply(world, [OfferedRider(rider_id=r1, rank=1)]),
        )

        assert (await _metadata(world, r1))['rider_ledger']['offers'] == 2


class TestMcpVerb:
    @pytest.mark.asyncio
    async def test_the_verb_answers_the_result_on_the_wire(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            (r1,) = await _seed_riders(world, {})
            server = create_mcp_server(AsyncMock(), task_interceptor=world.interceptor)

            reply = await server._tool_manager.call_tool('apply_rider_verdicts', {
                'project_root': world.root,
                'host_id': HOST,
                'offers': [{'rider_id': r1, 'rank': 1}],
                'mode': 'observe',
            })

            assert reply == {
                'host_id': HOST,
                'outcomes': [{'rider_id': r1, 'applied': 'offered', 'reason': None, 'merged_keys': []}],
                'host': None,
            }
            assert (await _metadata(world, r1))['rider_ledger']['offers'] == 1

    @pytest.mark.asyncio
    async def test_offers_may_arrive_as_a_json_string(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            (r1,) = await _seed_riders(world, {})
            server = create_mcp_server(AsyncMock(), task_interceptor=world.interceptor)

            reply = await server._tool_manager.call_tool('apply_rider_verdicts', {
                'project_root': world.root,
                'host_id': HOST,
                'offers': json.dumps([{'rider_id': r1, 'rank': 1}]),
            })

            assert [outcome['applied'] for outcome in reply['outcomes']] == ['offered']

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'offers',
        [[{'rider_id': 7, 'rank': 0}], [{'rank': 1}], 'not json', {'rider_id': 7, 'rank': 1}],
        ids=['rank-zero', 'no-id', 'bad-json', 'not-a-list'],
    )
    async def test_a_malformed_offers_payload_is_an_error_reply(self, tmp_path: Path, offers: object) -> None:
        async with sweep_world(tmp_path) as world:
            server = create_mcp_server(AsyncMock(), task_interceptor=world.interceptor)
            before = await world.row_hash()

            reply = await server._tool_manager.call_tool('apply_rider_verdicts', {
                'project_root': world.root, 'host_id': HOST, 'offers': offers,
            })

            assert set(reply) >= {'error', 'error_type'}
            assert await world.row_hash() == before

    @pytest.mark.asyncio
    async def test_an_undelivered_mode_is_an_error_reply(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            (r1,) = await _seed_riders(world, {})
            server = create_mcp_server(AsyncMock(), task_interceptor=world.interceptor)

            reply = await server._tool_manager.call_tool('apply_rider_verdicts', {
                'project_root': world.root, 'host_id': HOST,
                'offers': [{'rider_id': r1, 'rank': 1}], 'mode': 'offer',
            })

            assert reply['error_type'] == 'RiderModeNotDelivered'
            assert '8439' in reply['error']
