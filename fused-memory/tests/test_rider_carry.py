"""``apply_rider_verdicts`` in its three modes: the one writer of ``metadata.rider_ledger`` and ``rider_of`` (plans/followup-riders-prd.md §4.4).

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
from shared.followup_items import MAX_FOLLOWUP_ITEMS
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
from shared.task_fields import dependency_ids
from shared.task_metadata import parse_metadata
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_text_fingerprint import task_text_fingerprint
from shared.task_transitions import ActorClass

from fused_memory.backends.task_backend_errors import TaskNotFoundError
from fused_memory.middleware.followup_hold import held_by, promote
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
        assert set(ledger) == {'offers', 'declines', 'last_host', 'last_offered_at'}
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
                'outcomes': [{'rider_id': r1, 'applied': 'offered', 'reason': None}],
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
    async def test_the_verb_carries_the_verdicts_in_and_the_carry_out(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            r1, r2 = await _seed_riders(world, {}, {})
            server = create_mcp_server(AsyncMock(), task_interceptor=world.interceptor)

            reply = await server._tool_manager.call_tool('apply_rider_verdicts', {
                'project_root': world.root,
                'host_id': host,
                'offers': [
                    {'rider_id': r1, 'rank': 1, 'verdict': 'accept'},
                    {'rider_id': r2, 'rank': 2, 'verdict': 'decline', 'reason': 'too_large'},
                ],
                'mode': 'offer',
            })

            assert reply['outcomes'] == [
                {'rider_id': r1, 'applied': 'carried', 'reason': None, 'merged_keys': ['r0']},
                {'rider_id': r2, 'applied': 'declined', 'reason': None},
            ]
            stored = await world.row(host)
            assert reply['host'] == {
                'text_fp_before': task_text_fingerprint('Host body', 'Host details'),
                'text_fp_after': task_text_fingerprint(stored['description'], stored['details']),
                'details': stored['details'],
                'followup_items': (await _metadata(world, host))['followup_items'],
            }

    @pytest.mark.asyncio
    async def test_an_unanswered_offer_in_offer_mode_is_an_error_reply(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {})
            server = create_mcp_server(AsyncMock(), task_interceptor=world.interceptor)

            reply = await server._tool_manager.call_tool('apply_rider_verdicts', {
                'project_root': world.root, 'host_id': host,
                'offers': [{'rider_id': r1, 'rank': 1}], 'mode': 'offer',
            })

            assert reply['error_type'] == 'ValueError'
            assert str(r1) in reply['error']


def _without_write_time(row: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in row.items() if key != 'updatedAt'}


async def _seed_host(world: SweepWorld, *, metadata: dict[str, Any] | None = None) -> int:
    return await world.seed(
        'Host', parent=9, files=('pr/host.py',), description='Host body', details='Host details',
        priority='high', metadata=metadata,
    )


async def _offer(world: SweepWorld, host: int, offers: list[OfferedRider]) -> RiderApplyResult:
    return await world.interceptor.apply_rider_verdicts(world.root, host_id=host, offers=offers, mode=RiderMode.OFFER)


async def _item_keys(world: SweepWorld, task_id: int) -> list[str]:
    return [item['key'] for item in (await _metadata(world, task_id)).get('followup_items', [])]


async def _emit_nothing(_event: object, _payload: object) -> None:
    return None


@pytest.mark.asyncio
class TestOfferArm:
    """The offer arm: an accept is carried, a decline is counted (PRD sketch rows 2, 6, 6h and 17)."""

    async def test_row_2_an_accept_is_carried_and_a_decline_is_counted(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            r1, r2 = await _seed_riders(world, {}, {})
            holder = held_by(await world.row(r1))
            declined_before = await world.row(r2)
            files_before = {task_id: (await _metadata(world, task_id))['files'] for task_id in (host, r1, r2)}

            result = await _offer(world, host, [_accept(r1), _decline(r2, 2)])

            assert result.outcomes == (
                RiderOutcome(rider_id=r1, applied=RiderApplied.CARRIED, merged_keys=('r0',)),
                RiderOutcome(rider_id=r2, applied=RiderApplied.DECLINED),
            )
            rider = await world.row(r1)
            assert set(dependency_ids(rider)) == {str(holder), str(host)}
            assert held_by(rider) == holder
            metadata = await _metadata(world, r1)
            assert metadata['rider_of'] == host
            ledger = metadata['rider_ledger']
            assert (ledger['offers'], ledger['declines'], ledger['merged_keys']) == (1, 0, ['r0'])
            assert datetime.fromisoformat(ledger['carried_at']).utcoffset() is not None
            assert 'waited_on_host' not in ledger

            stored = await world.row(host)
            assert await _item_keys(world, host) == ['r0']
            assert stored['details'] == (
                f'Host details\n\n<!-- riders:begin -->\nRiders:\n- rider {r1}: Rider 0 — items r0\n<!-- riders:end -->'
            )
            assert dependency_ids(stored) == []

            declined_after = await world.row(r2)
            assert _without_ledger(declined_after) == _without_ledger(declined_before)
            ledger = (await _metadata(world, r2))['rider_ledger']
            assert (ledger['offers'], ledger['declines'], ledger['last_decline_reason']) == (1, 1, 'different_intent')
            assert 'carried_at' not in ledger
            for task_id, files in files_before.items():
                assert (await _metadata(world, task_id))['files'] == files
                assert parse_metadata(await _metadata(world, task_id), direction='read')[1] == []

    async def test_the_reply_describes_the_host_as_written(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {})

            result = await _offer(world, host, [_accept(r1)])

            stored = await world.row(host)
            assert result.host is not None
            assert result.host.details == stored['details']
            assert [item.model_dump(mode='json', exclude_none=True) for item in result.host.followup_items] == [
                {key: value for key, value in item.items() if value is not None}
                for item in (await _metadata(world, host))['followup_items']
            ]
            assert result.host.text_fp_before == task_text_fingerprint('Host body', 'Host details')
            assert result.host.text_fp_after == task_text_fingerprint('Host body', stored['details'])

    async def test_nothing_carried_leaves_the_host_alone_and_names_no_host(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {})
            before = await world.row(host)

            result = await _offer(world, host, [_decline(r1)])

            assert result.host is None
            assert await world.row(host) == before

    async def test_a_key_the_host_already_holds_is_not_merged_again(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            shared_item = item_record('dup', parent=9, files=('pr/host.py',))
            host = await _seed_host(world, metadata={'followup_items': [shared_item]})
            (r1,) = await _seed_riders(world, {
                'files': ['pr/rider_0.py'],
                'followup_items': [
                    item_record('dup', parent=9, files=('pr/host.py',)),
                    item_record('new', parent=501, files=('pr/rider_0.py',)),
                ],
            })

            result = await _offer(world, host, [_accept(r1)])

            assert result.outcomes[0].merged_keys == ('new',)
            assert (await _metadata(world, r1))['rider_ledger']['merged_keys'] == ['new']
            assert await _item_keys(world, host) == ['dup', 'new']

    async def test_a_legacy_single_merges_as_one_item(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            r1 = await world.seed(
                'Legacy single', parent=501, files=('pr/legacy.py',), metadata={'suggestion_hash': 'legacy-key'},
            )
            await world.hold_all()

            result = await _offer(world, host, [_accept(r1)])

            assert result.outcomes[0].merged_keys == ('legacy-key',)
            (item,) = (await _metadata(world, host))['followup_items']
            assert (item['key'], item['summary'], item['files']) == ('legacy-key', 'Legacy single', ['pr/legacy.py'])

    async def test_a_rider_that_names_no_item_adds_no_bundle_to_a_host_without_one(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            r1 = await world.seed('Itemless', parent=501, files=('pr/plain.py',))
            await world.hold_all()

            result = await _offer(world, host, [_accept(r1)])

            assert result.outcomes == (RiderOutcome(rider_id=r1, applied=RiderApplied.CARRIED),)
            assert 'followup_items' not in await _metadata(world, host)
            assert f'- rider {r1}: Itemless — items none' in (await world.row(host))['details']

    async def test_two_accepts_land_in_one_block_and_one_bundle(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            r1, r2 = await _seed_riders(world, {}, {})

            result = await _offer(world, host, [_accept(r1), _accept(r2, 2)])

            assert [outcome.applied for outcome in result.outcomes] == [RiderApplied.CARRIED, RiderApplied.CARRIED]
            assert await _item_keys(world, host) == ['r0', 'r1']
            details = (await world.row(host))['details']
            assert details.count('<!-- riders:begin -->') == 1
            assert f'- rider {r1}: Rider 0 — items r0\n- rider {r2}: Rider 1 — items r1\n' in details

    async def test_a_later_carry_keeps_the_earlier_rider_in_the_block(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            r1, r2 = await _seed_riders(world, {}, {})

            await _offer(world, host, [_accept(r1)])
            await _offer(world, host, [_accept(r2)])

            details = (await world.row(host))['details']
            assert details.count('<!-- riders:begin -->') == 1
            assert (f'- rider {r1}:' in details, f'- rider {r2}:' in details) == (True, True)

    async def test_row_17_a_child_already_waiting_on_the_host_gains_no_second_edge(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {'spawned_from': str(host)})
            holder = held_by(await world.row(r1))
            await world.backend.add_dependency(str(r1), str(host), world.root)

            result = await _offer(world, host, [_accept(r1)])

            assert result.outcomes[0].applied is RiderApplied.CARRIED
            assert sorted(dependency_ids(await world.row(r1))) == sorted([str(holder), str(host)])
            metadata = await _metadata(world, r1)
            assert metadata['rider_of'] == host
            assert metadata['rider_ledger']['waited_on_host'] is True

    async def test_an_unanswered_offer_writes_nothing(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            r1, r2 = await _seed_riders(world, {}, {})
            before = await world.row_hash()

            with pytest.raises(ValueError, match=str(r2)):
                await _offer(world, host, [_accept(r1), OfferedRider(rider_id=r2, rank=2)])

            assert await world.row_hash() == before

    async def test_an_unknown_host_writes_nothing(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            (r1,) = await _seed_riders(world, {})
            before = await world.row_hash()

            with pytest.raises(TaskNotFoundError):
                await _offer(world, 999999, [_decline(r1)])

            assert await world.row_hash() == before


@pytest.mark.asyncio
class TestARepeatedCall:
    """The client's transport sends a call again when its reply is lost, so an applied carry must answer as it did."""

    @pytest.mark.parametrize('carries_another', [False, True], ids=['first-carry', 'later-carry'])
    async def test_it_answers_the_same_and_leaves_the_carry_alone(
        self, tmp_path: Path, carries_another: bool,
    ) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            r1, r2, earlier = await _seed_riders(world, {}, {}, {})
            if carries_another:
                await _offer(world, host, [_accept(earlier)])
            text_before = (await world.row(host))['details']
            offers = [_accept(r1), _accept(r2, 2)]
            first = await _offer(world, host, offers)
            stored = {task_id: await world.row(task_id) for task_id in (host, r1, r2)}

            repeated = await _offer(world, host, offers)

            assert repeated == first
            assert first.host is not None
            assert first.host.text_fp_before == task_text_fingerprint('Host body', text_before)
            for task_id, row in stored.items():
                assert _without_write_time(await world.row(task_id)) == _without_write_time(row)

    async def test_it_finishes_a_call_that_ended_before_the_host_was_written(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {})
            update_task = world.backend.update_task

            async def dying_at_the_host(task_id: str, *args: Any, **kwargs: Any) -> Any:
                if task_id == str(host):
                    raise RuntimeError('the server stopped')
                return await update_task(task_id, *args, **kwargs)

            with monkeypatch.context() as patched:
                patched.setattr(world.backend, 'update_task', dying_at_the_host)
                with pytest.raises(RuntimeError):
                    await _offer(world, host, [_accept(r1)])
            assert (await _metadata(world, r1))['rider_of'] == host
            assert await _item_keys(world, host) == []

            repeated = await _offer(world, host, [_accept(r1)])

            assert repeated.outcomes == (
                RiderOutcome(rider_id=r1, applied=RiderApplied.CARRIED, merged_keys=('r0',)),
            )
            assert repeated.host is not None
            assert repeated.host.text_fp_before == task_text_fingerprint('Host body', 'Host details')
            assert await _item_keys(world, host) == ['r0']
            assert f'- rider {r1}: Rider 0 — items r0' in (await world.row(host))['details']


@pytest.mark.asyncio
class TestStaleAccepts:
    """An accept the store no longer allows is one ``stale_offer`` decline, and nothing else changes."""

    async def _assert_stale(self, world: SweepWorld, host: int, rider: int) -> None:
        rider_before, host_before = await world.row(rider), await world.row(host)

        result = await _offer(world, host, [_accept(rider)])

        assert result == RiderApplyResult(
            host_id=host, outcomes=(RiderOutcome(rider_id=rider, applied=RiderApplied.STALE_OFFER),),
        )
        assert await world.row(host) == host_before
        rider_after = await world.row(rider)
        assert _without_ledger(rider_after) == _without_ledger(rider_before)
        ledger = (await _metadata(world, rider))['rider_ledger']
        assert (ledger['offers'], ledger['declines'], ledger['last_decline_reason']) == (1, 1, 'stale_offer')

    async def test_row_6_a_rider_promoted_by_citation(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {})
            assert await promote(world.backend, world.root, r1, by='citation', ref='F-1', emit=_emit_nothing) == (r1,)

            await self._assert_stale(world, host, r1)

    async def test_row_6h_a_rider_a_human_released(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {})
            holder = held_by(await world.row(r1))
            await world.interceptor.remove_dependency(str(r1), str(holder), world.root)
            assert held_by(await world.row(r1)) is None

            await self._assert_stale(world, host, r1)

    async def test_a_rider_that_is_not_pending(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {})
            await world.backend.set_task_status(str(r1), 'blocked', world.root, actor=ActorClass.HUMAN)

            await self._assert_stale(world, host, r1)

    async def test_a_rider_another_host_carries(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {'rider_of': 77})

            await self._assert_stale(world, host, r1)

    async def test_a_merge_past_the_item_cap(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            full = [item_record(f'h{i}', parent=9, files=('pr/host.py',)) for i in range(MAX_FOLLOWUP_ITEMS)]
            host = await _seed_host(world, metadata={'followup_items': full})
            (r1,) = await _seed_riders(world, {})

            await self._assert_stale(world, host, r1)

    @pytest.mark.parametrize('side', ['host', 'rider'])
    async def test_a_malformed_bundle_on_either_side(self, tmp_path: Path, side: str) -> None:
        malformed = {'followup_items': [{'key': 'k'}]}
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world, metadata=malformed if side == 'host' else None)
            (r1,) = await _seed_riders(world, malformed if side == 'rider' else {})

            await self._assert_stale(world, host, r1)

    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_a_host_that_is_finished(self, tmp_path: Path, status: str) -> None:
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {})
            await world.backend.set_task_status(str(host), 'in-progress', world.root, actor=ActorClass.HUMAN)
            await world.backend.set_task_status(str(host), status, world.root, actor=ActorClass.HUMAN)

            await self._assert_stale(world, host, r1)

    async def test_a_rider_the_host_waits_on(self, tmp_path: Path) -> None:
        """The host edge would close a cycle, so the store refuses it."""
        async with sweep_world(tmp_path) as world:
            host = await _seed_host(world)
            (r1,) = await _seed_riders(world, {})
            await world.backend.add_dependency(str(host), str(r1), world.root)

            await self._assert_stale(world, host, r1)

    async def test_the_cap_is_judged_on_the_running_total(self, tmp_path: Path) -> None:
        async with sweep_world(tmp_path) as world:
            nearly = [item_record(f'h{i}', parent=9, files=('pr/host.py',)) for i in range(MAX_FOLLOWUP_ITEMS - 1)]
            host = await _seed_host(world, metadata={'followup_items': nearly})
            r1, r2 = await _seed_riders(world, {}, {})

            result = await _offer(world, host, [_accept(r1), _accept(r2, 2)])

            assert [outcome.applied for outcome in result.outcomes] == [RiderApplied.CARRIED, RiderApplied.STALE_OFFER]
            assert len(await _item_keys(world, host)) == MAX_FOLLOWUP_ITEMS
            assert 'rider_of' not in await _metadata(world, r2)
