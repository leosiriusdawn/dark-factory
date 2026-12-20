"""DeclaredLinkRegistry: the graph-side store of declared task links, keyed by episode."""

from __future__ import annotations

import sqlite3

import pytest
import pytest_asyncio
from shared.async_sqlite_base import CheckpointResult

from fused_memory.services.declared_link_registry import DeclaredLinkRegistry
from fused_memory.utils.canonical_labels import Referent
from fused_memory.utils.referent_resolution import DeclaredLink, Relation

PROJECT = 'dark_factory'


@pytest_asyncio.fixture
async def registry(tmp_path):
    reg = DeclaredLinkRegistry(data_dir=tmp_path / 'queue')
    await reg.initialize()
    yield reg
    await reg.close()


def _own(number: str) -> Referent:
    return Referent(number=number, project_id=PROJECT)


class TestRecordAndRead:
    @pytest.mark.asyncio
    async def test_a_fresh_registry_answers_no_links(self, registry):
        assert await registry.links_for_episodes(['ep-1']) == {'ep-1': ()}

    @pytest.mark.asyncio
    async def test_own_project_referents_are_qualified_with_the_project(self, registry):
        await registry.record(
            'ep-1', [DeclaredLink(Referent(number='3127'), Relation.FIX)], project_id=PROJECT,
        )

        assert await registry.links_for_episodes(['ep-1']) == {
            'ep-1': (DeclaredLink(_own('3127'), Relation.FIX),),
        }

    @pytest.mark.asyncio
    async def test_a_foreign_referent_keeps_its_own_project(self, registry):
        await registry.record(
            'ep-1', [DeclaredLink(Referent(number='2500', project_id='reify'))], project_id=PROJECT,
        )

        assert await registry.links_for_episodes(['ep-1']) == {
            'ep-1': (DeclaredLink(Referent(number='2500', project_id='reify'), None),),
        }

    @pytest.mark.asyncio
    async def test_a_link_without_a_relation_reads_back_as_none(self, registry):
        await registry.record('ep-1', [DeclaredLink(Referent(number='7'))], project_id=PROJECT)

        [link] = (await registry.links_for_episodes(['ep-1']))['ep-1']
        assert link.relation is None

    @pytest.mark.asyncio
    async def test_one_row_per_task(self, registry):
        await registry.record(
            'ep-1',
            [
                DeclaredLink(Referent(number='1'), Relation.BLOCKER),
                DeclaredLink(Referent(number='2')),
            ],
            project_id=PROJECT,
        )

        links = (await registry.links_for_episodes(['ep-1']))['ep-1']
        assert set(links) == {
            DeclaredLink(_own('1'), Relation.BLOCKER),
            DeclaredLink(_own('2'), None),
        }

    @pytest.mark.asyncio
    async def test_a_repeat_record_is_idempotent(self, registry):
        links = [DeclaredLink(Referent(number='3127'), Relation.CAUSE)]
        await registry.record('ep-1', links, project_id=PROJECT)
        await registry.record('ep-1', links, project_id=PROJECT)

        assert await registry.links_for_episodes(['ep-1']) == {
            'ep-1': (DeclaredLink(_own('3127'), Relation.CAUSE),),
        }

    @pytest.mark.asyncio
    async def test_every_asked_episode_is_answered(self, registry):
        await registry.record('ep-1', [DeclaredLink(Referent(number='1'))], project_id=PROJECT)
        await registry.record(
            'ep-2', [DeclaredLink(Referent(number='2'), Relation.RELEVANT)], project_id=PROJECT,
        )

        assert await registry.links_for_episodes(['ep-1', 'ep-2', 'ep-3']) == {
            'ep-1': (DeclaredLink(_own('1'), None),),
            'ep-2': (DeclaredLink(_own('2'), Relation.RELEVANT),),
            'ep-3': (),
        }

    @pytest.mark.asyncio
    async def test_no_episodes_asked_is_an_empty_answer(self, registry):
        assert await registry.links_for_episodes([]) == {}

    @pytest.mark.asyncio
    async def test_a_large_batch_is_answered(self, registry):
        uuids = [f'ep-{n}' for n in range(2000)]
        await registry.record('ep-1999', [DeclaredLink(Referent(number='9'))], project_id=PROJECT)

        answer = await registry.links_for_episodes(uuids)

        assert set(answer) == set(uuids)
        assert answer['ep-1999'] == (DeclaredLink(_own('9'), None),)
        assert answer['ep-0'] == ()


async def _seed(data_dir, episode_uuid: str) -> None:
    writer = DeclaredLinkRegistry(data_dir=data_dir)
    await writer.initialize()
    await writer.record(episode_uuid, [DeclaredLink(Referent(number='5'))], project_id=PROJECT)
    await writer.close()


class TestLifecycle:
    @pytest.mark.asyncio
    async def test_initialize_is_idempotent_and_keeps_rows(self, tmp_path):
        reg = DeclaredLinkRegistry(data_dir=tmp_path / 'queue')
        await reg.initialize()
        await reg.record('ep-1', [DeclaredLink(Referent(number='5'))], project_id=PROJECT)
        await reg.initialize()
        try:
            assert (await reg.links_for_episodes(['ep-1']))['ep-1'] != ()
        finally:
            await reg.close()

    @pytest.mark.asyncio
    async def test_rows_survive_a_reopen(self, tmp_path):
        await _seed(tmp_path / 'queue', 'ep-1')

        reg = DeclaredLinkRegistry(data_dir=tmp_path / 'queue')
        await reg.initialize()
        try:
            assert await reg.links_for_episodes(['ep-1']) == {
                'ep-1': (DeclaredLink(_own('5'), None),),
            }
        finally:
            await reg.close()

    @pytest.mark.asyncio
    async def test_checkpoint_on_an_open_registry_runs(self, registry):
        assert await registry.checkpoint() != CheckpointResult.unavailable()

    @pytest.mark.asyncio
    async def test_checkpoint_after_close_answers_unavailable(self, tmp_path):
        reg = DeclaredLinkRegistry(data_dir=tmp_path / 'queue')
        await reg.initialize()
        await reg.close()

        assert await reg.checkpoint() == CheckpointResult.unavailable()

    @pytest.mark.asyncio
    async def test_close_twice_is_harmless(self, tmp_path):
        reg = DeclaredLinkRegistry(data_dir=tmp_path / 'queue')
        await reg.initialize()
        await reg.close()
        await reg.close()

    @pytest.mark.asyncio
    async def test_an_uninitialized_registry_refuses_to_record(self, tmp_path):
        reg = DeclaredLinkRegistry(data_dir=tmp_path / 'queue')
        with pytest.raises(RuntimeError):
            await reg.record('ep-1', [DeclaredLink(Referent(number='5'))], project_id=PROJECT)


class TestOpenReadOnly:
    @pytest.mark.asyncio
    async def test_reads_rows_a_writer_committed(self, tmp_path):
        await _seed(tmp_path / 'queue', 'ep-1')

        ro = await DeclaredLinkRegistry.open_read_only(tmp_path / 'queue')
        try:
            assert await ro.links_for_episodes(['ep-1']) == {
                'ep-1': (DeclaredLink(_own('5'), None),),
            }
        finally:
            await ro.close()

    @pytest.mark.asyncio
    async def test_refuses_writes(self, tmp_path):
        await _seed(tmp_path / 'queue', 'ep-1')

        ro = await DeclaredLinkRegistry.open_read_only(tmp_path / 'queue')
        try:
            with pytest.raises(sqlite3.OperationalError):
                await ro.record('ep-2', [DeclaredLink(Referent(number='6'))], project_id=PROJECT)
        finally:
            await ro.close()

    @pytest.mark.asyncio
    async def test_a_missing_database_raises_and_creates_nothing(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            await DeclaredLinkRegistry.open_read_only(tmp_path / 'absent')

        assert not (tmp_path / 'absent').exists()
