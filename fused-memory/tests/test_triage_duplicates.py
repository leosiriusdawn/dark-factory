"""The one duplicate probe: whether a standalone in the project already holds a note's text.

Over a real ``MemoryService`` with ``ShadowMem0`` at the Mem0 backend seam.
"""

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from _triage_observer_fixtures import PROJECT, T0, ShadowMem0

from fused_memory.server.triage_duplicates import (
    DUPLICATE_PROBE_LIMIT,
    DuplicateProbe,
    DuplicateProbeUnavailable,
    mem0_duplicate_probe,
)
from fused_memory.server.write_triage import PARENT_ID_KEY

pytestmark = pytest.mark.medium

#: How a stored amendment says whose child it is.
CHILD = {'kind': 'amendment', PARENT_ID_KEY: 'm-parent'}
TEXT = 'Invoices are batched hourly by the billing worker.'


class _FailingMem0(ShadowMem0):
    async def search(self, *_args: Any, **_kwargs: Any) -> dict[str, list[dict[str, Any]]]:
        raise ConnectionError('qdrant is away')


@pytest.fixture
def mem0() -> ShadowMem0:
    return ShadowMem0()


@pytest.fixture
def probe(mem0: ShadowMem0, mock_config, build_memory_service) -> DuplicateProbe:
    return mem0_duplicate_probe(build_memory_service(mock_config, mem0=mem0))


class TestWhatCountsAsADuplicate:
    @pytest.mark.asyncio
    async def test_the_same_normalized_text_in_any_category_counts(self, mem0: ShadowMem0, probe: DuplicateProbe):
        mem0.put('m-1', TEXT.replace(' ', '  ') + '\n', category='observations_and_summaries')

        assert await probe(PROJECT, TEXT) is True

    @pytest.mark.asyncio
    async def test_a_child_another_project_or_another_text_does_not(self, mem0: ShadowMem0, probe: DuplicateProbe):
        mem0.put('m-child', TEXT, **CHILD)
        mem0.put('m-elsewhere', TEXT, project_id='reify')
        mem0.put('m-other', f'{TEXT} Retries wait.')

        assert await probe(PROJECT, TEXT) is False

    @pytest.mark.asyncio
    async def test_only_a_record_older_than_the_bound_counts(self, mem0: ShadowMem0, probe: DuplicateProbe):
        mem0.put('m-1', TEXT)

        assert await probe(PROJECT, TEXT, before=T0) is False
        assert await probe(PROJECT, TEXT, before=T0 + timedelta(microseconds=1)) is True

    @pytest.mark.asyncio
    async def test_the_writes_own_record_is_left_out(self, mem0: ShadowMem0, probe: DuplicateProbe):
        mem0.put('m-own', TEXT)

        assert await probe(PROJECT, TEXT, excluding='m-own') is False
        assert await probe(PROJECT, TEXT, excluding='m-other') is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize('created_at', [None, 'not a time'])
    async def test_a_record_with_no_readable_time_counts_as_already_there(
        self, mem0: ShadowMem0, probe: DuplicateProbe, created_at: str | None,
    ):
        mem0.put('m-1', TEXT)
        mem0.points['m-1']['created_at'] = created_at

        assert await probe(PROJECT, TEXT, before=datetime(2020, 1, 1, tzinfo=UTC)) is True


class TestWhatTheProbeCannotTell:
    @pytest.mark.asyncio
    async def test_a_full_window_of_the_same_text_counts(self, mem0: ShadowMem0, probe: DuplicateProbe):
        for n in range(DUPLICATE_PROBE_LIMIT - 1):
            mem0.put(f'm-child-{n}', TEXT, **CHILD)
        assert await probe(PROJECT, TEXT) is False

        mem0.put('m-child-last', TEXT, **CHILD)

        assert await probe(PROJECT, TEXT) is True

    @pytest.mark.asyncio
    async def test_a_degraded_search_is_not_an_answer(self, mock_config, build_memory_service):
        probe = mem0_duplicate_probe(build_memory_service(mock_config, mem0=_FailingMem0()))

        with pytest.raises(DuplicateProbeUnavailable) as caught:
            await probe(PROJECT, TEXT)

        assert TEXT not in str(caught.value)

    @pytest.mark.asyncio
    async def test_a_search_that_raises_is_not_an_answer(self):
        class _Broken:
            async def search(self, **_kwargs: Any) -> Any:
                raise RuntimeError(f'bad query {TEXT}')

        with pytest.raises(DuplicateProbeUnavailable) as caught:
            await mem0_duplicate_probe(_Broken())(PROJECT, TEXT)

        assert TEXT not in str(caught.value)
