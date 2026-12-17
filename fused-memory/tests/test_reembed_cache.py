"""The re-embed cache: one SQLite file per (model, dims) identity, keyed on derived text."""

from __future__ import annotations

import asyncio
import hashlib
import sqlite3
from pathlib import Path

import pytest

from fused_memory.embedder.width import ContainerFamily, EmbedderWidthMismatch
from fused_memory.maintenance.reembed.cache import (
    CacheIdentity,
    CacheIdentityMismatch,
    CacheKey,
    CacheModelMismatch,
    EmbeddingCache,
    NotACache,
)

MODEL = 'granite-test'
OTHER_MODEL = 'other-model'
DIMS = 4
VECTOR = [0.5, -0.25, 1.0, 0.125]
"""Every value is exactly representable in float32."""


def _key(text: str, *, model: str = MODEL, family: ContainerFamily = ContainerFamily.GRAPH):
    return CacheKey.of(model, family, text)


@pytest.fixture
def cache_path(tmp_path: Path) -> Path:
    return tmp_path / 'nested' / 'dir' / 'cache.sqlite'


class TestCacheKey:
    def test_it_carries_the_utf8_sha256_of_the_text(self):
        key = CacheKey.of(MODEL, ContainerFamily.QDRANT_MEM0, 'héllo')

        assert key == CacheKey(
            MODEL, ContainerFamily.QDRANT_MEM0, hashlib.sha256('héllo'.encode()).hexdigest(),
        )

    def test_another_family_or_model_is_another_key(self):
        graph = _key('t')

        assert graph != _key('t', family=ContainerFamily.QDRANT_MEM0)
        assert graph != _key('t', model=OTHER_MODEL)


class TestRoundTrip:
    def test_open_creates_parent_directories_and_records_the_identity(self, cache_path):
        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            assert cache.identity == CacheIdentity(MODEL, DIMS)
            assert len(cache) == 0

        assert cache_path.is_file()

    def test_a_stored_vector_reads_back_exactly(self, cache_path):
        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            cache.put_many({_key('a'): VECTOR})

            assert cache.get(_key('a')) == VECTOR
            assert cache.get(_key('b')) is None
            assert len(cache) == 1

    def test_missing_returns_only_the_unstored_keys(self, cache_path):
        stored, absent = _key('stored'), _key('absent')
        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            cache.put_many({stored: VECTOR})

            assert cache.missing([stored, absent]) == [absent]

    def test_get_many_returns_only_the_stored_keys_with_their_vectors(self, cache_path):
        graph, mem0, absent = _key('a'), _key('a', family=ContainerFamily.QDRANT_MEM0), _key('absent')
        other = [0.25, 0.25, -0.5, 2.0]
        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            cache.put_many({graph: VECTOR, mem0: other})

            assert cache.get_many([graph, mem0, absent, graph]) == {graph: VECTOR, mem0: other}
            assert cache.get_many([]) == {}

    def test_get_many_reads_more_keys_than_one_lookup_chunk(self, cache_path):
        keys = [_key(f'text {index}') for index in range(1_100)]
        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            cache.put_many(dict.fromkeys(keys, VECTOR))

            found = cache.get_many([*keys, _key('absent')])

        assert set(found) == set(keys)

    def test_entries_persist_across_close_and_reopen(self, cache_path):
        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            cache.put_many({_key('a'): VECTOR})

        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            assert cache.get(_key('a')) == VECTOR

        with EmbeddingCache.open_existing(cache_path) as cache:
            assert cache.identity == CacheIdentity(MODEL, DIMS)
            assert cache.get(_key('a')) == VECTOR


class TestRefusals:
    @pytest.mark.parametrize(
        ('model', 'dims'), [(OTHER_MODEL, DIMS), (MODEL, DIMS + 1)], ids=['model', 'dims'],
    )
    def test_reopening_under_another_identity_is_refused(self, cache_path, model, dims):
        EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS).close()

        with pytest.raises(CacheIdentityMismatch) as raised:
            EmbeddingCache.open(cache_path, model=model, dims=dims)

        message = str(raised.value)
        assert str(cache_path) in message
        assert MODEL in message and str(DIMS) in message
        assert model in message and str(dims) in message

    @pytest.mark.parametrize(
        'use',
        [
            pytest.param(lambda cache, key: cache.get(key), id='get'),
            pytest.param(lambda cache, key: cache.missing([key]), id='missing'),
            pytest.param(lambda cache, key: cache.get_many([key]), id='get_many'),
            pytest.param(lambda cache, key: cache.put_many({key: VECTOR}), id='put_many'),
        ],
    )
    def test_a_key_of_another_model_is_refused(self, cache_path, use):
        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            with pytest.raises(CacheModelMismatch) as raised:
                use(cache, _key('a', model=OTHER_MODEL))

            assert MODEL in str(raised.value) and OTHER_MODEL in str(raised.value)
            assert len(cache) == 0

    def test_a_vector_of_another_width_is_refused_and_nothing_of_the_batch_lands(
        self, cache_path,
    ):
        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            with pytest.raises(EmbedderWidthMismatch) as raised:
                cache.put_many({_key('good'): VECTOR, _key('bad'): [*VECTOR, 0.0]})

            assert (raised.value.configured, raised.value.live) == (DIMS, DIMS + 1)
            assert len(cache) == 0

    def test_a_sqlite_file_that_is_not_a_cache_is_not_adopted(self, cache_path):
        cache_path.parent.mkdir(parents=True)
        with sqlite3.connect(cache_path) as conn:
            conn.execute('CREATE TABLE unrelated (x INTEGER)')
        conn.close()

        with pytest.raises((NotACache, CacheIdentityMismatch)):
            EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS)
        with pytest.raises((NotACache, CacheIdentityMismatch)):
            EmbeddingCache.open_existing(cache_path)

    def test_open_existing_refuses_an_absent_file_without_creating_it(self, cache_path):
        with pytest.raises(NotACache):
            EmbeddingCache.open_existing(cache_path)

        assert not cache_path.exists()


class TestOpenedOffTheLoopThread:
    """A coroutine opens the cache in a worker thread and then uses it on the loop thread."""

    @pytest.mark.asyncio
    async def test_a_cache_opened_in_a_worker_thread_serves_the_loop_thread(self, cache_path):
        cache = await asyncio.to_thread(EmbeddingCache.open, cache_path, model=MODEL, dims=DIMS)

        with cache:
            cache.put_many({_key('a'): VECTOR})

            assert cache.get(_key('a')) == VECTOR
            assert cache.missing([_key('a'), _key('b')]) == [_key('b')]
            assert len(cache) == 1

    @pytest.mark.asyncio
    async def test_an_existing_cache_opened_in_a_worker_thread_serves_the_loop_thread(
        self, cache_path,
    ):
        with EmbeddingCache.open(cache_path, model=MODEL, dims=DIMS) as cache:
            cache.put_many({_key('a'): VECTOR})

        cache = await asyncio.to_thread(EmbeddingCache.open_existing, cache_path)

        with cache:
            cache.put_many({_key('b'): VECTOR})

            assert cache.get(_key('a')) == VECTOR
            assert cache.missing([_key('a'), _key('b'), _key('c')]) == [_key('c')]
            assert len(cache) == 2
