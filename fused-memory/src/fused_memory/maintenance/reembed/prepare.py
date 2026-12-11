"""Prepare: embed every in-scope text the cache lacks against the SPEC, writing only the cache.

Containers are prepared one at a time in scope order, so a text a later container shares with an
earlier one is a cache hit. Each embedded chunk is written to the cache before the next is sent,
so an interrupted run keeps its progress.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed.cache import CacheKey, EmbeddingCache
from fused_memory.maintenance.reembed.context import EngineStores, RunContext, read_scope
from fused_memory.maintenance.reembed.graph_vectors import (
    DEFAULT_PAGING,
    GRAPH_VECTOR_PROPERTIES,
    GraphPaging,
    GraphVectorProperty,
)
from fused_memory.maintenance.reembed.profiles import ResolvedRegistry
from fused_memory.maintenance.reembed.readers import (
    RecordText,
    TaskStoreAbsent,
    read_curator_texts,
    read_graph_texts,
    read_mem0_texts,
)
from fused_memory.maintenance.reembed.spec import EmbedderSpec, Sleep, SpecClient


@dataclass(frozen=True)
class PrepareRow:
    family: ContainerFamily
    container: str
    vector_property: GraphVectorProperty | None
    records: int
    textless: int
    distinct_keys: int
    complete: bool = True
    incomplete_kind: str | None = None
    failure: str | None = None

    def render_text(self) -> str:
        suffix = '' if self.vector_property is None else f'.{self.vector_property.name}'
        if self.failure is not None:
            return f'{self.family} {self.container}{suffix}: FAILED: {self.failure}'
        state = 'complete' if self.complete else f'INCOMPLETE ({self.incomplete_kind})'
        return (
            f'{self.family} {self.container}{suffix}: {self.records} records, '
            f'{self.textless} textless, {self.distinct_keys} distinct texts, {state}'
        )


@dataclass(frozen=True)
class PrepareReport:
    registry: ResolvedRegistry
    rows: tuple[PrepareRow, ...]
    cache_hits: int
    embedded: int

    @property
    def clean(self) -> bool:
        return all(row.complete and row.failure is None for row in self.rows)

    def render_text(self) -> str:
        return '\n'.join([
            self.registry.header(),
            *(row.render_text() for row in self.rows),
            f'cache hits {self.cache_hits}, embedded {self.embedded}',
            f'clean: {"yes" if self.clean else "no"}',
        ])


@dataclass(frozen=True)
class _Cached:
    distinct_keys: int
    hits: int
    embedded: int


async def run_prepare(
    config: FusedMemoryConfig,
    registry: ResolvedRegistry,
    stores: EngineStores,
    *,
    client: SpecClient,
    cache: EmbeddingCache,
    paging: GraphPaging = DEFAULT_PAGING,
) -> PrepareReport:
    scope = await read_scope(config, registry, stores)
    rows: list[PrepareRow] = []
    hits = embedded = 0

    async def prepared(
        family: ContainerFamily,
        container: str,
        records: Sequence[RecordText],
        prop: GraphVectorProperty | None = None,
        *,
        complete: bool = True,
        incomplete_kind: str | None = None,
    ) -> None:
        nonlocal hits, embedded
        cached = await _cache_texts(family, records, client=client, cache=cache)
        hits += cached.hits
        embedded += cached.embedded
        rows.append(PrepareRow(
            family, container, prop, len(records), sum(r.text is None for r in records),
            cached.distinct_keys, complete, incomplete_kind,
        ))

    for name in scope.qdrant_mem0:
        await prepared(ContainerFamily.QDRANT_MEM0, name, await read_mem0_texts(stores.qdrant, name))
    for curator in scope.qdrant_curator:
        try:
            records = await read_curator_texts(curator.project_root)
        except TaskStoreAbsent as exc:
            rows.append(PrepareRow(
                ContainerFamily.QDRANT_CURATOR, curator.collection, None, 0, 0, 0, failure=str(exc),
            ))
            continue
        await prepared(ContainerFamily.QDRANT_CURATOR, curator.collection, records)
    for graph in scope.graphs:
        for prop in GRAPH_VECTOR_PROPERTIES:
            texts = await read_graph_texts(stores.graph_access, graph, prop, paging=paging)
            await prepared(
                ContainerFamily.GRAPH, graph, texts.records, prop,
                complete=texts.completeness.complete, incomplete_kind=texts.completeness.incomplete_kind,
            )
    return PrepareReport(registry, tuple(rows), hits, embedded)


async def _cache_texts(
    family: ContainerFamily, records: Sequence[RecordText], *, client: SpecClient, cache: EmbeddingCache,
) -> _Cached:
    texts = {
        CacheKey.of(client.spec.model, family, record.text): record.text
        for record in records if record.text is not None
    }
    missing = cache.missing(texts)
    chunk = client.batch_size * client.concurrency
    for start in range(0, len(missing), chunk):
        keys = missing[start:start + chunk]
        vectors = await client.embed([texts[key] for key in keys])
        cache.put_many(dict(zip(keys, vectors, strict=True)))
    return _Cached(len(texts), len(texts) - len(missing), len(missing))


async def prepare_command_flow(
    context: RunContext,
    spec: EmbedderSpec,
    cache_path: Path,
    *,
    api_key: str,
    batch_size: int = 64,
    concurrency: int = 8,
    sleep: Sleep = asyncio.sleep,
) -> PrepareReport:
    """Validate the SPEC, then open the cache under its identity, then prepare; each refusal precedes the next step."""
    async with SpecClient(
        spec, api_key=api_key, batch_size=batch_size, concurrency=concurrency, sleep=sleep,
    ) as client:
        await client.validate()
        cache = await asyncio.to_thread(EmbeddingCache.open, cache_path, model=spec.model, dims=spec.dims)
        with cache:
            return await run_prepare(
                context.config, context.registry, context.stores, client=client, cache=cache,
            )
