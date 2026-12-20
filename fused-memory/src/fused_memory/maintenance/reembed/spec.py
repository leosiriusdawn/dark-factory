"""The target embedder (SPEC): parsed once at the CLI boundary, validated, then embedded against.

The api key is deliberately not part of a SPEC, so a SPEC can be journaled.
No request ever carries ``dimensions``: a non-Matryoshka endpoint rejects it,
and the native width is what ``validate`` measures.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from types import TracebackType
from typing import Any, Self

import openai
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from fused_memory.config.schema import (
    EmbedderConfig,
    EmbedderProvidersConfig,
    OpenAIProviderConfig,
)
from fused_memory.embedder.endpoint_probe import EmbedderProbeFault, probe_embedder_endpoint

Sleep = Callable[[float], Awaitable[None]]

_RETRYABLE = (
    openai.APIConnectionError,
    openai.APITimeoutError,
    openai.RateLimitError,
    openai.InternalServerError,
)
_BACKOFF_BASE_S = 1.0
_BACKOFF_CAP_S = 30.0


class SpecInvalid(ValueError):
    """The SPEC text is not a valid EmbedderSpec."""


class EmbedderSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra='forbid')

    model: str = Field(min_length=1)
    base_url: str = Field(min_length=1)
    dims: int = Field(gt=0)

    @classmethod
    def parse(cls, text: str) -> EmbedderSpec:
        try:
            return cls.model_validate_json(text)
        except ValidationError as exc:
            problems = '; '.join(
                f"{'.'.join(str(part) for part in error['loc']) or '<spec>'}: {error['msg']}"
                for error in exc.errors()
            )
            raise SpecInvalid(f'invalid embedder SPEC ({problems})') from exc


class SpecRefused(RuntimeError):
    """The SPEC endpoint failed validation: the model is not served at the SPEC width."""

    def __init__(self, spec: EmbedderSpec, faults: Sequence[EmbedderProbeFault]) -> None:
        self.spec = spec
        self.faults = tuple(faults)
        super().__init__(
            f'embedder SPEC {spec.model} at {spec.base_url} (dims {spec.dims}) refused: '
            + '; '.join(f'{fault.kind.value}: {fault.detail}' for fault in self.faults)
        )

    def to_error_dict(self) -> dict[str, Any]:
        return {
            'error_type': type(self).__name__,
            'error': str(self),
            'spec': self.spec.model_dump(),
            'faults': [fault.as_status() for fault in self.faults],
        }


class SpecEmbedError(RuntimeError):
    """A batch could not be embedded within the attempt bound, or failed unretryably."""

    def __init__(self, *, attempts: int, batch_size: int, cause: BaseException) -> None:
        self.attempts = attempts
        self.batch_size = batch_size
        super().__init__(
            f'embedding a batch of {batch_size} texts failed after {attempts} attempt(s): '
            f'{type(cause).__name__}: {cause}'
        )


class SpecResponseError(RuntimeError):
    """The endpoint answered with the wrong number of vectors, or a vector of the wrong width."""


class SpecClient:
    """Validates and embeds against one SPEC; use as an async context manager."""

    def __init__(
        self,
        spec: EmbedderSpec,
        *,
        api_key: str,
        batch_size: int = 64,
        concurrency: int = 8,
        attempts: int = 4,
        request_timeout_s: float = 60.0,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        self.spec = spec
        self.batch_size = batch_size
        self.concurrency = concurrency
        self._api_key = api_key
        self._attempts = attempts
        self._sleep = sleep
        self._client = openai.AsyncOpenAI(
            api_key=api_key,
            base_url=spec.base_url,
            max_retries=0,
            timeout=request_timeout_s,
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self._client.close()

    async def validate(self) -> None:
        embedder = EmbedderConfig(
            model=self.spec.model,
            dimensions=self.spec.dims,
            providers=EmbedderProvidersConfig(
                openai=OpenAIProviderConfig(api_key=self._api_key, api_url=self.spec.base_url),
            ),
        )
        result = await asyncio.to_thread(probe_embedder_endpoint, embedder)
        if not result.ok:
            raise SpecRefused(self.spec, result.faults)

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        batches = [
            list(texts[start:start + self.batch_size])
            for start in range(0, len(texts), self.batch_size)
        ]
        in_flight = asyncio.Semaphore(self.concurrency)

        async def bounded(batch: list[str]) -> list[list[float]]:
            async with in_flight:
                return await self._embed_batch(batch)

        try:
            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(bounded(batch)) for batch in batches]
        except ExceptionGroup as failed:
            first = failed.exceptions[0]
            raise first from first.__cause__
        return [vector for task in tasks for vector in task.result()]

    async def _embed_batch(self, batch: list[str]) -> list[list[float]]:
        for attempt in range(1, self._attempts + 1):
            try:
                response = await self._client.embeddings.create(
                    model=self.spec.model, input=batch, encoding_format='float',
                )
            except _RETRYABLE as exc:
                if attempt == self._attempts:
                    raise SpecEmbedError(
                        attempts=attempt, batch_size=len(batch), cause=exc,
                    ) from exc
                await self._sleep(min(_BACKOFF_BASE_S * 2 ** (attempt - 1), _BACKOFF_CAP_S))
            except openai.APIError as exc:
                raise SpecEmbedError(attempts=attempt, batch_size=len(batch), cause=exc) from exc
            else:
                return self._checked(batch, response)
        raise AssertionError('unreachable: the attempt loop returns or raises')

    def _checked(
        self, batch: list[str], response: openai.types.CreateEmbeddingResponse,
    ) -> list[list[float]]:
        if len(response.data) != len(batch):
            raise SpecResponseError(
                f'{self.spec.base_url} returned {len(response.data)} vectors '
                f'for a batch of {len(batch)} texts'
            )
        vectors = [item.embedding for item in sorted(response.data, key=lambda item: item.index)]
        for vector in vectors:
            if len(vector) != self.spec.dims:
                raise SpecResponseError(
                    f'{self.spec.base_url} returned a vector of width {len(vector)}; '
                    f'the SPEC dims is {self.spec.dims}'
                )
        return vectors
