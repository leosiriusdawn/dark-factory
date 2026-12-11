"""The re-embed engine's SPEC boundary: parsing, endpoint validation and embedding."""

from __future__ import annotations

import asyncio
import json
import socket

import pytest
from _mock_openai_server import mock_openai_server
from _reembed_fixtures import RecordingSleep
from pydantic import ValidationError

from fused_memory.maintenance.reembed.spec import (
    EmbedderSpec,
    SpecClient,
    SpecEmbedError,
    SpecInvalid,
    SpecRefused,
    SpecResponseError,
)

pytestmark = pytest.mark.medium

_MODEL = 'granite-test'
_DIMS = 4
_API_KEY = 'test-key'
_ABSENT = object()


def _spec_json(**overrides: object) -> str:
    body: dict[str, object] = {'model': _MODEL, 'base_url': 'http://127.0.0.1:1/v1', 'dims': _DIMS}
    body.update(overrides)
    return json.dumps({k: v for k, v in body.items() if v is not _ABSENT})


def _spec(base_url: str, *, dims: int = _DIMS) -> EmbedderSpec:
    return EmbedderSpec(model=_MODEL, base_url=base_url, dims=dims)


class SiblingFailed(Exception):
    """The second batch's failure, raised from its backoff so it always follows the first's."""


class BlockThenFailSleep:
    """The first caller blocks until cancelled; the second raises SiblingFailed.

    The second call happens only once both batches have failed once and the first is
    already parked, so the sibling is always cancelled inside its sleep.
    """

    def __init__(self) -> None:
        self.calls = 0
        self.cancelled = 0

    async def __call__(self, delay: float) -> None:
        self.calls += 1
        if self.calls > 1:
            raise SiblingFailed
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled += 1
            raise


def _closed_port_url() -> str:
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    return f'http://127.0.0.1:{port}/v1'


def _served(server, *, width: int = _DIMS) -> None:
    server.served_models = [_MODEL]
    server.embedding_len = width


def _embedding_bodies(server) -> list[dict]:
    return [r['json_body'] for r in server.requests_to('/embeddings')]


def _error(status: int) -> tuple[int, dict]:
    return (status, {'error': {'message': f'status {status}', 'type': 'x', 'code': None}})


class TestEmbedderSpecParse:
    def test_a_full_spec_parses_into_a_frozen_record(self):
        spec = EmbedderSpec.parse(_spec_json())

        assert (spec.model, spec.base_url, spec.dims) == (_MODEL, 'http://127.0.0.1:1/v1', _DIMS)
        assert spec == EmbedderSpec.parse(_spec_json())
        with pytest.raises(ValidationError):
            spec.dims = _DIMS + 1

    @pytest.mark.parametrize(
        ('text', 'field'),
        [
            pytest.param(_spec_json(model=_ABSENT), 'model', id='missing-model'),
            pytest.param(_spec_json(base_url=_ABSENT), 'base_url', id='missing-base_url'),
            pytest.param(_spec_json(dims=_ABSENT), 'dims', id='missing-dims'),
            pytest.param(_spec_json(extra=1), 'extra', id='unknown-key'),
            pytest.param(_spec_json(dims=0), 'dims', id='zero-dims'),
            pytest.param(_spec_json(dims=-3), 'dims', id='negative-dims'),
            pytest.param(_spec_json(model=''), 'model', id='empty-model'),
            pytest.param(_spec_json(base_url=''), 'base_url', id='empty-base_url'),
        ],
    )
    def test_an_invalid_field_raises_spec_invalid_naming_it(self, text, field):
        with pytest.raises(SpecInvalid) as raised:
            EmbedderSpec.parse(text)

        assert field in str(raised.value)

    def test_invalid_json_raises_spec_invalid(self):
        with pytest.raises(SpecInvalid) as raised:
            EmbedderSpec.parse('{"model": ')

        assert 'JSON' in str(raised.value)


class TestSpecClientValidate:
    @pytest.mark.asyncio
    async def test_a_served_model_of_the_spec_width_passes(self):
        with mock_openai_server() as server:
            _served(server)
            async with SpecClient(_spec(server.base_url), api_key=_API_KEY) as client:
                await client.validate()

        assert server.requests_to('/models')
        assert all('dimensions' not in body for body in _embedding_bodies(server))

    @pytest.mark.asyncio
    async def test_an_unlisted_model_is_refused(self):
        with mock_openai_server() as server:
            server.served_models = ['other-model']
            server.embedding_len = _DIMS
            async with SpecClient(_spec(server.base_url), api_key=_API_KEY) as client:
                with pytest.raises(SpecRefused) as raised:
                    await client.validate()

        error = raised.value.to_error_dict()
        assert [fault['kind'] for fault in error['faults']] == ['model_not_served']
        assert (error['error_type'], error['error']) == ('SpecRefused', str(raised.value))

    @pytest.mark.asyncio
    async def test_a_native_width_other_than_dims_is_refused(self):
        with mock_openai_server() as server:
            _served(server, width=_DIMS + 1)
            async with SpecClient(_spec(server.base_url), api_key=_API_KEY) as client:
                with pytest.raises(SpecRefused) as raised:
                    await client.validate()

        fault = raised.value.to_error_dict()['faults'][0]
        assert (fault['kind'], fault['expected'], fault['observed']) == (
            'width_mismatch', _DIMS, _DIMS + 1,
        )

    @pytest.mark.asyncio
    async def test_an_unreachable_endpoint_is_refused(self):
        async with SpecClient(_spec(_closed_port_url()), api_key=_API_KEY) as client:
            with pytest.raises(SpecRefused) as raised:
                await client.validate()

        assert [f.kind.value for f in raised.value.faults] == ['unreachable']

    @pytest.mark.asyncio
    async def test_an_empty_api_key_is_refused(self):
        with mock_openai_server() as server:
            _served(server)
            async with SpecClient(_spec(server.base_url), api_key='') as client:
                with pytest.raises(SpecRefused) as raised:
                    await client.validate()

        assert [f.kind.value for f in raised.value.faults] == ['not_configured']
        assert server.requests == []


class TestSpecClientEmbed:
    @pytest.mark.asyncio
    async def test_it_returns_one_vector_per_text_in_input_order(self):
        reversed_body = {
            'object': 'list',
            'data': [
                {'object': 'embedding', 'index': i, 'embedding': [float(i)] * _DIMS}
                for i in (2, 1, 0)
            ],
            'model': _MODEL,
            'usage': {'prompt_tokens': 1, 'total_tokens': 1},
        }
        with mock_openai_server() as server:
            server.set_response('/embeddings', reversed_body)
            async with SpecClient(_spec(server.base_url), api_key=_API_KEY) as client:
                vectors = await client.embed(['a', 'b', 'c'])

        assert vectors == [[0.0] * _DIMS, [1.0] * _DIMS, [2.0] * _DIMS]

    @pytest.mark.asyncio
    async def test_it_batches_and_sends_exactly_the_given_strings_without_dimensions(self):
        texts = [f'text {i}\nwith newline' for i in range(7)]
        with mock_openai_server() as server:
            _served(server)
            async with SpecClient(
                _spec(server.base_url), api_key=_API_KEY, batch_size=3, concurrency=2,
            ) as client:
                vectors = await client.embed(texts)

        bodies = _embedding_bodies(server)
        assert len(vectors) == len(texts)
        assert all(len(body['input']) <= 3 for body in bodies)
        assert sorted(s for body in bodies for s in body['input']) == sorted(texts)
        assert all('dimensions' not in body for body in bodies)
        assert all(body['model'] == _MODEL for body in bodies)

    @pytest.mark.asyncio
    async def test_no_texts_sends_no_request(self):
        with mock_openai_server() as server:
            async with SpecClient(_spec(server.base_url), api_key=_API_KEY) as client:
                assert await client.embed([]) == []

        assert server.requests == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', [500, 429])
    async def test_a_retryable_status_is_retried_up_to_the_attempt_bound(self, status):
        sleep = RecordingSleep()
        with mock_openai_server() as server:
            server.set_response_sequence('/embeddings', [_error(status)])
            async with SpecClient(
                _spec(server.base_url), api_key=_API_KEY, attempts=3, batch_size=2, sleep=sleep,
            ) as client:
                with pytest.raises(SpecEmbedError) as raised:
                    await client.embed(['a', 'b'])

        assert len(server.requests_to('/embeddings')) == 3
        assert len(sleep.delays) == 2
        assert (raised.value.attempts, raised.value.batch_size) == (3, 2)

    @pytest.mark.asyncio
    async def test_a_retry_that_then_succeeds_returns_the_vectors(self):
        sleep = RecordingSleep()
        with mock_openai_server() as server:
            ok = (200, {
                'object': 'list',
                'data': [{'object': 'embedding', 'index': 0, 'embedding': [0.5] * _DIMS}],
                'model': _MODEL,
                'usage': {'prompt_tokens': 1, 'total_tokens': 1},
            })
            server.set_response_sequence('/embeddings', [_error(500), ok])
            async with SpecClient(
                _spec(server.base_url), api_key=_API_KEY, attempts=3, sleep=sleep,
            ) as client:
                vectors = await client.embed(['a'])

        assert vectors == [[0.5] * _DIMS]
        assert len(sleep.delays) == 1

    @pytest.mark.asyncio
    async def test_a_connection_failure_is_retried_up_to_the_attempt_bound(self):
        sleep = RecordingSleep()
        async with SpecClient(
            _spec(_closed_port_url()), api_key=_API_KEY, attempts=2, sleep=sleep,
        ) as client:
            with pytest.raises(SpecEmbedError) as raised:
                await client.embed(['a'])

        assert raised.value.attempts == 2
        assert len(sleep.delays) == 1

    @pytest.mark.asyncio
    async def test_a_400_is_not_retried(self):
        sleep = RecordingSleep()
        with mock_openai_server() as server:
            server.set_response_sequence('/embeddings', [_error(400)])
            async with SpecClient(
                _spec(server.base_url), api_key=_API_KEY, attempts=4, sleep=sleep,
            ) as client:
                with pytest.raises(SpecEmbedError) as raised:
                    await client.embed(['a'])

        assert len(server.requests_to('/embeddings')) == 1
        assert sleep.delays == []
        assert raised.value.attempts == 1

    @pytest.mark.asyncio
    async def test_a_failed_batch_cancels_its_siblings_before_the_error_propagates(self):
        sleep = BlockThenFailSleep()
        with mock_openai_server() as server:
            server.set_response_sequence('/embeddings', [_error(500)])
            async with SpecClient(
                _spec(server.base_url), api_key=_API_KEY, attempts=4, batch_size=1, concurrency=2, sleep=sleep,
            ) as client:
                with pytest.raises(SiblingFailed):
                    await client.embed(['a', 'b'])

        assert sleep.cancelled == 1

    @pytest.mark.asyncio
    async def test_a_response_count_other_than_the_batch_is_refused(self):
        one = {
            'object': 'list',
            'data': [{'object': 'embedding', 'index': 0, 'embedding': [0.5] * _DIMS}],
            'model': _MODEL,
            'usage': {'prompt_tokens': 1, 'total_tokens': 1},
        }
        with mock_openai_server() as server:
            server.set_response('/embeddings', one)
            async with SpecClient(_spec(server.base_url), api_key=_API_KEY) as client:
                with pytest.raises(SpecResponseError):
                    await client.embed(['a', 'b'])

    @pytest.mark.asyncio
    async def test_a_vector_not_dims_wide_is_refused(self):
        with mock_openai_server() as server:
            _served(server, width=_DIMS + 1)
            async with SpecClient(_spec(server.base_url), api_key=_API_KEY) as client:
                with pytest.raises(SpecResponseError) as raised:
                    await client.embed(['a'])

        assert str(_DIMS) in str(raised.value) and str(_DIMS + 1) in str(raised.value)
