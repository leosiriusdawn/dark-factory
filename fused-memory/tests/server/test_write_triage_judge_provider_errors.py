"""A transient upstream answer is retried a counted, bounded number of times;
anything else surfaces as itself after one attempt (tasks 8521, 13952).

Driven over a real loopback socket (``_mock_openai_server``), so the SDK
client the production credential path builds is the one under test. The
triage-count class drives that real client over an in-memory transport
instead, because its subject is the count and not the wire. Every
retry wait is configured to zero, or named by a ``retry-after: 0``, so no test
sleeps: the work units counted are the requests the server (or the in-memory
handler) recorded and the verdict's ``attempts``.
"""

from __future__ import annotations

import logging
import types
from typing import Any, NamedTuple
from unittest.mock import AsyncMock, patch

import anthropic
import openai
import pytest
from _mock_openai_server import (
    MockOpenAIServer,
    chat_completion_body,
    mock_openai_server,
    responses_body,
)
from _real_openai_sdk import CannedSequence, real_sdk_over

from fused_memory.server.write_triage import (
    OUTCOME_AMENDED,
    OUTCOME_JUDGE,
    OUTCOME_STORED,
    BandDecision,
    FailOpenStage,
    TriageFailOpenCounter,
    triage_write,
)
from fused_memory.server.write_triage_judge import judge_write
from fused_memory.services.memory_reads import SearchResults
from server.write_triage_harness import T_HIGH, T_LOW, search_candidate

pytestmark = pytest.mark.medium

_RESTATES = '{"verdict": "restates", "candidate_id": "m1"}'
_AMENDS = '{"verdict": "amends", "candidate_id": "m1"}'
_ERROR_BODY = {'error': {'message': 'boom', 'type': 'server_error'}}
_IN_JUDGE_BAND = 0.80
_IN_MEMORY_JUDGE_URL = 'http://judge.test/v1'


def _decision() -> BandDecision:
    return BandDecision(OUTCOME_JUDGE, 'm1', _IN_JUDGE_BAND, T_HIGH, T_LOW)


def _anthropic_message_body(text: str) -> dict[str, Any]:
    return {
        'id': 'msg_mock',
        'type': 'message',
        'role': 'assistant',
        'model': 'mock-model',
        'content': [{'type': 'text', 'text': text}],
        'stop_reason': 'end_turn',
        'stop_sequence': None,
        'usage': {'input_tokens': 3, 'output_tokens': 4},
    }


class _Arm(NamedTuple):
    """One judge arm: how it is selected, where it posts, and what it raises."""

    provider: str
    client_class: str
    suffix: str
    ok_body: dict[str, Any]
    status_error: type[openai.APIStatusError] | type[anthropic.APIStatusError]
    sdk_appends_v1: bool

    def judge_api_url(self, server: MockOpenAIServer) -> str:
        if self.sdk_appends_v1:
            return f'http://{server.host}:{server.port}'
        return server.base_url


_ARMS = {
    'responses': _Arm(
        provider='openai', client_class='openai', suffix='/responses',
        ok_body=responses_body(_RESTATES), status_error=openai.APIStatusError,
        sdk_appends_v1=False,
    ),
    'chat': _Arm(
        provider='openai', client_class='openai_generic', suffix='/chat/completions',
        ok_body=chat_completion_body(_RESTATES), status_error=openai.APIStatusError,
        sdk_appends_v1=False,
    ),
    'anthropic': _Arm(
        provider='anthropic', client_class='openai', suffix='/messages',
        ok_body=_anthropic_message_body(_RESTATES), status_error=anthropic.APIStatusError,
        sdk_appends_v1=True,
    ),
}


def _service(
    arm: _Arm, judge_api_url: str, **write_triage: object,
) -> types.SimpleNamespace:
    """A memory service whose judge reaches *judge_api_url* through the production credential path.

    The explicit ``api_key`` matters: a dispatched shell has no ``OPENAI_API_KEY``.
    Retries wait zero seconds unless *write_triage* overrides it.
    """
    return types.SimpleNamespace(
        config=types.SimpleNamespace(
            write_triage=types.SimpleNamespace(
                judge_provider=arm.provider,
                judge_model='test-model',
                judge_api_url=judge_api_url,
                t_high=T_HIGH,
                t_low=T_LOW,
                **({'judge_retry_base_delay_seconds': 0.0} | write_triage),
            ),
            llm=types.SimpleNamespace(
                provider=arm.provider,
                model='test-model',
                client_class=arm.client_class,
                providers=types.SimpleNamespace(**{
                    arm.provider: types.SimpleNamespace(api_key='sk-test', api_url=None),
                }),
            ),
        ),
    )


async def _judge(arm: _Arm, server: MockOpenAIServer, **write_triage: object) -> Any:
    return await judge_write(
        memory_service=_service(arm, arm.judge_api_url(server), **write_triage),
        content='c', project_id='p',
        decision=_decision(), candidates=[search_candidate(score=_IN_JUDGE_BAND)],
    )


class TestEachJudgeArmRetriesOnlyATransientAnswer:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('arm_id', list(_ARMS))
    async def test_a_503_then_a_502_then_an_answer_is_one_verdict_after_three_attempts(
        self, arm_id: str,
    ) -> None:
        arm = _ARMS[arm_id]
        with mock_openai_server() as server:
            server.set_response_sequence(
                arm.suffix, [(503, _ERROR_BODY), (502, _ERROR_BODY), (200, arm.ok_body)],
            )

            verdict = await _judge(arm, server)

            assert verdict.candidate_id == 'm1'
            assert verdict.attempts == 3
            assert len(server.requests_to(arm.suffix)) == 3

    @pytest.mark.asyncio
    @pytest.mark.parametrize('arm_id', list(_ARMS))
    async def test_a_429_naming_no_retry_after_is_raised_after_one_request(
        self, arm_id: str,
    ) -> None:
        arm = _ARMS[arm_id]
        with mock_openai_server() as server:
            server.set_response_sequence(arm.suffix, [(429, _ERROR_BODY), (200, arm.ok_body)])

            with pytest.raises(arm.status_error) as excinfo:
                await _judge(arm, server)

            assert excinfo.value.status_code == 429
            assert len(server.requests_to(arm.suffix)) == 1

    @pytest.mark.asyncio
    async def test_a_429_naming_its_retry_after_is_retried(self) -> None:
        arm = _ARMS['responses']
        with mock_openai_server() as server:
            server.set_response_sequence(
                arm.suffix,
                [(429, _ERROR_BODY, {'retry-after': '0'}), (200, arm.ok_body)],
            )

            verdict = await _judge(arm, server)

            assert verdict.attempts == 2
            assert len(server.requests_to(arm.suffix)) == 2

    @pytest.mark.asyncio
    async def test_one_configured_attempt_makes_one_request(self) -> None:
        arm = _ARMS['responses']
        with mock_openai_server() as server:
            server.set_response_sequence(arm.suffix, [(503, _ERROR_BODY), (200, arm.ok_body)])

            with pytest.raises(openai.InternalServerError):
                await _judge(arm, server, judge_max_attempts=1)

            assert len(server.requests_to(arm.suffix)) == 1

    @pytest.mark.asyncio
    async def test_a_retry_after_ending_past_the_judge_budget_is_not_waited_for(self) -> None:
        """The header names twice the default 15 s budget, so host speed cannot flip it."""
        arm = _ARMS['responses']
        with mock_openai_server() as server:
            server.set_response_sequence(
                arm.suffix,
                [(503, _ERROR_BODY, {'retry-after': '30'}), (200, arm.ok_body)],
            )

            with pytest.raises(openai.InternalServerError):
                await _judge(arm, server)

            assert len(server.requests_to(arm.suffix)) == 1

    @pytest.mark.timing(
        reason='a retry gets only what remains of the judge budget, not a fresh one',
    )
    @pytest.mark.asyncio
    async def test_a_retry_is_cut_off_at_the_judge_budget(self) -> None:
        """The 503 spends a third of the 3 s budget waiting; the answer then trickles for 2.4 s.

        What remains (at most 2 s) is shorter than the trickle, so the retry
        times out. A retry handed a fresh 3 s budget would outlast the trickle
        and return a verdict. A first judged write warms the SDK's lazy imports,
        so the 503 arrives early enough for its 1 s wait to fit in the budget.
        """
        arm = _ARMS['responses']
        with mock_openai_server() as server:
            server.set_response(arm.suffix, arm.ok_body)
            await _judge(arm, server)
            server.set_response_sequence(
                arm.suffix,
                [(503, _ERROR_BODY, {'retry-after': '1'}), (200, arm.ok_body)],
            )
            server.trickle(arm.suffix, interval_s=0.3)

            with pytest.raises(TimeoutError) as excinfo:
                await _judge(arm, server, judge_timeout_seconds=3.0)

            assert len(server.requests_to(arm.suffix)) == 3
        assert excinfo.value.__notes__ == [
            'gave up after 2 attempts: InternalServerError, TimeoutError',
        ]


class TestTriageCountsOneOutcomePerWrite:
    @staticmethod
    async def _triage(counter: TriageFailOpenCounter) -> BandDecision:
        service = _service(_ARMS['responses'], _IN_MEMORY_JUDGE_URL)
        service.search = AsyncMock(
            return_value=SearchResults([search_candidate(score=_IN_JUDGE_BAND)]),
        )
        return await triage_write(
            service, content='c', project_id='p', counter=counter, judge=judge_write,
        )

    @pytest.mark.asyncio
    async def test_two_503s_then_an_answer_is_a_judged_write_with_no_fail_open(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        counter = TriageFailOpenCounter()
        upstream = CannedSequence(
            [(503, _ERROR_BODY), (503, _ERROR_BODY), (200, responses_body(_AMENDS))],
        )

        with patch('openai.AsyncOpenAI', side_effect=real_sdk_over(upstream)), \
                caplog.at_level(logging.INFO, logger='fused_memory.server.write_triage_judge'):
            decision = await self._triage(counter)

        assert len(upstream.requests_to('/responses')) == 3
        assert decision.outcome == OUTCOME_AMENDED
        assert decision.fail_open_stage is None
        assert counter.live_count() == 0
        [record] = [
            r for r in caplog.records
            if r.name == 'fused_memory.server.write_triage_judge'
            and r.levelno == logging.INFO and '3 attempts' in r.getMessage()
        ]
        assert 'InternalServerError' in record.getMessage()

    @pytest.mark.asyncio
    async def test_a_sustained_outage_is_one_fail_open_naming_the_provider_error(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        counter = TriageFailOpenCounter()
        upstream = CannedSequence([(503, _ERROR_BODY)])

        with patch('openai.AsyncOpenAI', side_effect=real_sdk_over(upstream)), \
                caplog.at_level(logging.WARNING, logger='fused_memory.server.write_triage'):
            decision = await self._triage(counter)

        assert len(upstream.requests_to('/responses')) == 3
        assert decision.outcome == OUTCOME_STORED
        assert decision.fail_open_stage is FailOpenStage.JUDGE
        assert counter.live_count() == 1
        [record] = [
            r for r in caplog.records
            if 'write_triage fail-open at stage=judge' in r.getMessage()
        ]
        assert 'exc=InternalServerError' in record.getMessage()
        assert record.exc_info is not None
        raised = record.exc_info[1]
        assert isinstance(raised, openai.InternalServerError)
        assert any('3 attempts' in note for note in raised.__notes__)
