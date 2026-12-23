"""One blind reader, one frozen question (PRD plans/write-triage-shadow-prd.md §4, leaf ε).

Drives ``maintenance/triage_readers.py::ask_reader`` with the replayable
transports of ``tests/_triage_audit_fixtures.py`` (synthetic recorded bodies,
see ``tests/fixtures/triage_audit/PROVENANCE.md``) and a scripted double for
the reply shapes no recorded body covers.
"""

from __future__ import annotations

import hashlib
import json
import unicodedata
from dataclasses import dataclass, field
from typing import Any

import anthropic
import pytest
from _triage_audit_fixtures import (
    CHILD_TEXT,
    HANG,
    LOSS_SPAN,
    PARENT_TEXT,
    QUESTION_FILES,
    ReplayReaderCall,
    calibration_text,
    http_error,
)

from fused_memory.config.schema import PlanRouteConfig
from fused_memory.config.triage_audit import (
    AstraRouteConfig,
    OpusRouteConfig,
    TriageAuditConfig,
)
from fused_memory.llm.openai_responses import ResponsesReply, TokenUsage
from fused_memory.maintenance import link_adjudicator, triage_readers
from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.triage_readers import (
    ANSWER_FAULTS,
    QUESTIONS_DIGEST,
    ROUTE_FAULTS,
    Binary,
    Clutter,
    HarmReading,
    MembershipReading,
    ModelFamily,
    Question,
    QuoteField,
    QuoteRef,
    ReaderFault,
    ReaderId,
    ReaderItem,
    ReaderReply,
    ReaderRoute,
    RenderedReading,
    RouteRefused,
    Scope,
    ask_reader,
    build_routes,
    normalized,
    questions_digest,
    system_text,
)
from fused_memory.services.provider_billing import classify_billing_exhaustion

ITEM = 'itm-7f3a91c2'
# A timeout the transport tests only forward and compare; nothing waits on it.
FORWARDED_TIMEOUT_S = 3.0
#: An OpenAI-compatible proxy on the loopback, as the plan route names it.
PROXY = 'http://127.0.0.1:8090/v1'
SOURCE_1 = 'mem-src-1'
SOURCE_2 = 'mem-src-2'
RENDERED = (
    f'{PARENT_TEXT}\n\nRelated note (separate record) · {SOURCE_1}\n'
    'Rotating the signing key also needs a grace period.'
)


def route(reader: ReaderId, *, timeout: float = 5.0, plan_billed: bool = False) -> ReaderRoute:
    base_url = 'http://127.0.0.1:8787' if reader is ReaderId.OPUS else None
    return ReaderRoute(
        reader=reader, base_url=base_url, api_key='synthetic-key',
        call_timeout_seconds=timeout, throttle_floor_seconds=60.0, plan_billed=plan_billed,
    )


def spent_allowance_429(reader: str, code: str) -> Exception:
    """A 429 whose body names a spent allowance *code*, as ``services/provider_billing.py`` reads one."""
    body = {'error': {'type': code, 'code': code, 'message': 'synthetic spent allowance'}}
    return http_error(reader, {'status': 429, 'body': body})


def pair_item(child: str = CHILD_TEXT, parent: str = PARENT_TEXT) -> ReaderItem:
    return ReaderItem(item_id=ITEM, child_text=child, parent_text=parent)


def rendered_item(*, preview_ids: tuple[str, ...] = (SOURCE_1,), child: str = CHILD_TEXT) -> ReaderItem:
    return ReaderItem(
        item_id=ITEM, child_text=child, rendered_text=RENDERED, preview_ids=preview_ids,
    )


def item_for(question: Question) -> ReaderItem:
    return rendered_item() if question is Question.RENDERED else pair_item()


@dataclass
class ScriptedCall:
    """A ReaderCall answering every request with one scripted reply text."""

    text: str
    resolved_model: str | None = 'claude-opus-5-5'
    usage: TokenUsage | None = TokenUsage(1800, 90)
    incomplete: bool = False
    requests: list[dict[str, Any]] = field(default_factory=list)

    async def __call__(
        self, *, model: str, system: str, user: str, max_output_tokens: int, timeout: float,
    ) -> ReaderReply:
        self.requests.append({'model': model, 'system': system, 'user': user})
        return ReaderReply(
            text=self.text.replace('{{ITEM_ID}}', ITEM), resolved_model=self.resolved_model,
            usage=self.usage, incomplete=self.incomplete,
        )


def harm_line(**fields: Any) -> str:
    body: dict[str, Any] = {'id': '{{ITEM_ID}}', 'home': 'YES', 'conflict': 'NO', 'loss': 'NO'}
    body.update(fields)
    body.setdefault('reason', 'Both describe key rotation.')
    return json.dumps({key: value for key, value in body.items() if value is not None})


def rendered_line(**fields: Any) -> str:
    body: dict[str, Any] = {
        'id': '{{ITEM_ID}}', 'missing_detail': 'NO',
        'previews': [{'source_id': SOURCE_1, 'clutter': 'USEFUL'}],
    }
    body.update(fields)
    body.setdefault('reason', 'The preview shows the grace flag.')
    return json.dumps({key: value for key, value in body.items() if value is not None})


def nfc_sha(text: str) -> str:
    return hashlib.sha256(normalized(text).encode('utf-8')).hexdigest()


class TestReaders:
    def test_two_readers_of_two_families_with_fixed_models(self):
        assert ReaderId.OPUS.model == 'claude-opus-5-5'
        assert ReaderId.ASTRA.model == 'gpt-6.3-astra'
        assert ReaderId.OPUS.family is ModelFamily.ANTHROPIC
        assert ReaderId.ASTRA.family is ModelFamily.OPENAI
        assert route(ReaderId.ASTRA).model == 'gpt-6.3-astra'

    def test_a_route_never_shows_its_key(self):
        assert 'synthetic-key' not in repr(route(ReaderId.OPUS))


class TestMembership:
    @pytest.mark.asyncio
    async def test_the_reader_is_asked_the_sweeps_exact_question(self):
        call = ReplayReaderCall.answering('opus')

        outcome = await ask_reader(route(ReaderId.OPUS), Question.MEMBERSHIP, pair_item(), call=call)

        (request,) = call.requests
        brief = link_adjudicator.RATER_BRIEF_PATH.read_text()
        assert request['system'] == link_adjudicator.render_system_prompt(brief)
        shard = link_adjudicator.Shard(
            model='claude-opus-5-5',
            items=(link_adjudicator.ShardItem(ITEM, CHILD_TEXT, PARENT_TEXT),),
        )
        assert request['user'] == link_adjudicator.render_user_prompt(shard)
        assert request['model'] == 'claude-opus-5-5'
        assert outcome.fault is None
        assert outcome.reading == MembershipReading(verdict=Verdict.SAME)

    @pytest.mark.asyncio
    async def test_astra_answers_the_same_question(self):
        call = ReplayReaderCall.answering('astra')

        outcome = await ask_reader(route(ReaderId.ASTRA), Question.MEMBERSHIP, pair_item(), call=call)

        assert call.requests[0]['model'] == 'gpt-6.3-astra'
        assert outcome.reading == MembershipReading(verdict=Verdict.EXTENDS)
        assert outcome.resolved_model == 'gpt-6.3-astra-2026-11-15'

    @pytest.mark.asyncio
    async def test_an_answer_for_another_item_id_is_malformed(self):
        reply = json.dumps({'verdicts': [{'id': 'other', 'verdict': 'SAME', 'reason': 'r'}]})

        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.MEMBERSHIP, pair_item(), call=ScriptedCall(reply),
        )

        assert outcome.reading is None
        assert outcome.fault is ReaderFault.MALFORMED

    @pytest.mark.asyncio
    async def test_a_membership_reply_repeating_a_key_is_malformed(self):
        reply = (
            '{"verdicts": [{"id": "{{ITEM_ID}}", "verdict": "SAME", "verdict": "UNRELATED", '
            '"reason": "r"}]}'
        )

        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.MEMBERSHIP, pair_item(), call=ScriptedCall(reply),
        )

        assert outcome.fault is ReaderFault.MALFORMED


class TestHarm:
    @pytest.mark.asyncio
    async def test_a_valid_line_parses_with_its_loss_spans_located_in_the_child(self):
        call = ReplayReaderCall.answering('opus')

        outcome = await ask_reader(route(ReaderId.OPUS), Question.HARM, pair_item(), call=call)

        assert call.requests[0]['system'].startswith(
            calibration_text('write_triage_rater_brief_v2.md').rstrip(),
        )
        reading = outcome.reading
        assert isinstance(reading, HarmReading)
        assert (reading.home, reading.conflict, reading.loss) == (Binary.YES, Binary.NO, Binary.YES)
        assert reading.scope is None and reading.action_changing is None
        assert reading.conflict_quote is None
        assert reading.loss_spans == (
            QuoteRef(
                field=QuoteField.CHILD,
                start=normalized(CHILD_TEXT).index(LOSS_SPAN),
                length=len(LOSS_SPAN),
                sha256=nfc_sha(LOSS_SPAN),
            ),
        )

    @pytest.mark.asyncio
    async def test_astra_loss_no_carries_no_spans(self):
        outcome = await ask_reader(
            route(ReaderId.ASTRA), Question.HARM, pair_item(), call=ReplayReaderCall.answering('astra'),
        )

        reading = outcome.reading
        assert isinstance(reading, HarmReading)
        assert reading.loss is Binary.NO
        assert reading.loss_spans == ()

    @pytest.mark.asyncio
    async def test_a_conflict_carries_its_follow_ups_and_both_quotes(self):
        reply = harm_line(
            conflict='YES', loss=None, scope='CENTRAL', action_changing='YES',
            conflict_quote={'parent': 'draining the worker pool first', 'child': LOSS_SPAN},
        )

        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(), call=ScriptedCall(reply),
        )

        reading = outcome.reading
        assert isinstance(reading, HarmReading)
        assert reading.conflict is Binary.YES
        assert reading.scope is Scope.CENTRAL
        assert reading.action_changing is Binary.YES
        assert reading.loss is None
        assert reading.conflict_quote is not None
        parent_ref, child_ref = reading.conflict_quote
        assert parent_ref.field is QuoteField.PARENT
        assert parent_ref.start == normalized(PARENT_TEXT).index('draining the worker pool first')
        assert child_ref.field is QuoteField.CHILD

    @pytest.mark.parametrize('fields', [
        {'scope': 'CENTRAL'},  # a follow-up of CONFLICT YES under CONFLICT NO
        {'conflict': 'YES', 'loss': None, 'action_changing': 'NO',
         'conflict_quote': {'parent': 'keyctl', 'child': 'keyctl'}},  # no scope
        {'loss': None},  # HOME YES and CONFLICT NO need LOSS
        {'home': 'NO'},  # LOSS without HOME YES
        {'loss': 'YES'},  # LOSS YES needs loss_spans
        {'loss_spans': [LOSS_SPAN]},  # spans under LOSS NO
        {'home': True},  # a bool where a word belongs
        {'home': 'MAYBE'},
        {'conflict_quote': None, 'conflict': 'YES', 'loss': None, 'scope': 'CENTRAL',
         'action_changing': 'NO'},  # no quote
        {'surprise': 'x'},
        {'unclear_reason': 'nothing is cut'},  # an unclear_reason with no UNCLEAR
        {'id': 'another-item'},
    ])
    @pytest.mark.asyncio
    async def test_a_line_off_the_brief_is_malformed(self, fields: dict[str, Any]):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(), call=ScriptedCall(harm_line(**fields)),
        )

        assert outcome.reading is None
        assert outcome.fault is ReaderFault.MALFORMED

    @pytest.mark.parametrize('text', [
        '{"id": "{{ITEM_ID}}", "home": "YES", "conflict": "NO", "loss": "NO"}',  # no reason
        '{"id": "{{ITEM_ID}}", "home": "YES", "conflict": "NO", "loss": NaN, "reason": "r"}',
        '[]',
        '',
        'The pair is about key rotation.',
    ])
    @pytest.mark.asyncio
    async def test_a_reply_that_is_not_one_complete_object_is_malformed(self, text: str):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(), call=ScriptedCall(text),
        )

        assert outcome.fault is ReaderFault.MALFORMED

    @pytest.mark.asyncio
    async def test_a_repeated_key_is_malformed(self):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(),
            call=ReplayReaderCall.answering('opus', harm='opus_duplicate_keys.json'),
        )

        assert outcome.fault is ReaderFault.MALFORMED

    @pytest.mark.asyncio
    async def test_a_quote_not_in_the_original_text_is_invalid_evidence_never_a_no(self):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(),
            call=ReplayReaderCall.answering('opus', harm='opus_non_verbatim_quote.json'),
        )

        assert outcome.reading is None
        assert outcome.fault is ReaderFault.INVALID_EVIDENCE

    @pytest.mark.asyncio
    async def test_a_conflict_quote_from_the_wrong_text_is_invalid_evidence(self):
        reply = harm_line(
            conflict='YES', loss=None, scope='SECONDARY', action_changing='NO',
            conflict_quote={'parent': LOSS_SPAN, 'child': LOSS_SPAN},
        )

        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(), call=ScriptedCall(reply),
        )

        assert outcome.fault is ReaderFault.INVALID_EVIDENCE

    @pytest.mark.asyncio
    async def test_quotes_match_after_nfc_and_whitespace_collapse_only(self):
        decomposed = unicodedata.normalize('NFD', 'café')
        child = f'Rotate with keyctl\n   rotate --all   on the {decomposed} host.'
        quote = 'keyctl rotate --all on the café host'

        found = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(child=child),
            call=ScriptedCall(harm_line(loss='YES', loss_spans=[quote])),
        )
        respelled = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(child=child),
            call=ScriptedCall(harm_line(loss='YES', loss_spans=['KEYCTL rotate --all on the cafe host'])),
        )

        assert isinstance(found.reading, HarmReading)
        assert found.reading.loss_spans[0].sha256 == nfc_sha(quote)
        assert respelled.fault is ReaderFault.INVALID_EVIDENCE

    @pytest.mark.asyncio
    async def test_unclear_is_kept_as_unclear(self):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(),
            call=ReplayReaderCall.answering('opus', harm='opus_harm_unclear.json'),
        )

        reading = outcome.reading
        assert isinstance(reading, HarmReading)
        assert reading.conflict is Binary.UNCLEAR
        assert reading.loss is None
        assert reading.unclear is True

    def test_normalized_is_nfc_and_collapsed_whitespace(self):
        assert normalized(' á\n\tb  c ') == 'á b c'


class TestRendered:
    @pytest.mark.asyncio
    async def test_the_rubric_is_asked_of_the_rendering_with_one_word_per_preview(self):
        call = ReplayReaderCall.answering('opus')

        outcome = await ask_reader(route(ReaderId.OPUS), Question.RENDERED, rendered_item(), call=call)

        (request,) = call.requests
        assert request['system'].startswith(calibration_text('triage_preview_rubric.md').rstrip())
        assert RENDERED in request['user'] and CHILD_TEXT in request['user']
        assert request['user'] == f'ITEM {ITEM}\nCHILD: {CHILD_TEXT}\nRENDERED:\n{RENDERED}'
        reading = outcome.reading
        assert isinstance(reading, RenderedReading)
        assert reading.missing_detail is Binary.NO
        assert reading.missing_quote is None
        assert dict(reading.previews) == {SOURCE_1: Clutter.USEFUL}

    @pytest.mark.asyncio
    async def test_astra_may_call_a_preview_distracting(self):
        outcome = await ask_reader(
            route(ReaderId.ASTRA), Question.RENDERED, rendered_item(),
            call=ReplayReaderCall.answering('astra'),
        )

        assert isinstance(outcome.reading, RenderedReading)
        assert dict(outcome.reading.previews) == {SOURCE_1: Clutter.DISTRACTING}

    @pytest.mark.asyncio
    async def test_the_preview_ids_must_be_exactly_those_the_rendering_showed(self):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.RENDERED, rendered_item(preview_ids=(SOURCE_1, SOURCE_2)),
            call=ReplayReaderCall.answering('opus'),
        )

        assert outcome.reading is None
        assert outcome.fault is ReaderFault.MALFORMED

    @pytest.mark.asyncio
    async def test_a_preview_rated_twice_is_malformed(self):
        twice = [{'source_id': SOURCE_1, 'clutter': 'USEFUL'}] * 2

        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.RENDERED, rendered_item(),
            call=ScriptedCall(rendered_line(previews=twice)),
        )

        assert outcome.fault is ReaderFault.MALFORMED

    @pytest.mark.asyncio
    async def test_a_missing_quote_is_located_in_the_child(self):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.RENDERED, rendered_item(),
            call=ScriptedCall(rendered_line(missing_detail='YES', missing_quote=LOSS_SPAN)),
        )

        reading = outcome.reading
        assert isinstance(reading, RenderedReading)
        assert reading.missing_detail is Binary.YES
        assert reading.missing_quote == QuoteRef(
            QuoteField.CHILD, normalized(CHILD_TEXT).index(LOSS_SPAN), len(LOSS_SPAN), nfc_sha(LOSS_SPAN),
        )

    @pytest.mark.asyncio
    async def test_a_missing_quote_found_only_in_the_rendering_is_invalid_evidence(self):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.RENDERED, rendered_item(),
            call=ScriptedCall(rendered_line(
                missing_detail='YES', missing_quote='draining the worker pool first',
            )),
        )

        assert outcome.fault is ReaderFault.INVALID_EVIDENCE

    @pytest.mark.parametrize('fields', [
        {'missing_detail': 'YES'},  # no quote
        {'missing_quote': LOSS_SPAN},  # a quote under NO
        {'previews': [{'source_id': SOURCE_1, 'clutter': 'NOISY'}]},
        {'previews': [{'source_id': SOURCE_1}]},
        {'previews': 'USEFUL'},
    ])
    @pytest.mark.asyncio
    async def test_a_line_off_the_rubric_is_malformed(self, fields: dict[str, Any]):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.RENDERED, rendered_item(),
            call=ScriptedCall(rendered_line(**fields)),
        )

        assert outcome.fault is ReaderFault.MALFORMED

    @pytest.mark.asyncio
    async def test_an_item_without_its_questions_text_is_refused(self):
        with pytest.raises(ValueError, match='rendered'):
            await ask_reader(
                route(ReaderId.OPUS), Question.RENDERED, pair_item(), call=ScriptedCall('{}'),
            )
        with pytest.raises(ValueError, match='parent'):
            await ask_reader(
                route(ReaderId.OPUS), Question.HARM, rendered_item(), call=ScriptedCall('{}'),
            )


class TestReplyFaults:
    @pytest.mark.asyncio
    async def test_an_incomplete_reply_is_incomplete(self):
        outcome = await ask_reader(
            route(ReaderId.ASTRA), Question.HARM, pair_item(),
            call=ReplayReaderCall.answering('astra', harm='astra_incomplete.json'),
        )

        assert outcome.fault is ReaderFault.INCOMPLETE

    @pytest.mark.asyncio
    async def test_another_model_answering_is_model_drift(self):
        outcome = await ask_reader(
            route(ReaderId.ASTRA), Question.HARM, pair_item(),
            call=ReplayReaderCall.answering('astra', harm='astra_drifted_model.json'),
        )

        assert outcome.fault is ReaderFault.MODEL_DRIFT
        assert outcome.resolved_model == 'gpt-6.2-astra-2026-09-01'

    @pytest.mark.parametrize(('resolved', 'fault'), [
        ('claude-opus-5-5', None),
        ('claude-opus-5-5-20261101', None),
        ('claude-opus-5-5-2026-11-01', None),
        ('claude-opus-5-5-fast', ReaderFault.MODEL_DRIFT),
        ('claude-sonnet-5', ReaderFault.MODEL_DRIFT),
        (None, ReaderFault.MODEL_DRIFT),
    ])
    @pytest.mark.asyncio
    async def test_the_route_model_or_a_dated_snapshot_of_it(
        self, resolved: str | None, fault: ReaderFault | None,
    ):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(),
            call=ScriptedCall(harm_line(), resolved_model=resolved),
        )

        assert outcome.fault is fault

    @pytest.mark.asyncio
    async def test_absent_usage_is_missing_usage(self):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(),
            call=ScriptedCall(harm_line(), usage=None),
        )

        assert outcome.fault is ReaderFault.MISSING_USAGE


class TestTransportFaults:
    @pytest.mark.asyncio
    async def test_a_429_backs_off_for_its_retry_after(self):
        call = ReplayReaderCall.answering('opus', harm='opus_throttled.json')

        outcome = await ask_reader(route(ReaderId.OPUS), Question.HARM, pair_item(), call=call)

        assert outcome.fault is ReaderFault.THROTTLED
        assert outcome.retry_after == 120.0
        assert len(call.requests) == 1

    @pytest.mark.asyncio
    async def test_a_short_retry_after_is_raised_to_the_throttle_floor(self):
        call = ReplayReaderCall.answering('astra', harm='astra_throttled.json')

        outcome = await ask_reader(route(ReaderId.ASTRA), Question.HARM, pair_item(), call=call)

        assert outcome.fault is ReaderFault.THROTTLED
        assert outcome.retry_after == 60.0
        assert len(call.requests) == 1

    @pytest.mark.parametrize(('reader', 'status'), [
        ('opus', 401), ('opus', 403), ('astra', 401), ('astra', 403),
    ])
    @pytest.mark.asyncio
    async def test_a_refused_key_is_authentication(self, reader: str, status: int):
        error = http_error(reader, {'status': status, 'body': {'error': {'message': 'no'}}})
        call = ReplayReaderCall.answering(reader, harm=error)

        outcome = await ask_reader(route(ReaderId(reader)), Question.HARM, pair_item(), call=call)

        assert outcome.fault is ReaderFault.AUTHENTICATION
        assert outcome.retry_after is None
        assert len(call.requests) == 1

    @pytest.mark.asyncio
    @pytest.mark.timing(reason='the route timeout expiring is the behaviour under test')
    async def test_a_hung_call_is_late_after_its_timeout(self):
        call = ReplayReaderCall.answering('opus', harm=HANG)

        outcome = await ask_reader(
            route(ReaderId.OPUS, timeout=0.05), Question.HARM, pair_item(), call=call,
        )

        assert outcome.fault is ReaderFault.LATE
        assert len(call.requests) == 1

    @pytest.mark.asyncio
    async def test_an_sdk_timeout_is_late(self):
        import httpx

        error = anthropic.APITimeoutError(request=httpx.Request('POST', 'http://127.0.0.1:8787'))
        call = ReplayReaderCall.answering('opus', harm=error)

        outcome = await ask_reader(route(ReaderId.OPUS), Question.HARM, pair_item(), call=call)

        assert outcome.fault is ReaderFault.LATE

    @pytest.mark.asyncio
    async def test_a_fault_in_the_code_propagates(self):
        call = ReplayReaderCall.answering('opus', harm=KeyError('bug'))

        with pytest.raises(KeyError):
            await ask_reader(route(ReaderId.OPUS), Question.HARM, pair_item(), call=call)


class TestPlanCap:
    """On a plan-billed route a 429 is the plan's cap: waited out, never a failure.

    Leo's rule (``shared/src/shared/cli_invoke.py``): a cap is deferred and
    retried, never counted against the route or the item. A per-token route's
    429 is outside that rule and keeps its THROTTLED and QUOTA_EXHAUSTED faults.
    """

    @pytest.mark.parametrize(('reader', 'answer', 'billing_named', 'retry_after'), [
        ('opus', 'opus_throttled.json', False, 120.0),
        ('astra', 'astra_throttled.json', False, 60.0),
        ('opus', spent_allowance_429('opus', 'usage_limit_reached'), True, 60.0),
        ('astra', spent_allowance_429('astra', 'usage_limit_reached'), True, 60.0),
    ], ids=['opus-rate-limit', 'astra-rate-limit', 'opus-spent', 'astra-spent'])
    @pytest.mark.asyncio
    async def test_any_429_on_a_plan_route_is_plan_capped_with_a_floored_back_off(
        self, reader: str, answer: Any, billing_named: bool, retry_after: float,
    ):
        call = ReplayReaderCall.answering(reader, harm=answer)
        plan = route(ReaderId(reader), plan_billed=True)

        outcome = await ask_reader(plan, Question.HARM, pair_item(), call=call)

        if not isinstance(answer, str):
            assert (classify_billing_exhaustion(answer) is not None) is billing_named
        assert outcome.fault is ReaderFault.PLAN_CAPPED
        assert outcome.reading is None
        assert outcome.retry_after == retry_after
        assert outcome.retry_after is not None
        assert outcome.retry_after >= plan.throttle_floor_seconds
        assert len(call.requests) == 1
        assert outcome.as_record()['fault'] == 'plan_capped'

    @pytest.mark.parametrize(('answer', 'fault', 'retry_after'), [
        ('astra_throttled.json', ReaderFault.THROTTLED, 60.0),
        (spent_allowance_429('astra', 'insufficient_quota'), ReaderFault.QUOTA_EXHAUSTED, None),
    ], ids=['rate-limit', 'spent'])
    @pytest.mark.asyncio
    async def test_a_per_token_routes_429_keeps_its_fault(
        self, answer: Any, fault: ReaderFault, retry_after: float | None,
    ):
        call = ReplayReaderCall.answering('astra', harm=answer)

        outcome = await ask_reader(
            route(ReaderId.ASTRA, plan_billed=False), Question.HARM, pair_item(), call=call,
        )

        assert outcome.fault is fault
        assert outcome.retry_after == retry_after

    @pytest.mark.asyncio
    async def test_a_refused_key_on_a_plan_route_is_still_authentication(self):
        error = http_error('opus', {'status': 401, 'body': {'error': {'message': 'no'}}})
        call = ReplayReaderCall.answering('opus', harm=error)

        outcome = await ask_reader(
            route(ReaderId.OPUS, plan_billed=True), Question.HARM, pair_item(), call=call,
        )

        assert outcome.fault is ReaderFault.AUTHENTICATION

    def test_a_plan_cap_is_a_route_fault_never_an_answer_fault(self):
        assert ReaderFault.PLAN_CAPPED in ROUTE_FAULTS
        assert ReaderFault.PLAN_CAPPED not in ANSWER_FAULTS


class TestBlinding:
    @pytest.mark.asyncio
    async def test_a_request_carries_only_the_item_id_and_its_texts(self):
        calls = {reader: ReplayReaderCall.answering(reader) for reader in ('opus', 'astra')}
        for reader, call in calls.items():
            for question in Question:
                await ask_reader(route(ReaderId(reader)), question, item_for(question), call=call)

        forbidden = [
            'STANDALONE', 'KEEP', 'PREVIEW', 'UNRELATED', 'score', 'separation', 'sweep',
            'Both claims are the signing-key rotation procedure.',  # Opus's reason
            'CHILD adds a flag to the rotation procedure',  # Astra's reason
            'opus', 'astra', 'claude', 'gpt',
        ]
        for call in calls.values():
            assert call.questions() == ['membership', 'harm', 'rendered']
            for request in call.requests:
                assert request['system'] == system_text(Question(request['question']))
                user = request['user']
                assert user.startswith(f'ITEM {ITEM}\n')
                for word in forbidden:
                    assert word not in user, word


class TestPersistedForm:
    @pytest.mark.asyncio
    async def test_a_reading_record_holds_no_pair_text(self):
        harm = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(), call=ReplayReaderCall.answering('opus'),
        )
        conflict = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(),
            call=ScriptedCall(harm_line(
                conflict='YES', loss=None, scope='SECONDARY', action_changing='NO',
                conflict_quote={'parent': 'draining the worker pool first', 'child': LOSS_SPAN},
            )),
        )
        rendered = await ask_reader(
            route(ReaderId.OPUS), Question.RENDERED, rendered_item(),
            call=ScriptedCall(rendered_line(missing_detail='YES', missing_quote=LOSS_SPAN)),
        )

        for outcome in (harm, conflict, rendered):
            assert outcome.reading is not None
            record = json.dumps(outcome.as_record())
            assert json.loads(record)['reading'] == outcome.reading.as_record()
            for needle in (LOSS_SPAN, 'draining the worker pool', 'keyctl', 'grace flag', 'rotation'):
                assert needle not in record, needle
        loss_spans = harm.as_record()['reading']['loss_spans']
        assert loss_spans == [{
            'field': 'child', 'start': normalized(CHILD_TEXT).index(LOSS_SPAN),
            'length': len(LOSS_SPAN), 'sha256': nfc_sha(LOSS_SPAN),
        }]

    @pytest.mark.asyncio
    async def test_a_fault_record_names_the_fault(self):
        outcome = await ask_reader(
            route(ReaderId.OPUS), Question.HARM, pair_item(),
            call=ReplayReaderCall.answering('opus', harm='opus_throttled.json'),
        )

        record = outcome.as_record()
        assert record['fault'] == 'throttled'
        assert record['retry_after'] == 120.0
        assert record['reading'] is None
        assert record['reader'] == 'opus' and record['question'] == 'harm'


class TestFrozenQuestions:
    def test_each_system_text_is_its_calibration_file(self):
        for question, name in QUESTION_FILES.items():
            assert system_text(Question(question)).startswith(calibration_text(name).rstrip())
        brief = calibration_text('write_triage_rater_brief.md')
        assert system_text(Question.MEMBERSHIP) == link_adjudicator.render_system_prompt(brief)

    def test_the_pinned_digest_matches_the_files_on_disk(self):
        texts = {question.value: system_text(question) for question in Question}
        canonical = json.dumps(texts, sort_keys=True, separators=(',', ':'), ensure_ascii=False)

        expected = hashlib.sha256(canonical.encode('utf-8')).hexdigest()

        assert questions_digest() == expected
        assert expected == QUESTIONS_DIGEST


class TestTransports:
    def test_opus_reply_reads_the_first_text_block(self):
        from anthropic.types import Message

        message = Message.model_validate({
            'id': 'm', 'type': 'message', 'role': 'assistant', 'model': 'claude-opus-5-5',
            'content': [
                {'type': 'thinking', 'thinking': 'hm', 'signature': 's'},
                {'type': 'text', 'text': '{"a": 1}'},
            ],
            'stop_reason': 'max_tokens', 'stop_sequence': None,
            'usage': {'input_tokens': 10, 'output_tokens': 4},
        })

        reply = triage_readers.opus_reply(message)

        assert reply == ReaderReply(
            text='{"a": 1}', resolved_model='claude-opus-5-5',
            usage=TokenUsage(10, 4), incomplete=True,
        )

    def test_astra_reply_keeps_the_responses_facts(self):
        reply = triage_readers.astra_reply(ResponsesReply(
            text='{}', incomplete=False, incomplete_reason=None,
            resolved_model='gpt-6.3-astra-2026-11-15', usage=TokenUsage(5, 6, 3),
        ))

        assert reply == ReaderReply(
            text='{}', resolved_model='gpt-6.3-astra-2026-11-15',
            usage=TokenUsage(5, 6, 3), incomplete=False,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('base_url', 'client_kwargs'), [
        (None, {'api_key': 'synthetic-key'}),
        (PROXY, {'api_key': 'synthetic-key', 'base_url': PROXY}),
    ], ids=['direct', 'proxied'])
    async def test_astra_asks_its_responses_transport_once_with_medium_reasoning(self, base_url, client_kwargs):
        asked: list[dict[str, Any]] = []

        async def fake(client_kwargs, **kwargs):
            asked.append({'client_kwargs': dict(client_kwargs), **kwargs})
            return ResponsesReply('{}', False, None, 'gpt-6.3-astra', TokenUsage(1, 1))

        astra = ReaderRoute(
            reader=ReaderId.ASTRA, base_url=base_url, api_key='synthetic-key',
            call_timeout_seconds=5.0, throttle_floor_seconds=60.0,
        )
        call = triage_readers.reader_call(astra, responses=fake)

        reply = await call(model='gpt-6.3-astra', system='S', user='U', max_output_tokens=9, timeout=FORWARDED_TIMEOUT_S)

        assert reply.text == '{}'
        [seen] = asked
        assert seen == {
            'client_kwargs': client_kwargs,
            'model': 'gpt-6.3-astra', 'instructions': 'S', 'user_content': 'U',
            'text_format': {'type': 'json_object'}, 'max_output_tokens': 9, 'timeout': FORWARDED_TIMEOUT_S,
            'reasoning_effort': 'medium', 'max_retries': 0,
        }

    @pytest.mark.asyncio
    async def test_opus_goes_through_messages_on_the_loopback_route(self, monkeypatch):
        from anthropic.types import Message

        seen: dict[str, Any] = {}

        class FakeMessages:
            async def create(self, **kwargs: Any) -> Message:
                seen['create'] = kwargs
                return Message.model_validate({
                    'id': 'm', 'type': 'message', 'role': 'assistant', 'model': 'claude-opus-5-5',
                    'content': [{'type': 'text', 'text': '{}'}],
                    'stop_reason': 'end_turn', 'stop_sequence': None,
                    'usage': {'input_tokens': 1, 'output_tokens': 1},
                })

        class FakeClient:
            def __init__(self, **kwargs: Any) -> None:
                seen['client'] = kwargs
                self.messages = FakeMessages()

            async def __aenter__(self) -> FakeClient:
                return self

            async def __aexit__(self, *exc: object) -> None:
                seen['closed'] = True

        monkeypatch.setattr(anthropic, 'AsyncAnthropic', FakeClient)
        call = triage_readers.reader_call(route(ReaderId.OPUS))

        reply = await call(model='claude-opus-5-5', system='S', user='U', max_output_tokens=9, timeout=FORWARDED_TIMEOUT_S)

        assert reply.text == '{}' and reply.incomplete is False
        assert seen['client'] == {
            'base_url': 'http://127.0.0.1:8787', 'api_key': 'synthetic-key', 'max_retries': 0,
        }
        assert seen['create'] == {
            'model': 'claude-opus-5-5', 'temperature': 0.0, 'max_tokens': 9, 'system': 'S',
            'messages': [{'role': 'user', 'content': 'U'}],
        }
        assert seen['closed'] is True


def audit_config(**routes: Any) -> TriageAuditConfig:
    return TriageAuditConfig(call_timeout_seconds=42.0, throttle_floor_seconds=61.0, **routes)


class TestBuildRoutes:
    def test_the_shipped_defaults_build_no_route(self):
        assert build_routes(TriageAuditConfig(), PlanRouteConfig(), {}) == {}

    def test_configured_routes_carry_their_key_endpoint_and_bounds(self):
        config = audit_config(
            opus=OpusRouteConfig(base_url='http://127.0.0.1:8787', api_key_env='OPUS_PLAN_KEY'),
            astra=AstraRouteConfig(base_url=PROXY, api_key_env='ASTRA_KEY'),
        )

        routes = build_routes(
            config, PlanRouteConfig(proxy_url=PROXY), {'OPUS_PLAN_KEY': 'k1', 'ASTRA_KEY': 'k2'},
        )

        opus, astra = routes[ReaderId.OPUS], routes[ReaderId.ASTRA]
        assert (opus.model, opus.base_url, opus.api_key) == ('claude-opus-5-5', 'http://127.0.0.1:8787', 'k1')
        assert (astra.model, astra.base_url, astra.api_key) == ('gpt-6.3-astra', PROXY, 'k2')
        assert opus.call_timeout_seconds == 42.0 and astra.throttle_floor_seconds == 61.0

    def test_astra_on_the_sdk_default_endpoint(self):
        config = audit_config(astra=AstraRouteConfig(api_key_env='OPENAI_API_KEY'))

        routes = build_routes(config, PlanRouteConfig(), {'OPENAI_API_KEY': 'k'})

        assert set(routes) == {ReaderId.ASTRA}
        assert routes[ReaderId.ASTRA].base_url is None

    def test_the_plan_proxy_routes_are_plan_billed_and_the_sdk_default_is_not(self):
        environ = {'OPUS_PLAN_KEY': 'k1', 'ASTRA_KEY': 'k2'}
        opus = OpusRouteConfig(base_url='http://127.0.0.1:8787', api_key_env='OPUS_PLAN_KEY')

        proxied = build_routes(
            audit_config(opus=opus, astra=AstraRouteConfig(base_url=PROXY, api_key_env='ASTRA_KEY')),
            PlanRouteConfig(proxy_url=PROXY), environ,
        )
        direct = build_routes(
            audit_config(astra=AstraRouteConfig(api_key_env='ASTRA_KEY')),
            PlanRouteConfig(proxy_url=PROXY), environ,
        )

        assert proxied[ReaderId.OPUS].plan_billed is True
        assert proxied[ReaderId.ASTRA].plan_billed is True
        assert direct[ReaderId.ASTRA].plan_billed is False

    @pytest.mark.parametrize('environ', [{}, {'OPUS_PLAN_KEY': ''}, {'OPUS_PLAN_KEY': '  '}])
    def test_a_missing_credential_is_refused_naming_the_route(self, environ: dict[str, str]):
        config = audit_config(
            opus=OpusRouteConfig(base_url='http://127.0.0.1:8787', api_key_env='OPUS_PLAN_KEY'),
        )

        with pytest.raises(RouteRefused, match='opus.*OPUS_PLAN_KEY') as refused:
            build_routes(config, PlanRouteConfig(), environ)
        assert refused.value.reader is ReaderId.OPUS

    def test_a_non_loopback_opus_endpoint_is_refused(self):
        unchecked = OpusRouteConfig.model_construct(
            base_url='https://api.anthropic.com', api_key_env='OPUS_PLAN_KEY',
        )
        config = audit_config(opus=unchecked)

        with pytest.raises(RouteRefused, match='opus') as refused:
            build_routes(config, PlanRouteConfig(), {'OPUS_PLAN_KEY': 'k'})
        assert refused.value.reader is ReaderId.OPUS

    @pytest.mark.parametrize(('base_url', 'proxy'), [
        ('https://api.example.com/v1', PROXY),
        (PROXY, None),
        ('http://127.0.0.1:8090', PROXY),
    ])
    def test_an_astra_endpoint_other_than_the_default_or_the_plan_proxy_is_refused(
        self, base_url: str, proxy: str | None,
    ):
        config = audit_config(astra=AstraRouteConfig(base_url=base_url, api_key_env='ASTRA_KEY'))

        with pytest.raises(RouteRefused, match='astra') as refused:
            build_routes(config, PlanRouteConfig(proxy_url=proxy), {'ASTRA_KEY': 'k'})
        assert refused.value.reader is ReaderId.ASTRA

    def test_a_refusal_never_shows_the_key(self):
        config = audit_config(astra=AstraRouteConfig(base_url='https://x.example', api_key_env='K'))

        with pytest.raises(RouteRefused) as refused:
            build_routes(config, PlanRouteConfig(), {'K': 'sk-secret-value'})
        assert 'sk-secret-value' not in str(refused.value)
