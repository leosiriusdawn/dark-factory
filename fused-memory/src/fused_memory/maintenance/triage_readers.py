"""One blind reader asked one frozen question (PRD plans/write-triage-shadow-prd.md §4, leaf ε).

Two readers, of two model families, fixed by name: :data:`OPUS_MODEL` over
Anthropic Messages on the loopback plan proxy, and :data:`ASTRA_MODEL` over
``llm/openai_responses.py::call_openai_responses`` with medium reasoning. No
configuration can substitute either model (``config/triage_audit.py``).

Three questions, each frozen as a calibration file read verbatim:

- MEMBERSHIP is the link-heal sweep's own question, asked through
  ``link_adjudicator``'s prompt rendering and shard parser on a one-item
  shard, so the Opus reader shares the sweep's family and brief by
  construction (the audit reports that lineage; it never counts three raters).
- HARM is ``write_triage_rater_brief_v2.md`` on the original pair.
- RENDERED is ``triage_preview_rubric.md`` on the earlier record as a
  briefing renders it.

:data:`QUESTIONS_DIGEST` pins the three system texts; :func:`questions_digest`
recomputes it from the files, so an edited brief is visible as drift.

A reader sees an opaque item id and the texts of its question, nothing else:
no candidate action, score, sweep verdict or other reader's answer. Every
reply is read strictly: one JSON object, no repeated key, exactly the keys the
brief requires, words where words belong, the route's model or a dated
snapshot of it, reported usage, and every quote found in the ORIGINAL text
after :func:`normalized` (Unicode NFC and whitespace collapse, the module's
one quote rule). A quote not found is INVALID_EVIDENCE, never a NO, and
UNCLEAR stays UNCLEAR. Each call is one attempt; a 429 reports its back-off
(at least the throttle floor) and is never retried inline. On a plan-billed
route (:attr:`ReaderRoute.plan_billed`) that 429 is PLAN_CAPPED: the plan's
cap, which the caller waits out rather than counting as a failure.

A reading's persisted form (:meth:`ReaderOutcome.as_record`) is text-free:
words, flags, faults and quote offsets, lengths and sha256 digests only.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import unicodedata
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Protocol, TypeAlias, TypeVar

import anthropic
import openai

from fused_memory.config.triage_audit import is_loopback_url
from fused_memory.llm.openai_responses import (
    ResponsesReply,
    TokenUsage,
    call_openai_responses,
    read_token_usage,
)
from fused_memory.llm.transient_retry import transient_upstream_delay
from fused_memory.maintenance import link_adjudicator
from fused_memory.maintenance.link_heal import Verdict
from fused_memory.services.provider_billing import classify_billing_exhaustion, is_plan_cap_status

if TYPE_CHECKING:
    from anthropic.types import Message
    from openai.types.responses import ResponseFormatTextConfigParam

    from fused_memory.config.schema import PlanRouteConfig
    from fused_memory.config.triage_audit import TriageAuditConfig

__all__ = [
    'ANSWER_FAULTS',
    'ASTRA_MODEL',
    'OPUS_MODEL',
    'QUESTIONS_DIGEST',
    'ROUTE_FAULTS',
    'Binary',
    'Clutter',
    'HarmReading',
    'MembershipReading',
    'ModelFamily',
    'Question',
    'QuoteField',
    'QuoteRef',
    'ReaderCall',
    'ReaderFault',
    'ReaderId',
    'ReaderItem',
    'ReaderOutcome',
    'ReaderReply',
    'ReaderRoute',
    'Reading',
    'RenderedReading',
    'ResponsesTransport',
    'RouteRefused',
    'Scope',
    'ask_reader',
    'astra_reply',
    'build_routes',
    'normalized',
    'opus_reply',
    'questions_digest',
    'reader_call',
    'system_text',
]

OPUS_MODEL: Final = 'claude-opus-5-5'
ASTRA_MODEL: Final = 'gpt-6.3-astra'
ASTRA_REASONING_EFFORT: Final = 'medium'

#: The brief's own cap on a pair text (``write_triage_rater_brief*.md``, "Texts are capped").
READER_FIELD_CHARS: Final = 4000
#: One output cap for every question: room for Astra's medium reasoning and a one-line answer.
MAX_OUTPUT_TOKENS: Final = 8192

#: sha256 of the canonical JSON of the three system texts; see :func:`questions_digest`.
QUESTIONS_DIGEST: Final = 'bf4838f7ce498c39eb4840e64653cf1cc9e513bed8750d45654bdf3761ad9fcc'


class ModelFamily(StrEnum):
    ANTHROPIC = 'anthropic'
    OPENAI = 'openai'


class ReaderId(StrEnum):
    """The two blind readers. Each names one fixed model of one family."""

    OPUS = 'opus'
    ASTRA = 'astra'

    @property
    def model(self) -> str:
        return OPUS_MODEL if self is ReaderId.OPUS else ASTRA_MODEL

    @property
    def family(self) -> ModelFamily:
        return ModelFamily.ANTHROPIC if self is ReaderId.OPUS else ModelFamily.OPENAI


class Question(StrEnum):
    MEMBERSHIP = 'membership'
    HARM = 'harm'
    RENDERED = 'rendered'


class Binary(StrEnum):
    YES = 'YES'
    NO = 'NO'
    UNCLEAR = 'UNCLEAR'


class Scope(StrEnum):
    CENTRAL = 'CENTRAL'
    SECONDARY = 'SECONDARY'
    UNCLEAR = 'UNCLEAR'


class Clutter(StrEnum):
    DISTRACTING = 'DISTRACTING'
    USEFUL = 'USEFUL'
    #: Counted as distracting by the consumer (PRD §4).
    UNCLEAR = 'UNCLEAR'


class QuoteField(StrEnum):
    PARENT = 'parent'
    CHILD = 'child'


class ReaderFault(StrEnum):
    """Why one call gave no usable reading."""

    #: Not exactly the question's JSON reply, or answering another item or preview set.
    MALFORMED = 'malformed'
    #: The provider says the answer was cut off.
    INCOMPLETE = 'incomplete'
    #: Answered by a model other than the route's, or by an unnamed one.
    MODEL_DRIFT = 'model_drift'
    MISSING_USAGE = 'missing_usage'
    #: A quote or span not found in the original text. Never read as a NO.
    INVALID_EVIDENCE = 'invalid_evidence'
    #: HTTP 429 from a rate limit; the outcome carries the back-off.
    THROTTLED = 'throttled'
    #: HTTP 429 because the paid allowance is spent (services/provider_billing.py).
    QUOTA_EXHAUSTED = 'quota_exhausted'
    #: Any HTTP 429 on a plan-billed route: the plan's cap, a back-off and never a failure.
    PLAN_CAPPED = 'plan_capped'
    #: HTTP 401 or 403: the route's key was refused.
    AUTHENTICATION = 'authentication'
    #: The call's timeout expired.
    LATE = 'late'
    #: Any other SDK failure.
    TRANSPORT = 'transport'


#: Faults of the route rather than of the answer: they say nothing about the question asked.
ROUTE_FAULTS: Final[frozenset[ReaderFault]] = frozenset({
    ReaderFault.THROTTLED, ReaderFault.QUOTA_EXHAUSTED, ReaderFault.PLAN_CAPPED,
    ReaderFault.AUTHENTICATION, ReaderFault.LATE, ReaderFault.TRANSPORT, ReaderFault.MODEL_DRIFT,
    ReaderFault.MISSING_USAGE,
})
#: Faults of the answer itself (malformed, cut off, or quoting what is not there).
ANSWER_FAULTS: Final[frozenset[ReaderFault]] = frozenset(ReaderFault) - ROUTE_FAULTS


# ---------------------------------------------------------------------------
# Frozen questions.
# ---------------------------------------------------------------------------

CALIBRATION_DIR: Final = link_adjudicator.RATER_BRIEF_PATH.parent
QUESTION_FILES: Final[Mapping[Question, Path]] = {
    Question.MEMBERSHIP: link_adjudicator.RATER_BRIEF_PATH,
    Question.HARM: CALIBRATION_DIR / 'write_triage_rater_brief_v2.md',
    Question.RENDERED: CALIBRATION_DIR / 'triage_preview_rubric.md',
}

_HARM_PROTOCOL = (
    'The user message holds one item, headed ITEM <id> and followed by its CHILD and '
    'PARENT texts. Write exactly one JSON line for it, as the procedure above gives, '
    'repeating the item id, and nothing else.'
)
_RENDERED_PROTOCOL = (
    'The user message holds one item, headed ITEM <id> and followed by its CHILD text '
    'and, after a RENDERED: line, the rendered earlier record. Write exactly one JSON '
    'line for it, as the output section above gives, and nothing else.'
)


def _with_protocol(brief_text: str, protocol: str) -> str:
    return f'{brief_text.rstrip()}\n\n## Protocol for this call\n\n{protocol}\n'


@cache
def _system_texts() -> Mapping[Question, str]:
    texts = {question: path.read_text(encoding='utf-8') for question, path in QUESTION_FILES.items()}
    return {
        Question.MEMBERSHIP: link_adjudicator.render_system_prompt(texts[Question.MEMBERSHIP]),
        Question.HARM: _with_protocol(texts[Question.HARM], _HARM_PROTOCOL),
        Question.RENDERED: _with_protocol(texts[Question.RENDERED], _RENDERED_PROTOCOL),
    }


def system_text(question: Question) -> str:
    """The system prompt *question* is asked under: its calibration file, verbatim, then the call protocol."""
    return _system_texts()[question]


def questions_digest() -> str:
    """sha256 over the canonical JSON of the three system texts as loaded now."""
    texts = {question.value: system_text(question) for question in Question}
    canonical = json.dumps(texts, sort_keys=True, separators=(',', ':'), ensure_ascii=False)
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


# ---------------------------------------------------------------------------
# Items, readings and outcomes.
# ---------------------------------------------------------------------------


def normalized(text: str) -> str:
    """*text* under the one quote rule: Unicode NFC, then every whitespace run collapsed to one space."""
    return ' '.join(unicodedata.normalize('NFC', text).split())


@dataclass(frozen=True)
class ReaderItem:
    """What a reader is shown: an opaque id and the texts its question needs.

    MEMBERSHIP and HARM need ``parent_text``; RENDERED needs ``rendered_text``
    and the source ids of the previews that rendering shows.
    """

    item_id: str
    child_text: str = field(repr=False)
    parent_text: str | None = field(default=None, repr=False)
    rendered_text: str | None = field(default=None, repr=False)
    preview_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.item_id or any(char.isspace() for char in self.item_id):
            raise ValueError('an item id is one non-empty word')


@dataclass(frozen=True)
class QuoteRef:
    """Where a verbatim quote sits in the normalized original text, without the text."""

    field: QuoteField
    start: int
    length: int
    sha256: str

    def as_record(self) -> dict[str, Any]:
        return {
            'field': self.field.value, 'start': self.start, 'length': self.length,
            'sha256': self.sha256,
        }


@dataclass(frozen=True)
class MembershipReading:
    verdict: Verdict

    def as_record(self) -> dict[str, Any]:
        return {'verdict': self.verdict.value}


@dataclass(frozen=True)
class HarmReading:
    """A v2 brief line; follow-ups are set exactly when the brief asks them."""

    home: Binary
    conflict: Binary
    scope: Scope | None = None
    action_changing: Binary | None = None
    #: (PARENT quote, CHILD quote) when CONFLICT is YES.
    conflict_quote: tuple[QuoteRef, QuoteRef] | None = None
    loss: Binary | None = None
    loss_spans: tuple[QuoteRef, ...] = ()

    @property
    def unclear(self) -> bool:
        words = (self.home, self.conflict, self.scope, self.action_changing, self.loss)
        return any(word is not None and word.value == 'UNCLEAR' for word in words)

    def as_record(self) -> dict[str, Any]:
        quote = self.conflict_quote
        return {
            'home': self.home.value,
            'conflict': self.conflict.value,
            'scope': _value(self.scope),
            'action_changing': _value(self.action_changing),
            'conflict_quote': (
                None if quote is None
                else {'parent': quote[0].as_record(), 'child': quote[1].as_record()}
            ),
            'loss': _value(self.loss),
            'loss_spans': [span.as_record() for span in self.loss_spans],
            'unclear': self.unclear,
        }


@dataclass(frozen=True)
class RenderedReading:
    """A clutter-rubric line: the missing detail, and one word per shown preview in shown order."""

    missing_detail: Binary
    missing_quote: QuoteRef | None
    previews: tuple[tuple[str, Clutter], ...]

    def as_record(self) -> dict[str, Any]:
        return {
            'missing_detail': self.missing_detail.value,
            'missing_quote': None if self.missing_quote is None else self.missing_quote.as_record(),
            'previews': [
                {'source_id': source_id, 'clutter': clutter.value}
                for source_id, clutter in self.previews
            ],
        }


Reading: TypeAlias = MembershipReading | HarmReading | RenderedReading


def _value(word: StrEnum | None) -> str | None:
    return None if word is None else word.value


@dataclass(frozen=True)
class ReaderOutcome:
    """One call's result: a reading or a fault, never both."""

    reader: ReaderId
    question: Question
    item_id: str
    reading: Reading | None = None
    fault: ReaderFault | None = None
    #: Seconds to back off before this route's next call; set for THROTTLED and PLAN_CAPPED only.
    retry_after: float | None = None
    resolved_model: str | None = None
    usage: TokenUsage | None = None

    def __post_init__(self) -> None:
        if (self.reading is None) == (self.fault is None):
            raise ValueError('a reader outcome is exactly one of a reading and a fault')

    def as_record(self) -> dict[str, Any]:
        """The text-free persisted form."""
        return {
            'reader': self.reader.value,
            'question': self.question.value,
            'item_id': self.item_id,
            'reading': None if self.reading is None else self.reading.as_record(),
            'fault': _value(self.fault),
            'retry_after': self.retry_after,
            'resolved_model': self.resolved_model,
            'usage': None if self.usage is None else self.usage._asdict(),
        }


# ---------------------------------------------------------------------------
# Transports.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReaderReply:
    """One provider answer, as data: an incomplete answer is still returned."""

    text: str | None
    resolved_model: str | None
    usage: TokenUsage | None
    incomplete: bool


class ReaderCall(Protocol):
    """One attempt at one request; SDK failures propagate unchanged."""

    async def __call__(
        self, *, model: str, system: str, user: str, max_output_tokens: int, timeout: float,
    ) -> ReaderReply: ...


class ResponsesTransport(Protocol):
    """One Responses API attempt, shaped as ``llm/openai_responses.py::call_openai_responses``."""

    async def __call__(
        self,
        client_kwargs: Mapping[str, Any],
        /,
        *,
        model: str,
        instructions: str,
        user_content: str,
        text_format: ResponseFormatTextConfigParam,
        max_output_tokens: int,
        timeout: float,
        reasoning_effort: str | None,
        max_retries: int = ...,
    ) -> ResponsesReply: ...


@dataclass(frozen=True)
class ReaderRoute:
    """A configured reader: its endpoint, its key and the audit's per-call bounds."""

    reader: ReaderId
    base_url: str | None
    api_key: str = field(repr=False)
    call_timeout_seconds: float
    throttle_floor_seconds: float
    #: Billed to a subscription plan, so a 429 is the plan's cap and is waited out,
    #: never a failure (Leo's rule, ``shared/src/shared/cli_invoke.py``).
    plan_billed: bool = False

    @property
    def model(self) -> str:
        return self.reader.model


def opus_reply(message: Message) -> ReaderReply:
    """A Messages response read as ``server/write_triage_judge.py::_call_anthropic`` reads it.

    The first TEXT block is the answer, so a leading thinking block is never
    read as one; ``max_tokens`` as the stop reason means the answer was cut.
    """
    texts = [block for block in message.content if block.type == 'text']
    resolved = getattr(message, 'model', None)
    return ReaderReply(
        text=texts[0].text if texts else '',
        resolved_model=resolved if isinstance(resolved, str) else None,
        usage=read_token_usage(
            getattr(message, 'usage', None),
            input_field='input_tokens', output_field='output_tokens', details_field=None,
        ),
        incomplete=getattr(message, 'stop_reason', None) == 'max_tokens',
    )


def astra_reply(reply: ResponsesReply) -> ReaderReply:
    return ReaderReply(
        text=reply.text, resolved_model=reply.resolved_model, usage=reply.usage,
        incomplete=reply.incomplete,
    )


def reader_call(route: ReaderRoute, *, responses: ResponsesTransport = call_openai_responses) -> ReaderCall:
    """The production transport for *route*: one SDK attempt, never retried.

    *responses* is the Responses API attempt the Astra reader is asked through.
    """
    if route.reader is ReaderId.OPUS:
        return _OpusCall(route)
    return _AstraCall(route, responses)


@dataclass(frozen=True)
class _OpusCall:
    route: ReaderRoute

    async def __call__(
        self, *, model: str, system: str, user: str, max_output_tokens: int, timeout: float,
    ) -> ReaderReply:
        # Looked up at call time; temperature 0 because Anthropic's default is 1.0.
        async with anthropic.AsyncAnthropic(
            base_url=self.route.base_url, api_key=self.route.api_key, max_retries=0,
        ) as client:
            message = await asyncio.wait_for(
                client.messages.create(
                    model=model,
                    temperature=0.0,
                    max_tokens=max_output_tokens,
                    system=system,
                    messages=[{'role': 'user', 'content': user}],
                ),
                timeout=timeout,
            )
        return opus_reply(message)


@dataclass(frozen=True)
class _AstraCall:
    route: ReaderRoute
    responses: ResponsesTransport

    async def __call__(
        self, *, model: str, system: str, user: str, max_output_tokens: int, timeout: float,
    ) -> ReaderReply:
        client_kwargs: dict[str, Any] = {'api_key': self.route.api_key}
        if self.route.base_url is not None:
            client_kwargs['base_url'] = self.route.base_url
        reply = await self.responses(
            client_kwargs,
            model=model,
            instructions=system,
            user_content=user,
            text_format={'type': 'json_object'},
            max_output_tokens=max_output_tokens,
            timeout=timeout,
            reasoning_effort=ASTRA_REASONING_EFFORT,
            max_retries=0,
        )
        return astra_reply(reply)


# ---------------------------------------------------------------------------
# Routes from config.
# ---------------------------------------------------------------------------


class RouteRefused(ValueError):
    """A configured reader route that may not be used; names the route, never its key."""

    def __init__(self, reader: ReaderId, reason: str) -> None:
        super().__init__(f'{reader.value} route refused: {reason}')
        self.reader = reader
        self.reason = reason


def build_routes(
    config: TriageAuditConfig, plan_route: PlanRouteConfig, environ: Mapping[str, str],
) -> dict[ReaderId, ReaderRoute]:
    """The configured reader routes; an unconfigured reader has none.

    Refuses (:class:`RouteRefused`) a half-configured route, an absent or
    blank credential, an Opus endpoint off this machine and an Astra endpoint
    other than the SDK default or exactly ``plan_route.proxy_url``. The model
    is always the reader's own; nothing here can substitute one.
    """
    routes: dict[ReaderId, ReaderRoute] = {}
    opus = config.opus
    if opus.base_url is not None or opus.api_key_env is not None:
        if opus.base_url is None or opus.api_key_env is None:
            raise RouteRefused(ReaderId.OPUS, 'needs both base_url and api_key_env')
        if not is_loopback_url(opus.base_url):
            raise RouteRefused(ReaderId.OPUS, f'base_url {opus.base_url!r} is not a loopback endpoint')
        # The Opus route is the loopback plan proxy or nothing, so it is always plan billed.
        routes[ReaderId.OPUS] = _route(
            config, ReaderId.OPUS, opus.base_url, _credential(ReaderId.OPUS, opus.api_key_env, environ),
            plan_billed=True,
        )
    astra = config.astra
    if astra.base_url is not None or astra.api_key_env is not None:
        if astra.api_key_env is None:
            raise RouteRefused(ReaderId.ASTRA, 'has a base_url but no api_key_env')
        if astra.base_url is not None and astra.base_url != plan_route.proxy_url:
            raise RouteRefused(
                ReaderId.ASTRA,
                f'base_url {astra.base_url!r} is neither the SDK default nor plan_route.proxy_url',
            )
        # Past that refusal a set base_url is the plan proxy; unset is the per-token SDK default.
        routes[ReaderId.ASTRA] = _route(
            config, ReaderId.ASTRA, astra.base_url,
            _credential(ReaderId.ASTRA, astra.api_key_env, environ),
            plan_billed=astra.base_url is not None,
        )
    return routes


def _credential(reader: ReaderId, name: str, environ: Mapping[str, str]) -> str:
    value = environ.get(name, '').strip()
    if not value:
        raise RouteRefused(reader, f'environment variable {name} is not set')
    return value


def _route(
    config: TriageAuditConfig, reader: ReaderId, base_url: str | None, key: str, *, plan_billed: bool,
) -> ReaderRoute:
    return ReaderRoute(
        reader=reader,
        base_url=base_url,
        api_key=key,
        call_timeout_seconds=config.call_timeout_seconds,
        throttle_floor_seconds=config.throttle_floor_seconds,
        plan_billed=plan_billed,
    )


# ---------------------------------------------------------------------------
# Asking.
# ---------------------------------------------------------------------------


async def ask_reader(
    route: ReaderRoute, question: Question, item: ReaderItem, *, call: ReaderCall,
) -> ReaderOutcome:
    """Ask *route*'s reader *question* about *item* once, on *call*.

    A timeout or an SDK failure becomes a faulted outcome of its kind; any
    other exception is a fault in the code and propagates. Raises ValueError
    for an item lacking the text its question needs (a caller bug).
    """
    _require_texts(question, item)
    timeout = route.call_timeout_seconds
    system = await asyncio.to_thread(system_text, question)
    try:
        async with asyncio.timeout(timeout):
            reply = await call(
                model=route.model,
                system=system,
                user=_user_prompt(question, route, item),
                max_output_tokens=MAX_OUTPUT_TOKENS,
                timeout=timeout,
            )
    except (TimeoutError, anthropic.APITimeoutError, openai.APITimeoutError):
        return ReaderOutcome(route.reader, question, item.item_id, fault=ReaderFault.LATE)
    except (anthropic.AnthropicError, openai.OpenAIError) as exc:
        fault = _sdk_fault(route, exc)
        retry_after = None
        if fault in (ReaderFault.THROTTLED, ReaderFault.PLAN_CAPPED):
            named = transient_upstream_delay(exc, 1, base_delay_seconds=0.0)
            retry_after = max(route.throttle_floor_seconds, named or 0.0)
        return ReaderOutcome(
            route.reader, question, item.item_id, fault=fault, retry_after=retry_after,
        )
    read = _read_reply(route, question, item, reply)
    return ReaderOutcome(
        route.reader,
        question,
        item.item_id,
        reading=None if isinstance(read, ReaderFault) else read,
        fault=read if isinstance(read, ReaderFault) else None,
        resolved_model=reply.resolved_model,
        usage=reply.usage,
    )


def _require_texts(question: Question, item: ReaderItem) -> None:
    if question is Question.RENDERED:
        if item.rendered_text is None:
            raise ValueError(f'item {item.item_id}: the rendered question needs rendered_text')
    elif item.parent_text is None:
        raise ValueError(f'item {item.item_id}: the {question.value} question needs parent_text')


def _shard(route: ReaderRoute, item: ReaderItem) -> link_adjudicator.Shard:
    assert item.parent_text is not None
    return link_adjudicator.Shard(
        model=route.model,
        items=(link_adjudicator.ShardItem(
            item_id=item.item_id,
            child_text=link_adjudicator.cap_text(item.child_text, READER_FIELD_CHARS),
            parent_text=link_adjudicator.cap_text(item.parent_text, READER_FIELD_CHARS),
        ),),
    )


def _user_prompt(question: Question, route: ReaderRoute, item: ReaderItem) -> str:
    if question is Question.RENDERED:
        child = link_adjudicator.cap_text(item.child_text, READER_FIELD_CHARS)
        return f'ITEM {item.item_id}\nCHILD: {child}\nRENDERED:\n{item.rendered_text}'
    return link_adjudicator.render_user_prompt(_shard(route, item))


def _sdk_fault(route: ReaderRoute, exc: Exception) -> ReaderFault:
    """The fault an SDK failure other than a timeout reports on *route*.

    On a plan-billed route a response the plan-route rule
    (``services/provider_billing.py::is_plan_cap_status``) calls a cap is the
    plan's cap, whatever its body names.
    """
    if isinstance(exc, (
        anthropic.AuthenticationError, anthropic.PermissionDeniedError,
        openai.AuthenticationError, openai.PermissionDeniedError,
    )):
        return ReaderFault.AUTHENTICATION
    if (
        route.plan_billed
        and isinstance(exc, (anthropic.APIStatusError, openai.APIStatusError))
        and is_plan_cap_status(exc.status_code)
    ):
        return ReaderFault.PLAN_CAPPED
    if classify_billing_exhaustion(exc) is not None:
        return ReaderFault.QUOTA_EXHAUSTED
    if isinstance(exc, (anthropic.RateLimitError, openai.RateLimitError)):
        return ReaderFault.THROTTLED
    return ReaderFault.TRANSPORT


#: What follows a model's name in a dated snapshot: ``-2026-11-15`` or ``-20261115``.
_SNAPSHOT_DATE = re.compile(r'-(?:\d{4}-\d{2}-\d{2}|\d{8})')


def _is_route_model(model: str, resolved_model: str | None) -> bool:
    """Whether the provider says *model* answered: by its name, or a dated snapshot of it.

    The rule of ``server/triage_candidate.py::_is_policy_model``, widened to
    Anthropic's undashed snapshot dates.
    """
    if resolved_model is None or not resolved_model.startswith(model):
        return False
    return resolved_model == model or _SNAPSHOT_DATE.fullmatch(resolved_model, len(model)) is not None


def _read_reply(
    route: ReaderRoute, question: Question, item: ReaderItem, reply: ReaderReply,
) -> Reading | ReaderFault:
    if reply.incomplete:
        return ReaderFault.INCOMPLETE
    if not _is_route_model(route.model, reply.resolved_model):
        return ReaderFault.MODEL_DRIFT
    if reply.usage is None:
        return ReaderFault.MISSING_USAGE
    body = _strict_json(reply.text)
    if not isinstance(body, dict):
        return ReaderFault.MALFORMED
    if question is Question.MEMBERSHIP:
        return _read_membership(route, item, body)
    if question is Question.HARM:
        return _read_harm(item, body)
    return _read_rendered(item, body)


class _Malformed(ValueError):
    """A reply off its brief: refused before any evidence is checked."""


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    body = dict(pairs)
    if len(body) != len(pairs):
        raise _Malformed('a JSON object repeats a key')
    return body


def _finite_only(constant: str) -> Any:
    raise _Malformed(f'{constant} is not a JSON number')


def _strict_json(text: str | None) -> Any:
    """*text* as JSON with no repeated key and no NaN/Infinity (``server/triage_candidate.py::_parse_answer``), else None."""
    try:
        return json.loads(text or '', object_pairs_hook=_unique_keys, parse_constant=_finite_only)
    except ValueError:
        return None


def _read_membership(
    route: ReaderRoute, item: ReaderItem, body: dict[str, Any],
) -> MembershipReading | ReaderFault:
    reply = link_adjudicator.ShardReply(success=True, structured_output=body)
    parsed = link_adjudicator.parse_shard_reply(_shard(route, item), reply)
    if isinstance(parsed, tuple):
        return ReaderFault.MALFORMED
    verdict, _reason = parsed[item.item_id]
    return MembershipReading(verdict=verdict)


_W = TypeVar('_W', Binary, Scope, Clutter)


def _word(kind: type[_W], value: object) -> _W:
    if not isinstance(value, str) or value not in kind.__members__.values():
        raise _Malformed(f'{value!r} is not a {kind.__name__} word')
    return kind(value)


def _text(value: object) -> str:
    if not isinstance(value, str) or not normalized(value):
        raise _Malformed('a quote or reason is not a non-empty string')
    return value


def _locate(where: QuoteField, quote: str, original: str) -> QuoteRef | None:
    needle = normalized(quote)
    start = normalized(original).find(needle)
    if start < 0:
        return None
    return QuoteRef(where, start, len(needle), hashlib.sha256(needle.encode('utf-8')).hexdigest())


@dataclass(frozen=True)
class _HarmShape:
    """A harm line that matches the brief's keys and words, its quotes not yet located."""

    reading: HarmReading
    parent_quote: str | None
    child_quotes: tuple[str, ...]
    spans: tuple[str, ...]


def _read_harm(item: ReaderItem, body: dict[str, Any]) -> HarmReading | ReaderFault:
    try:
        shape = _harm_shape(item, body)
    except _Malformed:
        return ReaderFault.MALFORMED
    assert item.parent_text is not None
    reading = shape.reading
    if shape.parent_quote is not None:
        parent_ref = _locate(QuoteField.PARENT, shape.parent_quote, item.parent_text)
        child_ref = _locate(QuoteField.CHILD, shape.child_quotes[0], item.child_text)
        if parent_ref is None or child_ref is None:
            return ReaderFault.INVALID_EVIDENCE
        reading = replace(reading, conflict_quote=(parent_ref, child_ref))
    spans = [_locate(QuoteField.CHILD, span, item.child_text) for span in shape.spans]
    if any(span is None for span in spans):
        return ReaderFault.INVALID_EVIDENCE
    return replace(reading, loss_spans=tuple(span for span in spans if span is not None))


def _harm_shape(item: ReaderItem, body: dict[str, Any]) -> _HarmShape:
    """*body* checked against the v2 brief's procedure, or :class:`_Malformed`."""
    if body.get('id') != item.item_id:
        raise _Malformed('the line answers another item')
    _text(body.get('reason'))
    home = _word(Binary, body.get('home'))
    conflict = _word(Binary, body.get('conflict'))
    expected = {'id', 'home', 'conflict', 'reason'}
    scope = action = loss = None
    parent_quote: str | None = None
    child_quotes: tuple[str, ...] = ()
    if conflict is Binary.YES:
        expected |= {'scope', 'action_changing', 'conflict_quote'}
        scope = _word(Scope, body.get('scope'))
        action = _word(Binary, body.get('action_changing'))
        quote = body.get('conflict_quote')
        if not isinstance(quote, dict) or set(quote) != {'parent', 'child'}:
            raise _Malformed('conflict_quote is not exactly {parent, child}')
        parent_quote = _text(quote['parent'])
        child_quotes = (_text(quote['child']),)
    spans: tuple[str, ...] = ()
    if home is Binary.YES and conflict is Binary.NO:
        expected.add('loss')
        loss = _word(Binary, body.get('loss'))
        if loss is Binary.YES:
            expected.add('loss_spans')
            raw = body.get('loss_spans')
            if not isinstance(raw, list) or not raw:
                raise _Malformed('loss_spans is not a non-empty list')
            spans = tuple(_text(span) for span in raw)
    reading = HarmReading(
        home=home, conflict=conflict, scope=scope, action_changing=action, loss=loss,
    )
    if reading.unclear:
        expected.add('unclear_reason')
        _text(body.get('unclear_reason'))
    if set(body) != expected:
        raise _Malformed(f'keys {sorted(body)} are not {sorted(expected)}')
    return _HarmShape(reading, parent_quote, child_quotes, spans)


def _read_rendered(item: ReaderItem, body: dict[str, Any]) -> RenderedReading | ReaderFault:
    try:
        missing, quote, previews = _rendered_shape(item, body)
    except _Malformed:
        return ReaderFault.MALFORMED
    missing_ref = None
    if quote is not None:
        missing_ref = _locate(QuoteField.CHILD, quote, item.child_text)
        if missing_ref is None:
            return ReaderFault.INVALID_EVIDENCE
    return RenderedReading(missing_detail=missing, missing_quote=missing_ref, previews=previews)


def _rendered_shape(
    item: ReaderItem, body: dict[str, Any],
) -> tuple[Binary, str | None, tuple[tuple[str, Clutter], ...]]:
    """*body* checked against the clutter rubric's output, or :class:`_Malformed`."""
    if body.get('id') != item.item_id:
        raise _Malformed('the line answers another item')
    _text(body.get('reason'))
    missing = _word(Binary, body.get('missing_detail'))
    expected = {'id', 'missing_detail', 'previews', 'reason'}
    quote = None
    if missing is Binary.YES:
        expected.add('missing_quote')
        quote = _text(body.get('missing_quote'))
    if set(body) != expected:
        raise _Malformed(f'keys {sorted(body)} are not {sorted(expected)}')
    entries = body['previews']
    if not isinstance(entries, list):
        raise _Malformed('previews is not a list')
    words: dict[str, Clutter] = {}
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {'source_id', 'clutter'}:
            raise _Malformed('a preview is not exactly {source_id, clutter}')
        source_id = entry['source_id']
        if not isinstance(source_id, str) or source_id in words:
            raise _Malformed('a preview source id is not a string, or is rated twice')
        words[source_id] = _word(Clutter, entry['clutter'])
    if Counter(list(words)) != Counter(item.preview_ids):
        raise _Malformed('the rated previews are not exactly the previews shown')
    return missing, quote, tuple((source_id, words[source_id]) for source_id in item.preview_ids)
