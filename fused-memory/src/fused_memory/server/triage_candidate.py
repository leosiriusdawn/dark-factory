"""Write-triage candidate v1: may an ordinary amendment be filed standalone instead?

plans/write-triage-shadow-prd.md §2. :func:`decide_candidate` checks one
baseline amendment against its FINAL parent and answers keep, standalone, or
standalone with a related-note preview. It never chooses another parent and
writes nothing: the shadow observer records the answer and the live writer
applies it. Every keep names a :class:`KeepReason`, and every model call
carries its latency and spend. The frozen texts are
:mod:`fused_memory.server.triage_prompts`.
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any

import openai

from fused_memory.llm.list_prices import ListPrice, list_price
from fused_memory.llm.openai_responses import (
    ResponsesCall,
    ResponsesReply,
    TokenUsage,
    call_openai_responses,
)
from fused_memory.llm.transient_retry import transient_upstream_delay
from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.server import triage_prompts
from fused_memory.server.write_triage import (
    OUTCOME_AMENDED,
    OUTCOME_CONTESTED,
    OUTCOME_RESTATED,
    BandDecision,
)
from fused_memory.services.provider_billing import classify_billing_exhaustion


class Check(StrEnum):
    """The three checks, by their Appendix A names."""

    SHARED_CLAIM = 'A'
    INDEPENDENT_SUMMARIES = 'B'
    PROTECT_READER = 'P'


class Relation(StrEnum):
    """The relation vocabulary every check answers in."""

    CORRECTION = 'correction'
    SAME = 'same'
    EXTENSION = 'extension'
    DOUBTFUL = 'doubtful'
    SEPARATE = 'separate'


class CallerControl(StrEnum):
    """A caller's own say over filing, which triage never overrides (server/write_triage.py::triage_write)."""

    ALLOW_NEAR_DUPLICATE = 'allow_near_duplicate'
    OWNS_ATTACH_KEYS = 'owns_attach_keys'
    DECLARES_SUPERSESSION = 'declares_supersession'
    COMPLETION_RECORD = 'completion_record'


class CandidateAction(StrEnum):
    """What the writer should do with the note."""

    #: File the baseline amendment unchanged.
    KEEP = 'keep'
    #: File the note as an ordinary standalone record.
    STANDALONE = 'standalone'
    #: Standalone, and the earlier record must show a related-note reference to it.
    STANDALONE_WITH_PREVIEW = 'standalone_with_preview'


class KeepReason(StrEnum):
    """Why the baseline amendment stands."""

    # Nothing to veto, or the caller has decided.
    CALLER_CONTROL = 'caller_control'
    NOT_ATTACHED = 'not_attached'
    RESTATEMENT = 'restatement'
    DISPUTE = 'dispute'
    # The pair cannot be judged as the study judged it.
    STALE_TARGET = 'stale_target'
    AMBIGUOUS_TARGET = 'ambiguous_target'
    ABSENT_TEXT = 'absent_text'
    LONG_INPUT = 'long_input'
    # A check answered, and its answer keeps the link.
    CHECK_KEPT = 'check_kept'
    # A check gave no usable answer, or no time was left to ask one.
    MALFORMED = 'malformed'
    INCOMPLETE = 'incomplete'
    MODEL_DRIFT = 'model_drift'
    MISSING_USAGE = 'missing_usage'
    THROTTLED = 'throttled'
    QUOTA_EXHAUSTED = 'quota_exhausted'
    AUTHENTICATION = 'authentication'
    LATE = 'late'
    TRANSPORT = 'transport'


class CallFault(StrEnum):
    """Why one call gave no usable answer."""

    #: Not exactly the check's JSON reply.
    MALFORMED = 'malformed'
    #: The provider says the answer was cut off.
    INCOMPLETE = 'incomplete'
    #: Answered by a model other than the policy's, or by an unnamed one.
    MODEL_DRIFT = 'model_drift'
    MISSING_USAGE = 'missing_usage'
    #: HTTP 429 from a rate limit, which clears by itself.
    THROTTLED = 'throttled'
    #: HTTP 429 because the paid allowance is used up, which clears only when a human pays
    #: (services/provider_billing.py::classify_billing_exhaustion).
    QUOTA_EXHAUSTED = 'quota_exhausted'
    #: HTTP 401 or 403: the route's key was refused (PRD §6 "authentication loss").
    AUTHENTICATION = 'authentication'
    #: The call's timeout or the decision's budget expired.
    LATE = 'late'
    #: Any other SDK failure.
    TRANSPORT = 'transport'
    #: Stopped because the other check had already kept the link.
    CANCELLED = 'cancelled'


#: The keep reason a faulted call gives its decision. A cancelled call never
#: decides one, and building this at import refuses a fault with no reason.
_FAULT_KEEP_REASONS: Mapping[CallFault, KeepReason] = MappingProxyType({
    fault: KeepReason(fault.value) for fault in CallFault if fault is not CallFault.CANCELLED
})


@dataclass(frozen=True)
class TargetRecord:
    """The final parent as the writer re-read it, just before the check."""

    memory_id: str
    text: str
    #: The record's own parent pointer: set means it has since been filed under another record.
    parent_id: str | None = None


@dataclass(frozen=True)
class CandidateRequest:
    """One baseline filing, and the pair the candidate would judge."""

    #: The final guarded decision ``write_triage.triage_write`` returned.
    decision: BandDecision
    child_text: str
    #: ``None`` when the final parent could not be re-read.
    target: TargetRecord | None
    caller_controls: frozenset[CallerControl] = frozenset()


@dataclass(frozen=True)
class CheckAnswer:
    """A validated reply. Its free-text fields are checked and dropped, never kept."""

    relation: Relation
    separation: int


RELATION_KEY = 'relation'
SEPARATION_KEY = 'separation'


@dataclass(frozen=True)
class CheckRule:
    """One check: its prompt, the shape of its reply and the bar a reply must clear."""

    check: Check
    prompt: str
    #: The reply's free-text keys.
    text_keys: frozenset[str]
    #: The text keys whose value may be null.
    nullable_keys: frozenset[str]
    #: Every separation score a reply may give.
    scores: range
    passing_relations: frozenset[Relation]
    passing_scores: range

    @property
    def reply_keys(self) -> frozenset[str]:
        return self.text_keys | {RELATION_KEY, SEPARATION_KEY}

    def passes(self, answer: CheckAnswer) -> bool:
        return answer.relation in self.passing_relations and answer.separation in self.passing_scores

    def material(self) -> dict[str, Any]:
        """Everything about this rule a digest must cover."""
        return {
            'check': self.check.value,
            'prompt_sha256': text_sha256(self.prompt),
            'text_keys': sorted(self.text_keys),
            'nullable_keys': sorted(self.nullable_keys),
            'scores': [self.scores.start, self.scores.stop],
            'passing_relations': sorted(self.passing_relations),
            'passing_scores': [self.passing_scores.start, self.passing_scores.stop],
        }


@dataclass(frozen=True)
class CandidatePolicy:
    """Candidate v1's frozen call settings and rules (PRD §2)."""

    version: str
    model: str
    reasoning_effort: str
    max_output_tokens: int
    #: The ceiling on any one call.
    call_timeout_seconds: float
    #: The ceiling on one whole decision, every call included.
    budget_seconds: float
    #: The longest text, in code points, either side may have.
    max_input_chars: int
    shared_claim: CheckRule
    independent_summaries: CheckRule
    protect_reader: CheckRule

    def __post_init__(self) -> None:
        if list_price(self.model) is None:
            raise ValueError(f'candidate model {self.model!r} has no list price')
        if not 0 < self.call_timeout_seconds <= self.budget_seconds:
            raise ValueError(
                f'call timeout {self.call_timeout_seconds} s must be positive and within '
                f'the budget of {self.budget_seconds} s',
            )

    @property
    def price(self) -> ListPrice:
        price = list_price(self.model)
        if price is None:
            raise ValueError(f'candidate model {self.model!r} has no list price')
        return price

    def digest(self) -> str:
        """sha256 over everything that can change a decision, the prompts by their own digest."""
        material = {
            'version': self.version,
            'prompts_digest': triage_prompts.prompts_digest(),
            'model': self.model,
            'reasoning_effort': self.reasoning_effort,
            'max_output_tokens': self.max_output_tokens,
            'call_timeout_seconds': self.call_timeout_seconds,
            'budget_seconds': self.budget_seconds,
            'max_input_chars': self.max_input_chars,
            'price': [self.price.usd_per_mtok_input, self.price.usd_per_mtok_output],
            'checks': [
                rule.material()
                for rule in (self.shared_claim, self.independent_summaries, self.protect_reader)
            ],
        }
        encoded = json.dumps(material, sort_keys=True, ensure_ascii=False).encode('utf-8')
        return hashlib.sha256(encoded).hexdigest()


CANDIDATE_POLICY = CandidatePolicy(
    version='write_triage_candidate_v1',
    model='gpt-6.1-sol',
    reasoning_effort='low',
    max_output_tokens=1024,
    call_timeout_seconds=12.0,
    budget_seconds=15.0,
    max_input_chars=4000,
    shared_claim=CheckRule(
        check=Check.SHARED_CLAIM,
        prompt=triage_prompts.SHARED_CLAIM_PROMPT,
        text_keys=frozenset({'shared'}),
        nullable_keys=frozenset({'shared'}),
        scores=range(0, 101),
        passing_relations=frozenset({Relation.EXTENSION, Relation.SEPARATE}),
        passing_scores=range(20, 101),
    ),
    independent_summaries=CheckRule(
        check=Check.INDEPENDENT_SUMMARIES,
        prompt=triage_prompts.INDEPENDENT_SUMMARIES_PROMPT,
        text_keys=frozenset({'earlier', 'incoming'}),
        nullable_keys=frozenset(),
        scores=range(0, 101),
        passing_relations=frozenset({Relation.SEPARATE}),
        passing_scores=range(70, 101),
    ),
    # P's score is categorical: any valid one passes, zero included.
    protect_reader=CheckRule(
        check=Check.PROTECT_READER,
        prompt=triage_prompts.PROTECT_READER_PROMPT,
        text_keys=frozenset({'risk'}),
        nullable_keys=frozenset({'risk'}),
        scores=range(0, 3),
        passing_relations=frozenset({Relation.EXTENSION, Relation.SEPARATE}),
        passing_scores=range(0, 3),
    ),
)

CANDIDATE_POLICY_DIGEST = CANDIDATE_POLICY.digest()


@dataclass(frozen=True)
class CallRecord:
    """One model call: what it answered or why not, how long it took and what it cost."""

    check: Check
    #: The validated reply; ``None`` exactly when :attr:`fault` is set.
    answer: CheckAnswer | None
    fault: CallFault | None
    #: Whether :attr:`answer` clears the check's bar.
    passed: bool
    latency_seconds: float
    resolved_model: str | None
    usage: TokenUsage | None
    #: :attr:`usage` at list price, or the conservative bound when usage is missing.
    spend_usd: float
    spend_is_bound: bool
    #: A throttled call's Retry-After, when the upstream named one.
    retry_after_seconds: float | None = None

    def __post_init__(self) -> None:
        if (self.answer is None) == (self.fault is None):
            raise ValueError(f'a call record has an answer or a fault, never both or neither: {self}')
        if self.passed and self.answer is None:
            raise ValueError(f'a call that passed must carry its answer: {self}')


@dataclass(frozen=True)
class CandidateDecision:
    """The candidate's answer for one request, and what reaching it cost."""

    action: CandidateAction
    #: Why the baseline stands; ``None`` exactly when :attr:`action` is not KEEP.
    keep_reason: KeepReason | None
    #: The check whose call kept the link; ``None`` when no call decided the keep.
    keep_check: Check | None
    calls: tuple[CallRecord, ...]
    #: Loop-clock seconds from entry to answer: what the check adds to a write's critical path.
    critical_path_seconds: float
    policy_digest: str
    #: ``text_sha256`` of the re-read final parent's text: ``None`` when no record was
    #: re-read, or when the one re-read is not the decision's ``canonical_id``.
    parent_sha256: str | None
    child_sha256: str

    def __post_init__(self) -> None:
        problem = _decision_problem(self)
        if problem is not None:
            raise ValueError(f'invalid candidate decision ({problem}): {self}')

    @property
    def spend_usd(self) -> float:
        return sum(call.spend_usd for call in self.calls)

    @property
    def spend_is_bound(self) -> bool:
        return any(call.spend_is_bound for call in self.calls)


def _decision_problem(decision: CandidateDecision) -> str | None:
    keeps = decision.action is CandidateAction.KEEP
    if keeps != (decision.keep_reason is not None):
        return 'a keep, and only a keep, names its reason'
    if not keeps and not (len(decision.calls) == 3 and all(c.passed for c in decision.calls)):
        return 'a veto needs all three checks passed'
    if decision.keep_check is not None and not any(
        c.check is decision.keep_check and not c.passed for c in decision.calls
    ):
        return 'the deciding check has no call that kept the link'
    return None


def _baseline_reason(request: CandidateRequest) -> KeepReason | None:
    """Why the baseline filing is not an ordinary amendment the candidate may veto."""
    decision = request.decision
    if request.caller_controls:
        return KeepReason.CALLER_CONTROL
    if decision.outcome == OUTCOME_RESTATED:
        return KeepReason.RESTATEMENT
    if decision.outcome == OUTCOME_CONTESTED:
        return KeepReason.DISPUTE
    if (
        decision.outcome != OUTCOME_AMENDED or decision.canonical_id is None
        or decision.fail_open_stage is not None or decision.attach_refusals
    ):
        return KeepReason.NOT_ATTACHED
    return None


def _judgeable_target(request: CandidateRequest, max_chars: int) -> TargetRecord | KeepReason:
    """The re-read final parent, or why the pair cannot be judged as the study judged one."""
    target = request.target
    if target is None:
        return KeepReason.STALE_TARGET
    if target.memory_id != request.decision.canonical_id:
        return KeepReason.AMBIGUOUS_TARGET
    if target.parent_id is not None:
        return KeepReason.STALE_TARGET
    if not target.text.strip() or not request.child_text.strip():
        return KeepReason.ABSENT_TEXT
    if max(len(target.text), len(request.child_text)) > max_chars:
        return KeepReason.LONG_INPUT
    return target


_RELATION_WORDS = frozenset(Relation)

#: What follows the policy model's name in a dated snapshot of it, e.g. ``-2026-10-01``.
_SNAPSHOT_DATE = re.compile(r'-\d{4}-\d{2}-\d{2}')


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    body = dict(pairs)
    if len(body) != len(pairs):
        raise ValueError('a JSON object repeats a key')
    return body


def _finite_only(constant: str) -> Any:
    raise ValueError(f'{constant} is not a JSON number')


def _is_text(value: object, *, nullable: bool) -> bool:
    return isinstance(value, str) or (nullable and value is None)


def _parse_answer(rule: CheckRule, text: str | None) -> CheckAnswer | None:
    """*text* as the check's answer, or ``None`` when it is not exactly the check's JSON reply.

    Exactly: one JSON object, no repeated key, the rule's keys and no others,
    text where text belongs, a relation word, and an ``int`` score (never a
    ``bool``) inside the rule's range.
    """
    try:
        body = json.loads(text or '', object_pairs_hook=_unique_keys, parse_constant=_finite_only)
    except ValueError:
        return None
    if not isinstance(body, dict) or body.keys() != rule.reply_keys:
        return None
    if not all(_is_text(body[key], nullable=key in rule.nullable_keys) for key in rule.text_keys):
        return None
    relation, separation = body[RELATION_KEY], body[SEPARATION_KEY]
    if not (isinstance(relation, str) and relation in _RELATION_WORDS):
        return None
    if type(separation) is not int or separation not in rule.scores:
        return None
    return CheckAnswer(Relation(relation), separation)


def _is_policy_model(model: str, resolved_model: str | None) -> bool:
    """Whether the provider says *model* answered: by its name, or a dated snapshot of it."""
    if resolved_model is None or not resolved_model.startswith(model):
        return False
    return resolved_model == model or _SNAPSHOT_DATE.fullmatch(resolved_model, len(model)) is not None


def _read_reply(model: str, rule: CheckRule, reply: ResponsesReply) -> CheckAnswer | CallFault:
    """*reply* as *rule*'s answer from *model*, or why it is not a usable one."""
    if reply.incomplete:
        return CallFault.INCOMPLETE
    if not _is_policy_model(model, reply.resolved_model):
        return CallFault.MODEL_DRIFT
    if reply.usage is None:
        return CallFault.MISSING_USAGE
    answer = _parse_answer(rule, reply.text)
    return CallFault.MALFORMED if answer is None else answer


def _spend(
    policy: CandidatePolicy, rule: CheckRule, usage: TokenUsage | None, user_message: str,
) -> tuple[float, bool]:
    """*usage* at list price, else an upper bound: request UTF-8 bytes in, the output cap out.

    A token covers at least one byte of text, and the request's fixed framing
    is a few tokens against a slack of hundreds, so the bound is never low.
    """
    price = policy.price
    if usage is not None:
        return price.usd(usage.input_tokens, usage.output_tokens), False
    request_bytes = len((rule.prompt + user_message).encode('utf-8'))
    return price.usd(request_bytes, policy.max_output_tokens), True


def _sdk_fault(exc: openai.OpenAIError) -> CallFault:
    """The fault an SDK failure other than a timeout reports."""
    if isinstance(exc, (openai.AuthenticationError, openai.PermissionDeniedError)):
        return CallFault.AUTHENTICATION
    if classify_billing_exhaustion(exc) is not None:
        return CallFault.QUOTA_EXHAUSTED
    if isinstance(exc, openai.RateLimitError):
        return CallFault.THROTTLED
    return CallFault.TRANSPORT


@dataclass(frozen=True)
class _Session:
    """What every call of one decision shares, the budget's end on the loop clock included."""

    policy: CandidatePolicy
    model_call: ResponsesCall
    loop: asyncio.AbstractEventLoop
    user_message: str
    deadline: float

    def remaining(self) -> float:
        return self.deadline - self.loop.time()

    async def call(self, rule: CheckRule) -> CallRecord:
        """One attempt at *rule*, bounded by its call limit and by what is left of the budget.

        A timeout or another SDK failure becomes a faulted record of its kind.
        Any other exception is a fault in the code, not the model, and propagates.
        """
        policy = self.policy
        timeout = min(policy.call_timeout_seconds, self.remaining())
        started = self.loop.time()
        try:
            async with asyncio.timeout(timeout):
                reply = await self.model_call(
                    model=policy.model,
                    instructions=rule.prompt,
                    user_content=self.user_message,
                    text_format={'type': 'json_object'},
                    max_output_tokens=policy.max_output_tokens,
                    timeout=timeout,
                    reasoning_effort=policy.reasoning_effort,
                )
        except (TimeoutError, openai.APITimeoutError):
            return self.unanswered(rule, CallFault.LATE, started)
        except openai.OpenAIError as exc:
            fault = _sdk_fault(exc)
            retry_after = (
                transient_upstream_delay(exc, 1, base_delay_seconds=0.0)
                if fault is CallFault.THROTTLED else None
            )
            return self.unanswered(rule, fault, started, retry_after)
        return self.answered(rule, reply, started)

    def answered(self, rule: CheckRule, reply: ResponsesReply, started: float) -> CallRecord:
        """*rule*'s call, ended now with *reply*."""
        read = _read_reply(self.policy.model, rule, reply)
        answer = read if isinstance(read, CheckAnswer) else None
        spend, bound = _spend(self.policy, rule, reply.usage, self.user_message)
        return CallRecord(
        check=rule.check,
        answer=answer,
        fault=read if isinstance(read, CallFault) else None,
            passed=answer is not None and rule.passes(answer),
            latency_seconds=self.loop.time() - started,
            resolved_model=reply.resolved_model,
            usage=reply.usage,
            spend_usd=spend,
            spend_is_bound=bound,
        )

    def unanswered(
        self, rule: CheckRule, fault: CallFault, started: float, retry_after: float | None = None,
    ) -> CallRecord:
        """*rule*'s call, ended now without a reply. It may still be billed, so the bound is charged."""
        spend, bound = _spend(self.policy, rule, None, self.user_message)
        return CallRecord(
            check=rule.check, answer=None, fault=fault, passed=False,
            latency_seconds=self.loop.time() - started, resolved_model=None, usage=None,
            spend_usd=spend, spend_is_bound=bound, retry_after_seconds=retry_after,
        )

    async def call_together(self, *rules: CheckRule) -> tuple[CallRecord, ...]:
        """Every rule's call at once, until all pass or one keeps the link.

        The calls still in flight when one keeps are cancelled and joined, and
        recorded as cancelled. Cancelling this coroutine cancels and joins them all.
        """
        started = self.loop.time()
        tasks = [asyncio.ensure_future(self.call(rule)) for rule in rules]
        try:
            await _until_one_keeps(tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.wait(tasks)
        return tuple(
            self.unanswered(rule, CallFault.CANCELLED, started) if task.cancelled() else task.result()
            for rule, task in zip(rules, tasks, strict=True)
        )


async def _until_one_keeps(tasks: Sequence[asyncio.Future[CallRecord]]) -> None:
    pending = set(tasks)
    while pending:
        done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        if any(not task.result().passed for task in done):
            return


def _keep_reason(call: CallRecord) -> KeepReason:
    return KeepReason.CHECK_KEPT if call.fault is None else _FAULT_KEEP_REASONS[call.fault]


def _filing(shared_claim: CallRecord, protect_reader: CallRecord) -> CandidateAction:
    """A passing veto's filing: with a preview exactly when A and P both say extension."""
    both_extend = all(
        call.answer is not None and call.answer.relation is Relation.EXTENSION
        for call in (shared_claim, protect_reader)
    )
    return CandidateAction.STANDALONE_WITH_PREVIEW if both_extend else CandidateAction.STANDALONE


def candidate_model_call(client_kwargs: Mapping[str, Any]) -> ResponsesCall:
    """The candidate's transport over an existing route's client kwargs: one SDK attempt, never retried."""
    return functools.partial(call_openai_responses, client_kwargs, max_retries=0)


async def decide_candidate(
    request: CandidateRequest,
    *,
    model_call: ResponsesCall,
    budget_seconds: float = CANDIDATE_POLICY.budget_seconds,
) -> CandidateDecision:
    """Check *request*'s baseline amendment against its final parent (PRD §2).

    A request that is not an ordinary amendment of a re-read, live parent keeps
    the baseline without a call. Otherwise check A runs alone, and only when it
    passes do B and P run together under what is left of *budget_seconds*. A
    veto needs all three to pass. Every call is one attempt on *model_call*
    (see :func:`candidate_model_call`), and any fault keeps the baseline with
    its reason. Cancelling this coroutine cancels every call in flight.

    Raises ValueError for a budget beyond the policy's, which is a caller bug;
    a budget already spent keeps the baseline as late.
    """
    policy = CANDIDATE_POLICY
    if not budget_seconds <= policy.budget_seconds:
        raise ValueError(
            f'budget_seconds={budget_seconds!r} is not within the policy budget of '
            f'{policy.budget_seconds} s',
        )
    loop = asyncio.get_running_loop()
    started = loop.time()
    target = request.target
    # Only the final parent's hash joins this decision to its parent id.
    parent_sha256 = (
        text_sha256(target.text)
        if target is not None and target.memory_id == request.decision.canonical_id else None
    )

    def decided(
        action: CandidateAction,
        reason: KeepReason | None,
        calls: tuple[CallRecord, ...] = (),
        keep_check: Check | None = None,
    ) -> CandidateDecision:
        return CandidateDecision(
            action=action,
            keep_reason=reason,
            keep_check=keep_check,
            calls=calls,
            critical_path_seconds=loop.time() - started,
            policy_digest=CANDIDATE_POLICY_DIGEST,
            parent_sha256=parent_sha256,
            child_sha256=text_sha256(request.child_text),
        )

    screened = _baseline_reason(request) or _judgeable_target(request, policy.max_input_chars)
    if isinstance(screened, KeepReason):
        return decided(CandidateAction.KEEP, screened)
    session = _Session(
        policy, model_call, loop,
        triage_prompts.render_user_message(screened.text, request.child_text),
        deadline=started + budget_seconds,
    )
    if session.remaining() <= 0:
        return decided(CandidateAction.KEEP, KeepReason.LATE)
    shared_claim = await session.call(policy.shared_claim)
    if not shared_claim.passed:
        return decided(
            CandidateAction.KEEP, _keep_reason(shared_claim), (shared_claim,), shared_claim.check,
        )
    if session.remaining() <= 0:
        return decided(CandidateAction.KEEP, KeepReason.LATE, (shared_claim,))
    summaries, protect_reader = await session.call_together(
        policy.independent_summaries, policy.protect_reader,
    )
    calls = (shared_claim, summaries, protect_reader)
    deciding = next(
        (
            call for call in (summaries, protect_reader)
            if not call.passed and call.fault is not CallFault.CANCELLED
        ),
        None,
    )
    if deciding is not None:
        return decided(CandidateAction.KEEP, _keep_reason(deciding), calls, deciding.check)
    return decided(_filing(shared_claim, protect_reader), None, calls)
