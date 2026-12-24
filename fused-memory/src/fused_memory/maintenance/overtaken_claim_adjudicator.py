"""The overtaken-claim judge: is a declared claim overtaken, does it hold, or is it unclear?

Contract: ``plans/fused-recall-relations-and-routes-prd.md`` C7, "Judge". The
model reads the brief at :data:`BRIEF_PATH` as its instructions and sees only
the inputs C7 lists:

- for a task link: the note's text, the relation word, and the task's title,
  status and how it finished;
- for a file marker: the note's text, the path, the titles of the tasks that
  landed on it since the note was written, and a capped diff of the path.

The inputs carry a caller key that never reaches the model; items are keyed
by position.

Batching, reply parsing, id validation and typed failures follow
``link_adjudicator.adjudicate_links``. Its failure labels
(:class:`~fused_memory.maintenance.link_adjudicator.AdjudicationFailure`), its
truncation marker and its reply value are reused here. The judge's
**identity** is the pair (model, :func:`prompt_sha256`).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, TypeAlias

from shared.account_reserve import WorkClass, WorkKind
from shared.claude_argv import no_mcp_servers_config
from shared.cli_invoke import AllAccountsCappedException, invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.neutral_cwd import neutral_cli_cwd
from shared.streak import KeyedStreaks

from fused_memory.maintenance.link_adjudicator import (
    AdjudicationFailure,
    ShardReply,
    cap_text,
)
from fused_memory.maintenance.overtaken_claim_candidates import (
    ClaimKey,
    ClaimKind,
    ClaimVerdict,
)
from fused_memory.models.invocation_ledger import InvocationLedger, ledger_invoke_kwargs
from fused_memory.utils.referent_resolution import Relation

if TYPE_CHECKING:
    from shared.usage_gate import UsageGate

    from fused_memory.config.schema import OvertakenClaimsConfig

BRIEF_PATH = Path(__file__).resolve().parents[3] / 'calibration' / 'overtaken_claims_brief.md'

VERDICT_OUTPUT_SCHEMA: dict[str, Any] = {
    'type': 'object',
    'properties': {
        'verdicts': {
            'type': 'array',
            'items': {
                'type': 'object',
                'properties': {
                    'id': {'type': 'string'},
                    'verdict': {'type': 'string', 'enum': [verdict.value for verdict in ClaimVerdict]},
                    'sentence': {'type': 'string'},
                },
                'required': ['id', 'verdict', 'sentence'],
                'additionalProperties': False,
            },
        },
    },
    'required': ['verdicts'],
    'additionalProperties': False,
}
_VERDICT_WORDS = frozenset(verdict.value for verdict in ClaimVerdict)
_REPLY_KEYS = frozenset(VERDICT_OUTPUT_SCHEMA['required'])
_ENTRY_KEYS = frozenset(VERDICT_OUTPUT_SCHEMA['properties']['verdicts']['items']['required'])


@dataclass(frozen=True)
class TaskLinkInput:
    key: ClaimKey
    note_text: str
    relation: Relation
    task_title: str
    task_status: str
    finished_how: str


@dataclass(frozen=True)
class FileMarkerInput:
    key: ClaimKey
    note_text: str
    path: str
    landed_titles: tuple[str, ...]
    diff: str


ClaimInput: TypeAlias = TaskLinkInput | FileMarkerInput


@dataclass(frozen=True)
class TaskLinkItem:
    item_id: str
    note_text: str
    relation: str
    task_title: str
    task_status: str
    finished_how: str

    @property
    def kind(self) -> ClaimKind:
        return ClaimKind.TASK_LINK


@dataclass(frozen=True)
class FileMarkerItem:
    item_id: str
    note_text: str
    path: str
    landed_titles: tuple[str, ...]
    diff: str

    @property
    def kind(self) -> ClaimKind:
        return ClaimKind.FILE_MARKER


ClaimShardItem: TypeAlias = TaskLinkItem | FileMarkerItem


@dataclass(frozen=True)
class ClaimShard:
    model: str
    items: tuple[ClaimShardItem, ...]


@dataclass(frozen=True)
class AdjudicatorIdentity:
    model: str
    prompt_sha256: str


@dataclass(frozen=True)
class ClaimJudgment:
    """The verdict on one claim and its sentence, or why there is none. Never both."""

    key: ClaimKey
    verdict: ClaimVerdict | None = None
    sentence: str = ''
    failure: AdjudicationFailure | None = None
    detail: str = ''

    def __post_init__(self) -> None:
        if (self.verdict is None) == (self.failure is None):
            raise ValueError(
                f'{self.key}: exactly one of verdict ({self.verdict}) and '
                f'failure ({self.failure}) must be set',
            )


_PROTOCOL = (
    'Answer through the structured output only. The user message holds the '
    'items, each headed ITEM <id> and followed by its KIND and inputs. Return '
    'one entry per ITEM id, using each id exactly once, with the verdict word '
    'and one sentence.'
)


def render_system_prompt(brief_text: str) -> str:
    return f'{brief_text.rstrip()}\n\n## Protocol for this call\n\n{_PROTOCOL}\n'


def prompt_sha256(brief_text: str, field_chars: int) -> str:
    """The prompt version: everything besides the model that decides what the model is asked."""
    identity = {'system_prompt': render_system_prompt(brief_text), 'field_chars': field_chars}
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode('utf-8')).hexdigest()


def _render_item(item: ClaimShardItem) -> str:
    head = f'ITEM {item.item_id}\nKIND: {item.kind.value}\nNOTE: {item.note_text}'
    if isinstance(item, TaskLinkItem):
        return (
            f'{head}\nRELATION: {item.relation}\nTASK TITLE: {item.task_title}\n'
            f'TASK STATUS: {item.task_status}\nFINISHED HOW: {item.finished_how}'
        )
    landed = '\n'.join(f'- {title}' for title in item.landed_titles) or '(none)'
    return (
        f'{head}\nPATH: {item.path}\nTASKS LANDED ON THE PATH SINCE THE NOTE:\n{landed}\n'
        f'DIFF:\n{item.diff}'
    )


def render_user_prompt(shard: ClaimShard) -> str:
    return '\n\n'.join(_render_item(item) for item in shard.items)


class ClaimShardAsker(Protocol):
    async def __call__(self, shard: ClaimShard) -> ShardReply: ...


StormHook: TypeAlias = Callable[[Mapping[str, Any]], None]
ShardVerdicts: TypeAlias = dict[str, tuple[ClaimVerdict, str]]
ShardFailure: TypeAlias = tuple[AdjudicationFailure, str]


async def adjudicate_claims(
    inputs: Sequence[ClaimInput],
    *,
    model: str,
    shard_size: int,
    field_chars: int,
    failure_streak: int,
    ask: ClaimShardAsker | None = None,
    on_failure_storm: StormHook | None = None,
) -> list[ClaimJudgment]:
    """One :class:`ClaimJudgment` per input, in order; a failure is counted, never defaulted.

    *failure_streak* consecutive failed shards stop the run: *on_failure_storm*
    gets the storm summary, and every input not yet asked fails as not_attempted.
    A usage cap is not a failure: an
    :class:`~shared.cli_invoke.AllAccountsCappedException` (the cap patience ran
    out) propagates, and no judgment is returned.
    """
    _refuse_duplicate_keys(inputs)
    ask = ask if ask is not None else ClaudeClaimAsker()
    chunks = [tuple(inputs[start:start + shard_size]) for start in range(0, len(inputs), shard_size)]
    failures: KeyedStreaks[None] = KeyedStreaks(threshold=failure_streak)
    failed_shards: list[ShardFailure] = []
    judgments: list[ClaimJudgment] = []
    for index, chunk in enumerate(chunks):
        shard = _shard(chunk, model, field_chars)
        outcome = parse_claim_reply(shard, await _ask(ask, shard))
        judgments.extend(_judgments(chunk, outcome))
        if not isinstance(outcome, tuple):
            failures.success(None)
            continue
        failed_shards.append(outcome)
        step = failures.failure(None)
        if step.fired:
            if on_failure_storm is not None:
                on_failure_storm(_storm_summary(
                    failed_shards[-step.count:], threshold=failure_streak,
                    shards_failed=len(failed_shards), model=model, shards_total=len(chunks),
                ))
            judgments.extend(_not_attempted(chunks[index + 1:], len(failed_shards)))
            break
    return judgments


def _refuse_duplicate_keys(inputs: Sequence[ClaimInput]) -> None:
    repeated = [key for key, count in Counter(item.key for item in inputs).items() if count > 1]
    if repeated:
        raise ValueError(f'duplicate claim keys: {repeated}')


def _item(position: int, claim: ClaimInput, field_chars: int) -> ClaimShardItem:
    item_id = f'c{position}'
    note_text = cap_text(claim.note_text, field_chars)
    if isinstance(claim, TaskLinkInput):
        return TaskLinkItem(
            item_id=item_id, note_text=note_text, relation=claim.relation.value,
            task_title=claim.task_title, task_status=claim.task_status,
            finished_how=claim.finished_how,
        )
    return FileMarkerItem(
        item_id=item_id, note_text=note_text, path=claim.path,
        landed_titles=claim.landed_titles, diff=cap_text(claim.diff, field_chars),
    )


def _shard(chunk: Sequence[ClaimInput], model: str, field_chars: int) -> ClaimShard:
    return ClaimShard(
        model=model,
        items=tuple(_item(position, claim, field_chars) for position, claim in enumerate(chunk, 1)),
    )


async def _ask(ask: ClaimShardAsker, shard: ClaimShard) -> ShardReply:
    # A cap is waited out by invoke_with_cap_retry and is never a failed shard;
    # only its 14-day sanity bound ends the run, and the overtaken sweep then
    # writes its aborted report and re-raises.
    try:
        return await ask(shard)
    except AllAccountsCappedException:
        raise
    except Exception as exc:  # any asker fault fails its shard, never the run
        return ShardReply(success=False, detail=f'{type(exc).__name__}: {exc}')


def parse_claim_reply(shard: ClaimShard, reply: ShardReply) -> ShardVerdicts | ShardFailure:
    """The verdict and sentence per item id, or why the shard fails whole."""
    if not reply.success:
        return AdjudicationFailure.CLI_FAILED, reply.detail or 'the CLI call failed'
    entries = _reply_entries(reply.structured_output)
    if isinstance(entries, str):
        return AdjudicationFailure.PARSE_FAILURE, entries
    return _id_mismatch(shard, entries) or {
        entry['id']: (ClaimVerdict(entry['verdict']), entry['sentence']) for entry in entries
    }


def _reply_entries(payload: Any) -> list[dict[str, Any]] | str:
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError as exc:
            return f'structured output is not JSON: {exc}'
    if not isinstance(payload, dict) or set(payload) != _REPLY_KEYS:
        return f'structured output is not an object of exactly {sorted(_REPLY_KEYS)}'
    entries = payload['verdicts']
    if not isinstance(entries, list):
        return 'verdicts is not a list'
    for index, entry in enumerate(entries):
        problem = _entry_problem(entry)
        if problem is not None:
            return f'verdicts[{index}]: {problem}'
    return entries


def _entry_problem(entry: Any) -> str | None:
    if not isinstance(entry, dict) or set(entry) != _ENTRY_KEYS:
        return f'not an object of exactly {sorted(_ENTRY_KEYS)}'
    if not all(isinstance(entry[key], str) for key in _ENTRY_KEYS):
        return 'a field is not a string'
    if entry['verdict'] not in _VERDICT_WORDS:
        return f'{entry["verdict"]!r} is not a verdict word'
    if not entry['sentence'].strip():
        return 'the sentence is empty'
    return None


def _id_mismatch(shard: ClaimShard, entries: list[dict[str, Any]]) -> ShardFailure | None:
    answered = Counter(entry['id'] for entry in entries)
    expected = {item.item_id for item in shard.items}
    duplicate = sorted(item_id for item_id, count in answered.items() if count > 1)
    if duplicate:
        return AdjudicationFailure.DUPLICATE_ID, f'answered more than once: {duplicate}'
    unknown = sorted(set(answered) - expected)
    if unknown:
        return AdjudicationFailure.UNKNOWN_ID, f'not in the shard: {unknown}'
    omitted = sorted(expected - set(answered))
    if omitted:
        return AdjudicationFailure.OMITTED_ID, f'not answered: {omitted}'
    return None


def _judgments(
    chunk: Sequence[ClaimInput], outcome: ShardVerdicts | ShardFailure,
) -> list[ClaimJudgment]:
    if isinstance(outcome, tuple):
        failure, detail = outcome
        return [ClaimJudgment(claim.key, failure=failure, detail=detail) for claim in chunk]
    judgments = []
    for position, claim in enumerate(chunk, 1):
        verdict, sentence = outcome[f'c{position}']
        judgments.append(ClaimJudgment(claim.key, verdict=verdict, sentence=sentence))
    return judgments


def _not_attempted(chunks: Sequence[Sequence[ClaimInput]], shards_failed: int) -> list[ClaimJudgment]:
    detail = f'adjudication stopped after {shards_failed} failed shards'
    return [
        ClaimJudgment(claim.key, failure=AdjudicationFailure.NOT_ATTEMPTED, detail=detail)
        for chunk in chunks
        for claim in chunk
    ]


def _storm_summary(
    run: Sequence[ShardFailure], *, threshold: int, shards_failed: int, model: str, shards_total: int,
) -> dict[str, Any]:
    return {
        'count': len(run),
        'threshold': threshold,
        'labels': sorted({failure.value for failure, _ in run}),
        'shards_failed': shards_failed,
        'model': model,
        'shards_total': shards_total,
    }


#: Never 1; see reconciliation/judge.py::_JUDGE_CLI_MAX_TURNS for why.
_MAX_TURNS = 3
#: One shard is up to 40 claims of a 4,000-character note and diff each.
_SHARD_TIMEOUT_SECONDS = 900.0
_SHARD_MAX_BUDGET_USD = 5.0
_FAILED_OUTPUT_CHARS = 200
#: The call site's class for the allowance reserve: background work, kept off the
#: reserve account unless the roster's ``reserve.admit_background_roles`` lists the role.
WORK_CLASS = WorkClass(kind=WorkKind.BACKGROUND, role='overtaken_claim_adjudicator')

Invoke: TypeAlias = Callable[..., Awaitable[AgentResult]]


class ClaudeClaimAsker:
    """Asks one shard of the Claude CLI with the brief as its instructions, in
    ``link_adjudicator.ClaudeShardAsker``'s call shape. Each shard's call
    writes one row to *ledger*; None writes none. The call runs on *usage_gate*,
    the account pool; None dispatches with no token of its own."""

    def __init__(
        self,
        *,
        brief_text: str | None = None,
        brief_path: Path = BRIEF_PATH,
        invoke: Invoke = invoke_with_cap_retry,
        ledger: InvocationLedger | None = None,
        usage_gate: UsageGate | None = None,
    ) -> None:
        self._brief_text = brief_text
        self._brief_path = brief_path
        self._invoke = invoke
        self._ledger = ledger
        self._usage_gate = usage_gate

    async def __call__(self, shard: ClaimShard) -> ShardReply:
        try:
            brief = self._brief_text
            if brief is None:
                brief = await asyncio.to_thread(self._brief_path.read_text, encoding='utf-8')
            result = await self._invoke(
                usage_gate=self._usage_gate,
                label=f'overtaken-claim-adjudicator[{shard.model}]',
                prompt=render_user_prompt(shard),
                system_prompt=render_system_prompt(brief),
                cwd=neutral_cli_cwd(),
                model=shard.model,
                max_turns=_MAX_TURNS,
                max_budget_usd=_SHARD_MAX_BUDGET_USD,
                disallowed_tools=['*'],
                output_schema=VERDICT_OUTPUT_SCHEMA,
                mcp_config=no_mcp_servers_config(),
                strict_mcp_config=True,
                permission_mode='bypassPermissions',
                timeout_seconds=_SHARD_TIMEOUT_SECONDS,
                work_class=WORK_CLASS,
                **ledger_invoke_kwargs(self._ledger),
            )
        except AllAccountsCappedException:
            raise
        except Exception as exc:  # a failed call is a failed shard
            return ShardReply(success=False, detail=f'{type(exc).__name__}: {exc}')
        return _shard_reply(result)


def _shard_reply(result: AgentResult) -> ShardReply:
    detail = '' if result.success else (
        f'subtype={result.subtype!r} timed_out={result.timed_out} '
        f'output={result.output[:_FAILED_OUTPUT_CHARS]!r}'
    )
    return ShardReply(
        success=result.success,
        structured_output=result.structured_output,
        cost_usd=result.cost_usd,
        detail=detail,
    )


class ClaimAdjudicator(Protocol):
    """Judges claims under one identity, naming the invocations-ledger run its
    calls are written under, or None when they are written nowhere."""

    @property
    def identity(self) -> AdjudicatorIdentity: ...

    @property
    def invocation_run_id(self) -> str | None: ...

    async def __call__(
        self, inputs: Sequence[ClaimInput], *, on_failure_storm: StormHook | None = None,
    ) -> list[ClaimJudgment]: ...


@dataclass(frozen=True)
class ConfiguredClaimAdjudicator:
    """:func:`adjudicate_claims` with its leaves and one rendered prompt bound."""

    identity: AdjudicatorIdentity
    shard_size: int
    field_chars: int
    failure_streak: int
    ask: ClaimShardAsker
    invocation_run_id: str | None

    async def __call__(
        self, inputs: Sequence[ClaimInput], *, on_failure_storm: StormHook | None = None,
    ) -> list[ClaimJudgment]:
        return await adjudicate_claims(
            inputs,
            model=self.identity.model,
            shard_size=self.shard_size,
            field_chars=self.field_chars,
            failure_streak=self.failure_streak,
            ask=self.ask,
            on_failure_storm=on_failure_storm,
        )


def configured_claim_adjudicator(
    config: OvertakenClaimsConfig,
    *,
    ask: ClaimShardAsker | None = None,
    brief_text: str | None = None,
    brief_path: Path = BRIEF_PATH,
    invoke: Invoke = invoke_with_cap_retry,
    ledger: InvocationLedger | None = None,
    usage_gate: UsageGate | None = None,
) -> ConfiguredClaimAdjudicator:
    """The ``overtaken_claims`` leaves and the brief, both read now, bound for a run.

    *ask* defaults to a :class:`ClaudeClaimAsker` over the same brief text,
    calling the CLI through *invoke* on *usage_gate* and writing each call's row
    to *ledger* (*ledger* and *usage_gate* are unused with *ask*).
    """
    brief = brief_path.read_text(encoding='utf-8') if brief_text is None else brief_text
    if ask is None:
        ask = ClaudeClaimAsker(
            brief_text=brief, invoke=invoke, ledger=ledger, usage_gate=usage_gate,
        )
        invocation_run_id = None if ledger is None else ledger.run_id
    else:
        invocation_run_id = None
    return ConfiguredClaimAdjudicator(
        identity=AdjudicatorIdentity(
            model=config.adjudicator_model,
            prompt_sha256=prompt_sha256(brief, config.field_chars),
        ),
        shard_size=config.shard_size,
        field_chars=config.field_chars,
        failure_streak=config.shard_failure_streak,
        ask=ask,
        invocation_run_id=invocation_run_id,
    )
