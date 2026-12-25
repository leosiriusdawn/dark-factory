"""The overtaken-claim judge (PRD C7 "Judge"), driven through adjudicate_claims.

plans/fused-recall-relations-and-routes-prd.md C7: the model sees only the
listed inputs per claim and answers overtaken, holds or unclear with one
sentence. Batching, parsing, id validation and typed failures follow
link_adjudicator.adjudicate_links, whose failure labels are reused.
"""

from __future__ import annotations

import dataclasses
import functools
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _invocation_ledger import invocation_rows
from _invocation_tokens import agent_result_with_tokens
from shared.account_reserve import WorkClass, WorkKind
from shared.cli_invoke import AllAccountsCappedException, invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.cost_store import CostStore
from shared.testing_reserve import ReserveClock, reserve_gate

from fused_memory.config.schema import OvertakenClaimsConfig
from fused_memory.maintenance.link_adjudicator import (
    TRUNCATION_MARKER,
    AdjudicationFailure,
    ShardReply,
)
from fused_memory.maintenance.overtaken_claim_adjudicator import (
    BRIEF_PATH,
    VERDICT_OUTPUT_SCHEMA,
    ClaimShard,
    ClaudeClaimAsker,
    FileMarkerInput,
    TaskLinkInput,
    adjudicate_claims,
    configured_claim_adjudicator,
    prompt_sha256,
)
from fused_memory.maintenance.overtaken_claim_candidates import ClaimKey, ClaimKind, ClaimVerdict
from fused_memory.models.invocation_ledger import InvocationLedger, LedgerRole
from fused_memory.utils.referent_resolution import Relation


def _task_input(n: int = 1, *, text: str = 'Merges wait until task 12 lands.') -> TaskLinkInput:
    return TaskLinkInput(
        key=ClaimKey('dark_factory', f'note-{n}', ClaimKind.TASK_LINK, f'dark_factory:{n}'),
        note_text=text,
        relation=Relation.BLOCKER,
        task_title=f'Task {n} title',
        task_status='done',
        finished_how='merged',
    )


def _file_input(n: int = 1, *, diff: str = '+new line') -> FileMarkerInput:
    return FileMarkerInput(
        key=ClaimKey('dark_factory', f'file-note-{n}', ClaimKind.FILE_MARKER, 'src/a.py'),
        note_text='src/a.py retries three times.',
        path='src/a.py',
        landed_titles=('Retry once', 'Tidy a.py'),
        diff=diff,
    )


class ScriptedAsker:
    """Records each shard; answers from a script, or overtaken for every item."""

    def __init__(self, *replies: ShardReply | Exception) -> None:
        self.shards: list[ClaimShard] = []
        self._replies = list(replies)

    async def __call__(self, shard: ClaimShard) -> ShardReply:
        self.shards.append(shard)
        if self._replies:
            reply = self._replies.pop(0)
            if isinstance(reply, Exception):
                raise reply
            return reply
        return _answer(shard)


def _answer(shard: ClaimShard, verdict: str = 'overtaken') -> ShardReply:
    return ShardReply(success=True, structured_output={'verdicts': [
        {'id': item.item_id, 'verdict': verdict, 'sentence': f'About {item.item_id}.'}
        for item in shard.items
    ]})


async def _judge(inputs, ask, *, shard_size=40, field_chars=4000, failure_streak=3, storms=None):
    return await adjudicate_claims(
        inputs, model='opus', shard_size=shard_size, field_chars=field_chars,
        failure_streak=failure_streak, ask=ask,
        on_failure_storm=None if storms is None else storms.append,
    )


class TestWhatTheModelSees:
    @pytest.mark.asyncio
    async def test_a_task_link_item_carries_only_the_listed_inputs(self):
        ask = ScriptedAsker()
        long_text = 'x' * 50

        await _judge([_task_input(text=long_text)], ask, field_chars=10)

        (item,) = ask.shards[0].items
        assert item.kind is ClaimKind.TASK_LINK
        assert dataclasses.asdict(item) == {
            'item_id': item.item_id,
            'note_text': 'x' * 10 + TRUNCATION_MARKER.format(total=50),
            'relation': 'blocker',
            'task_title': 'Task 1 title',
            'task_status': 'done',
            'finished_how': 'merged',
        }

    @pytest.mark.asyncio
    async def test_a_file_marker_item_carries_only_the_listed_inputs(self):
        ask = ScriptedAsker()

        await _judge([_file_input(diff='d' * 30)], ask, field_chars=20)

        (item,) = ask.shards[0].items
        assert item.kind is ClaimKind.FILE_MARKER
        assert dataclasses.asdict(item) == {
            'item_id': item.item_id,
            'note_text': 'src/a.py retries three times.'[:20] + TRUNCATION_MARKER.format(total=29),
            'path': 'src/a.py',
            'landed_titles': ('Retry once', 'Tidy a.py'),
            'diff': 'd' * 20 + TRUNCATION_MARKER.format(total=30),
        }

    @pytest.mark.asyncio
    async def test_items_are_keyed_by_position_never_by_note(self):
        ask = ScriptedAsker()

        await _judge([_task_input(1), _file_input(2), _task_input(3)], ask)

        ids = [item.item_id for item in ask.shards[0].items]
        assert len(set(ids)) == 3
        assert not any('note' in item_id or 'dark_factory' in item_id for item_id in ids)


class TestVerdicts:
    @pytest.mark.asyncio
    async def test_one_judgment_per_input_in_order(self):
        inputs = [_task_input(1), _file_input(2), _task_input(3)]

        judgments = await _judge(inputs, ScriptedAsker(), shard_size=2)

        assert [j.key for j in judgments] == [i.key for i in inputs]
        assert [j.verdict for j in judgments] == [ClaimVerdict.OVERTAKEN] * 3
        assert all(j.sentence.startswith('About ') for j in judgments)
        assert all(j.failure is None for j in judgments)

    def test_the_schema_enum_is_the_three_verdicts(self):
        entry = VERDICT_OUTPUT_SCHEMA['properties']['verdicts']['items']
        assert entry['properties']['verdict']['enum'] == ['overtaken', 'holds', 'unclear']


def _reply(entries: list[dict[str, Any]]) -> ShardReply:
    return ShardReply(success=True, structured_output={'verdicts': entries})


class TestTypedFailures:
    @pytest.mark.parametrize(
        ('reply', 'label'),
        [
            (ShardReply(success=False, detail='exit 1'), AdjudicationFailure.CLI_FAILED),
            (ShardReply(success=True, structured_output='not json'), AdjudicationFailure.PARSE_FAILURE),
            (_reply([{'id': 'c1', 'verdict': 'holds', 'sentence': 's'}]), AdjudicationFailure.OMITTED_ID),
            (_reply([
                {'id': 'c1', 'verdict': 'holds', 'sentence': 's'},
                {'id': 'c1', 'verdict': 'holds', 'sentence': 's'},
                {'id': 'c2', 'verdict': 'holds', 'sentence': 's'},
            ]), AdjudicationFailure.DUPLICATE_ID),
            (_reply([
                {'id': 'c1', 'verdict': 'holds', 'sentence': 's'},
                {'id': 'c2', 'verdict': 'holds', 'sentence': 's'},
                {'id': 'zz', 'verdict': 'holds', 'sentence': 's'},
            ]), AdjudicationFailure.UNKNOWN_ID),
            (_reply([
                {'id': 'c1', 'verdict': 'corrects', 'sentence': 's'},
                {'id': 'c2', 'verdict': 'holds', 'sentence': 's'},
            ]), AdjudicationFailure.PARSE_FAILURE),
            (_reply([
                {'id': 'c1', 'verdict': 'overtaken', 'sentence': '  '},
                {'id': 'c2', 'verdict': 'holds', 'sentence': 's'},
            ]), AdjudicationFailure.PARSE_FAILURE),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_bad_reply_fails_its_whole_shard(self, reply, label):
        ask = ScriptedAsker(reply)

        judgments = await _judge([_task_input(1), _task_input(2)], ask)

        assert [item.item_id for item in ask.shards[0].items] == ['c1', 'c2']
        assert [j.failure for j in judgments] == [label, label]
        assert all(j.verdict is None and j.detail for j in judgments)

    @pytest.mark.asyncio
    async def test_a_raising_asker_fails_its_shard_and_the_run_goes_on(self):
        ask = ScriptedAsker(RuntimeError('boom'))

        judgments = await _judge([_task_input(1), _task_input(2)], ask, shard_size=1)

        assert judgments[0].failure is AdjudicationFailure.CLI_FAILED
        assert 'boom' in judgments[0].detail
        assert judgments[1].verdict is ClaimVerdict.OVERTAKEN


class TestStorm:
    @pytest.mark.asyncio
    async def test_three_failed_shards_stop_the_run_once(self):
        failed = ShardReply(success=False, detail='exit 1')
        ask = ScriptedAsker(failed, failed, failed, failed, failed)
        storms: list[dict[str, Any]] = []

        judgments = await _judge(
            [_task_input(n) for n in range(1, 6)], ask,
            shard_size=1, failure_streak=3, storms=storms,
        )

        assert len(ask.shards) == 3
        assert len(storms) == 1
        storm = storms[0]
        assert {key: storm[key] for key in ('count', 'threshold', 'labels', 'model', 'shards_total')} == {
            'count': 3, 'threshold': 3, 'labels': ['cli_failed'], 'model': 'opus', 'shards_total': 5,
        }
        assert [j.failure for j in judgments] == [
            AdjudicationFailure.CLI_FAILED, AdjudicationFailure.CLI_FAILED,
            AdjudicationFailure.CLI_FAILED, AdjudicationFailure.NOT_ATTEMPTED,
            AdjudicationFailure.NOT_ATTEMPTED,
        ]


class TestIdentity:
    def test_the_identity_names_the_model_and_the_prompt(self):
        config = OvertakenClaimsConfig(adjudicator_model='sonnet', field_chars=1000)

        adjudicator = configured_claim_adjudicator(config, ask=ScriptedAsker(), brief_text='Brief A')

        assert adjudicator.identity.model == 'sonnet'
        assert adjudicator.identity.prompt_sha256 == prompt_sha256('Brief A', 1000)

    def test_the_prompt_hash_moves_with_the_brief_and_the_cap_not_the_model(self):
        def sha(**overrides) -> str:
            brief = overrides.pop('brief', 'Brief A')
            config = OvertakenClaimsConfig(**overrides)
            return configured_claim_adjudicator(
                config, ask=ScriptedAsker(), brief_text=brief,
            ).identity.prompt_sha256

        assert sha(brief='Brief B') != sha()
        assert sha(field_chars=1000) != sha()
        assert sha(adjudicator_model='haiku') == sha()

    def test_the_tracked_brief_is_read_by_default(self):
        assert BRIEF_PATH.is_file(), BRIEF_PATH
        config = OvertakenClaimsConfig()

        adjudicator = configured_claim_adjudicator(config, ask=ScriptedAsker())

        assert adjudicator.identity.prompt_sha256 == prompt_sha256(
            BRIEF_PATH.read_text(encoding='utf-8'), config.field_chars,
        )

    @pytest.mark.asyncio
    async def test_a_configured_adjudicator_judges_with_its_bound_leaves(self):
        ask = ScriptedAsker()
        config = OvertakenClaimsConfig(shard_size=1, adjudicator_model='sonnet')
        adjudicator = configured_claim_adjudicator(config, ask=ask, brief_text='Brief A')

        judgments = await adjudicator([_task_input(1), _task_input(2)])

        assert [shard.model for shard in ask.shards] == ['sonnet', 'sonnet']
        assert [j.verdict for j in judgments] == [ClaimVerdict.OVERTAKEN] * 2


class FakeInvoke:
    """Stands in for invoke_with_cap_retry: records each call's kwargs, answers or raises *result*."""

    def __init__(self, result: AgentResult | Exception) -> None:
        self.calls: list[dict[str, Any]] = []
        self._result = result

    async def __call__(self, **kwargs: Any) -> AgentResult:
        self.calls.append(kwargs)
        if isinstance(self._result, Exception):
            raise self._result
        return self._result


_ONE_HOLDS = {'verdicts': [{'id': 'c1', 'verdict': 'holds', 'sentence': 'It holds.'}]}


def _capped() -> AllAccountsCappedException:
    return AllAccountsCappedException(
        retries=3, elapsed_secs=14 * 86400.0, label='overtaken-claim-adjudicator',
    )


class TestACapIsWaitedOutNeverAFailedShard:
    """Task 14768, Leo's rule (shared/src/shared/cli_invoke.py): a usage cap is
    waited out by invoke_with_cap_retry with its default patience and is never
    a failed shard or a ledgered failed judgment; only the 14-day sanity bound
    ends the run, by propagating."""

    @pytest.mark.asyncio
    async def test_the_asker_narrows_no_cap_patience(self):
        invoke = FakeInvoke(AgentResult(success=True, output='', structured_output=_ONE_HOLDS))

        await ClaudeClaimAsker(brief_text='Judge each claim.', invoke=invoke)(
            ClaimShard(model='opus', items=()),
        )

        (call,) = invoke.calls
        assert 'cap_wait_sanity_secs' not in call

    @pytest.mark.asyncio
    async def test_the_configured_asker_narrows_no_cap_patience(self):
        invoke = FakeInvoke(AgentResult(success=True, output='', structured_output=_ONE_HOLDS))
        adjudicator = configured_claim_adjudicator(
            OvertakenClaimsConfig(shard_size=1), brief_text='Judge each claim.', invoke=invoke,
        )

        await adjudicator([_task_input(1)])

        (call,) = invoke.calls
        assert 'cap_wait_sanity_secs' not in call

    @pytest.mark.asyncio
    async def test_a_cap_propagates_out_of_the_asker(self):
        ask = ClaudeClaimAsker(brief_text='Judge each claim.', invoke=FakeInvoke(_capped()))

        with pytest.raises(AllAccountsCappedException):
            await ask(ClaimShard(model='opus', items=()))

    @pytest.mark.asyncio
    async def test_a_cap_propagates_out_of_the_run_and_raises_no_storm(self):
        storms: list[dict[str, Any]] = []

        with pytest.raises(AllAccountsCappedException):
            await _judge(
                [_task_input(1), _task_input(2)], ScriptedAsker(_capped()),
                shard_size=1, failure_streak=1, storms=storms,
            )

        assert storms == []


class TestClaudeClaimAsker:
    """The judge's calls run on the account-pool gate they are given (task 10768)."""

    @pytest.mark.asyncio
    async def test_a_given_gate_is_the_one_it_dispatches_on_as_background_work(self, tmp_path):
        invoke = FakeInvoke(AgentResult(success=True, output='', structured_output=_ONE_HOLDS))
        gate = reserve_gate(tmp_path, clock=ReserveClock(), account_names=('max-t',), block=None)
        try:
            ask = ClaudeClaimAsker(brief_text='Judge each claim.', invoke=invoke, usage_gate=gate)
            await _judge([_task_input(1)], ask)
        finally:
            await gate.shutdown()

        (call,) = invoke.calls
        assert call['usage_gate'] is gate
        assert call['work_class'] == WorkClass(
            kind=WorkKind.BACKGROUND, role='overtaken_claim_adjudicator',
        )

    @pytest.mark.asyncio
    async def test_on_a_pool_gate_every_call_and_row_is_the_pool_accounts(self, tmp_path):
        """Never the host login: each call carries the pool account's token."""
        invoke_fn = AsyncMock(
            return_value=agent_result_with_tokens(success=True, structured_output=_ONE_HOLDS),
        )
        db_path = tmp_path / 'curator_events.db'
        gate = reserve_gate(tmp_path, clock=ReserveClock(), account_names=('max-t',), block=None)
        try:
            async with CostStore(db_path) as store:
                adjudicator = configured_claim_adjudicator(
                    OvertakenClaimsConfig(shard_size=1),
                    brief_text='Judge each claim.',
                    ledger=InvocationLedger(
                        store, LedgerRole.OVERTAKEN_CLAIM_ADJUDICATOR, 'oc-run', 'proj',
                    ),
                    usage_gate=gate,
                    invoke=functools.partial(invoke_with_cap_retry, invoke_fn=invoke_fn),
                )
                judgments = await adjudicator([_task_input(1), _task_input(2)])
        finally:
            await gate.shutdown()

        assert [j.verdict for j in judgments] == [ClaimVerdict.HOLDS] * 2
        assert [call.kwargs.get('oauth_token') for call in invoke_fn.await_args_list] == [
            'fake-token-max-t',
        ] * 2
        rows = await invocation_rows(db_path)
        assert [row['account_name'] for row in rows] == ['max-t'] * 2
