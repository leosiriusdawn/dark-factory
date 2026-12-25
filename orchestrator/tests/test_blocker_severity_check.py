"""The blocker severity check's demote-only policy and fail-safe flow (task 12182).

Drives orchestrator.blocker_severity_check.check_blocker_severity through
its injected own_work_base, admission and invoke callables.
"""

from __future__ import annotations

import asyncio
import copy
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from shared.cli_result import AgentResult

from orchestrator.agents.blocker_severity_checker import VERIFIER_SCHEMA, parse_verdicts
from orchestrator.artifacts import ReviewAggregation
from orchestrator.blocker_severity_check import (
    DEMOTION_KEY,
    SeverityCheckOutcome,
    SkipReason,
    check_blocker_severity,
    demote_blockers,
)

_BASE = 'base0sha'
_TASK = {'title': 'T', 'description': 'D', 'testStrategy': 'TS', 'details': 'DET'}


def _issue(desc: str, severity: str = 'blocking', reviewer: str = 'reviewer_comprehensive') -> dict:
    return {
        'severity': severity, 'category': 'correctness', 'location': f'{desc}.py:1',
        'description': desc, 'suggested_fix': 'fix', 'reviewer': reviewer,
    }


def _reviews(blocking: list[dict], suggestions: list[dict]) -> ReviewAggregation:
    return ReviewAggregation(
        has_blocking_issues=bool(blocking),
        blocking_issues=blocking,
        suggestions=suggestions,
        reviews={'reviewer_comprehensive': {'verdict': 'x'}},
        reviewer_errors=['r_err'],
        note_dispositions=(),
        defect_rulings=(),
    )


def _verdict(fid: str, verdict: str = 'real', opinion: str = 'blocking') -> dict:
    return {
        'id': fid, 'verdict': verdict, 'introduced_by_change': 'yes',
        'severity_opinion': opinion, 'confidence': 'high', 'evidence': f'{fid} evidence at a.py:3.',
    }


def _result(verdicts: list[dict] | None, **over) -> AgentResult:
    fields = {
        'success': True, 'output': '', 'cost_usd': 0.5,
        'structured_output': None if verdicts is None else {'verdicts': verdicts},
    }
    fields.update(over)
    return AgentResult(**fields)


def _callables(result=None, *, reason=None, base=_BASE):
    own_work_base = AsyncMock(return_value=base) if not isinstance(base, BaseException) else AsyncMock(side_effect=base)
    admission = AsyncMock(return_value=reason)
    if isinstance(result, BaseException):
        invoke = AsyncMock(side_effect=result)
    else:
        invoke = AsyncMock(return_value=result)
    return own_work_base, admission, invoke


async def _run(reviews, result=None, **kw):
    own_work_base, admission, invoke = _callables(result, **kw)
    outcome = await check_blocker_severity(
        reviews, task=_TASK, plan=None,
        own_work_base=own_work_base, admission=admission, invoke=invoke,
    )
    return outcome, own_work_base, admission, invoke


def _three_blockers_two_suggestions() -> ReviewAggregation:
    return _reviews(
        [_issue('b0'), _issue('b1'), _issue('b2')],
        [_issue('s0', 'suggestion'), _issue('s1', 'suggestion')],
    )


def _mixed_verdicts() -> list[dict]:
    return [
        _verdict('F0', 'not_real', 'n/a'),
        _verdict('F1', 'real', 'suggestion'),
        _verdict('F2', 'real', 'blocking'),
        _verdict('F3', 'not_real', 'n/a'),
        _verdict('F4', 'not_real', 'n/a'),
    ]


@pytest.mark.asyncio
class TestTrigger:
    async def test_no_blocking_finding_means_no_call(self):
        reviews = _reviews([], [_issue('s0', 'suggestion')])

        outcome, own_work_base, admission, invoke = await _run(reviews)

        invoke.assert_not_awaited()
        admission.assert_not_awaited()
        own_work_base.assert_not_awaited()
        assert outcome.checked is False
        assert outcome.skip_reason is SkipReason.NO_BLOCKING_FINDINGS
        assert outcome.reviews_out is reviews
        data = outcome.event_data()
        assert (data['blocking_in'], data['blocking_out']) == (0, 0)
        assert (data['suggestions_in'], data['suggestions_out']) == (1, 1)


@pytest.mark.asyncio
class TestDemotePolicy:
    async def test_not_real_and_suggestion_worthy_blockers_are_demoted(self):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, _result(_mixed_verdicts()))

        out = outcome.reviews_out
        assert outcome.checked is True
        assert outcome.skip_reason is None
        assert [i['description'] for i in out.blocking_issues] == ['b2']
        assert out.has_blocking_issues is True
        demoted = out.suggestions[2:]
        assert [i['description'] for i in demoted] == ['b0', 'b1']
        assert [i[DEMOTION_KEY] for i in demoted] == [
            {'from_severity': 'blocking', 'verdict': 'not_real', 'severity_opinion': 'n/a',
             'confidence': 'high', 'evidence': 'F0 evidence at a.py:3.'},
            {'from_severity': 'blocking', 'verdict': 'real', 'severity_opinion': 'suggestion',
             'confidence': 'high', 'evidence': 'F1 evidence at a.py:3.'},
        ]
        for issue in demoted:
            assert issue['severity'] == 'suggestion'
            original = next(i for i in reviews.blocking_issues if i['description'] == issue['description'])
            assert {k: v for k, v in issue.items() if k not in ('severity', DEMOTION_KEY)} == {
                k: v for k, v in original.items() if k != 'severity'
            }

    async def test_every_blocker_demoted_clears_has_blocking_issues(self):
        reviews = _reviews([_issue('b0'), _issue('b1')], [])
        verdicts = [_verdict('F0', 'not_real', 'n/a'), _verdict('F1', 'real', 'suggestion')]

        outcome, *_ = await _run(reviews, _result(verdicts))

        assert outcome.reviews_out.blocking_issues == []
        assert outcome.reviews_out.has_blocking_issues is False

    async def test_other_fields_carry_through_and_input_is_not_mutated(self):
        reviews = _three_blockers_two_suggestions()
        before = copy.deepcopy(reviews)
        blocking_list, suggestion_list = reviews.blocking_issues, reviews.suggestions

        outcome, *_ = await _run(reviews, _result(_mixed_verdicts()))

        out = outcome.reviews_out
        assert out.reviewer_errors == reviews.reviewer_errors
        assert out.note_dispositions == reviews.note_dispositions
        assert out.defect_rulings == reviews.defect_rulings
        assert out.reviews == reviews.reviews
        assert reviews == before
        assert reviews.blocking_issues is blocking_list
        assert reviews.suggestions is suggestion_list


@pytest.mark.asyncio
class TestNeverDrop:
    async def test_findings_are_conserved(self):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, _result(_mixed_verdicts()))

        out = outcome.reviews_out
        assert len(out.blocking_issues) + len(out.suggestions) == 5
        descriptions = [i['description'] for i in [*out.blocking_issues, *out.suggestions]]
        for issue in [*reviews.blocking_issues, *reviews.suggestions]:
            assert descriptions.count(issue['description']) == 1


def test_demote_refuses_fewer_verdicts_than_blockers():
    reviews = _reviews([_issue('b0'), _issue('b1')], [])
    verdicts = parse_verdicts({'verdicts': [_verdict('F0', 'not_real', 'n/a')]}, 1)

    with pytest.raises(ValueError, match='1 verdicts for 2 blocking findings'):
        demote_blockers(reviews, verdicts)


@pytest.mark.parametrize('reason', list(SkipReason))
def test_only_rule_and_admission_skips_are_not_failures(reason):
    assert reason.failed is (
        reason not in {SkipReason.NO_BLOCKING_FINDINGS, SkipReason.MODEL_NOT_ADMITTED}
    )


@pytest.mark.asyncio
class TestNonBlockingPassThrough:
    async def test_suggestions_judged_not_real_are_untouched(self):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, _result(_mixed_verdicts()))

        out = outcome.reviews_out
        assert out.suggestions[0] is reviews.suggestions[0]
        assert out.suggestions[1] is reviews.suggestions[1]


@pytest.mark.asyncio
class TestPrompt:
    async def test_prompt_numbers_blockers_then_suggestions_and_names_the_base(self):
        reviews = _three_blockers_two_suggestions()

        _outcome, _base, _adm, invoke = await _run(reviews, _result(_mixed_verdicts()))

        invoke.assert_awaited_once()
        assert invoke.await_args is not None
        prompt, schema = invoke.await_args.args
        order = [prompt.index(f'"description": "{d}"') for d in ('b0', 'b1', 'b2', 's0', 's1')]
        assert order == sorted(order)
        for i in range(5):
            assert f'"id": "F{i}"' in prompt
        assert f'git diff {_BASE}...HEAD' in prompt
        assert schema == VERIFIER_SCHEMA


@pytest.mark.asyncio
class TestFailSafe:
    def _assert_kept(self, outcome, reviews, reason):
        assert outcome.checked is False
        assert outcome.skip_reason is reason
        assert outcome.reviews_out.blocking_issues == reviews.blocking_issues
        assert outcome.reviews_out.suggestions == reviews.suggestions
        assert outcome.demotions == ()

    async def test_model_not_admitted(self):
        reviews = _three_blockers_two_suggestions()

        outcome, _b, _a, invoke = await _run(reviews, reason='model-ceiling-exhausted')

        self._assert_kept(outcome, reviews, SkipReason.MODEL_NOT_ADMITTED)
        assert outcome.skip_detail == 'model-ceiling-exhausted'
        invoke.assert_not_awaited()

    async def test_base_unavailable(self):
        reviews = _three_blockers_two_suggestions()

        outcome, _b, _a, invoke = await _run(reviews, base=RuntimeError('no merge-base'))

        self._assert_kept(outcome, reviews, SkipReason.BASE_UNAVAILABLE)
        assert outcome.skip_detail == 'no merge-base'
        invoke.assert_not_awaited()

    async def test_invoke_raised(self):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, RuntimeError('boom'))

        self._assert_kept(outcome, reviews, SkipReason.INVOKE_RAISED)

    async def test_not_successful_records_cost(self):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, _result(_mixed_verdicts(), success=False, cost_usd=1.25))

        self._assert_kept(outcome, reviews, SkipReason.NOT_SUCCESSFUL)
        assert outcome.cost_usd == 1.25
        assert outcome.event_data()['cost_usd'] == 1.25

    async def test_timed_out(self):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, _result(None, success=False, timed_out=True))

        self._assert_kept(outcome, reviews, SkipReason.TIMED_OUT)

    async def test_none_result_is_not_successful(self):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, None)

        self._assert_kept(outcome, reviews, SkipReason.NOT_SUCCESSFUL)

    @pytest.mark.parametrize('verdicts', [
        None,
        _mixed_verdicts()[:4],
        [*_mixed_verdicts(), _verdict('F5')],
        [_verdict('F0', 'maybe'), *_mixed_verdicts()[1:]],
    ], ids=['none', 'missing-id', 'extra-id', 'off-vocabulary'])
    async def test_invalid_verdict(self, verdicts):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, _result(verdicts))

        self._assert_kept(outcome, reviews, SkipReason.INVALID_VERDICT)
        assert outcome.skip_detail

    async def test_simple_namespace_result_is_accepted(self):
        reviews = _reviews([_issue('b0')], [])
        result = SimpleNamespace(
            success=True, timed_out=False, cost_usd=0.1,
            structured_output={'verdicts': [_verdict('F0', 'not_real', 'n/a')]},
        )

        outcome, *_ = await _run(reviews, result)

        assert outcome.checked is True
        assert outcome.reviews_out.blocking_issues == []

    async def test_cancellation_propagates(self):
        reviews = _three_blockers_two_suggestions()

        with pytest.raises(asyncio.CancelledError):
            await _run(reviews, asyncio.CancelledError())


@pytest.mark.asyncio
class TestEvent:
    async def test_event_data_shape(self):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, _result(_mixed_verdicts(), cost_usd=0.84))

        data = outcome.event_data()
        assert data['checked'] is True
        assert data['skip_reason'] is None
        assert data['skip_detail'] is None
        assert (data['blocking_in'], data['blocking_out']) == (3, 1)
        assert (data['suggestions_in'], data['suggestions_out']) == (2, 4)
        assert data['demoted'] == 2
        assert data['cost_usd'] == 0.84
        assert data['demotions'][0] == {
            'reviewer': 'reviewer_comprehensive', 'location': 'b0.py:1', 'category': 'correctness',
            'description': 'b0', 'verdict': 'not_real', 'severity_opinion': 'n/a',
            'confidence': 'high', 'evidence': 'F0 evidence at a.py:3.',
        }
        assert data['demotions'][1]['description'] == 'b1'

    async def test_skip_event_data(self):
        reviews = _three_blockers_two_suggestions()

        outcome, *_ = await _run(reviews, reason='model-not-in-allowlist')

        data = outcome.event_data()
        assert data['checked'] is False
        assert data['skip_reason'] == 'model_not_admitted'
        assert data['skip_detail'] == 'model-not-in-allowlist'
        assert data['demoted'] == 0
        assert data['demotions'] == []


class TestConstruction:
    def test_non_conserved_counts_raise(self):
        reviews_in = _reviews([_issue('b0'), _issue('b1')], [_issue('s0', 'suggestion')])
        reviews_out = _reviews([_issue('b0')], [])

        with pytest.raises(ValueError, match=r'3.*1'):
            SeverityCheckOutcome(
                reviews_in=reviews_in, reviews_out=reviews_out, demotions=(),
                skip_reason=None, skip_detail=None, cost_usd=0.0,
            )
