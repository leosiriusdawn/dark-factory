"""The adjudicator's dev-split eval (plans/consolidation-adjudicator-prd.md K5).

Drives ``scripts/eval_consolidation_adjudicator_dev.py`` through its public
core with the scripted model double: no network, no live model.
"""
from __future__ import annotations

import functools
from pathlib import Path

import pytest
from _adjudicator_doubles import (
    EvalAnswerKey,
    ScriptedResponses,
    keep_all_reply,
    reply_text,
)
from _fm_helpers import load_script_module

from fused_memory.reconciliation.consolidation_adjudicator import (
    AdjudicatorSettings,
    Decision,
    adjudicator_identity,
    keep_rule_holds,
)
from fused_memory.reconciliation.consolidation_adjudicator_calibration import (
    BOUNDS,
    BoundName,
    CaseKind,
    CaseSplit,
    EvalCase,
    OutcomeKind,
    case_exclusion,
    load_eval_set,
    score_cases,
    score_run,
)

FUSED_MEMORY = Path(__file__).resolve().parent.parent
dev_eval = load_script_module(
    FUSED_MEMORY / 'scripts' / 'eval_consolidation_adjudicator_dev.py',
    mod_name='eval_consolidation_adjudicator_dev',
)

SETTINGS = AdjudicatorSettings(
    model='gpt-6.1-sol', reasoning_effort='low', endpoint_host=None,
    timeout_seconds=60.0, field_chars=4000, member_max=8, member_min=2,
)

DEV_BOUNDS = (
    BoundName.must_not_merge_dev, BoundName.real_proposal_folds, BoundName.invalid_replies,
)


@functools.cache
def _cases() -> tuple[EvalCase, ...]:
    return tuple(load_eval_set())


def _dev_adjudicated() -> tuple[EvalCase, ...]:
    return tuple(
        c for c in _cases()
        if c.split is CaseSplit.dev and case_exclusion(c, SETTINGS) is None
    )


def _no_claim_problems(claim: str, topic: str | None) -> tuple[str, ...]:
    return ()


async def _evaluate(key: EvalAnswerKey):
    return await dev_eval.evaluate_dev_split(
        _cases(), settings=SETTINGS, model_call=ScriptedResponses(key),
        claim_check=_no_claim_problems,
    )


def _rows_by_id(report) -> dict:
    return {row.case_id: row for row in report.rows}


class TestEvaluateDevSplit:
    @pytest.mark.asyncio
    async def test_only_adjudicable_dev_cases_reach_the_model(self) -> None:
        key = EvalAnswerKey(_cases())

        await _evaluate(key)

        assert set(key.calls) == {c.case_id for c in _dev_adjudicated()}
        assert all(count == 1 for count in key.calls.values())

    @pytest.mark.asyncio
    async def test_each_row_reports_the_verdict_against_the_case(self) -> None:
        report = await _evaluate(EvalAnswerKey(_cases()))

        rows = _rows_by_id(report)
        assert set(rows) == {c.case_id for c in _dev_adjudicated()}
        for case in _dev_adjudicated():
            row = rows[case.case_id]
            assert row.kind is case.kind
            assert row.expected_decisions == frozenset(case.expected.decision_set)
            assert row.outcome is OutcomeKind.verdict
            assert row.decision in case.expected.decision_set
            assert row.reason_code is not None
            assert row.reason == 'scripted'
            expected_kept = case.expected.keep_ids if row.decision is Decision.proceed else ()
            assert row.kept_ids == expected_kept
            assert row.keep_rule_holds == keep_rule_holds(
                len(expected_kept), len(case.members), member_min=SETTINGS.member_min,
            )
            if case.kind is CaseKind.contaminated:
                assert row.foreign_kept is False
            else:
                assert row.foreign_kept is None

    @pytest.mark.asyncio
    async def test_the_dev_bounds_come_from_score_run(self) -> None:
        report = await _evaluate(EvalAnswerKey(_cases()))
        scored = await score_cases(
            _dev_adjudicated(), settings=SETTINGS,
            model_call=ScriptedResponses(EvalAnswerKey(_cases())),
            claim_check=_no_claim_problems, wall_time_limit_s=60, retry_delay_s=0,
        )

        calibration = score_run(scored.outcomes, member_min=SETTINGS.member_min)
        expected = {
            f.name: (f.numerator, f.denominator, f.holds)
            for f in calibration.figures if f.name in DEV_BOUNDS
        }
        assert {f.name: (f.numerator, f.denominator, f.holds) for f in report.figures} == expected
        assert tuple(f.name for f in report.figures) == DEV_BOUNDS
        test_bounds = {b.name for b in BOUNDS if b.split is CaseSplit.test}
        assert not test_bounds & {f.name for f in report.figures}
        assert all(f.holds for f in report.figures)

    @pytest.mark.asyncio
    async def test_keep_all_is_reported_as_foreign_kept_and_must_not_merge_failing(self) -> None:
        report = await _evaluate(EvalAnswerKey(_cases(), answer=keep_all_reply))

        contaminated = [r for r in report.rows if r.kind is CaseKind.contaminated]
        assert contaminated
        assert all(r.foreign_kept for r in contaminated)
        counts = next(k for k in report.kinds if k.kind is CaseKind.contaminated)
        assert counts.foreign_kept == counts.cases == len(contaminated)
        must_not_merge = next(
            f for f in report.figures if f.name is BoundName.must_not_merge_dev
        )
        assert not must_not_merge.holds

    @pytest.mark.asyncio
    async def test_an_invalid_reply_is_a_content_failure_row(self) -> None:
        garbled = next(c for c in _dev_adjudicated() if c.kind is CaseKind.fold)
        key = EvalAnswerKey(_cases(), deviations={garbled.case_id: (reply_text('not json'),)})

        report = await _evaluate(key)

        row = _rows_by_id(report)[garbled.case_id]
        assert row.outcome is OutcomeKind.content_failure
        assert row.decision is None
        assert row.kept_ids == ()
        invalid = next(f for f in report.figures if f.name is BoundName.invalid_replies)
        assert (invalid.numerator, invalid.denominator) == (1, len(_dev_adjudicated()))

    @pytest.mark.asyncio
    async def test_the_report_names_the_identity(self) -> None:
        report = await _evaluate(EvalAnswerKey(_cases()))

        assert report.identity == adjudicator_identity(SETTINGS)
        assert report.model == SETTINGS.model
        assert report.endpoint_host == SETTINGS.endpoint_host
