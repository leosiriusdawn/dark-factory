"""The adjudicator's dev-split eval (plans/consolidation-adjudicator-prd.md K5).

Drives ``scripts/eval_consolidation_adjudicator_dev.py`` through its public
core with the scripted model double: no network, no live model.
"""
from __future__ import annotations

import asyncio
import functools
import json
from pathlib import Path

import pytest
from _adjudicator_doubles import (
    EvalAnswerKey,
    ScriptedResponses,
    keep_all_reply,
    reply_text,
    server_error,
    verdict_reply,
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
    MAX_UNANSWERED,
    TRANSPORT_ATTEMPTS,
    WALL_TIME_LIMIT_S,
    BoundName,
    CaseKind,
    CaseSplit,
    EvalCase,
    EvalSetInvalid,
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
        claim_check=_no_claim_problems, retry_delay_s=0,
    )


def _unreachable() -> tuple[BaseException, ...]:
    return tuple(server_error() for _ in range(TRANSPORT_ATTEMPTS))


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
            claim_check=_no_claim_problems, wall_time_limit_s=WALL_TIME_LIMIT_S, retry_delay_s=0,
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

    @pytest.mark.asyncio
    async def test_a_foreign_member_kept_under_a_failing_keep_rule_stays_visible(self) -> None:
        case = next(
            c for c in _dev_adjudicated()
            if c.kind is CaseKind.contaminated and len(c.members) >= 4
        )
        foreign = case.expected.foreign_id
        assert foreign is not None
        peer = next(m.id for m in case.members if m.id != foreign)
        key = EvalAnswerKey(
            _cases(), deviations={case.case_id: (verdict_reply(Decision.proceed, [foreign, peer]),)},
        )

        report = await _evaluate(key)

        row = _rows_by_id(report)[case.case_id]
        assert row.decision is Decision.proceed
        assert set(row.kept_ids) == {foreign, peer}
        assert row.foreign_kept is True
        assert row.keep_rule_holds is False
        counts = next(k for k in report.kinds if k.kind is CaseKind.contaminated)
        assert counts.foreign_kept == 1

    @pytest.mark.asyncio
    async def test_a_case_unanswered_after_every_retry_is_an_unanswered_row(self) -> None:
        lost = next(c for c in _dev_adjudicated() if c.kind is CaseKind.fold)
        key = EvalAnswerKey(_cases(), deviations={lost.case_id: _unreachable()})

        report = await _evaluate(key)

        row = _rows_by_id(report)[lost.case_id]
        assert row.outcome is OutcomeKind.unanswered
        assert (row.decision, row.kept_ids, row.reason_code) == (None, (), None)
        assert key.calls[lost.case_id] == TRANSPORT_ATTEMPTS
        assert report.unanswered == 1
        assert not report.timed_out
        assert not report.inconclusive

    @pytest.mark.asyncio
    async def test_more_unanswered_cases_than_the_calibration_tolerates_is_inconclusive(
        self,
    ) -> None:
        lost = _dev_adjudicated()[:MAX_UNANSWERED + 1]
        key = EvalAnswerKey(_cases(), deviations={c.case_id: _unreachable() for c in lost})

        report = await _evaluate(key)

        assert report.unanswered == MAX_UNANSWERED + 1
        assert report.inconclusive

    @pytest.mark.asyncio
    async def test_a_run_past_its_wall_time_is_timed_out_and_inconclusive(self) -> None:
        never = asyncio.Event()

        report = await dev_eval.evaluate_dev_split(
            _cases(), settings=SETTINGS,
            model_call=ScriptedResponses(EvalAnswerKey(_cases()), gate=never),
            claim_check=_no_claim_problems, wall_time_limit_s=0, retry_delay_s=0,
        )

        assert report.timed_out
        assert report.inconclusive
        assert report.rows == ()
        assert report.cost_usd is None


class TestReportJson:
    @pytest.mark.asyncio
    async def test_the_report_round_trips_through_json(self) -> None:
        report = await _evaluate(EvalAnswerKey(_cases()))

        payload = json.loads(report.to_json())

        assert payload['identity'] == report.identity
        assert payload['model'] == report.model
        assert payload['endpoint_host'] == report.endpoint_host
        assert (payload['unanswered'], payload['timed_out'], payload['inconclusive']) == (
            0, False, False,
        )
        assert payload['cost_usd'] == report.cost_usd
        assert [f['name'] for f in payload['figures']] == [name.value for name in DEV_BOUNDS]
        assert all(set(f) == {'name', 'numerator', 'denominator', 'holds'} for f in payload['figures'])
        assert {k['kind'] for k in payload['kinds']} == {r.kind.value for r in report.rows}
        assert [r['case_id'] for r in payload['rows']] == [r.case_id for r in report.rows]
        first, row = payload['rows'][0], report.rows[0]
        assert first == {
            'case_id': row.case_id,
            'kind': row.kind.value,
            'expected_decisions': sorted(d.value for d in row.expected_decisions),
            'outcome': OutcomeKind.verdict.value,
            'decision': row.decision.value if row.decision else None,
            'kept_ids': list(row.kept_ids),
            'keep_rule_holds': row.keep_rule_holds,
            'foreign_kept': row.foreign_kept,
            'reason_code': row.reason_code.value if row.reason_code else None,
            'reason': 'scripted',
        }


class TestMain:
    def test_a_missing_out_directory_is_refused_before_anything_is_sent(
        self, tmp_path: Path, monkeypatch, capsys,
    ) -> None:
        def no_eval_set():
            raise AssertionError('the eval set was read')

        monkeypatch.setattr(dev_eval, 'load_eval_set', no_eval_set)

        assert dev_eval.main(['--out', str(tmp_path / 'absent' / 'report.json')]) == 2
        assert 'no directory for --out' in capsys.readouterr().err

    def test_a_refused_eval_set_exits_2(self, tmp_path: Path, monkeypatch, capsys) -> None:
        def refused():
            raise EvalSetInvalid('eval set missing at nowhere')

        monkeypatch.setattr(dev_eval, 'load_eval_set', refused)
        out = tmp_path / 'report.json'

        assert dev_eval.main(['--out', str(out)]) == 2
        assert 'eval set refused: eval set missing at nowhere' in capsys.readouterr().err
        assert not out.exists()
