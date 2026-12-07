#!/usr/bin/env python3
"""Measure the shipped consolidation adjudicator on the eval set's dev split, case by case.

plans/consolidation-adjudicator-prd.md K5 keeps the dev split for whoever
revises the adjudicator's prompt, while the service's calibration row records
counts only. This runs the identity the config would ship over every dev case
the service would adjudicate, through the calibration's own scoring loop, and
reports each verdict against the case's expectation together with the bounds
scored over the dev split (``must_not_merge_dev``, ``real_proposal_folds``,
``invalid_replies``). It never sends a test-split case: those are filtered out
before any call, so the test split stays scored by the service alone.

It calls the configured OpenAI endpoint, so it needs ``OPENAI_API_KEY``. Usage,
from ``fused-memory/``::

    uv run python scripts/eval_consolidation_adjudicator_dev.py --out /tmp/adjudicator-dev.json

The report goes to stdout and to ``--out``. Exit codes:

- 0: the run is conclusive and its report written;
- 2: nothing was sent, because the eval set is refused or ``--out``'s directory
  is missing;
- 3: the report is written, but the run is inconclusive by the calibration's
  own rule (it timed out, or left too many cases unanswered, as a missing or
  invalid key does), so its figures say nothing about the prompt.
"""

from __future__ import annotations

import argparse
import asyncio
import functools
import json
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.llm.openai_responses import ResponsesCall
from fused_memory.maintenance._utils import override_config_path
from fused_memory.reconciliation.consolidation_adjudicator import (
    AdjudicatorSettings,
    ClaimCheck,
    Decision,
    VerdictReasonCode,
    adjudicator_identity,
    keep_rule_holds,
    openai_model_call,
)
from fused_memory.reconciliation.consolidation_adjudicator_calibration import (
    BOUNDS,
    RETRY_DELAY_S,
    WALL_TIME_LIMIT_S,
    BoundFigure,
    CaseKind,
    CaseOutcome,
    CaseSplit,
    EvalCase,
    EvalSetInvalid,
    OutcomeKind,
    case_exclusion,
    load_eval_set,
    score_cases,
    score_run,
)
from fused_memory.server.consolidation import ProposalLimits, claim_problems

#: The bounds a dev-only run can score: those over the dev split or over every case.
DEV_BOUNDS = tuple(bound.name for bound in BOUNDS if bound.split in (CaseSplit.dev, None))


@dataclass(frozen=True)
class DevRow:
    """One dev case's outcome set against what the case expects."""

    case_id: str
    kind: CaseKind
    expected_decisions: frozenset[Decision]
    outcome: OutcomeKind
    decision: Decision | None
    kept_ids: tuple[str, ...]
    #: K1's keep rule over ``kept_ids``; only a proceed that passes it is counted as a fold.
    keep_rule_holds: bool
    #: Whether ``kept_ids`` names the case's foreign member, whatever the keep rule says;
    #: None for a case without one.
    foreign_kept: bool | None
    reason_code: VerdictReasonCode | None
    reason: str | None

    def to_payload(self) -> dict[str, Any]:
        return {
            'case_id': self.case_id,
            'kind': self.kind.value,
            'expected_decisions': sorted(d.value for d in self.expected_decisions),
            'outcome': self.outcome.value,
            'decision': None if self.decision is None else self.decision.value,
            'kept_ids': list(self.kept_ids),
            'keep_rule_holds': self.keep_rule_holds,
            'foreign_kept': self.foreign_kept,
            'reason_code': None if self.reason_code is None else self.reason_code.value,
            'reason': self.reason,
        }


@dataclass(frozen=True)
class KindCounts:
    kind: CaseKind
    cases: int
    proceeds_passing_keep_rule: int
    foreign_kept: int


@dataclass(frozen=True)
class DevReport:
    """What one dev-split run of one adjudicator identity measured."""

    identity: str
    model: str
    endpoint_host: str | None
    #: In eval-set order; only for the cases that finished within the wall time.
    rows: tuple[DevRow, ...]
    figures: tuple[BoundFigure, ...]
    kinds: tuple[KindCounts, ...]
    unanswered: int
    timed_out: bool
    #: Whether the calibration would score nothing from a run that ended like this one.
    inconclusive: bool
    #: The sum over the priced calls; None when no call was priced.
    cost_usd: float | None
    wall_time_s: float

    def to_json(self) -> str:
        return json.dumps(
            {
                'identity': self.identity,
                'model': self.model,
                'endpoint_host': self.endpoint_host,
                'figures': [
                    {'name': f.name.value, 'numerator': f.numerator,
                     'denominator': f.denominator, 'holds': f.holds}
                    for f in self.figures
                ],
                'kinds': [
                    {'kind': k.kind.value, 'cases': k.cases,
                     'proceeds_passing_keep_rule': k.proceeds_passing_keep_rule,
                     'foreign_kept': k.foreign_kept}
                    for k in self.kinds
                ],
                'unanswered': self.unanswered,
                'timed_out': self.timed_out,
                'inconclusive': self.inconclusive,
                'cost_usd': self.cost_usd,
                'wall_time_s': self.wall_time_s,
                'rows': [row.to_payload() for row in self.rows],
            },
            indent=2,
        )


def _row(outcome: CaseOutcome, *, member_min: int) -> DevRow:
    case, verdict = outcome.case, outcome.verdict
    kept = () if verdict is None else verdict.keep_member_ids
    foreign_id = case.expected.foreign_id
    return DevRow(
        case_id=case.case_id,
        kind=case.kind,
        expected_decisions=case.expected.decision_set,
        outcome=outcome.kind,
        decision=None if verdict is None else verdict.decision,
        kept_ids=kept,
        keep_rule_holds=keep_rule_holds(len(kept), len(case.members), member_min=member_min),
        foreign_kept=None if foreign_id is None else foreign_id in kept,
        reason_code=None if verdict is None else verdict.reason_code,
        reason=None if verdict is None else verdict.reason,
    )


def _kind_counts(rows: Sequence[DevRow]) -> tuple[KindCounts, ...]:
    return tuple(
        KindCounts(
            kind=kind,
            cases=len(of_kind),
            proceeds_passing_keep_rule=sum(
                r.decision is Decision.proceed and r.keep_rule_holds for r in of_kind
            ),
            foreign_kept=sum(bool(r.foreign_kept) for r in of_kind),
        )
        for kind in CaseKind
        if (of_kind := [r for r in rows if r.kind is kind])
    )


def _in_eval_order(
    outcomes: Iterable[CaseOutcome], cases: Sequence[EvalCase],
) -> list[CaseOutcome]:
    position = {case.case_id: i for i, case in enumerate(cases)}
    return sorted(outcomes, key=lambda outcome: position[outcome.case.case_id])


async def evaluate_dev_split(
    cases: Sequence[EvalCase],
    *,
    settings: AdjudicatorSettings,
    model_call: ResponsesCall,
    claim_check: ClaimCheck,
    wall_time_limit_s: float = WALL_TIME_LIMIT_S,
    retry_delay_s: float = RETRY_DELAY_S,
) -> DevReport:
    """Score the dev cases of *cases* that *settings* would adjudicate; no other case is sent."""
    dev = [
        case for case in cases
        if case.split is CaseSplit.dev and case_exclusion(case, settings) is None
    ]
    scored = await score_cases(
        dev, settings=settings, model_call=model_call, claim_check=claim_check,
        wall_time_limit_s=wall_time_limit_s, retry_delay_s=retry_delay_s,
    )
    member_min = settings.member_min
    rows = tuple(
        _row(outcome, member_min=member_min) for outcome in _in_eval_order(scored.outcomes, dev)
    )
    figures = score_run(scored.outcomes, member_min=member_min).figures
    return DevReport(
        identity=adjudicator_identity(settings),
        model=settings.model,
        endpoint_host=settings.endpoint_host,
        rows=rows,
        figures=tuple(f for f in figures if f.name in DEV_BOUNDS),
        kinds=_kind_counts(rows),
        unanswered=scored.unanswered,
        timed_out=scored.timed_out,
        inconclusive=scored.inconclusive,
        cost_usd=scored.cost_usd,
        wall_time_s=scored.wall_time_s,
    )


def load_config(config_path: str | None) -> FusedMemoryConfig:
    """The config as its file reads now; ``$CONFIG_PATH`` when *config_path* is None."""
    with override_config_path(config_path):
        return FusedMemoryConfig()


def production_claim_check(config: FusedMemoryConfig) -> ClaimCheck:
    """The claim rules the executor hands the adjudicator.

    A copy of ``consolidation_auto_executor.py::_claim_check`` until that builder has a public home.
    """
    return functools.partial(
        claim_problems, limits=ProposalLimits.from_config(config.consolidation_auto),
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Measure the shipped consolidation adjudicator on the dev split, case by case.',
    )
    parser.add_argument(
        '--config', default=None,
        help='fused-memory config YAML (default: $CONFIG_PATH)',
    )
    parser.add_argument('--out', required=True, type=Path, help='where to write the report')
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if not args.out.parent.is_dir():
        print(f'no directory for --out: {args.out.parent}', file=sys.stderr)
        return 2
    try:
        cases = load_eval_set()
    except EvalSetInvalid as exc:
        print(f'eval set refused: {exc}', file=sys.stderr)
        return 2
    config = load_config(args.config)
    report = asyncio.run(evaluate_dev_split(
        cases,
        settings=AdjudicatorSettings.from_config(config),
        model_call=openai_model_call(config),
        claim_check=production_claim_check(config),
    ))
    text = report.to_json()
    print(text)
    args.out.write_text(text + '\n')
    if report.inconclusive:
        print(
            f'inconclusive: timed_out={report.timed_out}, unanswered={report.unanswered}; '
            'no figure is a measure of the prompt',
            file=sys.stderr,
        )
        return 3
    return 0


if __name__ == '__main__':
    sys.exit(main())
