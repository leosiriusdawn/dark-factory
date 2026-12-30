"""Evidence breadth: how much of the tree a verdict ran (task 12439, PRD §6.7 and §6.13 K5).

One derivation, verify_breadth.derive_breadth, read by VerifyResult's evidence properties: whole-tree
evidence seeds the main baseline, a suite that ran feeds on_result and the cross-check, and only a
narrow or trivial pass carries a partial-evidence label for the task-2823 withholding.
"""
from __future__ import annotations

import pytest

from orchestrator.known_red_wire import CoveredCheck
from orchestrator.narrow_gate_class import MergeGateResolution
from orchestrator.verify import VerifyResult
from orchestrator.verify_breadth import Breadth, derive_breadth

T = CoveredCheck(module='orchestrator', test_id='tests/test_t.py::test_t', file='orchestrator/tests/test_t.py')


def _plan(*excluded: tuple[str, ...]) -> dict:
    """A dict shaped like VerifyPlan.to_dict(), one run per *excluded* tuple."""
    runs = []
    for files in excluded:
        run = {
            'module_prefix': 'orchestrator', 'cmd': None, 'scope_kind': 'full_suite', 'reason': 'r',
            'scoped_targets': [], 'kept_by': [],
        }
        if files:
            run.update(scope_kind='scheduled', excluded_targets=list(files), trimmed_exclusions=0)
        runs.append(run)
    return {'runs': runs, 'needs_pipeline_guard_check': False, 'screen_notes': []}


def _result(**fields) -> VerifyResult:
    return VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok', **fields)


@pytest.mark.parametrize(
    ('kwargs', 'expected'),
    [
        ({'trivial': True, 'ran_narrow_gate': True, 'plan': _plan(('a.py',))}, Breadth.TRIVIAL),
        ({'trivial': False, 'ran_narrow_gate': True, 'plan': _plan(('a.py',))}, Breadth.NARROW),
        ({'trivial': False, 'ran_narrow_gate': False, 'plan': _plan((), ('orchestrator/tests/test_a.py',))},
         Breadth.SUBSET),
        ({'trivial': False, 'ran_narrow_gate': False, 'plan': _plan((), ())}, Breadth.WHOLE_TREE),
        ({'trivial': False, 'ran_narrow_gate': False, 'plan': None}, Breadth.WHOLE_TREE),
    ],
)
def test_derive_breadth_takes_the_first_match(kwargs, expected):
    assert derive_breadth(**kwargs) is expected


@pytest.mark.parametrize(
    ('result', 'expected'),
    [
        (_result(trivial=True), Breadth.TRIVIAL),
        (_result(narrow_gate=MergeGateResolution.DOCS), Breadth.NARROW),
        (_result(plan=_plan(('orchestrator/tests/test_a.py',))), Breadth.SUBSET),
        (_result(plan=_plan(())), Breadth.WHOLE_TREE),
        (_result(over_known_red=(T,)), Breadth.WHOLE_TREE),
    ],
)
def test_a_results_breadth_is_the_derivation(result, expected):
    assert result.breadth is expected


def test_only_a_whole_tree_verdict_over_nothing_is_whole_tree_evidence():
    assert _result().is_whole_tree_evidence
    assert not _result(over_known_red=(T,)).is_whole_tree_evidence
    assert not _result(plan=_plan(('orchestrator/tests/test_a.py',))).is_whole_tree_evidence
    assert not _result(trivial=True).is_whole_tree_evidence
    assert not _result(narrow_gate=MergeGateResolution.DOCS).is_whole_tree_evidence


def test_a_suite_ran_for_the_whole_tree_or_a_subset_even_over_a_known_red():
    assert _result().ran_a_suite
    assert _result(over_known_red=(T,)).ran_a_suite
    assert _result(plan=_plan(('orchestrator/tests/test_a.py',))).ran_a_suite
    assert _result(plan=_plan(('orchestrator/tests/test_a.py',)), over_known_red=(T,)).ran_a_suite
    assert not _result(trivial=True).ran_a_suite
    assert not _result(narrow_gate=MergeGateResolution.COMMENTS).ran_a_suite


def test_only_a_narrow_or_trivial_verdict_carries_a_partial_evidence_label():
    assert _result(narrow_gate=MergeGateResolution.DOCS).partial_evidence_label == 'docs_gate'
    assert _result(trivial=True).partial_evidence_label == 'trivial'
    assert _result().partial_evidence_label is None
    assert _result(plan=_plan(('orchestrator/tests/test_a.py',))).partial_evidence_label is None
    assert _result(over_known_red=(T,)).partial_evidence_label is None
