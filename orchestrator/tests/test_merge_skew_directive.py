"""What a debugger and a watcher are told about a merge-skew attribution:
orchestrator/src/orchestrator/merge_lane/skew_directive.py::render_skew_surfaces.
"""
from __future__ import annotations

import pytest

from orchestrator.merge_lane.disposition import (
    MergeFailureDisposition,
    SkewEvidence,
    WeakEvidenceReason,
)
from orchestrator.merge_lane.skew_directive import (
    render_skew_surfaces,
    skew_suggested_action,
)

_STRONG = frozenset()
_TWO_REASONS = frozenset({
    WeakEvidenceReason.GUARD_CLASS_FAILURE,
    WeakEvidenceReason.CITATION_NOT_CONFIRMED_ON_MAIN,
})
_WEAK_SETS = [frozenset({reason}) for reason in WeakEvidenceReason] + [_TWO_REASONS]
_WEAK_IDS = [reason.value for reason in WeakEvidenceReason] + ['two-reasons']


def _evidence(weak_reasons: frozenset[WeakEvidenceReason]) -> SkewEvidence:
    return SkewEvidence(
        implicated_commits=('abc123deadbeef', 'fed456'),
        failing_tests=('tests/test_foo.py::test_bar',),
        overlap_files=('a/b.py', 'c/d.py'),
        weak_reasons=weak_reasons,
    )


def _render(weak_reasons: frozenset[WeakEvidenceReason]) -> tuple[str, dict[str, str] | None]:
    return render_skew_surfaces(
        MergeFailureDisposition.INTEGRATION_SKEW, _evidence(weak_reasons),
    )


class TestRenderSkewSurfaces:
    """render_skew_surfaces(disposition, evidence) is a pure helper: only
    INTEGRATION_SKEW (with non-None evidence) yields a non-empty reason_suffix
    + failure_diagnostic dict; every other disposition/evidence combination
    returns ('', None)."""

    def test_integration_skew_with_evidence_renders_surfaces(self) -> None:
        reason_suffix, failure_diagnostic = _render(_STRONG)

        assert 'integration_skew' in reason_suffix, reason_suffix
        assert 'abc123deadbeef' in reason_suffix, reason_suffix
        assert 'a/b.py' in reason_suffix, reason_suffix

        assert failure_diagnostic is not None
        assert all(isinstance(v, str) for v in failure_diagnostic.values()), (
            f'failure_diagnostic must be dict[str,str]; got {failure_diagnostic!r}'
        )
        joined = ' '.join(failure_diagnostic.values())
        assert 'integration_skew' in joined, joined
        assert 'abc123deadbeef' in joined, joined
        assert 'a/b.py' in joined, joined
        assert 'tests/test_foo.py::test_bar' in joined, joined

    @pytest.mark.parametrize('disposition', [
        MergeFailureDisposition.MAIN_RED,
        MergeFailureDisposition.BRANCH_BUG,
        MergeFailureDisposition.INDETERMINATE,
    ])
    @pytest.mark.parametrize('weak_reasons', [_STRONG, _TWO_REASONS], ids=['strong', 'weak'])
    def test_non_skew_dispositions_render_nothing(
        self,
        disposition: MergeFailureDisposition,
        weak_reasons: frozenset[WeakEvidenceReason],
    ) -> None:
        assert render_skew_surfaces(disposition, _evidence(weak_reasons)) == ('', None)

    def test_integration_skew_with_none_evidence_renders_nothing(self) -> None:
        assert render_skew_surfaces(
            MergeFailureDisposition.INTEGRATION_SKEW, None,
        ) == ('', None)


class TestEvidenceTiers:
    """Strong evidence states a priority and asks for a causal path; weak
    evidence says the overlap is not causally verified. Neither forbids reading
    the branch's own diff (Leo's ruling, 2026-07-29)."""

    def test_strong_tier_prioritises_the_port_and_asks_for_a_causal_path(self) -> None:
        reason_suffix, _diagnostic = _render(_STRONG)

        assert reason_suffix.startswith('integration_skew: port landed commit(s)'), reason_suffix
        for token in ('abc123deadbeef', 'fed456', 'a/b.py', 'c/d.py', 'causal path'):
            assert token in reason_suffix, (token, reason_suffix)

    @pytest.mark.parametrize('weak_reasons', _WEAK_SETS, ids=_WEAK_IDS)
    def test_weak_tier_names_its_reasons_and_does_not_direct_a_port(
        self, weak_reasons: frozenset[WeakEvidenceReason],
    ) -> None:
        reason_suffix, _diagnostic = _render(weak_reasons)

        assert reason_suffix.startswith('integration_skew (weak evidence'), reason_suffix
        for reason in weak_reasons:
            assert reason.value in reason_suffix, (reason, reason_suffix)
        for token in ('abc123deadbeef', 'fed456', 'a/b.py', 'c/d.py', 'NOT causally verified'):
            assert token in reason_suffix, (token, reason_suffix)
        assert 'port landed commit' not in reason_suffix, reason_suffix

    @pytest.mark.parametrize('weak_reasons', [_STRONG, *_WEAK_SETS], ids=['strong', *_WEAK_IDS])
    def test_no_tier_forbids_reading_the_branch_diff(
        self, weak_reasons: frozenset[WeakEvidenceReason],
    ) -> None:
        reason_suffix, _diagnostic = _render(weak_reasons)

        assert 'do not hunt your own diff' not in reason_suffix, reason_suffix

    @pytest.mark.parametrize(('weak_reasons', 'strength', 'reasons'), [
        (_STRONG, 'strong', ''),
        (_TWO_REASONS, 'weak', 'citation_not_confirmed_on_main,guard_class_failure'),
    ], ids=['strong', 'weak'])
    def test_failure_diagnostic_carries_the_tier(
        self,
        weak_reasons: frozenset[WeakEvidenceReason],
        strength: str,
        reasons: str,
    ) -> None:
        _suffix, diagnostic = _render(weak_reasons)

        assert diagnostic == {
            'disposition': 'integration_skew',
            'implicated_commits': 'abc123deadbeef, fed456',
            'overlap_files': 'a/b.py, c/d.py',
            'failing_tests': 'tests/test_foo.py::test_bar',
            'evidence_strength': strength,
            'weak_evidence_reasons': reasons,
        }


class TestSkewSuggestedAction:
    def test_strong_evidence_suggests_porting(self) -> None:
        assert skew_suggested_action(_evidence(_STRONG)) == 'port_landed_change'

    @pytest.mark.parametrize('weak_reasons', _WEAK_SETS, ids=_WEAK_IDS)
    def test_weak_evidence_suggests_verifying_causality(
        self, weak_reasons: frozenset[WeakEvidenceReason],
    ) -> None:
        assert skew_suggested_action(_evidence(weak_reasons)) == 'verify_skew_causality'

    def test_absent_evidence_suggests_verifying_causality(self) -> None:
        assert skew_suggested_action(None) == 'verify_skew_causality'
