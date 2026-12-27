"""What a debugger and a watcher are told about a merge-skew attribution."""
from __future__ import annotations

from orchestrator.merge_lane.disposition import MergeFailureDisposition, SkewEvidence


def render_skew_surfaces(
    disposition: MergeFailureDisposition,
    evidence: SkewEvidence | None,
) -> tuple[str, dict[str, str] | None]:
    """Render the I4 reason_suffix + failure_diagnostic surfaces for a
    merge-skew attribution verdict (task 2383 β, M2 of
    plans/merge-skew-attribution-prd.md).

    Pure, no I/O.  Only ``INTEGRATION_SKEW`` with non-``None`` *evidence*
    yields a non-empty ``reason_suffix`` — appended to the task-fault reason
    so the debugger's dry-run context reads "port landed commit <sha>
    touching <files> — do not hunt your own diff" — and a
    ``failure_diagnostic`` ``dict[str, str]`` surfaced verbatim via
    ``merge_status`` (I4).  Every other ``(disposition, evidence)``
    combination — ``MAIN_RED`` / ``BRANCH_BUG`` / ``INDETERMINATE``, or
    ``evidence=None`` — returns ``('', None)``.
    """
    if disposition is not MergeFailureDisposition.INTEGRATION_SKEW or evidence is None:
        return '', None
    commits = ', '.join(evidence.implicated_commits)
    files = ', '.join(evidence.overlap_files)
    tests = ', '.join(evidence.failing_tests)
    reason_suffix = (
        f'integration_skew: port landed commit(s) {commits} touching '
        f'{files} — do not hunt your own diff'
    )
    failure_diagnostic = {
        'disposition': disposition.value,
        'implicated_commits': commits,
        'overlap_files': files,
        'failing_tests': tests,
    }
    return reason_suffix, failure_diagnostic
