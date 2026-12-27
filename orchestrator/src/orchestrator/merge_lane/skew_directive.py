"""What a debugger and a watcher are told about a merge-skew attribution.

The attribution is by file overlap, never causal proof, so it renders in one of
two tiers: STRONG states that the cited landings are the more likely cause and
asks for a causal path before porting; WEAK says the overlap is not causally
verified and points at the branch's own diff first. The conditions that make
evidence weak live on disposition.py::SkewEvidence.
"""
from __future__ import annotations

from orchestrator.merge_lane.disposition import (
    EvidenceStrength,
    MergeFailureDisposition,
    SkewEvidence,
)

PORT_LANDED_CHANGE = 'port_landed_change'
VERIFY_SKEW_CAUSALITY = 'verify_skew_causality'


def _weak_reason_values(evidence: SkewEvidence) -> str:
    return ','.join(sorted(reason.value for reason in evidence.weak_reasons))


def _strong_suffix(commits: str, files: str) -> str:
    return (
        f'integration_skew: port landed commit(s) {commits} touching {files} — '
        'the cited landings are a more likely cause than your own diff, but '
        'verify a causal path from them to the failing check before porting'
    )


def _weak_suffix(reasons: str, commits: str, files: str) -> str:
    return (
        f'integration_skew (weak evidence: {reasons}): landed commit(s) '
        f'{commits} touching {files} are implicated by file overlap only — NOT '
        'causally verified. Check whether your own diff added the flagged '
        'artifact first (guard/ratchet failures: a new standalone test vs a '
        'baseline manifest; registry/census files: an entry keyed by your own '
        'path); port the cited commits only if a causal path to the failing '
        'check exists'
    )


def render_skew_surfaces(
    disposition: MergeFailureDisposition,
    evidence: SkewEvidence | None,
) -> tuple[str, dict[str, str] | None]:
    """Render the I4 reason_suffix + failure_diagnostic surfaces for a
    merge-skew attribution verdict (task 2383 β, M2 of
    plans/merge-skew-attribution-prd.md).

    Pure, no I/O. Only ``INTEGRATION_SKEW`` with non-``None`` *evidence* yields
    a non-empty ``reason_suffix``, appended to the task-fault reason so the
    debugger's dry-run context reads it, and a ``failure_diagnostic``
    ``dict[str, str]`` surfaced verbatim via ``merge_status`` (I4). Every other
    ``(disposition, evidence)`` combination returns ``('', None)``.
    """
    if disposition is not MergeFailureDisposition.INTEGRATION_SKEW or evidence is None:
        return '', None
    commits = ', '.join(evidence.implicated_commits)
    files = ', '.join(evidence.overlap_files)
    reasons = _weak_reason_values(evidence)
    if evidence.strength is EvidenceStrength.STRONG:
        reason_suffix = _strong_suffix(commits, files)
    else:
        reason_suffix = _weak_suffix(reasons, commits, files)
    failure_diagnostic = {
        'disposition': disposition.value,
        'implicated_commits': commits,
        'overlap_files': files,
        'failing_tests': ', '.join(evidence.failing_tests),
        'evidence_strength': evidence.strength.value,
        'weak_evidence_reasons': reasons,
    }
    return reason_suffix, failure_diagnostic


def skew_suggested_action(evidence: SkewEvidence | None) -> str:
    """The escalation's suggested action for an INTEGRATION_SKEW block."""
    if evidence is not None and evidence.strength is EvidenceStrength.STRONG:
        return PORT_LANDED_CHANGE
    return VERIFY_SKEW_CAUSALITY
