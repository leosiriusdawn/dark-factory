"""The tool layer's memory-level shared-citation gate: esc-3796-1 clause (e).

Decides whether a mem0 retirement is refused, dangles findings under the
override, or exempts the findings it names as its motivation. The policy is
``docs/shared-citation-guard.md``; the corpus reading is
``reconciliation/shared_citation_guard.py``.
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Iterable, Mapping
from typing import Any, NamedTuple

from fused_memory.reconciliation.shared_citation_guard import (
    FindingCitationSource,
    FindingCiter,
    scan_finding_citations,
    scan_finding_citations_many,
    split_motivating_citers,
)
from fused_memory.utils.validation import validate_full_uuid

logger = logging.getLogger(__name__)

__all__ = [
    'SHARED_FINDING_CITATION_BLOCKED',
    'FindingCitationGate',
    'FindingGuardOutcome',
    'committed_retirement_report',
    'log_committed_retirement',
    'validate_motivating_finding_ids',
]

SHARED_FINDING_CITATION_BLOCKED = 'SharedFindingCitationBlocked'

# replacement_memory_id is named as NOT a remedy because it repoints task
# metadata only, never a finding.
_SHARED_CITATION_BLOCKED_HINT = (
    'nothing was deleted. Every entry in citing_findings is a live '
    'reconciliation finding that cites this memory as its evidence, so '
    'retiring it would leave that finding citing nothing. (1) Read each '
    "citing finding's suggested_action. If one is the finding whose "
    'recommendation this retirement carries out, retry naming its '
    'finding_id, copied verbatim, in motivating_finding_ids; only the '
    'OTHER findings then block. (2) Otherwise leave the memory in place '
    '(for consolidate_memories, move its id from supersedes to retain). '
    "(3) metadata={'allow_dangling_citations': True} is only for a "
    'delete_memory drop that deliberately strands findings you have judged '
    'obsolete: it is never the remedy for case (1) and never a default '
    'across a run of refusals; it is recorded at WARNING and the response '
    'names every finding it strands. replacement_memory_id does not clear '
    'this refusal: it repoints task metadata, never a finding.'
)
# Not tools.py's _FULL_UUID_HINT: that one sends the caller to search for a
# MEMORY, and a finding_id is never found that way.
_MOTIVATING_FINDING_IDS_HINT = (
    'motivating_finding_ids names the reconciliation finding(s) whose '
    'recommendation this retirement carries out, each by its full '
    '36-character finding_id. Copy each value verbatim from a '
    "SharedFindingCitationBlocked refusal's citing_findings[].finding_id, "
    'from your own add_finding response, or from your payload item. '
    'Pass a list, even for a single finding.'
)
# No override is offered: with nothing enumerated there is nothing to
# knowingly accept (the CitationScanFailed posture).
_SHARED_CITATION_SCAN_FAILED_HINT = (
    'the reconciliation journal could not be read, so "no live finding '
    'cites this memory" cannot be distinguished from an unknown citation '
    'state. Retiring a memory is irreversible, so it is refused rather '
    'than risked; retry once the journal is readable.'
)


class FindingGuardOutcome(NamedTuple):
    """The gate's answer for one record.

    ``dangled`` are the OTHER citers an override strands; ``motivating`` are
    the citers the caller named as the finding(s) the retirement acts on.
    Both are reported only once the retirement is committed, apart.
    """

    rejection: dict[str, Any] | None
    dangled: list[dict[str, Any]]
    motivating: list[dict[str, Any]]


class FindingCitationGate:
    """Refuses retiring a memory another live finding cites; inert without a journal."""

    def __init__(self, journal: FindingCitationSource | None) -> None:
        self._journal = journal

    def applies(self, store: str) -> bool:
        """Keyed on neither project nor caller: the finding corpus is
        cross-project, and whether a live finding cites a record is a
        property of the record, not of who asked."""
        return store == 'mem0' and self._journal is not None

    async def check(
        self,
        memory_id: str,
        store: str,
        *,
        allow_dangling_citations: bool = False,
        motivating_finding_ids: Collection[str] = frozenset(),
    ) -> FindingGuardOutcome:
        """READ-ONLY, so every seam can run it before a mutating task repoint."""
        journal = self._journal
        if journal is None or not self.applies(store):
            return _clear()
        try:
            citers = await scan_finding_citations(journal, memory_id)
        except Exception as exc:
            _log_scan_failure([memory_id])
            return FindingGuardOutcome(_scan_failed(memory_id, exc), [], [])
        return _decide(
            memory_id, citers, allow_dangling_citations, motivating_finding_ids
        )

    async def check_many(
        self,
        memory_ids: Iterable[str],
        store: str,
        *,
        allow_dangling_citations: bool = False,
        motivating_finding_ids: Collection[str] = frozenset(),
    ) -> dict[str, FindingGuardOutcome]:
        """``check`` for a whole set in ONE corpus read, keyed by every id."""
        ids = list(dict.fromkeys(memory_ids))
        journal = self._journal
        if journal is None or not self.applies(store):
            return {memory_id: _clear() for memory_id in ids}
        try:
            citers_by_id = await scan_finding_citations_many(journal, ids)
        except Exception as exc:
            _log_scan_failure(ids)
            return {
                memory_id: FindingGuardOutcome(_scan_failed(memory_id, exc), [], [])
                for memory_id in ids
            }
        return {
            memory_id: _decide(
                memory_id,
                citers_by_id[memory_id],
                allow_dangling_citations,
                motivating_finding_ids,
            )
            for memory_id in ids
        }


def validate_motivating_finding_ids(
    value: Any,
) -> tuple[dict[str, Any] | None, frozenset[str]]:
    """The ONE check of ``motivating_finding_ids`` for both retiring tools.

    Each name must be a full UUID: a truncated one would silently exempt
    nothing and read like a fix. Returns the names lower-cased.
    """
    if value is None:
        return None, frozenset()
    if not isinstance(value, (list, tuple)):
        return {
            'error': (
                'motivating_finding_ids must be a list of full finding_id '
                f'UUIDs, got {type(value).__name__}'
            ),
            'error_type': 'ValidationError',
            'hint': _MOTIVATING_FINDING_IDS_HINT,
        }, frozenset()
    for index, name in enumerate(value):
        if err := validate_full_uuid(name, field_name=f'motivating_finding_ids[{index}]'):
            return {**err, 'hint': _MOTIVATING_FINDING_IDS_HINT}, frozenset()
    return None, frozenset(name.lower() for name in value)


def committed_retirement_report(
    dangled: list[dict[str, Any]],
    motivating: list[dict[str, Any]],
    *,
    cascade_dangled_by_id: Mapping[str, list[dict[str, Any]]],
    cascade_motivating_by_id: Mapping[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    """The finding-citation keys a committed delete reports; ``{}`` if none.

    A cascade's records are reported per id under their own keys, apart from
    ``cascade_citation_repoint``, whose per-id outcome is the task gate's.
    """
    report = {**_dangled_stats(dangled), **_motivating_stats(motivating)}
    cascade_dangled = {
        record_id: stats
        for record_id, citers in cascade_dangled_by_id.items()
        if (stats := _dangled_stats(citers))
    }
    cascade_motivating = {
        record_id: stats
        for record_id, citers in cascade_motivating_by_id.items()
        if (stats := _motivating_stats(citers))
    }
    if cascade_dangled:
        report['cascade_dangled_finding_citations'] = cascade_dangled
    if cascade_motivating:
        report['cascade_motivating_finding_citations'] = cascade_motivating
    return report


def log_committed_retirement(
    agent_id: str | None,
    memory_id: str,
    *,
    dangled: list[dict[str, Any]],
    motivating: list[dict[str, Any]],
) -> None:
    """Audit a retirement the store has carried out.

    Call only after the delete returns, so no line claims a dangle or an
    exemption for a delete that never happened. An override is a WARNING;
    naming the finding a retirement acts on is the sanctioned path, so INFO.
    """
    if dangled:
        logger.warning(
            'shared-citation guard: allow_dangling_citations override by %s — '
            'deleted %s, leaving %d live finding citation(s) dangling: %s',
            agent_id,
            memory_id,
            len(dangled),
            dangled,
        )
    if motivating:
        logger.info(
            'shared-citation guard: %s retired %s on its own motivating '
            'finding(s) %s; %d citation(s) exempted',
            agent_id,
            memory_id,
            [citer['finding_id'] for citer in motivating],
            len(motivating),
        )


def _dangled_stats(dangled: list[dict[str, Any]]) -> dict[str, Any]:
    if not dangled:
        return {}
    return {
        'dangled_finding_citations': dangled,
        'dangled_finding_citation_count': len(dangled),
    }


def _motivating_stats(motivating: list[dict[str, Any]]) -> dict[str, Any]:
    if not motivating:
        return {}
    return {
        'motivating_finding_citations': motivating,
        'motivating_finding_citation_count': len(motivating),
    }


def _clear() -> FindingGuardOutcome:
    return FindingGuardOutcome(None, [], [])


def _decide(
    memory_id: str,
    citers: list[FindingCiter],
    allow_dangling_citations: bool,
    motivating_finding_ids: Collection[str],
) -> FindingGuardOutcome:
    """Only the OTHER citers, those not named as motivating, can refuse."""
    other, motivating = split_motivating_citers(citers, motivating_finding_ids)
    motivating_findings = [citer.as_dict() for citer in motivating]
    if not other:
        return FindingGuardOutcome(None, [], motivating_findings)
    citing_findings = [citer.as_dict() for citer in other]
    if allow_dangling_citations:
        return FindingGuardOutcome(None, citing_findings, motivating_findings)
    rejection: dict[str, Any] = {
        'error': (
            f'{len(citing_findings)} other live reconciliation finding(s) '
            f'still cite {memory_id}; refusing to retire a memory that is '
            'still evidence for a live finding.'
        ),
        'error_type': SHARED_FINDING_CITATION_BLOCKED,
        'memory_id': memory_id,
        'citing_findings': citing_findings,
        'citing_finding_count': len(citing_findings),
        'hint': _SHARED_CITATION_BLOCKED_HINT,
    }
    if motivating_findings:
        rejection['motivating_findings'] = motivating_findings
    return FindingGuardOutcome(rejection, [], [])


def _scan_failed(memory_id: str, exc: Exception) -> dict[str, Any]:
    """An unknown citation state is not "no citers": refuse, never permit."""
    return {
        'error': (
            'Could not determine whether any live reconciliation finding '
            f'still cites {memory_id}; refusing to retire it on an unknown '
            'citation state.'
        ),
        'error_type': 'SharedCitationScanFailed',
        'memory_id': memory_id,
        'scan_error': str(exc),
        'scan_error_type': type(exc).__name__,
        'hint': _SHARED_CITATION_SCAN_FAILED_HINT,
    }


def _log_scan_failure(memory_ids: list[str]) -> None:
    logger.warning(
        'shared-citation guard: finding scan failed for %s; failing closed',
        memory_ids,
        exc_info=True,
    )
