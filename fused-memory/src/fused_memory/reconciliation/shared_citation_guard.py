"""Memory-level shared-citation guard (task 5151): esc-3796-1 clause (e).

The ruling, verbatim:

    (e) A SHARED-CITATION GUARD is mandatory: retire a memory only when no
    other live finding cites it. 2,888 of 6,330 cited memories (45.6%) are
    cited by more than one finding, max 43. The task-level fan-out everyone
    reaches for is NOT the hazard (1 finding in 181, 0.55%) — the hazard is one
    hop further out, at the memory level.

The corpus is the reconciliation journal's ``runs.stage_reports`` blob, the
only durable home of a closed run's findings. Re-measured 2026-10-03: 8,086
distinct cited mem0 ids, 3,584 of them multi-cited, max 43 citers.

This is the MEMORY level. It complements, and never replaces,
``server/tools.py::_citation_repoint_gate``, which guards the TASK-METADATA
level the ruling says is not the hazard.

Liveness rule: a finding cites a memory iff its ``cited_memories`` holds a
mem0 entry matching the id case-insensitively (``citation_repair.is_citation_of``)
AND it carries no truthy ``superseded_by`` (task 4653: a superseded claim was
refuted by its own run). Run status never gates; it is carried as evidence.
Retraction and citation repair remove the id from ``cited_memories``, so both
are covered by its absence.

Findings are enumerated by walking ``items_flagged`` directly, not through
``journal.flagged_findings_by_id``: that locator drops id-less findings and
collapses repeated ids, and both fall toward permitting a delete.

The recon paths that retire memories below the tool layer are task 5154's;
``scan_finding_citations`` is closure-free so they can call it directly.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass
from typing import Any, Protocol

from fused_memory.reconciliation.citation_repair import is_citation_of
from fused_memory.reconciliation.citation_verifier import is_concrete_memory_id

logger = logging.getLogger(__name__)

__all__ = [
    'FindingCitationSource',
    'FindingCiter',
    'collect_finding_citers',
    'is_live_finding_citation',
    'iter_flagged_findings',
    'scan_finding_citations',
]


class FindingCitationSource(Protocol):
    async def find_runs_citing_memory(self, memory_id: str) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class FindingCiter:
    run_id: str
    project_id: str
    run_status: str
    stage: str
    finding_id: str | None
    flag_type: str | None

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def iter_flagged_findings(stage_reports: Any) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield ``(stage, finding)`` for every dict finding in a parsed blob."""
    if not isinstance(stage_reports, dict):
        return
    for stage, report in stage_reports.items():
        if not isinstance(report, dict):
            continue
        items_flagged = report.get('items_flagged')
        if not isinstance(items_flagged, list):
            continue
        for finding in items_flagged:
            if isinstance(finding, dict):
                yield stage, finding


def is_live_finding_citation(finding: Mapping[str, Any], memory_id: str) -> bool:
    cited = finding.get('cited_memories')
    return (
        isinstance(cited, list)
        and any(is_citation_of(entry, memory_id) for entry in cited)
        and not finding.get('superseded_by')
    )


def collect_finding_citers(
    rows: Iterable[Mapping[str, Any]], memory_id: str
) -> list[FindingCiter]:
    """Narrow ``find_runs_citing_memory``'s superset to the live finding citers."""
    citers: list[FindingCiter] = []
    for row in rows:
        try:
            stage_reports = json.loads(row['stage_reports'] or '{}')
        except (TypeError, ValueError):
            logger.warning(
                'shared_citation_guard: undecodable stage_reports on run %s; skipped',
                row['id'],
                exc_info=True,
            )
            continue
        citers.extend(
            FindingCiter(
                run_id=row['id'],
                project_id=row['project_id'],
                run_status=row['status'],
                stage=stage,
                finding_id=_optional_str(finding.get('finding_id')),
                flag_type=_optional_str(finding.get('flag_type')),
            )
            for stage, finding in iter_flagged_findings(stage_reports)
            if is_live_finding_citation(finding, memory_id)
        )
    return citers


async def scan_finding_citations(
    journal: FindingCitationSource, memory_id: str
) -> list[FindingCiter]:
    """The live finding citers of ``memory_id`` across every project's runs.

    A non-UUID id returns ``[]`` before any read, so a fragment never becomes a
    corpus-wide LIKE pattern. Exceptions propagate deliberately: the tool-layer
    caller turns a raised read into a fail-closed refusal, while ``[]`` would
    read as "no citers" and permit the delete. Closure-free so recon code
    (task 5154) can call it directly.
    """
    if not is_concrete_memory_id(memory_id):
        return []
    rows = await journal.find_runs_citing_memory(memory_id)
    return collect_finding_citers(rows, memory_id)


def _optional_str(value: Any) -> str | None:
    return value if isinstance(value, str) else None
