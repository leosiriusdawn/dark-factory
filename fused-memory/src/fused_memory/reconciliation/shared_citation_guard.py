"""The live reconciliation findings citing a memory: esc-3796-1 clause (e).

What LIVE and OTHER mean, why, and what the guard does when it cannot tell
are recorded in ``docs/shared-citation-guard.md``; this module applies them.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass
from typing import Any, Protocol

from fused_memory.reconciliation.citation_repair import is_citation_of
from fused_memory.reconciliation.citation_verifier import is_concrete_memory_id

__all__ = [
    'FindingCitationSource',
    'FindingCiter',
    'UnreadableFindingCitation',
    'collect_finding_citers',
    'collect_finding_citers_many',
    'is_live_finding_citation',
    'scan_finding_citations',
    'scan_finding_citations_many',
    'split_motivating_citers',
]


class FindingCitationSource(Protocol):
    async def find_runs_citing_memory(self, memory_id: str) -> list[dict[str, Any]]: ...

    async def find_runs_citing_any(
        self, memory_ids: Collection[str]
    ) -> list[dict[str, Any]]: ...


class UnreadableFindingCitation(ValueError):
    """A run mentions a memory id inside a shape no citation can be read from.

    Raised rather than skipped: the unreadable shape may hold a genuine
    citation, and "unknown" must never read as "no citers".
    """


@dataclass(frozen=True)
class FindingCiter:
    run_id: str
    project_id: str
    run_status: str
    stage: str
    finding_id: str | None
    flag_type: str | None
    suggested_action: str | None

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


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
    return collect_finding_citers_many(rows, [memory_id])[memory_id]


def collect_finding_citers_many(
    rows: Iterable[Mapping[str, Any]], memory_ids: Collection[str]
) -> dict[str, list[FindingCiter]]:
    """Narrow ``find_runs_citing_any``'s superset to each id's live finding citers.

    Every id is a key, ``[]`` included. Raises ``UnreadableFindingCitation``
    when a row mentions a requested id inside a shape that cannot be read.
    """
    citers: dict[str, list[FindingCiter]] = {memory_id: [] for memory_id in memory_ids}
    for row in rows:
        for stage, finding in _readable_findings(row, citers):
            for memory_id, found in citers.items():
                if is_live_finding_citation(finding, memory_id):
                    found.append(_citer(row, stage, finding))
    return citers


async def scan_finding_citations(
    journal: FindingCitationSource, memory_id: str
) -> list[FindingCiter]:
    """The live finding citers of ``memory_id`` across every project's runs.

    A non-UUID id returns ``[]`` before any read, so a fragment never becomes a
    corpus-wide LIKE pattern. Exceptions propagate deliberately: the caller
    turns them into a fail-closed refusal, while ``[]`` would read as "no
    citers" and permit the delete.
    """
    if not is_concrete_memory_id(memory_id):
        return []
    rows = await journal.find_runs_citing_memory(memory_id)
    return collect_finding_citers(rows, memory_id)


async def scan_finding_citations_many(
    journal: FindingCitationSource, memory_ids: Iterable[str]
) -> dict[str, list[FindingCiter]]:
    """``scan_finding_citations`` for a whole set, in one corpus read.

    Every id is a key; non-UUID ids answer ``[]`` and never reach the read.
    """
    ids = list(dict.fromkeys(memory_ids))
    concrete = [memory_id for memory_id in ids if is_concrete_memory_id(memory_id)]
    rows = await journal.find_runs_citing_any(concrete) if concrete else []
    found = collect_finding_citers_many(rows, concrete)
    return {memory_id: found.get(memory_id, []) for memory_id in ids}


def split_motivating_citers(
    citers: Iterable[FindingCiter], motivating_finding_ids: Collection[str]
) -> tuple[list[FindingCiter], list[FindingCiter]]:
    """Partition ``citers`` into ``(other, motivating)``, order preserved.

    A citer is motivating iff the retirement names its ``finding_id``
    (case-insensitively). An id-less finding cannot be named, so it is always
    ``other`` and keeps blocking.
    """
    names = {name.lower() for name in motivating_finding_ids}
    other: list[FindingCiter] = []
    motivating: list[FindingCiter] = []
    for citer in citers:
        named = citer.finding_id is not None and citer.finding_id.lower() in names
        (motivating if named else other).append(citer)
    return other, motivating


def _readable_findings(
    row: Mapping[str, Any], memory_ids: Collection[str]
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield ``(stage, finding)`` for every finding a citation can be read from.

    Walks ``items_flagged`` directly rather than through
    ``journal.flagged_findings_by_id``, which drops id-less findings and
    collapses repeated ids. Shapes that cannot be a findings report (a
    non-dict stage value, such as a bare ``_error`` string) and non-dict
    findings are skipped; any other unreadable shape that mentions a
    requested id raises.
    """
    raw = row['stage_reports'] or '{}'
    try:
        stage_reports = json.loads(raw)
    except (TypeError, ValueError):
        _refuse_if_mentioned(row, str(raw), memory_ids, 'stage_reports is not JSON')
        return
    if not isinstance(stage_reports, dict):
        _refuse_if_mentioned(
            row, stage_reports, memory_ids, 'stage_reports is not a JSON object'
        )
        return
    for stage, report in stage_reports.items():
        if not isinstance(report, dict):
            continue
        items_flagged = report.get('items_flagged')
        if items_flagged is None:
            continue
        if not isinstance(items_flagged, list):
            _refuse_if_mentioned(
                row, items_flagged, memory_ids, f'{stage}.items_flagged is not a list'
            )
            continue
        for finding in items_flagged:
            if not isinstance(finding, dict):
                continue
            cited = finding.get('cited_memories')
            if cited is not None and not isinstance(cited, list):
                _refuse_if_mentioned(
                    row,
                    cited,
                    memory_ids,
                    f'a {stage} finding\'s cited_memories is not a list',
                )
                continue
            yield stage, finding


def _refuse_if_mentioned(
    row: Mapping[str, Any], shape: Any, memory_ids: Collection[str], defect: str
) -> None:
    text = (shape if isinstance(shape, str) else json.dumps(shape)).lower()
    mentioned = [memory_id for memory_id in memory_ids if memory_id.lower() in text]
    if mentioned:
        raise UnreadableFindingCitation(
            f'run {row["id"]}: {defect}, and it mentions {mentioned}; '
            'cannot tell whether a live finding cites them'
        )


def _citer(
    row: Mapping[str, Any], stage: str, finding: Mapping[str, Any]
) -> FindingCiter:
    return FindingCiter(
        run_id=row['id'],
        project_id=row['project_id'],
        run_status=row['status'],
        stage=stage,
        finding_id=_optional_str(finding.get('finding_id')),
        flag_type=_optional_str(finding.get('flag_type')),
        suggested_action=_optional_str(finding.get('suggested_action')),
    )


def _optional_str(value: Any) -> str | None:
    return value if isinstance(value, str) else None
