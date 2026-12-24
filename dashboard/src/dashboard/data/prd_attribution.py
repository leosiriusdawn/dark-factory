"""The dashboard's per-task lineage read: the shared PRD resolver's facts plus done provenance.

Which PRD a task belongs to is resolved by the shared kernel,
``shared/src/shared/prd_attribution_core.py`` (:func:`attribute`,
:func:`lineage_facts`), so the dashboard and fused-memory resolve the same way.
This module adds what only the dashboard's PRD view reads: when and how a
task was marked done (``metadata.done_provenance``). :func:`lineage_entry` is
the ONE parse of a task's metadata into a :class:`LineageEntry`, for projected
lineage rows and raw active rows alike, and :data:`LINEAGE_METADATA_KEYS` is
the projection that parse needs.

The resolver names this module's importers use are re-exported here.

Pure: no I/O and no clock read.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from shared.prd_attribution_core import (
    LINEAGE_FACT_KEYS,
    MAX_HOPS,
    Attribution,
    LineageFacts,
    LinkField,
    LocalLink,
    PrdKey,
    UnresolvableLink,
    Unresolved,
    UnresolvedReason,
    attribute,
    coalesce_prd,
    lineage_facts,
    normalise_prd_key,
    parse_link,
)
from shared.timestamps import parse_timestamp_or_warn

__all__ = [
    'DONE_PROVENANCE_KEY',
    'LINEAGE_METADATA_KEYS',
    'MAX_HOPS',
    'Attribution',
    'LineageEntry',
    'LinkField',
    'LocalLink',
    'PrdKey',
    'UnresolvableLink',
    'Unresolved',
    'UnresolvedReason',
    'attribute',
    'coalesce_prd',
    'lineage_entry',
    'normalise_prd_key',
    'parse_link',
]

DONE_PROVENANCE_KEY = 'done_provenance'
LINEAGE_METADATA_KEYS = (*LINEAGE_FACT_KEYS, DONE_PROVENANCE_KEY)


@dataclass(frozen=True, slots=True)
class LineageEntry(LineageFacts):
    """A task's :class:`LineageFacts` plus when and how it was marked done."""

    done_stamped_at: datetime | None
    done_kind: str | None


def lineage_entry(metadata: Mapping[str, Any], project_root: str) -> LineageEntry:
    """Parse one task's *metadata* into its :class:`LineageEntry`."""
    facts = lineage_facts(metadata, project_root)
    done_stamped_at, done_kind = _done_provenance(metadata.get(DONE_PROVENANCE_KEY))
    return LineageEntry(
        own_prd=facts.own_prd,
        link=facts.link,
        multi_link=facts.multi_link,
        done_stamped_at=done_stamped_at,
        done_kind=done_kind,
    )


def _done_provenance(done_provenance: object) -> tuple[datetime | None, str | None]:
    """``(stamped_at, kind)`` of a ``done_provenance`` value, each None when absent or malformed."""
    if not isinstance(done_provenance, Mapping):
        return None, None
    kind = done_provenance.get('kind')
    return (
        _stamped_at(done_provenance.get('stamped_at')),
        kind if isinstance(kind, str) and kind else None,
    )


def _stamped_at(stamped_at: object) -> datetime | None:
    if not isinstance(stamped_at, str):
        return None
    moment, ok = parse_timestamp_or_warn(stamped_at, context='prd_attribution.done_stamped_at')
    return moment if ok else None
