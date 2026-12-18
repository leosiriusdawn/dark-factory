"""fused_memory.server.manifest_resync — re-sync a capability manifest into its producers.

The executable copy of a capability's delivered check is the producer task's
``metadata.delivered_checks``: the dispatch gate reads only that. The sidecar
(``<prd-stem>.capability-manifest.yaml``) is the authored record it is synced
from. The stamper (:mod:`fused_memory.server.manifest_stamping`, whose
docstring states the stamp contract) copies a label's checks once, at
``commit_planning``, and records the base of that copy in
``metadata.delivered_checks_stamp``. This module carries a later sidecar edit
into the task, so that edit is not silently inert.

The rule is a three-way merge: base = ``delivered_checks_stamp``, ours =
``metadata.delivered_checks``, theirs = the label's mechanical checks in the
sidecar at ``main``. Only one side moving is decidable: a moved sidecar with
untouched metadata fast-forwards, and moved metadata with an untouched
sidecar is a task-record repair, reported and kept. Both moving is diverged
unless they now agree. A block with no stamp fast-forwards only when the
sidecar merely adds capabilities, since adding cannot undo a repair.

A sidecar at ``main`` that differs from the stamp, but still equals that block
at the stamp's ``main_at_stamp`` commit, is ``awaiting_landing``, not an edit:
the stamp was taken in a worktree whose PRD family has not landed on ``main``
yet, so ``main`` is lagging. Fast-forwarding there would revert the fresh
stamp to ``main``'s older list.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from shared.capability_manifest import (
    DeliveredChecksStamp,
    canonical_check_entries,
    checks_digest,
)

__all__ = ['ResyncDecision', 'ResyncKind', 'decide_resync']


class ResyncKind(StrEnum):
    """What a re-sync pass found for one bound block; the report's ``kind``."""

    IN_SYNC = 'in_sync'
    FAST_FORWARD = 'fast_forward'
    METADATA_AHEAD = 'metadata_ahead'
    AWAITING_LANDING = 'awaiting_landing'
    DIVERGED = 'diverged'


@dataclass(frozen=True)
class ResyncDecision:
    """One block's decision.

    ``target`` is the list a write would set, in sidecar order. The name
    lists compare it with metadata canonically: ``to_screen`` holds the
    target entries that are new or changed (the only ones a write
    polarity-screens), ``added``/``removed``/``changed`` the report's view.
    ``refresh_stamp`` marks an ``in_sync`` block whose stamp is stale, so a
    write moves the base forward without changing the checks.
    """

    kind: ResyncKind
    target: tuple[dict[str, Any], ...]
    to_screen: tuple[str, ...]
    added: tuple[str, ...]
    removed: tuple[str, ...]
    changed: tuple[str, ...]
    refresh_stamp: bool = False

    @property
    def writes(self) -> bool:
        """Whether acting on this decision writes the task."""
        return self.kind is ResyncKind.FAST_FORWARD or self.refresh_stamp


def decide_resync(
    *,
    sidecar: str,
    label: str,
    sidecar_entries: Sequence[Mapping[str, Any]],
    metadata_entries: Sequence[Mapping[str, Any]] | None,
    stamp: DeliveredChecksStamp | None,
    base_entries: Sequence[Mapping[str, Any]] | None,
) -> ResyncDecision:
    """Decide what to do with one bound block. Pure: no I/O.

    *sidecar_entries* are the label's mechanical entries in the sidecar at
    ``main``; *base_entries* the same at ``stamp.main_at_stamp`` (``None``
    when the sidecar or the block was absent there), consulted only when the
    sidecar has moved from the stamp. A stamp naming another sidecar or label
    is disregarded, so a re-bound block never fast-forwards on someone
    else's base. Raises ``ValidationError`` for a malformed entry.
    """
    diff = _diff(sidecar_entries, metadata_entries or ())
    if stamp is not None and stamp.sidecar == sidecar and stamp.label == label:
        kind, refresh = _stamped_kind(sidecar_entries, metadata_entries, stamp, base_entries)
    else:
        kind, refresh = _legacy_kind(sidecar_entries, metadata_entries or (), diff), False
    return ResyncDecision(kind=kind, refresh_stamp=refresh, **diff)


def _stamped_kind(
    sidecar_entries: Sequence[Mapping[str, Any]],
    metadata_entries: Sequence[Mapping[str, Any]] | None,
    stamp: DeliveredChecksStamp,
    base_entries: Sequence[Mapping[str, Any]] | None,
) -> tuple[ResyncKind, bool]:
    metadata_moved = checks_digest(metadata_entries) != stamp.copied_digest
    if checks_digest(sidecar_entries) == stamp.sidecar_digest:
        return (ResyncKind.METADATA_AHEAD if metadata_moved else ResyncKind.IN_SYNC), False
    if base_entries is not None and _equal(sidecar_entries, base_entries):
        return ResyncKind.AWAITING_LANDING, False
    if not metadata_moved:
        return ResyncKind.FAST_FORWARD, False
    if _equal(sidecar_entries, metadata_entries or ()):
        return ResyncKind.IN_SYNC, True
    return ResyncKind.DIVERGED, False


def _legacy_kind(
    sidecar_entries: Sequence[Mapping[str, Any]],
    metadata_entries: Sequence[Mapping[str, Any]],
    diff: Mapping[str, tuple[Any, ...]],
) -> ResyncKind:
    """No usable base: equal is in sync, a pure addition fast-forwards, the rest is diverged.

    A repeated name in metadata is never a pure addition: the diff, keyed by
    name, cannot see the repeat.
    """
    if _equal(sidecar_entries, metadata_entries):
        return ResyncKind.IN_SYNC
    names = [entry['name'] for entry in metadata_entries]
    if not diff['removed'] and not diff['changed'] and len(names) == len(set(names)):
        return ResyncKind.FAST_FORWARD
    return ResyncKind.DIVERGED


def _diff(
    sidecar_entries: Sequence[Mapping[str, Any]], metadata_entries: Sequence[Mapping[str, Any]],
) -> dict[str, tuple[Any, ...]]:
    """The target and its name lists against metadata, by canonical equality."""
    target = tuple(_canonical(entry) for entry in sidecar_entries)
    current = {entry['name']: entry for entry in map(_canonical, metadata_entries)}
    target_names = {entry['name'] for entry in target}
    added = tuple(entry['name'] for entry in target if entry['name'] not in current)
    changed = tuple(
        entry['name'] for entry in target
        if entry['name'] in current and current[entry['name']] != entry
    )
    return {
        'target': target,
        'to_screen': tuple(entry['name'] for entry in target if entry['name'] in {*added, *changed}),
        'added': added,
        'removed': tuple(name for name in current if name not in target_names),
        'changed': changed,
    }


def _canonical(entry: Mapping[str, Any]) -> dict[str, Any]:
    (canonical,) = canonical_check_entries([entry])
    return canonical


def _equal(left: Sequence[Mapping[str, Any]], right: Sequence[Mapping[str, Any]]) -> bool:
    return canonical_check_entries(left) == canonical_check_entries(right)
