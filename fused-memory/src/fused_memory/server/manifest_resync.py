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

The driver, :func:`resync_sidecars`, reads every sidecar at ONE resolved
``main`` commit, never the working tree, and writes only task metadata, never
a sidecar. It writes a block only when its task's own binding agrees, never a
terminal producer, and polarity-screens only the entries the write introduces
or changes. Like the stamper it never raises: every failure is reported.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

import yaml
from pydantic import ValidationError
from shared.capability_manifest import (
    MECHANICAL_CHECK_KINDS,
    CapabilityManifestDoc,
    DeliveredChecksStamp,
    ManifestDiscoveryUnavailable,
    ManifestTask,
    canonical_check_entries,
    checks_digest,
    metadata_check_entry,
    parse_capability_manifest,
    read_blob_text,
    resolve_ref_commit,
    sidecar_path,
    tracked_sidecar_blobs,
)
from shared.delivered_check_polarity import GATE_REF
from shared.task_statuses import TERMINAL

from fused_memory.middleware.task_interceptor import interceptor_write_succeeded
from fused_memory.server.manifest_check_screen import ScreenedChecks, screen_label_checks

logger = logging.getLogger(__name__)

__all__ = [
    'SWEEP_AGENT_ID',
    'ManifestResyncSweeper',
    'ResyncDecision',
    'ResyncKind',
    'ResyncReport',
    'SidecarListing',
    'decide_resync',
    'list_sidecars',
    'resync_sidecars',
]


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


# ---------------------------------------------------------------------------
# The driver: one pass over a project's sidecars at one main commit.
# ---------------------------------------------------------------------------

#: Kinds whose report carries both descriptor lists, for the three writes.
_REPORT_BOTH_SIDES = frozenset(
    {ResyncKind.DIVERGED, ResyncKind.METADATA_AHEAD, ResyncKind.AWAITING_LANDING}
)


@dataclass(frozen=True)
class SidecarListing:
    """Every sidecar tracked at one resolved ``main`` commit: ``{rel path: blob sha}``."""

    commit: str
    blobs: Mapping[str, str]


@dataclass(frozen=True)
class ResyncReport:
    """One pass's report: per-sidecar reports, and what belongs to no single sidecar."""

    commit: str | None
    sidecars: tuple[dict[str, Any], ...] = ()
    errors: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {'sidecars': list(self.sidecars), 'errors': list(self.errors), 'commit': self.commit}


@dataclass
class _Pass:
    """What every block of one pass shares; ``bases`` caches blocks read at older commits."""

    project_root: str
    task_interceptor: Any
    commit: str
    dry_run: bool
    agent_id: str | None
    bases: dict[tuple[str, str], CapabilityManifestDoc | None] = field(default_factory=dict)


def list_sidecars(project_root: str) -> SidecarListing:
    """Resolve ``main`` once and list the sidecars tracked at that commit.

    Synchronous (run it via ``asyncio.to_thread``); raises
    ``ManifestDiscoveryUnavailable`` when git cannot answer.
    """
    commit = resolve_ref_commit(project_root, GATE_REF)
    return SidecarListing(commit=commit, blobs=tracked_sidecar_blobs(project_root, commit))


async def resync_sidecars(
    *,
    project_root: str,
    task_interceptor: Any,
    sidecar_paths: Sequence[str] | None = None,
    dry_run: bool = False,
    agent_id: str | None = None,
    listing: SidecarListing | None = None,
) -> ResyncReport:
    """Re-sync the producers bound in *project_root*'s sidecars at ``main``; never raises.

    *sidecar_paths* restricts the pass (a named path not tracked at ``main``
    is a top-level error); *listing* lets a caller that already listed the
    sidecars reuse its commit. *dry_run* decides and reports, writing nothing.
    """
    try:
        return await _resync_sidecars_impl(
            project_root=project_root,
            task_interceptor=task_interceptor,
            sidecar_paths=sidecar_paths,
            dry_run=dry_run,
            agent_id=agent_id,
            listing=listing,
        )
    except Exception as exc:  # pragma: no cover - structural backstop, as the stamper's
        logger.error('resync_sidecars: unexpected error in %s', project_root, exc_info=True)
        return ResyncReport(commit=None, errors=(f'unexpected error in resync_sidecars: {exc}',))


async def _resync_sidecars_impl(
    *,
    project_root: str,
    task_interceptor: Any,
    sidecar_paths: Sequence[str] | None,
    dry_run: bool,
    agent_id: str | None,
    listing: SidecarListing | None,
) -> ResyncReport:
    if listing is None:
        try:
            listing = await asyncio.to_thread(list_sidecars, project_root)
        except ManifestDiscoveryUnavailable as exc:
            return ResyncReport(commit=None, errors=(str(exc),))
    errors: list[str] = []
    selected = sorted(listing.blobs)
    if sidecar_paths is not None:
        selected = sorted(path for path in set(sidecar_paths) if path in listing.blobs)
        errors.extend(
            f'{path}: not a sidecar tracked at {GATE_REF} ({listing.commit})'
            for path in dict.fromkeys(sidecar_paths) if path not in listing.blobs
        )
    run = _Pass(project_root, task_interceptor, listing.commit, dry_run, agent_id)
    reports = [await _resync_sidecar(run, rel, listing.blobs[rel]) for rel in selected]
    return ResyncReport(commit=listing.commit, sidecars=tuple(reports), errors=tuple(errors))


async def _resync_sidecar(run: _Pass, rel: str, blob: str) -> dict[str, Any]:
    """One sidecar's report: ``{path, entries, errors}``."""
    try:
        doc = await asyncio.to_thread(_load_blob, run.project_root, blob)
    except (ManifestDiscoveryUnavailable, yaml.YAMLError, ValidationError) as exc:
        logger.warning('resync_sidecars: failed to load %s at %s', rel, run.commit, exc_info=True)
        return {'path': rel, 'entries': [], 'errors': [f'{rel}: failed to load/validate at {run.commit} — {exc}']}
    blocks = [b for b in doc.tasks if b.external_task_id is None and b.task_id is not None]
    bound = Counter(str(block.task_id) for block in blocks)
    entries = [await _resync_block_isolated(run, rel, block, bound) for block in blocks]
    return {'path': rel, 'entries': entries, 'errors': []}


async def _resync_block_isolated(
    run: _Pass, rel: str, block: ManifestTask, bound: Counter[str],
) -> dict[str, Any]:
    """:func:`_resync_block`, with any failure kept to this block's entry."""
    try:
        return await _resync_block(run, rel, block, bound)
    except Exception as exc:
        logger.warning('resync_sidecars: failed on %s label %s', rel, block.label, exc_info=True)
        return {**_undecided(rel, block), 'errors': [f'{rel}: label {block.label!r} — {exc}']}


async def _resync_block(
    run: _Pass, rel: str, block: ManifestTask, bound: Counter[str],
) -> dict[str, Any]:
    """Decide one bound block, and write its producer when the decision says so."""
    tid = str(block.task_id)
    if bound[tid] > 1:
        return {**_undecided(rel, block), 'skipped': 'multiply_bound'}
    task = await run.task_interceptor.get_task(tid, run.project_root)
    meta = task.get('metadata') if isinstance(task, dict) else None
    meta = meta if isinstance(meta, dict) else {}
    if not _binding_agrees(meta, rel, block.label):
        return {**_undecided(rel, block), 'skipped': 'binding_mismatch'}

    sidecar_entries = _mechanical(block)
    stamp = _stamp_of(meta)
    base_entries = await _base_entries(run, rel, block.label, sidecar_entries, stamp)
    metadata_entries = meta.get('delivered_checks') or []
    decision = decide_resync(
        sidecar=rel, label=block.label, sidecar_entries=sidecar_entries,
        metadata_entries=metadata_entries, stamp=stamp, base_entries=base_entries,
    )
    entry = _decided(rel, block, decision, metadata_entries)
    if task.get('status') in TERMINAL:
        entry['skipped'] = 'terminal'
        return entry
    if decision.writes and not run.dry_run:
        await _write(run, entry, meta, sidecar_entries, decision)
    return entry


def _undecided(rel: str, block: ManifestTask) -> dict[str, Any]:
    return {
        'sidecar': rel, 'label': block.label, 'task_id': str(block.task_id), 'kind': None,
        'added': [], 'removed': [], 'changed': [], 'written': False,
    }


def _decided(
    rel: str, block: ManifestTask, decision: ResyncDecision, metadata_entries: Sequence[Any],
) -> dict[str, Any]:
    entry = {
        **_undecided(rel, block),
        'kind': decision.kind.value,
        'added': list(decision.added),
        'removed': list(decision.removed),
        'changed': list(decision.changed),
    }
    if decision.kind in _REPORT_BOTH_SIDES:
        if decision.target:
            entry['sidecar_checks'] = list(decision.target)
        if metadata_entries:
            entry['metadata_checks'] = list(metadata_entries)
    log = logger.warning if decision.kind is ResyncKind.DIVERGED else logger.info
    if decision.kind is not ResyncKind.IN_SYNC:
        log(
            'resync_sidecars: %s label %s (task %s) is %s', rel, block.label,
            block.task_id, decision.kind.value,
        )
    return entry


def _binding_agrees(meta: Mapping[str, Any], rel: str, label: str) -> bool:
    """The stamper's admission rule: the task's own prd_path derives *rel* and its label is *label*."""
    prd_path = meta.get('prd_path')
    return (
        isinstance(prd_path, str) and bool(prd_path)
        and sidecar_path(prd_path) == rel
        and meta.get('prd_task_label') == label
    )


def _stamp_of(meta: Mapping[str, Any]) -> DeliveredChecksStamp | None:
    """The task's stamp; an invalid one counts as absent."""
    raw = meta.get('delivered_checks_stamp')
    if raw is None:
        return None
    try:
        return DeliveredChecksStamp.model_validate(raw)
    except ValidationError:
        return None


async def _base_entries(
    run: _Pass,
    rel: str,
    label: str,
    sidecar_entries: Sequence[Mapping[str, Any]],
    stamp: DeliveredChecksStamp | None,
) -> list[dict[str, Any]] | None:
    """The block at ``stamp.main_at_stamp``, read only when the sidecar moved from the stamp."""
    if (
        stamp is None or stamp.sidecar != rel or stamp.label != label
        or checks_digest(sidecar_entries) == stamp.sidecar_digest
    ):
        return None
    key = (stamp.main_at_stamp, rel)
    if key not in run.bases:
        run.bases[key] = await asyncio.to_thread(_load_at, run.project_root, *key)
    doc = run.bases[key]
    block = None if doc is None else next((b for b in doc.tasks if b.label == label), None)
    return None if block is None else _mechanical(block)


async def _write(
    run: _Pass,
    entry: dict[str, Any],
    meta: Mapping[str, Any],
    sidecar_entries: Sequence[dict[str, Any]],
    decision: ResyncDecision,
) -> None:
    """Screen what the write introduces or changes, then write the checks and a fresh stamp."""
    to_screen = [check for check in decision.target if check['name'] in decision.to_screen]
    files = meta.get('files')
    screened = await asyncio.to_thread(
        screen_label_checks,
        to_screen,
        files=[f for f in files if isinstance(f, str)] if isinstance(files, list) else [],
        sidecar_rel=entry['sidecar'],
        project_root=run.project_root,
    )
    _report_screen(entry, screened)
    written = _written_list(decision, meta.get('delivered_checks') or [], screened)
    stamp = DeliveredChecksStamp(
        sidecar=entry['sidecar'],
        label=entry['label'],
        sidecar_digest=checks_digest(sidecar_entries),
        copied_digest=checks_digest(written),
        main_at_stamp=run.commit,
    )
    resp = await run.task_interceptor.update_task(
        entry['task_id'],
        run.project_root,
        metadata=json.dumps({'delivered_checks': written, 'delivered_checks_stamp': stamp.model_dump()}),
        agent_id=run.agent_id,
    )
    if not interceptor_write_succeeded(resp):
        logger.warning(
            'resync_sidecars: update_task rejected the write for %s label %s (task %s): %r',
            entry['sidecar'], entry['label'], entry['task_id'], resp,
        )
        entry['errors'] = [f'update_task rejected the delivered_checks write — {resp!r}']
        return
    entry['written'] = True
    logger.info(
        'resync_sidecars: wrote %d delivered_checks for %s label %s (task %s)',
        len(written), entry['sidecar'], entry['label'], entry['task_id'],
    )


def _report_screen(entry: dict[str, Any], screened: ScreenedChecks) -> None:
    """Attach the screen's refusals and substitutions to *entry*, and log what needs a look."""
    refused = [
        {'name': r.finding.check_name, 'code': r.finding.code, 'reason': r.reason}
        for r in screened.refused
    ]
    for item in refused:
        logger.warning(
            'resync_sidecars: refusing delivered_check %r for %s label %s (task %s) — %s',
            item['name'], entry['sidecar'], entry['label'], entry['task_id'], item['reason'],
        )
    for finding in screened.errored:
        logger.warning(
            'resync_sidecars: could not evaluate delivered_check %r for %s label %s — '
            'copying it unvalidated: %s',
            finding.check_name, entry['sidecar'], entry['label'], finding.message,
        )
    if refused:
        entry['refused'] = refused
    if screened.substitutions:
        entry['substitutions'] = list(screened.substitutions)


def _written_list(
    decision: ResyncDecision, current: Sequence[Mapping[str, Any]], screened: ScreenedChecks,
) -> list[dict[str, Any]]:
    """The target in sidecar order: unchanged entries in their metadata form, screened ones as screened."""
    kept = {str(check.get('name')): dict(check) for check in current}
    copied = {str(check['name']): check for check in screened.copied}
    written: list[dict[str, Any]] = []
    for check in decision.target:
        name = check['name']
        if name not in decision.to_screen:
            written.append(kept[name])
        elif name in copied:
            written.append(copied[name])
    return written


def _mechanical(block: ManifestTask) -> list[dict[str, Any]]:
    """The block's mechanical checks as metadata entries: the stamper's one copy rule."""
    return [
        metadata_check_entry(cap.name, cap.delivered_check)
        for cap in block.capabilities
        if cap.delivered_check is not None and cap.delivered_check.kind in MECHANICAL_CHECK_KINDS
    ]


def _load_blob(project_root: str, blob: str) -> CapabilityManifestDoc:
    """Synchronous: parse one sidecar blob. Run via ``asyncio.to_thread``."""
    return parse_capability_manifest(yaml.safe_load(read_blob_text(project_root, blob)))


def _load_at(project_root: str, commit: str, rel: str) -> CapabilityManifestDoc | None:
    """Synchronous: sidecar *rel* as it stood at *commit*; ``None`` when it was not tracked there."""
    blob = tracked_sidecar_blobs(project_root, commit).get(rel)
    return None if blob is None else _load_blob(project_root, blob)


# ---------------------------------------------------------------------------
# The periodic sweep: one pass per project root, unchanged sidecars skipped.
# ---------------------------------------------------------------------------

#: The agent_id the sweep's metadata writes are attributed to.
SWEEP_AGENT_ID = 'fused-memory-manifest-resync'


class ManifestResyncSweeper:
    """One re-sync pass per project root, over the sidecars whose blob at ``main`` changed.

    Its one piece of state is, per (root, sidecar), the blob sha of that
    sidecar's last CLEAN pass: no error and no rejected write. So a failed
    sidecar is retried on the next pass, while a reported-only one
    (diverged, awaiting_landing, a terminal producer) waits for its blob to
    change. The state is in memory: a restart re-reads every sidecar once,
    which the idempotent decision makes safe. *resync* is the pass itself,
    injectable so a test can count its calls.
    """

    def __init__(
        self,
        task_interceptor: Any,
        *,
        resync: Callable[..., Awaitable[ResyncReport]] = resync_sidecars,
    ) -> None:
        self._task_interceptor = task_interceptor
        self._resync = resync
        self._clean: dict[tuple[str, str], str] = {}

    async def sweep_root(self, project_root: str) -> None:
        """One pass over *project_root*; raises ``ManifestDiscoveryUnavailable`` when git cannot list it."""
        listing = await asyncio.to_thread(list_sidecars, project_root)
        changed = [
            rel for rel, blob in listing.blobs.items()
            if self._clean.get((project_root, rel)) != blob
        ]
        if not changed:
            return
        report = await self._resync(
            project_root=project_root,
            task_interceptor=self._task_interceptor,
            sidecar_paths=changed,
            dry_run=False,
            agent_id=SWEEP_AGENT_ID,
            listing=listing,
        )
        for sidecar in report.sidecars:
            if _clean(sidecar):
                self._clean[(project_root, sidecar['path'])] = listing.blobs[sidecar['path']]
        logger.info(
            'manifest_resync: swept %d changed sidecar(s) of %s at %s',
            len(changed), project_root, listing.commit,
        )


def _clean(sidecar_report: Mapping[str, Any]) -> bool:
    """No error on the sidecar or any of its entries, a rejected write included."""
    return not sidecar_report['errors'] and not any(
        entry.get('errors') for entry in sidecar_report['entries']
    )
