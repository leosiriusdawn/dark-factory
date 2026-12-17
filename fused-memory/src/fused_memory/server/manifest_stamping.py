"""fused_memory.server.manifest_stamping — commit_planning capability-manifest stamper.

Implements task γ of the capability-delivered-checks PRD
(``plans/capability-delivered-checks-prd.md``): at ``commit_planning``, for
each batch task whose metadata carries both ``prd_path`` and
``prd_task_label``, locate the capability-manifest sidecar
(``<prd-stem>.capability-manifest.yaml``), stamp the real ``task_id`` onto
the matching label entry (written back to disk — the decompose session
commits it, this module never does), and copy that label's MECHANICAL
``delivered_checks`` (every ``DeliveredCheckMeta`` kind — ``manual`` alone
is dropped; see :data:`shared.capability_manifest.MECHANICAL_CHECK_KINDS`)
into the producer task's ``metadata.delivered_checks`` via the interceptor's
per-project write lock.

Write-back contract: a stamp changes only ``task_id`` values. Every other
byte of the sidecar — comments, quoting, key order, line endings — is
preserved (:func:`fused_memory.server.manifest_sidecar_text.stamp_task_ids`),
and the result is re-parsed and schema-validated before the atomic replace.
A batch label naming a block whose producer is external (``external_task_id``)
is never stamped; it is reported on its own, and its siblings still stamp. Any
other stamp that cannot be verified, or that would leave an invalid sidecar,
is refused, reported in that sidecar report's ``errors``, and nothing is
written.

Never raises, and NEVER blocks the ``commit_planning`` flip: stamping runs
after the flip, a sidecar is scoped and may legitimately omit a label, and an
out-of-plan follow-up legitimately carries ``prd_path`` without a
``prd_task_label`` — so a block would reject correct batches with no override.
Loud instead. The stamper returns ``None`` (the caller attaches no
``manifest_stamping`` key) only when no batch task carries ``prd_path``, or
every derived sidecar path escapes the sidecar root. Otherwise it returns a
batch envelope ``{sidecars, errors}``. ``sidecars`` holds one per-sidecar
report for every distinct derived sidecar that exists under the root
searched, in rel-path order, so a batch spanning several PRDs stamps all of
their sidecars in one call. The envelope's ``errors`` holds what belongs to
no single sidecar: derived paths refused for escaping the root, or the
never-raise backstop's message. A failure inside one sidecar's steps,
anticipated or not, is that sidecar's report's error alone, so the batch's
other sidecars still stamp and report. A derived sidecar absent from the root
searched is named under the envelope's conditional ``sidecar_not_found`` key
as ``{root, paths}``, so a caller can tell "this PRD has no manifest" from
"the wrong tree was searched". That key is informational: it never blocks the
flip and never renders an action line, because a PRD with no capability
manifest is legitimate.

Each per-sidecar report is ``{path, stamped, missing_labels, errors}`` plus
conditional keys. Every batch task whose ``prd_path`` derives a sidecar that
loads lands in exactly one bucket of that sidecar's report — ``stamped``,
``missing_labels``, ``external_labels``, ``near_miss_labels``,
``near_miss_keys`` or ``unlabeled_tasks``, the last four attached only when
non-empty. A batch with anything to repair renders
:func:`stamping_action_required` lines, which ``commit_planning`` attaches as
``manifest_stamping_action_required`` and this module logs once per batch at
WARNING.

Sidecar root: when ``commit_planning`` is given a ``manifest_root`` (a linked
worktree of the project's repository that holds a PRD family not yet on main),
sidecars are located, read, containment-checked and stamped under that root
instead of ``project_root``. Paths stay relative to it, and each stamped file
is left uncommitted there exactly as it would be in the main checkout. The
task store, the polarity lint and corpus indexing stay on ``project_root``.
Which worktrees are accepted is :mod:`fused_memory.server.manifest_root`'s
contract.

I/O contract: every filesystem and YAML step runs in an ``asyncio.to_thread``
hop — one to locate the batch's sidecars, then one per sidecar — and a
process-wide lock serializes each sidecar read-modify-write.

DELIVERED-CHECK POLARITY REFUSAL (task 3500). Every mechanical check is
linted by :func:`shared.delivered_check_polarity.lint_delivered_checks`
against the authoring tree before it is copied, and a check the lint
REJECTS is dropped from the copy and named in its sidecar report's
``errors``.

One reject is repaired instead (task 6035): a grep naming a file the task
declares carries a structured ``path_remedy``, the ``kind='path'``,
``expect='present'`` descriptor it should have been. That substitute is
validated as a ``DeliveredCheckMeta`` entry and re-linted, and copied in the
original's place only when it draws no reject; it is reported under the
sidecar report's conditional ``substitutions`` key with an action line asking
for the sidecar descriptor to be resynced, which
``scripts/audit_manifest_descriptor_drift.py`` would otherwise flag. A
substitute that is itself rejected is refused as before.

That is the same lint ``commit_planning`` runs, with the OPPOSITE
contract, and the difference is forced by what each wire point is allowed
to do. ``commit_planning`` is a synchronous gate whose caller is a live
agent that can repair the descriptor and re-commit, so it REJECTS the
whole batch. This helper is contractually never-raising and must not
block the status flip that called it, so the worst it may do is refuse to
copy. Dropping degrades toward the SAFE direction — a dependent
dispatched ungated, exactly as before the delivered-check gate existed —
rather than toward the wedge this task exists to prevent, where a
dependent is blocked forever behind a check that can never go green.

Dispositions below ``reject`` are non-blocking by construction: a ``warn``
(an over-broad ``expect=absent`` pattern, undecidable at authoring time)
is copied and surfaces under the sidecar report's conditional
``polarity_warnings`` key, and an ``errored`` (the check could not be
EVALUATED at all — no git, root not a repo, unresolvable ref) is copied and
logged at WARNING. Both keys are attached only when non-empty, so a clean
sidecar's report keeps its exact four-key legacy shape.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import threading
import unicodedata
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError
from shared.capability_manifest import (
    MECHANICAL_CHECK_KINDS,
    CapabilityManifestDoc,
    DeliveredCheckMeta,
    ManifestTask,
    metadata_check_entry,
    parse_capability_manifest,
    sidecar_path,
)
from shared.delivered_check_polarity import GATE_REF, CheckFinding, lint_delivered_checks
from shared.safe_io import atomic_write_text

from fused_memory.middleware.task_interceptor import interceptor_write_succeeded
from fused_memory.server.manifest_sidecar_text import SidecarStampRefused, stamp_task_ids

logger = logging.getLogger(__name__)

#: Serializes every sidecar read-modify-write in this process. The on-disk
#: steps run in worker threads, where two concurrent commit_planning calls on
#: one sidecar would otherwise each stamp a stale read and one stamp would be
#: lost. A threading.Lock, not an asyncio.Lock: it is taken in those threads,
#: and a module-level asyncio.Lock would bind to whichever loop first used it.
_SIDECAR_RMW_LOCK = threading.Lock()

#: Normalized metadata keys that look like a misspelt ``prd_task_label``.
_NEAR_MISS_LABEL_KEYS = frozenset({'prdtasklabel', 'prdlabel', 'tasklabel', 'label'})

#: Spelled out rather than taken from unicodedata, whose name for λ is LAMDA.
#: casefold already maps Σ and final ς to σ.
_GREEK_LETTER_NAMES = {
    'α': 'alpha', 'β': 'beta', 'γ': 'gamma', 'δ': 'delta', 'ε': 'epsilon',
    'ζ': 'zeta', 'η': 'eta', 'θ': 'theta', 'ι': 'iota', 'κ': 'kappa',
    'λ': 'lambda', 'μ': 'mu', 'ν': 'nu', 'ξ': 'xi', 'ο': 'omicron', 'π': 'pi',
    'ρ': 'rho', 'σ': 'sigma', 'τ': 'tau', 'υ': 'upsilon', 'φ': 'phi',
    'χ': 'chi', 'ψ': 'psi', 'ω': 'omega',
}


@dataclass(frozen=True)
class _PrdBoundTask:
    """A batch task carrying ``prd_path``, and how — if at all — it names its label.

    At most one of ``label`` (the exact ``prd_task_label``, which binds) and
    ``near_miss`` (the ``(key, value)`` of a misspelt label key) is set;
    neither means the task is unlabeled.
    """

    task_id: str
    sidecar_rel: str
    label: Any = None
    near_miss: tuple[str, Any] | None = None


@dataclass(frozen=True)
class _SidecarPartition:
    """Step 2: every distinct derived sidecar path, resolved under ``root``.

    ``existing`` (in rel-path order) and ``not_found`` are contained under
    ``root`` and split by whether the file is there; ``refused`` escape it.
    The last two keep batch order.
    """

    root: Path
    existing: tuple[str, ...]
    not_found: tuple[str, ...]
    refused: tuple[str, ...]


@dataclass(frozen=True)
class _BatchContext:
    """What every sidecar's delivered_checks copy needs from the batch.

    ``project_root`` is the task-store and polarity-lint root, and
    ``files_by_task_id`` each batch task's declared ``metadata.files``.
    """

    project_root: str
    files_by_task_id: Mapping[str, list[str]]
    task_interceptor: Any
    agent_id: str | None


@dataclass(frozen=True)
class _CopyOutcome:
    """Step 5's contribution to one sidecar report."""

    errors: tuple[str, ...]
    polarity_warnings: tuple[dict[str, Any], ...]
    substitutions: tuple[dict[str, Any], ...]


async def stamp_capability_manifests(
    *,
    project_root: str,
    ids: list[str],
    tasks_data: list[Any],
    task_interceptor: Any,
    agent_id: str | None = None,
    manifest_root: Path | None = None,
) -> dict[str, Any] | None:
    """Stamp task_ids and copy mechanical delivered_checks for a commit_planning batch.

    Args:
        project_root: Absolute project root (matches ``commit_planning``'s
            already-normalized value): the task-store and polarity-lint
            root; sidecar paths resolve under it unless ``manifest_root``
            is given.
        ids: The batch's task ids, id-aligned with ``tasks_data`` (same
            ordering ``commit_planning`` used for its ``asyncio.gather``
            read).
        tasks_data: The already-fetched ``get_task``-shaped dicts for
            ``ids`` — reused as-is, no extra reads. Non-dict entries (e.g.
            unconfigured mocks in unit tests) are skipped.
        task_interceptor: The live ``TaskInterceptor`` — ``update_task`` is
            called per stamped label that carries mechanical checks.
        agent_id: Forwarded to ``task_interceptor.update_task`` for
            provenance. ``commit_planning`` (the sole caller) has no
            ``agent_id``/``ctx`` parameter of its own — its ``set_task_status``
            call earlier in the same handler is likewise un-attributed — so
            that call site intentionally passes ``None`` here; that is
            parity with the existing handler, not a missed wiring.
        manifest_root: An already-accepted worktree root of
            ``project_root``'s repository to locate, read and stamp sidecars
            under; ``None`` searches ``project_root``.

    Returns:
        ``None`` when no batch task carries a non-empty ``prd_path``, or
        when every derived sidecar path escapes the sidecar root — a
        complete no-op in both cases. Otherwise the batch envelope
        ``{sidecars, errors}``, plus ``sidecar_not_found`` (``{root,
        paths}``: the root searched and the derived sidecars absent from
        it) when non-empty. ``sidecars`` holds one report per derived
        sidecar that exists under the root, in path order, each
        ``{path, stamped, missing_labels, errors}`` (``path`` relative to
        the sidecar root) plus ``external_labels``, ``near_miss_labels``,
        ``near_miss_keys``, ``unlabeled_tasks``, ``polarity_warnings`` and
        ``substitutions`` (``{task_id, label, name, code, replaced,
        substitute}``: a declared-filename grep copied as the
        ``kind='path'`` check it prescribes) when non-empty. The
        envelope's ``errors`` names derived paths refused for escaping the
        root, or carries the backstop's message below; see the module
        docstring.

    This is a thin never-raising wrapper around
    :func:`_stamp_capability_manifests_impl`. The implementation already
    converts every failure inside one sidecar's steps 3/4/5 into that
    sidecar report's ``errors`` without raising, but ``commit_planning`` (the sole
    caller) has no try/except of its own around this call — it relies
    entirely on this function never raising. This top-level try/except is
    the structural backstop that keeps that promise even for a failure mode
    the implementation didn't anticipate, rather than relying on every
    block inside it being audited by inspection.
    """
    try:
        return await _stamp_capability_manifests_impl(
            project_root=project_root,
            ids=ids,
            tasks_data=tasks_data,
            task_interceptor=task_interceptor,
            agent_id=agent_id,
            manifest_root=manifest_root,
        )
    except Exception as exc:  # pragma: no cover - structural backstop, see docstring above
        logger.error(
            'stamp_capability_manifests: unexpected error stamping batch ids=%r — '
            'never propagating into commit_planning',
            ids,
            exc_info=True,
        )
        return {
            'sidecars': [],
            'errors': [f'unexpected error in stamp_capability_manifests: {exc}'],
        }


async def _stamp_capability_manifests_impl(
    *,
    project_root: str,
    ids: list[str],
    tasks_data: list[Any],
    task_interceptor: Any,
    agent_id: str | None = None,
    manifest_root: Path | None = None,
) -> dict[str, Any] | None:
    """Implementation for :func:`stamp_capability_manifests` — see there for the contract.

    Wrapped by the public function's top-level try/except backstop above.
    Steps 3 (load/validate), 4 (stamp/write), and 5 (mechanical
    delivered_checks copy) each additionally guard their own unit of work
    per sidecar, so anticipated failures are attributed precisely in that
    sidecar report's ``errors``; :func:`_stamp_sidecar_isolated` keeps any
    other failure inside one sidecar to that sidecar's report too.
    """
    # 1. Classify every PRD-bound batch task (non-empty prd_path; one
    #    without cannot derive a sidecar and stays out of the report) as
    #    labeled, near-miss key, or unlabeled. The BINDING admission —
    #    truthy prd_path AND truthy prd_task_label — is unchanged, because
    #    scripts/audit_manifest_descriptor_drift.py::_manifest_binding
    #    mirrors it. The sidecar path is derived from prd_path via
    #    shared.capability_manifest.sidecar_path, the one home of that rule —
    #    drift-immune vs the historically drifting .md filename.
    prd_bound = _prd_bound_tasks(ids, tasks_data)
    if not prd_bound:
        return None

    # 2. Locating the sidecars touches the filesystem, so it runs off the
    #    event loop — see _partition_sidecars.
    partition = await asyncio.to_thread(
        _partition_sidecars, manifest_root or Path(project_root), prd_bound,
    )
    if partition is None:
        return None

    # 3-5 per existing sidecar, sequentially and in path order, so the report
    # is deterministic for one set of tasks committed in any id order.
    batch = _BatchContext(
        project_root=project_root,
        files_by_task_id=_declared_files_by_task_id(ids, tasks_data),
        task_interceptor=task_interceptor,
        agent_id=agent_id,
    )
    sidecar_reports = [
        await _stamp_sidecar_isolated(
            partition.root,
            sidecar_rel,
            [task for task in prd_bound if task.sidecar_rel == sidecar_rel],
            batch,
        )
        for sidecar_rel in partition.existing
    ]
    report = _batch_report(partition, sidecar_reports)
    _warn_if_action_required(report)
    return report


def _batch_report(
    partition: _SidecarPartition, sidecar_reports: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """The envelope: per-sidecar reports, plus what belongs to no single sidecar."""
    errors: list[str] = []
    if partition.refused:
        extra = ', '.join(partition.refused)
        errors.append(
            f'sidecar path(s) resolved outside the sidecar root {partition.root}, refused: {extra}'
        )
    report: dict[str, Any] = {'sidecars': list(sidecar_reports), 'errors': errors}
    if partition.not_found:
        report['sidecar_not_found'] = {
            'root': str(partition.root), 'paths': list(partition.not_found),
        }
    return report


async def _stamp_sidecar_isolated(
    root: Path, sidecar_rel: str, tasks: Sequence[_PrdBoundTask], batch: _BatchContext,
) -> dict[str, Any]:
    """:func:`_stamp_sidecar`, with a failure it did not anticipate kept to this sidecar.

    That failure becomes this sidecar's own report, so it neither erases the
    reports of sidecars already stamped and copied nor stops the batch's
    later sidecars from stamping.
    """
    try:
        return await _stamp_sidecar(root, sidecar_rel, tasks, batch)
    except Exception as exc:
        logger.warning(
            'stamp_capability_manifests: unexpected error stamping %s', sidecar_rel, exc_info=True,
        )
        return {
            'path': sidecar_rel,
            'stamped': [],
            'missing_labels': [],
            'errors': [f'{sidecar_rel}: unexpected error — {exc}'],
        }


async def _stamp_sidecar(
    root: Path, sidecar_rel: str, tasks: Sequence[_PrdBoundTask], batch: _BatchContext,
) -> dict[str, Any]:
    """Steps 3-5 for one sidecar and the batch *tasks* deriving it; its report.

    The report ends at ``errors``, with nothing stamped, when the sidecar
    failed to load or its stamp failed to write.
    """
    bound = {task.label: task.task_id for task in tasks if task.label is not None}
    doc, stamped, error = await asyncio.to_thread(
        _stamp_sidecar_on_disk, root / sidecar_rel, sidecar_rel, bound,
    )
    report: dict[str, Any] = {
        'path': sidecar_rel,
        'stamped': list(stamped),
        'missing_labels': [],
        'errors': [error] if error else [],
    }
    if doc is None:
        return report

    # 4b. Every one of this sidecar's tasks that was not stamped is recorded
    #     loudly in exactly one bucket rather than silently dropped — e.g.
    #     the decompose session referenced a label that was renamed or
    #     removed from the manifest after authoring (missing_labels: batch
    #     order, deduped, first-occurrence), named a foreign-produced block
    #     (external_labels), transliterated it (near_miss_labels), misspelt
    #     its key (near_miss_keys), or set none (unlabeled_tasks).
    stamped_labels = set(stamped)
    report.update(_unstamped_buckets(tasks, sidecar_tasks=doc.tasks, stamped=stamped_labels))

    copied = await _copy_delivered_checks(doc, stamped_labels, bound, sidecar_rel, batch)
    report['errors'].extend(copied.errors)
    # Both attached only when non-empty, so a clean sidecar's report keeps
    # its exact four-key legacy shape and every exact-dict assertion on it
    # holds.
    if copied.polarity_warnings:
        report['polarity_warnings'] = list(copied.polarity_warnings)
    if copied.substitutions:
        report['substitutions'] = list(copied.substitutions)
    return report


async def _copy_delivered_checks(
    doc: CapabilityManifestDoc,
    stamped: set[str],
    bound: Mapping[str, str],
    sidecar_rel: str,
    batch: _BatchContext,
) -> _CopyOutcome:
    """Step 5: copy each stamped label's MECHANICAL delivered_checks to its producer.

    Mechanical is not an enumeration kept here — it is every
    DeliveredCheckMeta kind, since a metadata entry IS a copied check; only
    'manual' is dropped. The rule is imported as MECHANICAL_CHECK_KINDS
    rather than restated, so a new kind cannot be added to the schema and
    silently missed here (a dropped check is one the δ gate never sees, which
    reads as ungated rather than as failing). A manual-only (or checkless)
    label collects an empty list and is skipped, leaving the δ gate a
    status-only no-op for it.

    Each copy is POLARITY-LINTED first (task 3500), and a check the lint
    rejects is REFUSED rather than persisted — see the module docstring for
    why refusal, not rejection, is the right degradation at this wire point.
    The refusal is per CHECK, not per label: dropping a whole label would
    strip a sound gate along with the unsound one. A refused check never
    rolls back the ``task_id`` stamp step 4 already committed to disk — that
    stamp is the decompose session's record of which task owns the label,
    and is correct regardless of any descriptor defect on it. The task's
    declared metadata.files feeds the lint's scope-sensitive rules.
    """
    errors: list[str] = []
    polarity_warnings: list[dict[str, Any]] = []
    substitutions: list[dict[str, Any]] = []

    for task in doc.tasks:
        if task.label not in stamped:
            continue
        # Independently guarded per label (mirrors index_committed_tasks'
        # per-task record_task guard): the WHOLE per-label body — building
        # the mechanical list, the bound lookup, and the update_task call
        # itself — is one unit of work, so a failure anywhere in it
        # (including e.g. future schema drift making DeliveredCheckMeta
        # re-validation fail) is recorded and skipped without discarding the
        # sidecar stamp already committed to disk, nor blocking sibling
        # labels.
        try:
            mechanical: list[dict[str, Any]] = []
            for cap in task.capabilities:
                check = cap.delivered_check
                if check is None or check.kind not in MECHANICAL_CHECK_KINDS:
                    continue
                mechanical.append(metadata_check_entry(cap.name, check))
            if not mechanical:
                continue
            tid = bound[task.label]
            # Polarity screening (tasks 3500, 6035): AFTER the
            # DeliveredCheckMeta re-validation above, BEFORE the write, so a
            # rejected check is never persisted. Git-shelling, hence one
            # asyncio.to_thread hop; never raises.
            screened = await asyncio.to_thread(
                _screen_label_checks,
                mechanical,
                files=batch.files_by_task_id.get(tid, []),
                sidecar_rel=sidecar_rel,
                project_root=batch.project_root,
            )
            polarity_warnings.extend(
                _polarity_warning_entry(tid, task.label, finding)
                for finding in screened.warnings
            )
            for finding in screened.errored:
                # Copied anyway (fail open on infrastructure) and logged rather
                # than reported: an unevaluable check is the default on any
                # non-git root, and a report entry there would break the
                # exact-shape contract this report's callers assert (esc-3500-2).
                logger.warning(
                    'stamp_capability_manifests: could not evaluate '
                    'delivered_check %r for label %s (task %s) — copying it '
                    'unvalidated: %s',
                    finding.check_name, task.label, tid, finding.message,
                )
            for refusal in screened.refused:
                logger.warning(
                    'stamp_capability_manifests: refusing to copy '
                    'delivered_check %r for label %s (task %s) — %s',
                    refusal.finding.check_name, task.label, tid, refusal.reason,
                )
                errors.append(
                    f'{sidecar_rel}: refused to copy delivered_check '
                    f'{refusal.finding.check_name!r} for label {task.label!r} '
                    f'(task {tid}) — {refusal.reason}'
                )
            label_substitutions = [
                {'task_id': tid, 'label': task.label, **substitution}
                for substitution in screened.substitutions
            ]
            mechanical = list(screened.copied)
            # An all-refused label writes nothing at all — the same arm a
            # checkless label takes.
            if not mechanical:
                continue
            resp = await batch.task_interceptor.update_task(
                tid,
                batch.project_root,
                metadata=json.dumps({'delivered_checks': mechanical}),
                agent_id=batch.agent_id,
            )
        except Exception as exc:
            logger.warning(
                'stamp_capability_manifests: failed to build/write delivered_checks '
                'for label %s',
                task.label,
                exc_info=True,
            )
            errors.append(
                f'{sidecar_rel}: failed to write delivered_checks for label '
                f'{task.label!r} — {exc}'
            )
            continue

        # update_task's own gates (write-authority floor, directory-lock
        # charter, reconciliation backlog) reject by RETURNING a structured
        # {'success': False, ...} / {'error': ...} dict — they do not raise,
        # so the except above would never see a rejection. Classify
        # explicitly (per update_task's own documented contract) so a
        # rejected write is never silently dropped.
        if not interceptor_write_succeeded(resp):
            logger.warning(
                'stamp_capability_manifests: update_task rejected delivered_checks '
                'write for label %s (task %s): %r',
                task.label,
                tid,
                resp,
            )
            errors.append(
                f'{sidecar_rel}: update_task rejected delivered_checks write for '
                f'label {task.label!r} (task {tid}) — {resp!r}'
            )
            continue
        substitutions.extend(label_substitutions)

    return _CopyOutcome(
        errors=tuple(errors),
        polarity_warnings=tuple(polarity_warnings),
        substitutions=tuple(substitutions),
    )


def stamping_action_required(report: Mapping[str, Any]) -> list[str]:
    """One remedy line per report entry that needs repair; ``[]`` for a clean report.

    Takes the batch envelope: each sidecar's lines in report order, each
    prefixed by that sidecar's path, then one line per batch-level error.
    Rendered from the report's buckets, never parsed back.
    """
    lines = [
        line
        for sidecar_report in report['sidecars']
        for line in _sidecar_action_lines(sidecar_report)
    ]
    lines += [f'stamping error — {error}' for error in report['errors']]
    return lines


def _sidecar_action_lines(report: Mapping[str, Any]) -> list[str]:
    """The remedy lines for one per-sidecar report. ``polarity_warnings`` are
    advisory and already copied, so they need no action here."""
    sidecar = report['path']
    lines = [
        f'{sidecar}: prd_task_label {label!r} matches no task block — add its block, '
        f'correct the spelling, or record the deliberate omission in the .md twin'
        for label in report.get('missing_labels', [])
    ]
    lines += [
        f"{sidecar}: task {entry['task_id']} has prd_task_label {entry['label']!r}, but that "
        f"block's producer is external ({entry['external_task_id']}) — a local task cannot "
        f'also own it; drop the prd_task_label, or bind the block by task_id if the '
        f'producer is local'
        for entry in report.get('external_labels', [])
    ]
    lines += [
        f"{sidecar}: task {entry['task_id']} has prd_task_label {entry['label']!r}, which "
        f"only resembles sidecar label {entry['sidecar_label']!r} — the value must equal "
        f'the sidecar label byte-for-byte'
        for entry in report.get('near_miss_labels', [])
    ]
    lines += [
        f"{sidecar}: task {entry['task_id']} names its label under {entry['key']!r} — "
        f'the key must be exactly prd_task_label, valued with the sidecar label byte-for-byte'
        + (f" ({entry['sidecar_label']!r})" if entry['sidecar_label'] is not None else '')
        for entry in report.get('near_miss_keys', [])
    ]
    lines += [
        f'{sidecar}: task {task_id} carries prd_path but no prd_task_label — fine only for '
        f'an out-of-plan follow-up; otherwise set prd_task_label to its sidecar label'
        for task_id in report.get('unlabeled_tasks', [])
    ]
    lines += [
        f"{sidecar}: delivered_check {entry['name']!r} for label {entry['label']!r} "
        f"(task {entry['task_id']}) was copied as kind='path', expect='present', "
        f"paths={entry['substitute']['paths']!r} in place of its [{entry['code']}] grep — "
        f'resync the sidecar descriptor to it, so a re-stamp and '
        f'scripts/audit_manifest_descriptor_drift.py agree with the task'
        for entry in report.get('substitutions', [])
    ]
    lines += [f'{sidecar}: stamping error — {error}' for error in report.get('errors', [])]
    return lines


@dataclass(frozen=True)
class _Refusal:
    """A check the lint rejected, with the substitute's own reject when its
    prescribed ``kind='path'`` replacement was rejected too."""

    finding: CheckFinding
    substitute_reject: CheckFinding | None = None

    @property
    def reason(self) -> str:
        reason = f'[{self.finding.code}] {self.finding.message}'
        if self.substitute_reject is None:
            return reason
        return (
            f"{reason} Its prescribed kind='path' substitute was rejected too — "
            f'[{self.substitute_reject.code}] {self.substitute_reject.message}'
        )


@dataclass(frozen=True)
class _ScreenedChecks:
    """One label's mechanical checks after the polarity lint: what to copy,
    and what to report."""

    copied: tuple[dict[str, Any], ...]
    refused: tuple[_Refusal, ...]
    substitutions: tuple[dict[str, Any], ...]
    warnings: tuple[CheckFinding, ...]
    errored: tuple[CheckFinding, ...]


def _lint(
    entries: Sequence[dict[str, Any]],
    *,
    files: Sequence[str],
    sidecar_rel: str | None,
    project_root: str,
) -> list[CheckFinding]:
    """``manifest_path`` rides along only for the lint's self-reference
    classifier; it is not a ``DeliveredCheckMeta`` field and never reaches
    metadata."""
    return lint_delivered_checks(
        [{**entry, 'manifest_path': sidecar_rel} for entry in entries],
        files=files,
        repo_root=project_root,
        ref=GATE_REF,
    )


def _screen_label_checks(
    mechanical: Sequence[dict[str, Any]],
    *,
    files: Sequence[str],
    sidecar_rel: str | None,
    project_root: str,
) -> _ScreenedChecks:
    """Lint one label's copies; substitute a declared-filename reject's
    prescribed path check when it lints clean, and refuse every other reject.

    Refusal is per CHECK, not per label: dropping a whole label would strip a
    sound gate along with the unsound one.
    """
    findings = _lint(mechanical, files=files, sidecar_rel=sidecar_rel, project_root=project_root)
    rejects: dict[str, list[CheckFinding]] = {}
    for finding in findings:
        if finding.severity == 'reject':
            rejects.setdefault(finding.check_name, []).append(finding)
    copied: list[dict[str, Any]] = []
    refused: list[_Refusal] = []
    substitutions: list[dict[str, Any]] = []
    for entry in mechanical:
        entry_rejects = rejects.get(str(entry.get('name')))
        if not entry_rejects:
            copied.append(entry)
            continue
        prescribing = next((f for f in entry_rejects if f.path_remedy), None)
        substitute = _path_substitute(entry, prescribing) if prescribing else None
        sub_findings = (
            _lint([substitute], files=files, sidecar_rel=sidecar_rel, project_root=project_root)
            if substitute is not None
            else []
        )
        sub_reject = next((f for f in sub_findings if f.severity == 'reject'), None)
        if substitute is None or prescribing is None or sub_reject is not None:
            refused.append(_Refusal(prescribing or entry_rejects[-1], sub_reject))
            continue
        copied.append(substitute)
        substitutions.append(
            {'name': prescribing.check_name, 'code': prescribing.code,
             'replaced': entry, 'substitute': substitute}
        )
        findings.extend(sub_findings)
    return _ScreenedChecks(
        copied=tuple(copied),
        refused=tuple(refused),
        substitutions=tuple(substitutions),
        warnings=tuple(f for f in findings if f.severity == 'warn'),
        errored=tuple(f for f in findings if f.severity == 'errored'),
    )


def _path_substitute(entry: Mapping[str, Any], finding: CheckFinding) -> dict[str, Any] | None:
    """The ``kind='path'``, ``expect='present'`` entry *finding* prescribes
    for *entry*, as the stamper persists every copied check; ``None`` when it
    does not validate."""
    try:
        return DeliveredCheckMeta.model_validate(
            {**entry, 'kind': 'path', 'pattern': None, 'expect': 'present',
             'paths': list(finding.path_remedy)}
        ).model_dump()
    except ValidationError:
        logger.warning(
            'stamp_capability_manifests: the path substitute for delivered_check %r '
            'does not validate; refusing the original instead',
            finding.check_name, exc_info=True,
        )
        return None


def _polarity_warning_entry(task_id: str, label: str, finding: CheckFinding) -> dict[str, Any]:
    return {
        'task_id': task_id,
        'label': label,
        'name': finding.check_name,
        'code': finding.code,
        'severity': finding.severity,
        'message': finding.message,
    }


def _warn_if_action_required(report: Mapping[str, Any]) -> None:
    action = stamping_action_required(report)
    if action:
        logger.warning('stamp_capability_manifests: batch needs action:\n%s', '\n'.join(action))


def _prd_bound_tasks(ids: list[str], tasks_data: list[Any]) -> list[_PrdBoundTask]:
    """Step 1: every batch task whose metadata carries a non-empty ``prd_path``, classified."""
    prd_bound: list[_PrdBoundTask] = []
    for tid, task in zip(ids, tasks_data, strict=False):
        meta = task.get('metadata') if isinstance(task, dict) else None
        if not isinstance(meta, dict) or not meta.get('prd_path'):
            continue
        rel = sidecar_path(meta['prd_path'])
        label = meta.get('prd_task_label')
        if label:
            prd_bound.append(_PrdBoundTask(tid, rel, label=label))
        else:
            prd_bound.append(_PrdBoundTask(tid, rel, near_miss=_near_miss_label_key(meta)))
    return prd_bound


def _near_miss_label_key(meta: Mapping[str, Any]) -> tuple[str, Any] | None:
    for key, value in meta.items():
        normalized = re.sub(r'[^a-z0-9]', '', key.casefold())
        if key != 'prd_task_label' and value and normalized in _NEAR_MISS_LABEL_KEYS:
            return key, value
    return None


def _unstamped_buckets(
    tasks: Sequence[_PrdBoundTask], *, sidecar_tasks: Sequence[ManifestTask], stamped: set[str],
) -> dict[str, list[Any]]:
    """Step 4b: each unstamped task of one sidecar in exactly one bucket.

    ``missing_labels`` is always present (legacy shape); the other buckets
    only when non-empty.
    """
    sidecar_labels = [block.label for block in sidecar_tasks]
    external_producers = _external_producers(sidecar_tasks)
    missing_labels: list[Any] = []
    external_labels: list[dict[str, Any]] = []
    near_miss_labels: list[dict[str, Any]] = []
    near_miss_keys: list[dict[str, Any]] = []
    unlabeled_tasks: list[str] = []
    for task in tasks:
        if task.label is not None:
            if task.label in stamped:
                continue
            if task.label in external_producers:
                external_labels.append({
                    'task_id': task.task_id,
                    'label': task.label,
                    'external_task_id': external_producers[task.label],
                })
                continue
            sidecar_label = _sidecar_label_resembling(task.label, sidecar_labels)
            if sidecar_label is not None:
                near_miss_labels.append(
                    {'task_id': task.task_id, 'label': task.label, 'sidecar_label': sidecar_label}
                )
            elif task.label not in missing_labels:
                missing_labels.append(task.label)
        elif task.near_miss is not None:
            key, value = task.near_miss
            near_miss_keys.append({
                'task_id': task.task_id,
                'key': key,
                'value': value,
                'sidecar_label': _sidecar_label_resembling(value, sidecar_labels),
            })
        else:
            unlabeled_tasks.append(task.task_id)
    optional = {
        'external_labels': external_labels,
        'near_miss_labels': near_miss_labels,
        'near_miss_keys': near_miss_keys,
        'unlabeled_tasks': unlabeled_tasks,
    }
    return {'missing_labels': missing_labels, **{k: v for k, v in optional.items() if v}}


def _external_producers(sidecar_tasks: Sequence[ManifestTask]) -> dict[str, str]:
    """``{label: external_task_id}`` for the blocks another project's task produces."""
    return {
        block.label: block.external_task_id
        for block in sidecar_tasks
        if block.external_task_id is not None
    }


def _sidecar_label_resembling(value: Any, sidecar_labels: Sequence[str]) -> str | None:
    """The first sidecar label *value* equals after folding, if *value* is a string."""
    if not isinstance(value, str):
        return None
    folded = _fold_label(value)
    return next((label for label in sidecar_labels if _fold_label(label) == folded), None)


def _fold_label(label: str) -> str:
    """NFKC, casefold, whitespace removed, each Greek letter spelled out in English."""
    compact = ''.join(unicodedata.normalize('NFKC', label).casefold().split())
    return ''.join(_GREEK_LETTER_NAMES.get(char, char) for char in compact)


def _declared_files_by_task_id(ids: list[str], tasks_data: list[Any]) -> dict[str, list[str]]:
    """Each batch task's declared ``metadata.files``, from the batch data already in hand."""
    files_by_task_id: dict[str, list[str]] = {}
    for tid, batch_task in zip(ids, tasks_data, strict=False):
        if not isinstance(batch_task, dict):
            continue
        batch_meta = batch_task.get('metadata')
        if not isinstance(batch_meta, dict):
            continue
        declared = batch_meta.get('files')
        if isinstance(declared, list):
            files_by_task_id[tid] = [f for f in declared if isinstance(f, str)]
    return files_by_task_id


def _partition_sidecars(
    sidecar_root: Path, prd_bound: Sequence[_PrdBoundTask]
) -> _SidecarPartition | None:
    """Step 2, synchronous: resolve every distinct derived sidecar path under *sidecar_root*.

    Returns None when every path escapes the root — the coroutine's complete
    no-op. Run via ``asyncio.to_thread``; never call it on the event loop.
    """
    # prd_path is author-controlled task metadata (set by the /prd decompose
    # skill, read here without re-validation) — an absolute path or one
    # containing '../' would otherwise let both the read and the step-4
    # write-back escape the sidecar root, so every candidate is resolved and
    # containment-checked before it is ever stat-ed.
    root = sidecar_root.resolve()
    existing: list[str] = []
    not_found: list[str] = []
    refused: list[str] = []
    for rel in dict.fromkeys(task.sidecar_rel for task in prd_bound):
        resolved = (root / rel).resolve()
        if not resolved.is_relative_to(root):
            refused.append(rel)
            continue
        (existing if resolved.is_file() else not_found).append(rel)
    if not existing and not not_found:
        if refused:
            # No derived path inside the root, so nothing to attach a report
            # to (the no-op contract), but a path-traversal attempt is worth
            # a server-side signal even so.
            logger.warning(
                'stamp_capability_manifests: derived sidecar path(s) resolve '
                'outside the sidecar root %s, refusing to read/write: %r',
                root, refused,
            )
        return None
    return _SidecarPartition(
        root=root,
        existing=tuple(sorted(existing)),
        not_found=tuple(not_found),
        refused=tuple(refused),
    )


def _stamp_sidecar_on_disk(
    sidecar_abs: Path, sidecar_rel: str, bound: Mapping[str, str],
) -> tuple[CapabilityManifestDoc | None, tuple[str, ...], str | None]:
    """Steps 3-4 for one sidecar under the process-wide read-modify-write lock.

    Run via ``asyncio.to_thread``; never call it on the event loop.
    """
    with _SIDECAR_RMW_LOCK:
        return _load_and_stamp(sidecar_abs, sidecar_rel, bound)


def _load_and_stamp(
    sidecar_abs: Path, sidecar_rel: str, bound: Mapping[str, str],
) -> tuple[CapabilityManifestDoc | None, tuple[str, ...], str | None]:
    """Steps 3-4: validate the sidecar, then stamp its bound labels' task_ids to disk.

    Returns ``(doc, stamped labels, error)``; ``doc`` is None exactly when
    ``error`` is set, and then nothing was stamped.
    """
    # 3. Read + validate the sidecar via the shared α-loader. Fail-soft/loud:
    #    a malformed sidecar (bad YAML syntax, or a doc that fails α's
    #    pydantic schema) must never raise out of this helper — it's
    #    recorded in errors and stamping is skipped entirely for this
    #    sidecar. Validating BEFORE any mutation below guarantees a
    #    malformed doc leaves the on-disk file byte-identical.
    try:
        # Bytes, then decode: read_text would translate CRLF, and the stamp
        # below must hand back every byte it did not mean to change.
        raw_text = sidecar_abs.read_bytes().decode('utf-8')
        doc = parse_capability_manifest(yaml.safe_load(raw_text))
    except (OSError, yaml.YAMLError, ValidationError) as exc:
        logger.warning(
            'stamp_capability_manifests: failed to load/validate %s', sidecar_rel, exc_info=True,
        )
        return None, (), f'{sidecar_rel}: failed to load/validate sidecar — {exc}'
    except Exception as exc:  # pragma: no cover - defensive fallback, never raise
        logger.warning(
            'stamp_capability_manifests: unexpected error loading %s', sidecar_rel, exc_info=True,
        )
        return None, (), f'{sidecar_rel}: unexpected error loading sidecar — {exc}'

    # 4. Stamp task_id onto each bound label's block and write back to disk.
    #    bound holds only batch tasks whose OWN derived rel path is this
    #    sidecar, so a label another sidecar of the batch also uses cannot
    #    bind here. A block another project produces is skipped here — step 4b reports
    #    it — so it cannot cost its siblings their stamp. A stamp the text
    #    surgery or the schema still refuses is reported and nothing is
    #    written; any other failure (e.g. a disk write error) must not raise
    #    either. Both leave nothing reported as stamped, since the file was
    #    not confirmed written.
    external = _external_producers(doc.tasks)
    stamped_labels = tuple(
        task.label for task in doc.tasks if task.label in bound and task.label not in external
    )
    try:
        stamp = stamp_task_ids(raw_text, {label: int(bound[label]) for label in stamped_labels})
        if stamp.text != raw_text:
            parse_capability_manifest(stamp.document)
            atomic_write_text(sidecar_abs, stamp.text, encoding='utf-8')
    except (SidecarStampRefused, ValidationError) as exc:
        logger.warning(
            'stamp_capability_manifests: refused to stamp %s', sidecar_rel, exc_info=True,
        )
        return None, (), f'{sidecar_rel}: refused to stamp sidecar — {exc}'
    except Exception as exc:
        logger.warning(
            'stamp_capability_manifests: failed to stamp/write %s', sidecar_rel, exc_info=True,
        )
        return None, (), f'{sidecar_rel}: failed to stamp/write sidecar — {exc}'
    return doc, stamped_labels, None
