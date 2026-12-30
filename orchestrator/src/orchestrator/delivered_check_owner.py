"""Derive, verify and render which task owns a failing delivered check, and where it is declared."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pydantic
import yaml
from escalation.models import CheckSidecarSite, DeliveredCheckOwner, SidecarOnMain
from shared.capability_manifest import CHECK_SUBJECT_FIELD, parse_capability_manifest, sidecar_for
from shared.delivered_check_polarity import GATE_REF, CheckOutcome, evaluate_path_at_tree

_GIT_SHOW_TIMEOUT_SECS = 30

_SIDECAR_LINE: dict[SidecarOnMain, str] = {
    'declares': 'Sidecar: {path} declares it too on main; a correction edits both.',
    'does_not_declare': (
        "Sidecar: {path} (from task {o}'s prd_path) does not declare it on main; "
        'the task metadata is the only site.'
    ),
    'unverified': (
        "Sidecar: {path} (from task {o}'s prd_path) could not be read on main; "
        'check it before editing.'
    ),
}
_NO_SIDECAR_LINE = (
    'Sidecar: none (task {o} has no prd_path naming a sidecar in this project); '
    'the task metadata is the only site.'
)
_OWNER_LINE = 'Check owner: task {o}, the dependency. The blocked task does not declare this check.'
_DECLARED_IN_LINE = "Declared in: task {o} metadata.delivered_checks, entry {check_name!r}."
_REMEDY_LINE = (
    "Remedy: if the capability is already on main, the check is stale or mis-authored; "
    "correct it at task {o}'s sites above. If the capability is missing from main, "
    "the gap is task {o}'s."
)
_RE_PEND_LINE = (
    'Blocked dependents are NOT auto-re-pended — set task {dependent} back to pending '
    'once the check passes on main.'
)
_STALE_PREMISE_LINE = (
    'Exception: if the blocked task stops depending on task {o}, task {o} is re-opened, '
    'or task {o} no longer declares {check_name!r}, the orchestrator dismisses this record '
    'as stale-premise and re-pends the blocked task itself within one deterministic recon sweep.'
)


def derive_check_owner(
    *,
    dep_id: str,
    dep_metadata: Mapping[str, Any],
    check_name: str,
    project_root: str | os.PathLike[str],
) -> DeliveredCheckOwner:
    """The owner of *check_name*, with its sidecar path derived and unverified.

    ``prd_path`` is admitted through :func:`shared.capability_manifest.sidecar_for`
    under *project_root*, as the commit_planning stamper admits it.
    """
    rel = sidecar_for(dep_metadata.get('prd_path'), project_root)
    sidecar: CheckSidecarSite | None = None if rel is None else {'path': rel, 'on_main': 'unverified'}
    return {'task_id': dep_id, 'check_name': check_name, 'sidecar': sidecar}


def verify_check_owner(
    owner: DeliveredCheckOwner,
    *,
    project_root: str | Path,
    ref: str = GATE_REF,
) -> DeliveredCheckOwner:
    """*owner* with ``sidecar.on_main`` resolved at *ref*.

    Synchronous and shelling out to git, so callers off-load it. An owner
    without a sidecar is returned unchanged. Git, YAML and schema failures
    resolve to ``'unverified'``; none raises.
    """
    site = owner['sidecar']
    if site is None:
        return owner
    on_main = _sidecar_on_main(owner, site['path'], project_root=project_root, ref=ref)
    return {**owner, 'sidecar': {'path': site['path'], 'on_main': on_main}}


def render_check_owner(owner: DeliveredCheckOwner | None, *, dependent_id: str) -> str:
    """The owner / declaration sites / remedy / re-pend / stale-premise block of the detail.

    The dependent's id appears only in the re-pend line. With no owner (a
    caller that predates the owner keywords) only that line is rendered: the
    stale-premise sweep cannot judge an owner-less record, so its carve-out is
    withheld.
    """
    re_pend = _RE_PEND_LINE.format(dependent=dependent_id)
    if owner is None:
        return re_pend
    o = owner['task_id']
    return '\n'.join(
        [
            _OWNER_LINE.format(o=o),
            render_declaration_sites(owner),
            _REMEDY_LINE.format(o=o),
            re_pend,
            _STALE_PREMISE_LINE.format(o=o, check_name=owner['check_name']),
        ]
    )


def render_declaration_sites(owner: DeliveredCheckOwner) -> str:
    """Where *owner*'s check is declared: its metadata entry, then its sidecar line."""
    o = owner['task_id']
    site = owner['sidecar']
    sidecar_line = (
        _NO_SIDECAR_LINE.format(o=o)
        if site is None
        else _SIDECAR_LINE[site['on_main']].format(path=site['path'], o=o)
    )
    return '\n'.join([_DECLARED_IN_LINE.format(o=o, check_name=owner['check_name']), sidecar_line])


def render_check_descriptor(check: Mapping[str, Any]) -> list[str]:
    """The descriptor lines of *check*: its kind's subject field, script args, paths, expect.

    The subject field comes from ``CHECK_SUBJECT_FIELD``, so a new kind never renders a
    field its descriptor lacks. A path check is its own subject, already on the
    ``paths:`` line, so it gets no separate subject line.
    """
    kind = str(check.get('kind') or '')
    subject_field = CHECK_SUBJECT_FIELD.get(kind, 'pattern')
    lines = [] if subject_field == 'paths' else [f'{subject_field}: {check.get(subject_field)}']
    if kind == 'script':
        lines.append(f'args: {check.get("args", [])}')
    lines.append(f'paths: {check.get("paths", [])}')
    lines.append(f'expect: {check.get("expect")}')
    return lines


def _sidecar_on_main(
    owner: DeliveredCheckOwner,
    path: str,
    *,
    project_root: str | Path,
    ref: str,
) -> SidecarOnMain:
    exists = evaluate_path_at_tree([path], expect='present', repo_root=project_root, ref=ref)
    if exists is CheckOutcome.ERRORED:
        return 'unverified'
    if exists is CheckOutcome.FAIL:
        return 'does_not_declare'
    text = _show_at_ref(path, project_root=project_root, ref=ref)
    if text is None:
        return 'unverified'
    try:
        doc = parse_capability_manifest(yaml.safe_load(text))
    except (yaml.YAMLError, pydantic.ValidationError):
        return 'unverified'
    declares = any(
        block.task_id is not None
        and str(block.task_id) == owner['task_id']
        and any(
            capability.name == owner['check_name'] and capability.delivered_check is not None
            for capability in block.capabilities
        )
        for block in doc.tasks
    )
    return 'declares' if declares else 'does_not_declare'


def _show_at_ref(path: str, *, project_root: str | Path, ref: str) -> str | None:
    try:
        completed = subprocess.run(
            ['git', '-C', str(project_root), 'show', f'{ref}:{path}'],
            capture_output=True,
            text=True,
            timeout=_GIT_SHOW_TIMEOUT_SECS,
        )
    except (OSError, subprocess.SubprocessError, ValueError):
        return None
    return completed.stdout if completed.returncode == 0 else None
