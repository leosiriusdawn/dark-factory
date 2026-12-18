"""fused_memory.server.manifest_check_screen — polarity screening of one label's copies.

Lints one label's mechanical ``delivered_checks`` copies with
:func:`shared.delivered_check_polarity.lint_delivered_checks` at
:data:`shared.delivered_check_polarity.GATE_REF`, substitutes a
declared-filename reject's prescribed ``kind='path'`` check when that
substitute lints clean, and refuses every other reject. It decides; it never
writes. Why refusal rather than rejection is the right degradation for the
callers that copy into task metadata is stated once, in the
:mod:`fused_memory.server.manifest_stamping` module docstring.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError
from shared.capability_manifest import DeliveredCheckMeta
from shared.delivered_check_polarity import GATE_REF, CheckFinding, lint_delivered_checks

logger = logging.getLogger(__name__)

__all__ = ['Refusal', 'ScreenedChecks', 'screen_label_checks']


@dataclass(frozen=True)
class Refusal:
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
class ScreenedChecks:
    """One label's mechanical checks after the polarity lint: what to copy,
    and what to report."""

    copied: tuple[dict[str, Any], ...]
    refused: tuple[Refusal, ...]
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


def screen_label_checks(
    mechanical: Sequence[dict[str, Any]],
    *,
    files: Sequence[str],
    sidecar_rel: str | None,
    project_root: str,
) -> ScreenedChecks:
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
    refused: list[Refusal] = []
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
            refused.append(Refusal(prescribing or entry_rejects[-1], sub_reject))
            continue
        copied.append(substitute)
        substitutions.append(
            {'name': prescribing.check_name, 'code': prescribing.code,
             'replaced': entry, 'substitute': substitute}
        )
        findings.extend(sub_findings)
    return ScreenedChecks(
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
