"""B6 of plans/review-all-s25-scripts-instruments-prd.md: the commit_planning
stamper and the manifest drift audit admit the sidecar ``sidecar_for`` names.

Contract C3 (``shared.capability_manifest.sidecar_for``) is the one home of the
prd_path -> sidecar derivation and its containment. Each row below spells a
task's ``prd_path`` one way and reads three observations of the sidecar that
task binds to:

- the stamper: the sole per-sidecar report path of
  ``fused_memory.server.manifest_stamping.stamp_capability_manifests``, or
  ``None`` for its complete no-op;
- the drift audit: the ``manifest`` of
  ``audit_manifest_descriptor_drift.audit_project``'s sole unbound-label row,
  or ``None`` when there is none;
- the oracle: ``sidecar_for(prd_path, root)``.

The task's label, ``ω``, is declared by no sidecar, so an admitted sidecar is
visible to both instruments: the stamper reports it with ``ω`` missing, and
the drift audit lists the task as unbound against it.

This lives in scripts/tests because that suite imports both the scripts/ audit
and fused_memory; fused-memory's suite cannot import a scripts/ audit.
"""
from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest
from audit_manifest_descriptor_drift import audit_project
from fused_memory.server.manifest_stamping import stamp_capability_manifests
from manifest_drift_fixtures import declaring_sidecar, labelled_row, make_project
from shared.capability_manifest import sidecar_for

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

_X = 'plans/x-prd.capability-manifest.yaml'
_X_DOT_PRD = 'plans/x.prd.capability-manifest.yaml'

# (row id, prd_path or a callable of the project root, the expected sidecar)
_ROWS = [
    ('plain', 'plans/x-prd.md', _X),
    ('dot-slash', './plans/x-prd.md', _X),
    ('dotdot-in-root', 'plans/../plans/x-prd.md', _X),
    ('no-md', 'plans/x-prd', _X),
    ('escaping', '../outside-prd.md', None),
    ('absolute-in-root', lambda root: str(root / 'plans' / 'x-prd.md'), _X),
    ('dot-prd-md-stem', 'plans/x.prd.md', _X_DOT_PRD),
    ('non-str', 7, None),
    ('nul', 'plans/a\x00b-prd.md', None),
]


def _stamper_sidecar(root, prd_path):
    result = asyncio.run(stamp_capability_manifests(
        project_root=str(root),
        ids=['7'],
        tasks_data=[{'id': '7', 'metadata': {'prd_path': prd_path, 'prd_task_label': 'ω'}}],
        task_interceptor=AsyncMock(),
    ))
    if result is None:
        return None
    assert result['errors'] == [], result
    (sidecar_report,) = result['sidecars']
    return sidecar_report['path']


def _drift_sidecar(root):
    rows = audit_project(str(root)).unbound_labels
    if not rows:
        return None
    (row,) = rows
    return row.manifest


@pytest.mark.parametrize(
    ('prd_path', 'expected'),
    [pytest.param(prd_path, expected, id=row_id) for row_id, prd_path, expected in _ROWS],
)
def test_stamper_drift_audit_and_sidecar_for_name_one_sidecar(
    tmp_path, make_tasks_db, prd_path, expected,
):
    root = tmp_path / 'proj'
    if callable(prd_path):
        prd_path = prd_path(root)
    make_project(
        tmp_path, make_tasks_db, name='proj',
        tasks=[labelled_row(7, prd_path=prd_path, label='ω')],
        manifests=[
            (_X, declaring_sidecar('β')),
            (_X_DOT_PRD, declaring_sidecar('β', prd='plans/x.prd.md')),
        ],
    )

    observed = {
        'stamper': _stamper_sidecar(root, prd_path),
        'drift': _drift_sidecar(root),
        'sidecar_for': sidecar_for(prd_path, root),
    }

    assert observed == dict.fromkeys(observed, expected)
