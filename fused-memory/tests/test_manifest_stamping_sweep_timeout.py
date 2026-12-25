"""The capability-manifest stamper reports a script check above the sweep bound, and copies it.

A PRD sidecar is the main way a decompose batch authors script checks, and
commit_planning copies them through
:func:`fused_memory.server.manifest_stamping.stamp_capability_manifests`.
``timeout_above_sweep_bound`` is a WARN, so the stamper's screen must copy the
check and surface the finding under ``polarity_warnings`` rather than refuse it
(task 15423).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import yaml
from _manifest_stamping_envelope import sole_sidecar_report
from shared.delivered_check import DEFAULT_SWEEP_CHECK_TIMEOUT_SECS

from fused_memory.server.manifest_stamping import stamp_capability_manifests

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

_PRD_STEM = 'sweep'
_LABEL = 'alpha'
_TASK_ID = '401'


def _script_sidecar_yaml(timeout_secs: int) -> str:
    return yaml.safe_dump(
        {
            'prd': f'plans/{_PRD_STEM}-prd.md',
            'schema_version': 1,
            'tasks': [
                {
                    'label': _LABEL,
                    'task_id': None,
                    'title': 'Sweep-bound fixture',
                    'capabilities': [
                        {
                            'name': 'slow_script',
                            'binding': 'run the checker script',
                            'verdict': 'PASS',
                            'delivered_check': {
                                'kind': 'script',
                                'script': 'scripts/check_alpha.sh',
                                'timeout_secs': timeout_secs,
                            },
                        }
                    ],
                }
            ],
        },
        sort_keys=False,
    )


async def _stamp(root: Path, timeout_secs: int) -> tuple[dict[str, Any], AsyncMock]:
    """Stamp a one-label sidecar declaring one script check on a root that is
    not a repo: a script-only label makes no git call."""
    plans_dir = root / 'plans'
    plans_dir.mkdir(parents=True)
    (plans_dir / f'{_PRD_STEM}-prd.capability-manifest.yaml').write_text(
        _script_sidecar_yaml(timeout_secs), encoding='utf-8'
    )
    task_interceptor = AsyncMock()
    task_interceptor.update_task = AsyncMock(return_value={'success': True})
    envelope = await stamp_capability_manifests(
        project_root=str(root),
        ids=[_TASK_ID],
        tasks_data=[
            {
                'id': _TASK_ID,
                'metadata': {'prd_path': f'plans/{_PRD_STEM}-prd.md', 'prd_task_label': _LABEL},
            }
        ],
        task_interceptor=task_interceptor,
    )
    return dict(sole_sidecar_report(envelope)), task_interceptor


def _copied(task_interceptor: AsyncMock) -> list[tuple[str, int]]:
    task_interceptor.update_task.assert_called_once()
    metadata = json.loads(task_interceptor.update_task.call_args.kwargs['metadata'])
    return [(c['name'], c['timeout_secs']) for c in metadata['delivered_checks']]


@pytest.mark.asyncio
async def test_a_script_check_above_the_bound_is_copied_and_reported(tmp_path):
    above = DEFAULT_SWEEP_CHECK_TIMEOUT_SECS + 1

    report, task_interceptor = await _stamp(tmp_path / 'proj', above)

    assert _copied(task_interceptor) == [('slow_script', above)]
    assert report['errors'] == []
    assert [
        (w['task_id'], w['label'], w['name'], w['code'], w['severity'])
        for w in report.get('polarity_warnings', [])
    ] == [(_TASK_ID, _LABEL, 'slow_script', 'timeout_above_sweep_bound', 'warn')]


@pytest.mark.asyncio
async def test_a_script_check_at_the_bound_is_copied_unreported(tmp_path):
    report, task_interceptor = await _stamp(tmp_path / 'proj', DEFAULT_SWEEP_CHECK_TIMEOUT_SECS)

    assert _copied(task_interceptor) == [('slow_script', DEFAULT_SWEEP_CHECK_TIMEOUT_SECS)]
    assert report['errors'] == []
    assert 'polarity_warnings' not in report
