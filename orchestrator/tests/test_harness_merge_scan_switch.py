"""The harness hands its merge worker a culprit-scan runner (task 11052).

``merge_evidence.scan`` reaches the lane only through the runner the harness
builds the worker with: a worker given none scans nothing, whatever the
config says. So the switch-on is checked where it is made, on the harness's
own worker, through its public snapshot.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _task_verify_integration_rig import open_scene

from orchestrator.merge_evidence_config import MergeEvidenceConfig, ScanMode

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]


@pytest.mark.parametrize(('mode', 'scanning'), [('on', True), ('auto', True), ('off', False)])
async def test_the_harness_worker_scans_as_merge_evidence_says(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: ScanMode, scanning: bool,
) -> None:
    async with open_scene(tmp_path, monkeypatch, merge_evidence=MergeEvidenceConfig(scan=mode)) as scene:
        await scene.start_worker()
        try:
            evidence = scene.worker.snapshot()['evidence']
        finally:
            await scene.stop_worker()

    assert evidence['scanning'] is scanning
    assert evidence['scan_queue'] == []
