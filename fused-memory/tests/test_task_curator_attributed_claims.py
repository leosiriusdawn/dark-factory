"""TaskCurator decides a candidate whose text attributes a code token to prior work, without looking that token up in git."""

from __future__ import annotations

import os
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _curator_helpers import batch_create_result, prepared

from fused_memory.config.schema import CuratorConfig, FusedMemoryConfig
from fused_memory.middleware.curator_types import CandidateTask
from fused_memory.middleware.task_curator import TaskCurator

_TOKEN = 'claim_probe_canary_10495'


def _install_recording_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    calls_log = tmp_path / 'git-calls.log'
    fake_git = bin_dir / 'git'
    fake_git.write_text(f'#!/bin/sh\necho "$*" >> "{calls_log}"\nexit 1\n')
    fake_git.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
    return calls_log


@pytest.mark.asyncio
async def test_attributed_claim_is_decided_without_a_git_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls_log = _install_recording_git(tmp_path, monkeypatch)
    config = FusedMemoryConfig()
    config.curator = CuratorConfig.model_validate({'recon_claim_verification_enabled': True})
    curator = TaskCurator(
        config=config,
        taskmaster=None,
        cwd=tmp_path,
        invoke=AsyncMock(return_value=batch_create_result(1)),
    )
    candidate = CandidateTask(
        title='Reopen stamp',
        description=f'The reopen site stamps metadata.{_TOKEN}=true per task 2372 ACTION #5.',
    )

    [decision] = await curator.curate_prepared(
        [prepared(candidate.title, candidate=candidate)],
        project_id='p',
        project_root=str(tmp_path),
    )

    assert decision.action == 'create'
    git_calls = calls_log.read_text().splitlines() if calls_log.exists() else []
    assert not [line for line in git_calls if _TOKEN in line], git_calls
