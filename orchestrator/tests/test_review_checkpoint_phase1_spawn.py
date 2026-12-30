"""Review Phase 1 spawns the configured checks in its own worktree, out of reach of the main checkout's venv.

Drives the public ``ReviewCheckpoint.run_focused`` with a real config, the real
``run_phase1`` and the real verify spawn path.  Besides the reviewer, the only
double is ``uv``: a fake on PATH that uses ``<cwd>/.venv`` (building it when
absent), trusts packages already installed there, and execs
``.venv/bin/<tool>``, printing uv's own "Failed to spawn" text when that exec
fails.
"""

from __future__ import annotations

import functools
import json
import os
import shlex
import sys
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _git_fixtures import seed_repo
from _venv_fixtures import make_venv
from shared.cli_result import AgentResult

from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps, WorktreeKind
from orchestrator.review_checkpoint import ReviewCheckpoint, ReviewReport
from orchestrator.review_phase1 import run_phase1

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_UV_RUN = ['run', '--locked', '--extra', 'dev', '--extra', 'web']
_TEST_COMMAND = (
    "uv run --locked --extra dev --extra web pytest -m 'not slow and not e2e' --ignore=tests/e2e"
)
_TYPE_CHECK_COMMAND = 'uv run --locked --extra dev --extra web mypy src/solar_challenge'

_FAKE_UV_BODY = r'''
import json
import os
import sys
from pathlib import Path

_FLAGS_WITH_VALUE = {'--extra'}


def main(argv):
    assert argv[0] == 'run', argv
    rest = argv[1:]
    i = 0
    while rest[i].startswith('--'):
        i += 2 if rest[i] in _FLAGS_WITH_VALUE else 1
    tool, args = rest[i], rest[i + 1:]
    venv = Path.cwd() / '.venv'
    with open(LOG, 'a') as fh:
        fh.write(json.dumps({
            'argv': argv,
            'cwd': os.getcwd(),
            'virtual_env': os.environ.get('VIRTUAL_ENV'),
            'uv_run_recursion_depth': os.environ.get('UV_RUN_RECURSION_DEPTH'),
            'venv_existed': venv.is_dir(),
        }) + '\n')
    if not venv.is_dir():
        (venv / 'bin').mkdir(parents=True)
        (venv / 'pyvenv.cfg').write_text('uv = fake\n')
        for name in ('pytest', 'mypy'):
            script = venv / 'bin' / name
            script.write_text('#!/bin/sh\nexit 0\n')
            script.chmod(0o755)
    try:
        os.execv(venv / 'bin' / tool, [tool, *args])
    except FileNotFoundError:
        sys.stderr.write(
            f'error: Failed to spawn: `{tool}`\n'
            '  Caused by: No such file or directory (os error 2)\n'
        )
        sys.exit(2)


main(sys.argv[1:])
'''


@dataclass(frozen=True)
class Scene:
    project: Path
    uv_log: Path

    def uv_calls(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in self.uv_log.read_text().splitlines()]


@pytest.fixture
def scene(monkeypatch: pytest.MonkeyPatch) -> Iterator[Scene]:
    with tempfile.TemporaryDirectory(prefix='df-7077-phase1-spawn-') as scratch:
        root = Path(scratch)
        project = seed_repo(root / 'checkout')
        assert '/tmp/pytest' not in str(project), (
            f'{project} contains "/tmp/pytest", which ReviewCheckpoint._run_review refuses '
            'as a project_root; this fixture must live outside pytest basetemp'
        )
        uv_log = root / 'uv-calls.jsonl'
        fake_uv = root / 'fake_uv.py'
        fake_uv.write_text(f'LOG = {str(uv_log)!r}\n' + _FAKE_UV_BODY)
        fakebin = root / 'fakebin'
        fakebin.mkdir()
        uv = fakebin / 'uv'
        uv.write_text(
            f'#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(fake_uv))} "$@"\n'
        )
        uv.chmod(0o755)
        orch_venv = root / 'orch-venv'
        monkeypatch.setenv(
            'PATH', os.pathsep.join((str(fakebin), str(orch_venv / 'bin'), os.environ['PATH'])),
        )
        monkeypatch.setenv('VIRTUAL_ENV', str(orch_venv))
        monkeypatch.setenv('UV_RUN_RECURSION_DEPTH', '1')
        yield Scene(project=project, uv_log=uv_log)


@pytest.fixture
def reviewer(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    reviewer = AsyncMock(return_value=AgentResult(
        success=True, output='', subtype='success',
        structured_output={'findings': [], 'summary': 'ok'},
    ))
    monkeypatch.setattr('orchestrator.review_checkpoint.invoke_with_cap_retry', reviewer)
    return reviewer


def _checkpoint(project: Path) -> ReviewCheckpoint:
    config = OrchestratorConfig(
        project_root=project,
        test_command=_TEST_COMMAND,
        lint_command='true',
        type_check_command=_TYPE_CHECK_COMMAND,
        concurrent_verify=False,
        verify_use_cgroup_scope=False,
    )
    mcp = MagicMock()
    mcp.mcp_config_json.return_value = {'mcpServers': {}}
    return ReviewCheckpoint(
        config, mcp=mcp, usage_gate=None,
        phase1=functools.partial(run_phase1, config, GitOps(config.git, config.project_root)),
    )


def _saved_report(cp: ReviewCheckpoint, report: ReviewReport) -> dict[str, Any]:
    reports_dir = cp.config.project_root / cp.config.review.reports_dir
    return json.loads((reports_dir / f'review-{report.review_id}.json').read_text())


def _phase1_output(report: ReviewReport) -> str:
    verify = report.phase1.verify
    return f'{verify.summary}\n{verify.test_output}\n{verify.type_output}'


def _file_bytes(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in root.rglob('*') if path.is_file()
    }


async def test_a_relocated_venv_in_the_main_checkout_does_not_reach_phase1(
    scene: Scene, reviewer: AsyncMock,
) -> None:
    relocated = make_venv(
        scene.project / '.venv', built_at=scene.project.parent / 'my-checkout' / '.venv',
    )
    relocated_before = _file_bytes(relocated)
    cp = _checkpoint(scene.project)

    report = await cp.run_focused()

    assert report.phase1.verify.passed is True, _phase1_output(report)
    assert _saved_report(cp, report)['phase1_passed'] is True
    assert _file_bytes(relocated) == relocated_before
    calls = scene.uv_calls()
    by_tool = {call['argv'][len(_UV_RUN)]: call for call in calls}
    assert sorted(call['argv'][len(_UV_RUN)] for call in calls) == ['mypy', 'pytest']
    assert calls[0]['venv_existed'] is False
    [tree] = {Path(call['cwd']) for call in calls}
    assert tree.name.startswith(WorktreeKind.REVIEW_PHASE1.value)
    for call in calls:
        assert call['virtual_env'] is None
        assert call['uv_run_recursion_depth'] is None
    pytest_argv = by_tool['pytest']['argv']
    assert pytest_argv[:len(_UV_RUN) + 1] == [*_UV_RUN, 'pytest']
    assert pytest_argv[pytest_argv.index('-m') + 1] == 'not slow and not e2e'
    assert '--ignore=tests/e2e' in pytest_argv
    assert by_tool['mypy']['argv'] == [*_UV_RUN, 'mypy', 'src/solar_challenge']
