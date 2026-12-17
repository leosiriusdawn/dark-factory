"""How verify.py puts each command's C4 record on its VerifyResult (task 10459).

PRD ``plans/per-consumer-resource-recording-prd.md`` C4 and leaf 5. Public
verify functions run on real tmp worktrees with tiny shell commands and
``verify_use_cgroup_scope=False``, so every record is an honest
``unavailable`` record ('no cgroup scope') and no host scope is needed.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.verify import VerifyResult, _aggregate_results, run_verification
from orchestrator.verify_command_resources import Capture, CommandResources

pytestmark = [pytest.mark.medium, pytest.mark.usefixtures('code_default_config')]

_TASK_ID = '10459'

# The vanished-xdist usage error verify_classify.py::_ENV_TRANSIENT_PATTERNS keys on.
_FAKE_PYTEST = """\
#!/bin/sh
if [ -e {marker} ]; then
  echo "1 passed in 0.01s"
  exit 0
fi
: > {marker}
echo "pytest: error: unrecognized arguments: -n --dist --max-worker-restart=0" >&2
exit 4
"""


def _config(tmp_path: Path, *, verify_env: dict[str, str] | None = None) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=tmp_path,
        verify_admission_enabled=False,
        verify_use_cgroup_scope=False,
        verify_cold_preprovision_command='',
        verify_env=verify_env or {},
    )


def _module(**commands: str) -> ModuleConfig:
    return ModuleConfig(
        prefix='pkg',
        test_command=commands.get('test', 'true'),
        lint_command=commands.get('lint', 'true'),
        type_check_command=commands.get('type', 'true'),
    )


def _fake_pytest_path(tmp_path: Path) -> str:
    """A PATH whose `pytest` fails with the vanished-xdist usage error once, then passes."""
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    script = bin_dir / 'pytest'
    script.write_text(_FAKE_PYTEST.format(marker=tmp_path / 'first-call'), encoding='utf-8')
    script.chmod(0o755)
    return f'{bin_dir}{os.pathsep}{os.environ["PATH"]}'


class TestRunVerificationCarriesTheRecords:
    @pytest.mark.asyncio
    async def test_one_record_per_leg_stamped_with_the_verify_identity(self, tmp_path):
        result = await run_verification(
            tmp_path, _config(tmp_path), _module(),
            attempt_id=1, task_id=_TASK_ID, max_retries=0, role='task',
        )

        records = result.command_resources
        assert records is not None
        assert len(records) == 3
        assert {r.leg for r in records} == {'test', 'lint', 'type'}
        for record in records:
            assert (record.task_id, record.attempt, record.module, record.role) == (
                _TASK_ID, 1, 'pkg', 'task',
            )
            assert record.capture is Capture.UNAVAILABLE, record.capture_reason

    @pytest.mark.asyncio
    async def test_the_env_recovery_rerun_keeps_both_test_runs_and_lint_type_once(
        self, tmp_path,
    ):
        config = _config(tmp_path, verify_env={'PATH': _fake_pytest_path(tmp_path)})

        result = await run_verification(
            tmp_path, config, _module(test='pytest -n 2 tests/'),
            attempt_id=1, task_id=_TASK_ID, max_retries=0, role='task',
        )

        assert result.passed, result.summary
        records = result.command_resources
        assert records is not None
        assert sorted(r.leg or '' for r in records) == ['lint', 'test', 'test', 'type']


def _result(command_resources: tuple[CommandResources, ...] | None) -> VerifyResult:
    return VerifyResult(
        passed=True,
        test_output='',
        lint_output='',
        type_output='',
        summary='All checks passed',
        command_resources=command_resources,
    )


def _record(leg: str, module: str) -> CommandResources:
    return CommandResources(
        capture=Capture.UNAVAILABLE, capture_reason='no cgroup scope', leg=leg, module=module,
    )


class TestAggregateResults:
    def test_records_concatenate_in_result_order(self):
        a, b, c = _record('test', 'a'), _record('lint', 'b'), _record('test', 'c')

        aggregate = _aggregate_results([_result((a,)), _result((b, c)), _result(())])

        assert aggregate.command_resources == (a, b, c)

    def test_all_unrecorded_children_give_none(self):
        aggregate = _aggregate_results([_result(None), _result(None), _result(None)])

        assert aggregate.command_resources is None

    def test_an_unrecorded_child_beside_a_recorded_one_gives_the_recorded_records(self):
        a = _record('test', 'a')

        aggregate = _aggregate_results([_result(None), _result((a,)), _result(None)])

        assert aggregate.command_resources == (a,)
