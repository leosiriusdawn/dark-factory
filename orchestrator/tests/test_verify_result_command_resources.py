"""How verify.py puts each command's C4 record on its VerifyResult (task 10459).

PRD ``plans/per-consumer-resource-recording-prd.md`` C4 and leaf 5. Public
verify functions run on real tmp worktrees with tiny shell commands and
``verify_use_cgroup_scope=False``, so every record is an honest
``unavailable`` record ('no cgroup scope') and no host scope is needed.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.verify import (
    VerifyResult,
    _aggregate_results,
    run_full_verification,
    run_scoped_verification,
    run_verification,
)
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


def _config(tmp_path: Path, **overrides: Any) -> OrchestratorConfig:
    fields: dict[str, Any] = {
        'project_root': tmp_path,
        'verify_admission_enabled': False,
        'verify_use_cgroup_scope': False,
        'verify_cold_preprovision_command': '',
        'verify_env': {},
    }
    return OrchestratorConfig(**{**fields, **overrides})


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

    @pytest.mark.asyncio
    async def test_a_timeout_retry_keeps_every_passes_records(self, tmp_path):
        """A pure-timeout pass is retried with all three legs, so both passes' commands are kept.

        The first pass's test leg outsleeps the 1 s timeout by far; the second
        returns at once. Whether the second pass beats the timeout on a loaded
        host does not matter: max_retries=1 stops after it either way.
        """
        marker = tmp_path / 'first-pass'
        test = f'if [ -e {marker} ]; then exit 0; fi; : > {marker}; exec sleep 30'

        result = await run_verification(
            tmp_path,
            _config(tmp_path, verify_command_timeout_secs=1, verify_cold_command_timeout_secs=1),
            _module(test=test),
            attempt_id=1, task_id=_TASK_ID, max_retries=1, role='task',
        )

        assert marker.exists(), 'precondition: the test leg ran'
        records = result.command_resources
        assert records is not None
        assert sorted(r.leg or '' for r in records) == ['lint', 'lint', 'test', 'test', 'type', 'type']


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


def _module_dir(tmp_path: Path, name: str) -> None:
    """A discoverable module *name* whose three legs are `true`."""
    module_dir = tmp_path / name
    module_dir.mkdir()
    (module_dir / 'orchestrator.yaml').write_text(
        "test_command: 'true'\nlint_command: 'true'\ntype_check_command: 'true'\n",
        encoding='utf-8',
    )


class TestAFullVerifyJoinsItsModulesRecords:
    @pytest.mark.asyncio
    async def test_each_modules_records_in_module_order(self, tmp_path):
        _module_dir(tmp_path, 'beta')
        _module_dir(tmp_path, 'alpha')

        result = await run_full_verification(tmp_path, _config(tmp_path))

        assert [(r.module, r.leg) for r in result.command_resources or ()] == [
            ('alpha', 'test'), ('alpha', 'lint'), ('alpha', 'type'),
            ('beta', 'test'), ('beta', 'lint'), ('beta', 'type'),
        ]


class TestAggregateResultsWithUnrecordedChildren:
    """A child carrying no records (a cache hit, a sentinel) is not one a public
    verify on a tmp tree can produce, so these two edges drive the join directly."""

    def test_all_unrecorded_children_give_none(self):
        aggregate = _aggregate_results([_result(None), _result(None), _result(None)])

        assert aggregate.command_resources is None

    def test_an_unrecorded_child_beside_a_recorded_one_gives_the_recorded_records(self):
        a = _record('test', 'a')

        aggregate = _aggregate_results([_result(None), _result((a,)), _result(None)])

        assert aggregate.command_resources == (a,)


def _store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'data' / 'runs.db', run_id='r')


def _rows(store: EventStore) -> list[dict]:
    return store.fetch_events_by_type(EventType.verify_command_resources)


def _assert_rows_are_the_local_records(
    rows: list[dict], result: VerifyResult, *, task_id: str | None,
) -> None:
    records = result.command_resources
    assert records
    assert len(rows) == len(records)
    for row, record in zip(rows, records, strict=True):
        assert row['task_id'] == task_id
        assert row['role'] == record.role
        assert row['data'] == {
            'runner': 'local',
            'task_id': task_id,
            'merge_sha': None,
            'request_id': None,
            'record': record.to_dict(),
        }


class TestLocalRunsAreRecorded:
    @pytest.mark.asyncio
    async def test_a_scoped_task_verify_records_each_command(self, tmp_path):
        store = _store(tmp_path)

        result = await run_scoped_verification(
            tmp_path, _config(tmp_path), [_module()], task_files=None,
            attempt_id=1, task_id=_TASK_ID, role='task', event_store=store,
        )

        _assert_rows_are_the_local_records(_rows(store), result, task_id=_TASK_ID)
        assert {r.leg for r in result.command_resources or ()} == {'test', 'lint', 'type'}

    @pytest.mark.asyncio
    async def test_an_ungated_merge_verify_still_records_each_command(self, tmp_path):
        store = _store(tmp_path)

        result = await run_scoped_verification(
            tmp_path, _config(tmp_path), [_module()], task_files=None,
            attempt_id=1, task_id=_TASK_ID, role='merge', is_merge_verify=True,
            event_store=store,
        )

        _assert_rows_are_the_local_records(_rows(store), result, task_id=_TASK_ID)
        assert {r.role for r in result.command_resources or ()} == {'merge'}

    @pytest.mark.asyncio
    async def test_a_full_verify_records_each_command_with_no_task(self, tmp_path):
        _module_dir(tmp_path, 'pkg')
        store = _store(tmp_path)

        result = await run_full_verification(tmp_path, _config(tmp_path), event_store=store)

        _assert_rows_are_the_local_records(_rows(store), result, task_id=None)
        assert {r.module for r in result.command_resources or ()} == {'pkg'}

    @pytest.mark.asyncio
    async def test_a_verify_without_a_store_keeps_its_verdict_and_its_records(
        self, tmp_path,
    ):
        """The store is optional: leaving it out changes neither the verdict nor the result's records."""
        store = _store(tmp_path)

        unrecorded = await run_scoped_verification(
            tmp_path, _config(tmp_path), [_module()], task_files=None,
            attempt_id=1, task_id=_TASK_ID, role='task',
        )
        recorded = await run_scoped_verification(
            tmp_path, _config(tmp_path), [_module()], task_files=None,
            attempt_id=2, task_id=_TASK_ID, role='task', event_store=store,
        )

        assert (unrecorded.passed, unrecorded.summary) == (recorded.passed, recorded.summary)
        assert len(unrecorded.command_resources or ()) == 3
        assert len(_rows(store)) == 3
