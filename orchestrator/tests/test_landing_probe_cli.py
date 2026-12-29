"""The ``orchestrator landing-probe`` CLI group: landing_probe/cli.py, driven through the orchestrator's ``main``.

Each test writes a yaml whose project_root is a directory of its own and runs the
group through ``click.testing.CliRunner``. The autouse conftest.py::_isolate_orch_config
pins ORCH_PROJECT_ROOT to ``tmp_path``, which wins over the yaml, so every invoke
passes ORCH_PROJECT_ROOT for the same directory. JSON is read from stdout alone:
the group's logging goes to stderr. The read commands see a store
seeded through ``LandingProbeStore``; ``run`` sees a ProbeRepo history
(``_landing_probe_repo``) whose one landing edits no test, so no nested pytest runs.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _landing_probe_repo import MOD, ProbeRepo, record_landings
from click.testing import CliRunner, Result
from shared.project_layout import landing_test_probe_db, runs_db

from orchestrator.cli import main
from orchestrator.landing_probe.outcomes import ProbeOutcome
from orchestrator.landing_probe.store import (
    FunctionRecord,
    LandingProbeStatus,
    LandingProbeStore,
    LandingRecord,
)

pytestmark = pytest.mark.medium

_LANDED_AT = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
_PROBED_AT = datetime(2026, 12, 1, 9, 30, tzinfo=UTC)


def _invoke(project_root: Path, *args: str) -> Result:
    config_file = project_root.parent / f'{project_root.name}-config.yaml'
    config_file.write_text(f'project_root: {project_root}\n', encoding='utf-8')
    return CliRunner().invoke(
        main, ['landing-probe', *args, '--config', str(config_file)],
        env={'ORCH_PROJECT_ROOT': str(project_root)},
    )


def _landing(sha: str, **overrides) -> LandingRecord:
    values = {
        'merge_sha': sha,
        'base_sha': f'{sha}-base',
        'task_ids': ('101',),
        'landed_at': _LANDED_AT,
        'probed_at': _PROBED_AT,
        'status': LandingProbeStatus.PROBED,
        'detail': None,
        'modified_functions': 2,
        'support_files_changed': 1,
        'wall_secs': 12.5,
        'attempts': 1,
        **overrides,
    }
    return LandingRecord(**values)


def _result(file_path: str, qualname: str, outcome: ProbeOutcome, exc_type: str | None = None) -> FunctionRecord:
    return FunctionRecord(
        file_path=file_path,
        old_path=file_path,
        function_id=f'{file_path}::{qualname}',
        outcome=outcome,
        exc_type=exc_type,
        message=f'{exc_type}: boom' if exc_type else None,
        module=None,
        symbol=None,
    )


def _seeded(tmp_path: Path) -> Path:
    root = tmp_path / 'project'
    root.mkdir()
    store = LandingProbeStore(landing_test_probe_db(root))
    store.record_landing(_landing('aaa'), [
        _result('tests/test_a.py', 'test_one', ProbeOutcome.FAILED, 'AssertionError'),
        _result('tests/test_a.py', 'test_two', ProbeOutcome.PASSED),
    ])
    store.record_landing(_landing('bbb', task_ids=('102', '103')), [
        _result('tests/test_a.py', 'test_one', ProbeOutcome.COULD_NOT_COLLECT, 'ImportError'),
        _result('tests/test_b.py', 'TestB::test_three', ProbeOutcome.ERRORED, 'ImportError'),
    ])
    return root


def _json_lines(result: Result) -> list[dict]:
    assert result.exit_code == 0, result.output
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


class TestLanding:
    def test_a_recorded_landing_prints_its_row_and_results_as_one_object(self, tmp_path):
        result = _invoke(_seeded(tmp_path), 'landing', 'bbb')

        assert result.exit_code == 0, result.output
        printed = json.loads(result.stdout)
        assert printed['landing'] == {
            'merge_sha': 'bbb',
            'base_sha': 'bbb-base',
            'task_ids': ['102', '103'],
            'landed_at': '2026-12-01T09:00:00+00:00',
            'probed_at': '2026-12-01T09:30:00+00:00',
            'status': 'probed',
            'detail': None,
            'modified_functions': 2,
            'support_files_changed': 1,
            'wall_secs': 12.5,
            'attempts': 1,
        }
        assert [(r['function_id'], r['outcome'], r['exc_type']) for r in printed['results']] == [
            ('tests/test_a.py::test_one', 'could_not_collect', 'ImportError'),
            ('tests/test_b.py::TestB::test_three', 'errored', 'ImportError'),
        ]

    def test_a_landing_never_recorded_exits_1_naming_the_sha(self, tmp_path):
        result = _invoke(_seeded(tmp_path), 'landing', 'ccc')

        assert result.exit_code == 1
        assert 'ccc' in result.output


class TestSummaries:
    def test_tests_prints_one_line_per_test_function(self, tmp_path):
        lines = _json_lines(_invoke(_seeded(tmp_path), 'tests'))

        assert lines == [
            {
                'function_id': 'tests/test_a.py::test_one',
                'file_path': 'tests/test_a.py',
                'landings_probed': 2,
                'landings_broken': 2,
                'broken_by_exc_type': {'AssertionError': 1, 'ImportError': 1},
            },
            {
                'function_id': 'tests/test_a.py::test_two',
                'file_path': 'tests/test_a.py',
                'landings_probed': 1,
                'landings_broken': 0,
                'broken_by_exc_type': {},
            },
            {
                'function_id': 'tests/test_b.py::TestB::test_three',
                'file_path': 'tests/test_b.py',
                'landings_probed': 1,
                'landings_broken': 1,
                'broken_by_exc_type': {'ImportError': 1},
            },
        ]

    def test_tests_with_a_file_prints_only_that_files_functions(self, tmp_path):
        lines = _json_lines(_invoke(_seeded(tmp_path), 'tests', '--file', 'tests/test_b.py'))

        assert [line['function_id'] for line in lines] == ['tests/test_b.py::TestB::test_three']

    def test_files_prints_one_line_per_test_file(self, tmp_path):
        lines = _json_lines(_invoke(_seeded(tmp_path), 'files'))

        assert [(line['file_path'], line['landings_probed'], line['landings_broken']) for line in lines] == [
            ('tests/test_a.py', 2, 2),
            ('tests/test_b.py', 1, 1),
        ]

    def test_exceptions_prints_one_line_per_exception_type_with_its_count(self, tmp_path):
        lines = _json_lines(_invoke(_seeded(tmp_path), 'exceptions'))

        assert lines == [
            {'exc_type': 'AssertionError', 'count': 1},
            {'exc_type': 'ImportError', 'count': 2},
        ]

    @pytest.mark.parametrize('command', ['tests', 'files', 'exceptions'])
    def test_a_project_without_a_store_prints_nothing_and_gets_no_store(self, tmp_path, command):
        root = tmp_path / 'empty'
        root.mkdir()

        result = _invoke(root, command)

        assert result.exit_code == 0, result.output
        assert _json_lines(result) == []
        assert not landing_test_probe_db(root).parent.exists()

    def test_landing_on_a_project_without_a_store_exits_1_and_gets_no_store(self, tmp_path):
        root = tmp_path / 'empty'
        root.mkdir()

        result = _invoke(root, 'landing', 'abc123')

        assert result.exit_code == 1
        assert 'abc123' in result.output
        assert not landing_test_probe_db(root).parent.exists()


class TestRun:
    def test_run_records_one_landing_and_prints_the_report(self, tmp_path):
        repo = ProbeRepo(tmp_path / 'repo')
        sha = repo.land('201', {'src/pkg/mod.py': MOD.replace('return 1', 'return 5')})
        landed_at = datetime.now(UTC) - timedelta(hours=1)
        record_landings(runs_db(repo.root), [('201', sha, landed_at.isoformat())])

        result = _invoke(repo.root, 'run', '--limit', '1')

        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout) == {
            'probed': 0,
            'no_modified_tests': 1,
            'unmeasurable': 0,
            'errors': 0,
            'deferred_over_limit': 0,
            'skipped_reason': None,
            'skipped_detail': None,
        }
        recorded = LandingProbeStore(landing_test_probe_db(repo.root)).landing(sha)
        assert recorded is not None
        assert recorded.landing.status is LandingProbeStatus.NO_MODIFIED_TESTS
