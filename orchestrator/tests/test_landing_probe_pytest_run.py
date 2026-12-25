"""Running chosen test functions in a nested pytest with the defect plugin: landing_probe/pytest_run.py.

Every test spawns a nested pytest, so the module is ``large`` (docs/test-cost-classes.md):
off the gate, run by the offline lane's cost-class-off-gate-orchestrator entry, and
locally with ``cd orchestrator && env -u ORCH_CONFIG_PATH ../.venv/bin/python -m pytest
tests/test_landing_probe_pytest_run.py -m large -n 0``.
"""

from __future__ import annotations

import errno
import json
import os
import sys
import textwrap
from pathlib import Path

import pytest
from shared.defects import SideOutcome

from orchestrator.landing_probe.outcomes import PluginRecord
from orchestrator.landing_probe.pytest_run import run_test_functions
from orchestrator.pytest_temp_root import private_roots_dir

pytestmark = [pytest.mark.large, pytest.mark.asyncio]

_RUN_TIMEOUT_S = 120.0
#: Long enough that the blocked test reaches its grandchild on a loaded host; the test then waits it out.
_OVERRUN_TIMEOUT_S = 20.0
_PLANTED_ADDOPTS = '--planted-option-from-base-env'
_PLANTED = {
    'ORCH_CONFIG_PATH': '/planted/orch.yaml',
    'VIRTUAL_ENV': '/planted/venv',
    'PYTEST_ADDOPTS': _PLANTED_ADDOPTS,
}


def _project(root: Path, *, observations: Path, marker: Path, fifo: Path, reader_open: Path) -> Path:
    files = {
        'pyproject.toml': '[tool.pytest.ini_options]\n',
        'tests/test_t.py': f'''\
            import json
            import os
            import subprocess
            import sys
            import time

            import pytest


            def test_selected():
                observed = {{
                    'nice': os.nice(0),
                    'temproot': os.environ.get('PYTEST_DEBUG_TEMPROOT'),
                    'addopts': os.environ.get('PYTEST_ADDOPTS', ''),
                    'planted': {{key: os.environ.get(key) for key in {sorted(_PLANTED)!r}}},
                }}
                with open({str(observations)!r}, 'w') as handle:
                    json.dump(observed, handle)


            def test_not_selected():
                with open({str(marker)!r}, 'w') as handle:
                    handle.write('ran')


            @pytest.mark.parametrize('n', [1, 2])
            def test_param(n):
                assert n == 1, f'case {{n}} is not one'


            _READER = (
                "import os, time; "
                "fd = os.open({str(fifo)!r}, os.O_RDONLY | os.O_NONBLOCK); "
                "open({str(reader_open)!r}, 'w').write('open'); "
                "time.sleep(600)"
            )


            def test_blocks_forever():
                subprocess.Popen([sys.executable, '-c', _READER])
                time.sleep(600)
            ''',
        'tests/test_broken.py': 'from json import definitely_absent_fn\n\n\ndef test_x():\n    pass\n',
    }
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(text), encoding='utf-8')
    return root


@pytest.fixture
def paths(tmp_path) -> dict[str, Path]:
    return {
        'observations': tmp_path / 'observations.json',
        'marker': tmp_path / 'marker.txt',
        'fifo': tmp_path / 'fifo',
        'reader_open': tmp_path / 'reader-open.txt',
    }


@pytest.fixture
def project(tmp_path, paths) -> Path:
    return _project(tmp_path / 'project', **paths)


def _base_env() -> dict[str, str]:
    return {**os.environ, **_PLANTED}


async def _run(project: Path, nodeids: list[str], timeout_s: float = _RUN_TIMEOUT_S):
    work_parent = project.parent / 'work'
    work_parent.mkdir(exist_ok=True)
    run = await run_test_functions(
        project,
        nodeids,
        pytest_command=[sys.executable, '-m', 'pytest'],
        timeout_s=timeout_s,
        base_env=_base_env(),
        work_parent=work_parent,
    )
    assert list(work_parent.iterdir()) == []
    return run


class TestSelectedFunctionsRun:
    async def test_only_the_selected_node_ids_run_and_their_records_come_back(self, project, paths):
        run = await _run(project, ['tests/test_t.py::test_selected', 'tests/test_t.py::test_param'])
        assert not run.timed_out
        assert run.records is not None
        assert not paths['marker'].exists()
        assert run.records['tests/test_t.py::test_selected'].side_outcome is SideOutcome.PASSED
        assert run.records['tests/test_t.py::test_param[1]'].side_outcome is SideOutcome.PASSED
        failing = run.records['tests/test_t.py::test_param[2]']
        assert failing == PluginRecord(
            side_outcome=SideOutcome.FAILED,
            exc_type='builtins.AssertionError',
            message='case 2 is not one',
            module=None,
            symbol=None,
        )
        assert 'tests/test_t.py::test_not_selected' not in run.records
        assert run.wall_secs > 0

    async def test_a_module_that_fails_to_import_yields_its_collector_record(self, project):
        run = await _run(project, ['tests/test_broken.py::test_x', 'tests/test_t.py::test_selected'])
        assert run.records is not None
        collector = run.records['tests/test_broken.py']
        assert collector.exc_type == 'builtins.ImportError'
        assert collector.symbol == 'definitely_absent_fn'
        assert collector.message is not None and 'definitely_absent_fn' in collector.message
        assert run.records['tests/test_t.py::test_selected'].side_outcome is SideOutcome.PASSED


class TestTheChildsEnvironment:
    async def test_background_nice_a_private_temp_root_and_a_scrubbed_env(self, project, paths):
        run = await _run(project, ['tests/test_t.py::test_selected'])
        assert run.returncode == 0
        observed = json.loads(paths['observations'].read_text())
        assert observed['nice'] == 19
        temproot = Path(observed['temproot'])
        assert temproot.parent == private_roots_dir()
        assert not temproot.exists()
        assert _PLANTED_ADDOPTS not in observed['addopts']
        for key, planted in _PLANTED.items():
            assert observed['planted'][key] != planted, key


class TestARunThatOverruns:
    @pytest.mark.timing(reason='the run timeout is the behaviour under test')
    async def test_the_process_group_is_killed_and_no_records_come_back(self, project, paths):
        os.mkfifo(paths['fifo'])
        run = await _run(project, ['tests/test_t.py::test_blocks_forever'], timeout_s=_OVERRUN_TIMEOUT_S)
        assert run.timed_out
        assert run.records is None
        assert run.returncode is None
        assert paths['reader_open'].read_text() == 'open', 'the grandchild never held the fifo open'
        with pytest.raises(OSError) as raised:
            os.open(paths['fifo'], os.O_WRONLY | os.O_NONBLOCK)
        assert raised.value.errno == errno.ENXIO
