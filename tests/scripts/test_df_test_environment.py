"""What a test may rely on of the process it runs in (``df_test_environment``): today its
working directory (plans/verify-result-cache-prd-a7-per-test.md A7.7, leaf W1).

The switch and the working-directory context manager are pure seams tested here directly.
The plugin that applies the directory to every test is driven through nested pytest
sessions, which are ``large``: a nested session is a toolchain spawn.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
from nested_pytest_session import run_nested_pytest

from df_test_environment import TEMP_WORKDIR_ENV, temp_workdir, temp_workdir_requested

pytestmark = pytest.mark.whole_tree_guard

REPO_ROOT = Path(__file__).resolve().parents[2]

_RECORDER = """\
import json
import os
from pathlib import Path

RECORDS = Path(__file__).resolve().parent / 'records.jsonl'


def record(**event):
    with RECORDS.open('a') as stream:
        stream.write(json.dumps(event) + '\\n')
"""

#: The recording fixture is registered at conftest import, ahead of anything pytest_configure registers.
_CONFTEST = (
    'import sys\n'
    'from pathlib import Path\n'
    '\n'
    'import pytest\n'
    '\n'
    'sys.path.insert(0, str(Path(__file__).resolve().parent))\n'
    '\n'
    'import df_test_environment\n'
    f'{_RECORDER}'
    '\n'
    '\n'
    '@pytest.fixture(autouse=True)\n'
    'def _record_fixture_cwd(request):\n'
    "    record(event='setup', test=request.node.name, cwd=os.getcwd())\n"
    '    yield\n'
    "    record(event='teardown', test=request.node.name, cwd=os.getcwd())\n"
    '\n'
    '\n'
    'def pytest_sessionfinish(session):\n'
    "    record(event='sessionfinish', cwd=os.getcwd())\n"
    '\n'
    '\n'
    'def pytest_configure(config):\n'
    '    df_test_environment.arm_test_environment(config)\n'
)

_PROBE = _RECORDER + """\


def _record_body(name, tmp_path_factory):
    basetemp = tmp_path_factory.getbasetemp()
    record(
        event='body', test=name, cwd=os.getcwd(), entries=sorted(os.listdir('.')),
        basetemp=str(basetemp), basetemp_entries=sorted(os.listdir(basetemp)),
    )


def test_one(tmp_path_factory):
    _record_body('test_one', tmp_path_factory)


def test_two(tmp_path_factory):
    _record_body('test_two', tmp_path_factory)
"""

_PROBE_TREE = {'conftest.py': _CONFTEST, 'test_probe.py': _PROBE}
_PROBE_TESTS = ('test_one', 'test_two')
_EVENTS = frozenset({
    *((event, test) for test in _PROBE_TESTS for event in ('setup', 'body', 'teardown')),
    ('sessionfinish', None),
})

_ARMING_CONFTEST = (
    'import sys\n'
    'from pathlib import Path\n'
    '\n'
    'sys.path.insert(0, str(Path(__file__).resolve().parent))\n'
    '\n'
    'import df_test_environment\n'
    '\n'
    '\n'
    'def pytest_configure(config):\n'
    '    df_test_environment.arm_test_environment(config)\n'
)

_OWN_DIRECTORY_PROBE = """\
import os
from pathlib import Path


def test_runs_in_its_own_empty_directory_under_the_basetemp(tmp_path_factory):
    cwd = Path.cwd().resolve()
    assert cwd.is_relative_to(tmp_path_factory.getbasetemp().resolve()), cwd
    assert os.listdir(cwd) == [], cwd
"""

#: A run from the repo root arms once per test root it collects: the root conftest, then each subproject's.
_ARMED_TWICE_TREE = {
    'conftest.py': _ARMING_CONFTEST,
    'sub/conftest.py': _ARMING_CONFTEST,
    'sub/test_probe.py': _OWN_DIRECTORY_PROBE,
}

_TRIVIAL_PROBE = 'def test_passes():\n    pass\n'


@pytest.mark.parametrize(('environ', 'requested'), [
    ({}, False),
    ({'DF_TEST_TEMP_WORKDIR': '0'}, False),
    ({'DF_TEST_TEMP_WORKDIR': '1'}, True),
])
def test_the_switch_reads_0_and_1(environ: dict[str, str], requested: bool) -> None:
    assert temp_workdir_requested(environ) is requested


@pytest.mark.parametrize('value', ['yes', 'true', ''])
def test_the_switch_refuses_any_other_value(value: str) -> None:
    with pytest.raises(pytest.UsageError) as refused:
        temp_workdir_requested({TEMP_WORKDIR_ENV: value})
    assert 'DF_TEST_TEMP_WORKDIR' in str(refused.value)
    assert repr(value) in str(refused.value)


def test_the_body_runs_in_a_fresh_empty_directory_under_the_parent(tmp_path: Path) -> None:
    before = Path.cwd()
    with temp_workdir(tmp_path) as workdir:
        assert Path.cwd().resolve() == workdir.resolve()
        assert workdir.parent == tmp_path
        assert workdir.is_dir()
        assert list(workdir.iterdir()) == []
    assert Path.cwd() == before


def test_each_entry_gets_its_own_directory(tmp_path: Path) -> None:
    with temp_workdir(tmp_path) as first:
        pass
    with temp_workdir(tmp_path) as second:
        pass
    assert first != second


def test_a_body_that_changes_directory_still_ends_where_it_started(tmp_path: Path) -> None:
    before = Path.cwd()
    elsewhere = tmp_path / 'elsewhere'
    elsewhere.mkdir()
    with temp_workdir(tmp_path):
        os.chdir(elsewhere)
    assert Path.cwd() == before


def test_a_body_that_raises_still_ends_where_it_started(tmp_path: Path) -> None:
    before = Path.cwd()
    with pytest.raises(RuntimeError, match='body failed'), temp_workdir(tmp_path):
        raise RuntimeError('body failed')
    assert Path.cwd() == before


@pytest.mark.large
def test_with_the_switch_on_each_test_runs_in_its_own_fresh_directory_under_the_basetemp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(TEMP_WORKDIR_ENV, '1')
    root = tmp_path / 'switched_on'

    result = run_nested_pytest(root, _PROBE_TREE)

    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert '2 passed' in output, output
    records = _records(root)
    body_cwds = {test: _cwd(records[('body', test)]) for test in _PROBE_TESTS}
    assert body_cwds['test_one'] != body_cwds['test_two']
    for test, cwd in body_cwds.items():
        body = records[('body', test)]
        assert not cwd.is_relative_to(root.resolve()), body
        assert not cwd.is_relative_to(REPO_ROOT), body
        assert cwd.is_relative_to(Path(body['basetemp']).resolve()), body
        assert body['entries'] == [], body
        assert _cwd(records[('setup', test)]) == cwd
        assert _cwd(records[('teardown', test)]) == cwd
    assert _cwd(records[('sessionfinish', None)]) == root.resolve()


@pytest.mark.large
def test_with_the_switch_unset_every_test_keeps_the_session_directory_and_none_is_made(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(TEMP_WORKDIR_ENV, raising=False)
    root = tmp_path / 'unset'

    result = run_nested_pytest(root, _PROBE_TREE)

    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    records = _records(root)
    assert {key: _cwd(record) for key, record in records.items()} == dict.fromkeys(_EVENTS, root.resolve())
    for test in _PROBE_TESTS:
        assert records[('body', test)]['basetemp_entries'] == []


@pytest.mark.large
def test_a_switch_value_other_than_0_or_1_ends_the_session_with_a_usage_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(TEMP_WORKDIR_ENV, 'yes')

    result = run_nested_pytest(tmp_path / 'misspelt', _PROBE_TREE)

    output = result.stdout + result.stderr
    assert result.returncode == pytest.ExitCode.USAGE_ERROR, output
    assert 'DF_TEST_TEMP_WORKDIR' in output, output


@pytest.mark.large
def test_a_session_that_arms_from_two_test_roots_registers_the_workdirs_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(TEMP_WORKDIR_ENV, '1')

    result = run_nested_pytest(tmp_path / 'armed_twice', _ARMED_TWICE_TREE)

    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert '1 passed' in output, output


@pytest.mark.large
def test_a_session_without_the_tmpdir_plugin_ends_with_a_usage_error_naming_the_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(TEMP_WORKDIR_ENV, '1')

    result = run_nested_pytest(
        tmp_path / 'no_tmpdir', {'conftest.py': _ARMING_CONFTEST, 'test_probe.py': _TRIVIAL_PROBE},
        targets=('-p', 'no:tmpdir', 'test_probe.py'),
    )

    output = result.stdout + result.stderr
    assert result.returncode == pytest.ExitCode.USAGE_ERROR, output
    assert 'DF_TEST_TEMP_WORKDIR=1 needs the session tmp_path_factory' in output, output


def _records(root: Path) -> dict[tuple[str, str | None], dict[str, Any]]:
    lines = (root / 'records.jsonl').read_text().splitlines()
    records = [json.loads(line) for line in lines]
    keyed = {(record['event'], record.get('test')): record for record in records}
    assert len(keyed) == len(records), records
    assert set(keyed) == _EVENTS, records
    return keyed


def _cwd(record: dict[str, Any]) -> Path:
    return Path(record['cwd']).resolve()
