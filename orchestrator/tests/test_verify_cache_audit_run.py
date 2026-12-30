"""`orchestrator verify-cache audit-run`: the merge role's module test, lint and type legs, uncached, failures
module-qualified (tasks 5655, 9094).

Fixtures are kept MODULE-LOCAL (not conftest.py) for the reason stated in
test_config_verify_admission_reload.py. conftest's autouse ``_isolate_orch_config``
pins ``ORCH_PROJECT_ROOT`` to ``tmp_path``, so the fixture tree IS ``tmp_path``.
"""

from __future__ import annotations

import itertools
import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple

import pytest
import yaml
from _git_checkouts import main_checkout_with_lane
from _poll_responsive import poll_responsive
from _xdist_crash_fixtures import (
    NESTED_CRASH_QUOTING_NODEID,
    PYTEST_TRACEBACK_QUOTES_NESTED_CRASH_OUTPUT,
)
from click.testing import CliRunner
from shared.lane_probe import NO_VERDICT_READ, NO_VERDICT_VARIABLE
from shared.proc_group import pid_running

from orchestrator import verify_evidence
from orchestrator.build_canon import UNPREFIXED
from orchestrator.cli import main
from orchestrator.config import LaneCommand, OrchestratorConfig, load_config
from orchestrator.offline_lane_confirm import (
    CONFIRM_TEST_TIMEOUT_SECS,
    ConfirmMode,
    confirm_mode,
    reproduce_line,
)
from orchestrator.offline_lane_records import EndedBy, Leg, Phase, RunRecord, RunRecordStore
from orchestrator.offline_lane_runs import OutputFormat, launch
from orchestrator.verify import FailureKind, PytestFailure, parse_pytest_failures
from orchestrator.verify_cache import audit_run
from orchestrator.verify_cache.audit_nodes import PytestNode, parse_node
from orchestrator.verify_cache.modes import CacheMode
from orchestrator.verify_cache.observation_store import (
    RETENTION,
    CpuTimes,
    ObservationStore,
    Observed,
    Writer,
    store_of,
)

pytestmark = pytest.mark.medium

_FAKE_SESSION = '''\
import json, os, pathlib, signal, subprocess, sys, time
module = pathlib.Path(sys.argv[1])
root = pathlib.Path(__file__).parent
with (root / 'order.txt').open('a') as order:
    order.write(str(module.relative_to(root)) + '\\n')
(module / 'env.json').write_text(json.dumps(dict(os.environ)))
if (module / 'grandchild').exists():
    child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])
    (module / 'grandchild.pid').write_text(str(child.pid))
if (module / 'progress').exists():
    sys.stdout.write((module / 'progress').read_text())
    sys.stdout.flush()
    (module / 'progress.flushed').touch()
if (module / 'sleep').exists():
    time.sleep(float((module / 'sleep').read_text()))
if (module / 'signal').exists():
    os.kill(os.getpid(), signal.SIGKILL)
sys.stdout.write((module / 'output.txt').read_text())
sys.exit(int((module / 'rc').read_text()))
'''

_FAKE_PROVISION = '''\
import pathlib, sys
root = pathlib.Path(__file__).parent
with (root / 'order.txt').open('a') as order:
    order.write('provision\\n')
(root / 'provisioned').touch()
sys.exit(int((root / 'provision_rc').read_text()))
'''

_GREEN = '... [100%]\n== 3 passed in 1.0s ==\n'
_ALPHA_RED = (
    'F.. [100%]\n'
    '=========================== short test summary info ============================\n'
    'FAILED tests/test_a.py::test_one - AssertionError: one\n'
    "FAILED tests/test_a.py::test_two[x-y] - RuntimeError: worker crashed while running 'tests/t.py::x'\n"
    '== 2 failed, 1 passed in 1.0s ==\n'
)
_ALPHA_RED_WITH_SECTION = (
    'F.. [100%]\n'
    '=================================== FAILURES ===================================\n'
    '___________________________________ test_one ___________________________________\n'
    'tests/test_a.py:3: in test_one\n'
    '    assert helper()\n'
    'E   AssertionError: one\n'
    '=========================== short test summary info ============================\n'
    'FAILED tests/test_a.py::test_one - AssertionError: one\n'
    '== 1 failed, 2 passed in 1.0s ==\n'
)
_BETA_COLLECTION_ERROR = (
    '=========================== short test summary info ============================\n'
    'ERROR tests/test_b.py - ImportError: no module named nope\n'
    '!!!!!!!!!!!!!!!!!!!! Interrupted: 1 error during collection !!!!!!!!!!!!!!!!!!!!\n'
    '== 1 error in 1.0s ==\n'
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DF_CONFIG_PATH = REPO_ROOT / 'dark-factory-orchestrator.yaml'

_LINT, _TYPE = verify_evidence.Leg.LINT, verify_evidence.Leg.TYPE
_ALPHA_ONE = 'alpha::tests/test_a.py::test_one'
_ALPHA_TWO = 'alpha::tests/test_a.py::test_two[x-y]'
_BETA_FILE = 'beta::tests/test_b.py'
_ALPHA_LINT = 'alpha::__leg__.py::lint'
_ALPHA_TYPE = 'alpha::__leg__.py::type'
_RUFF_RED = 'x.py:1:1: F401 unused\nFound 1 error.\n'


class _Tree:
    """A project at ``tmp_path`` with fake-session modules ``alpha``, ``beta`` and ``tests/scripts``."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.script = root / 'fake_session.py'
        self.script.write_text(_FAKE_SESSION)
        self.config_path = root / 'dark-factory-orchestrator.yaml'
        self.config_path.write_text(yaml.safe_dump({
            'project_root': str(root),
            'verify_env': {'AUDIT_SHARED': 'top', 'AUDIT_OVERRIDE': 'top'},
        }))
        for prefix in ('alpha', 'beta', 'tests/scripts'):
            self.module(prefix, output=_GREEN, rc=0)

    def module(self, prefix: str, *, output: str, rc: int, **settings: object) -> Path:
        directory = self.root / prefix
        self._declare(directory, test_command=f'{sys.executable} {self.script} {directory}', **settings)
        (directory / 'output.txt').write_text(output)
        (directory / 'rc').write_text(str(rc))
        return directory

    def leg(self, prefix: str, leg: verify_evidence.Leg, *, output: str, rc: int) -> Path:
        """Declare *prefix*'s *leg* leg as a fake session in its own dir ``<prefix>/<leg>``."""
        directory = self.root / prefix
        leg_dir = directory / leg
        leg_dir.mkdir(parents=True, exist_ok=True)
        self._declare(directory, **{verify_evidence.COMMAND_FIELD_BY_LEG[leg]: f'{sys.executable} {self.script} {leg_dir}'})
        (leg_dir / 'output.txt').write_text(output)
        (leg_dir / 'rc').write_text(str(rc))
        return leg_dir

    @staticmethod
    def _declare(directory: Path, **settings: object) -> None:
        """Merge *settings* into *directory*'s orchestrator.yaml, so ``module`` and ``leg`` calls commute."""
        directory.mkdir(parents=True, exist_ok=True)
        config_path = directory / 'orchestrator.yaml'
        declared = yaml.safe_load(config_path.read_text()) if config_path.exists() else {}
        config_path.write_text(yaml.safe_dump({**declared, **settings}))

    def config(self) -> OrchestratorConfig:
        return load_config(self.config_path)

    def provisioning_config(self, rc: int) -> OrchestratorConfig:
        """The tree's config with a fake cold-preprovision command that exits *rc*.

        conftest's autouse ``_isolate_orch_config`` empties the knob through the env, which wins
        over the yaml, so the command is set on the loaded model instead.
        """
        script = self.root / 'fake_provision.py'
        script.write_text(_FAKE_PROVISION)
        (self.root / 'provision_rc').write_text(str(rc))
        return self.config().model_copy(update={'verify_cold_preprovision_command': f'{sys.executable} {script}'})

    def env_of(self, prefix: str) -> dict[str, str]:
        return json.loads((self.root / prefix / 'env.json').read_text())

    def order(self) -> list[str]:
        return (self.root / 'order.txt').read_text().splitlines()


@pytest.fixture
def tree(tmp_path: Path) -> _Tree:
    return _Tree(tmp_path)


class _LaneTree(_Tree):
    """A ``_Tree`` in a linked worktree of the committed main checkout *checkout*, as the lane's tree is,
    so its head is readable and its observation store is the checkout's, inside ``tmp_path``."""

    def __init__(self, checkout: Path, lane: Path) -> None:
        super().__init__(lane)
        self.checkout = checkout

    def head(self) -> str:
        return subprocess.run(
            ['git', 'rev-parse', 'HEAD'], cwd=self.root, check=True, capture_output=True, text=True,
        ).stdout.strip()

    def store(self) -> ObservationStore:
        store = store_of(self.root)
        assert isinstance(store, ObservationStore), store
        return store


@pytest.fixture
def lane_tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _LaneTree:
    """conftest pins ORCH_PROJECT_ROOT, which outranks the yaml, to ``tmp_path``; the lane is the tree audited."""
    checkout, lane = main_checkout_with_lane(tmp_path)
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(lane))
    return _LaneTree(checkout, lane)


_PYTEST_MODULE_TESTS = """\
def test_one():
    assert False, 'one'


def test_two():
    pass


def test_three():
    assert False, 'three'
"""

_PYTEST_SCRIPTS_TEST = """\
def test_s():
    assert False, 's'
"""


class _PytestTree:
    """A project at ``tmp_path`` whose modules ``alpha``, ``beta`` and ``tests/scripts`` run real pytest sessions.

    ``alpha`` and ``beta`` are rooted at their own directory, as the orchestrator module is;
    ``tests/scripts`` is rooted at the tree, as the scripts modules are.
    """

    def __init__(self, root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.root = root
        self.config_path = root / 'dark-factory-orchestrator.yaml'
        self.config_path.write_text(yaml.safe_dump({'project_root': str(root)}))
        (root / 'pytest.ini').write_text('[pytest]\n')
        for module in ('alpha', 'beta'):
            (root / module / 'tests').mkdir(parents=True)
            (root / module / 'pytest.ini').write_text('[pytest]\n')
            (root / module / 'tests' / f'test_{module}.py').write_text(_PYTEST_MODULE_TESTS)
            self._declare(module, f'cd {module} && pytest tests/ -q')
        (root / 'tests' / 'scripts').mkdir(parents=True)
        (root / 'tests' / 'scripts' / 'test_s.py').write_text(_PYTEST_SCRIPTS_TEST)
        self._declare('tests/scripts', 'pytest tests/scripts/ -q')
        bin_dir = root / 'bin'
        bin_dir.mkdir()
        wrapper = bin_dir / 'pytest'
        wrapper.write_text(f'#!/bin/sh\nexec {sys.executable} -m pytest "$@"\n')
        wrapper.chmod(0o755)
        monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
        monkeypatch.delenv('PYTEST_ADDOPTS', raising=False)

    def _declare(self, prefix: str, test_command: str) -> None:
        (self.root / prefix / 'orchestrator.yaml').write_text(yaml.safe_dump({'test_command': test_command}))

    async def audit(self, capsys: pytest.CaptureFixture[str], *nodes: str) -> tuple[int, str]:
        rc = await audit_run.run_audit(
            self.root, load_config(self.config_path), ObservationStore(self.root / 'logs'), nodes=nodes,
        )
        return rc, capsys.readouterr().out

    def logged_modules(self) -> list[str]:
        return sorted(
            path.name for run_dir in (self.root / 'logs').iterdir()
            for path in run_dir.glob('*.log') if path.name != 'store.log'
        )


@pytest.fixture
def pytest_tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _PytestTree:
    return _PytestTree(tmp_path, monkeypatch)


async def _audit(tree: _Tree, capsys: pytest.CaptureFixture[str]) -> tuple[int, str]:
    rc = await audit_run.run_audit(tree.root, tree.config(), ObservationStore(tree.root / 'logs'))
    return rc, capsys.readouterr().out


async def _lane_record(tmp_path: Path, report: str) -> RunRecord:
    report_path = tmp_path / 'report.txt'
    report_path.write_text(report)
    store = RunRecordStore(tmp_path / 'records', clock=lambda: datetime(2026, 11, 14, tzinfo=UTC))
    lane_pass = store.allocate_pass(audit_run.AUDIT_COMMAND, Leg.GENERIC, 'c0ffee')
    launched = await launch(
        ['sh', '-c', f'cat {report_path}; exit 1'], cwd=tmp_path, env={'PATH': '/usr/bin:/bin'},
        store=store, lane_pass=lane_pass, phase=Phase.DETECT, output_format=OutputFormat.PYTEST,
        timeout_secs=60.0, launcher=UNPREFIXED, nice=(),
    )
    return launched.record


def _run(module: str, rc: int, ended: EndedBy, *failures: PytestFailure) -> audit_run.ModuleRun:
    return audit_run.ModuleRun(module, rc, ended, failures, Path(f'/logs/{module}.log'), cpu=CpuTimes(0.0, 0.0))


_FAILED_ONE = PytestFailure('tests/test_a.py::test_one', FailureKind.FAILED, 'AssertionError: one')


def _leg_run(
    module: str, leg: verify_evidence.Leg, rc: int, ended: EndedBy, *tail: str,
) -> audit_run.LegRun:
    return audit_run.LegRun(module, leg, rc, ended, Path(f'/logs/{module}.{leg}.log'), tail)


def _with_section(run: audit_run.ModuleRun, section: str) -> audit_run.ModuleRun:
    return audit_run.ModuleRun(
        run.module, run.returncode, run.ended, run.failures, run.log_path, {_FAILED_ONE: section}, cpu=CpuTimes(0.0, 0.0),
    )


def _has_summary(lines: list[str]) -> bool:
    return any(line.startswith('== ') and line.endswith(' ==') for line in lines)


_QUOTED = '#   | '


def _no_verdict_header(module: str) -> str:
    return f'# {module} reached no verdict; its output ended:'


def _leg_no_verdict_header(module: str, leg: verify_evidence.Leg) -> str:
    return f'# {module} {leg} leg reached no verdict; its output ended:'


def _quoted_under(report: str, header: str) -> list[str]:
    """The quoted lines under *header* in *report*."""
    lines = report.splitlines()
    after = lines[lines.index(header) + 1:]
    return list(itertools.takewhile(lambda line: line.startswith(_QUOTED), after))


def _tail_under(report: str, module: str) -> list[str]:
    """The quoted lines under *module*'s no-verdict header in *report*."""
    return _quoted_under(report, _no_verdict_header(module))


def _timed_out_cause(tree: _Tree, module: str, leg: verify_evidence.Leg = verify_evidence.Leg.TEST) -> str:
    """The quoted verify.py::_run_cmd message for *module*'s *leg* command timing out on its budget."""
    config = tree.config()
    mc = config.module_configs_or_empty[module]
    command = getattr(mc, verify_evidence.COMMAND_FIELD_BY_LEG[leg])
    return f'{_QUOTED}Command timed out after {audit_run.module_timeout(config, mc)}s: {command}'


_SUMMARY_RE = re.compile(r'^== (\d+) failed, (\d+) errors in \d+\.\ds ==$')


def _summary(report: str) -> tuple[int, int] | None:
    """The failed and error counts on *report*'s summary line, or None when it has none."""
    matches = [m for line in report.splitlines() if (m := _SUMMARY_RE.match(line))]
    return None if not matches else (int(matches[-1][1]), int(matches[-1][2]))


def _unrunnable_line(node: str, reason: str) -> str:
    return f'# {audit_run.unlinked(node)}: unrunnable ({reason})'


def _logged(report: str, module: str) -> Path:
    """The log path *report*'s end line for *module* names."""
    line = next(line for line in report.splitlines() if line.startswith(f'# {module}:'))
    return Path(line.partition('log=')[2])


def _every_logged(report: str) -> list[Path]:
    """Every log path *report*'s end lines name, test legs then lint and type legs."""
    return [Path(line.partition(' log=')[2]) for line in report.splitlines() if line.startswith('# ') and ' log=' in line]


def _aged(path: Path, age: timedelta) -> None:
    stamp = (datetime.now(UTC) - age).timestamp()
    os.utime(path, (stamp, stamp))


_SUMMARY_SECONDS_RE = re.compile(r' in \d+\.\ds ==$', re.MULTILINE)


def _placeheld(text: str, run_dir: Path) -> str:
    """*text* with *run_dir* and the summary's seconds replaced, so two runs' reports compare equal."""
    return _SUMMARY_SECONDS_RE.sub(' in <s>s ==', text.replace(str(run_dir), '<run>'))


class _Outcome(NamedTuple):
    """One run_audit's exit status, stdout and stderr, its run directory placeheld so two runs compare equal."""

    rc: int
    out: str
    err: str


async def _audited(
    lane_tree: _LaneTree, store: ObservationStore, capsys: pytest.CaptureFixture[str],
) -> tuple[_Outcome, Path]:
    """One run_audit of *lane_tree* into *store*: its outcome, and the run directory its report names."""
    rc = await audit_run.run_audit(lane_tree.root, lane_tree.config(), store)
    captured = capsys.readouterr()
    run_dir = _logged(captured.out, 'alpha').parent
    return _Outcome(rc, _placeheld(captured.out, run_dir), _placeheld(captured.err, run_dir)), run_dir


@pytest.mark.asyncio
class TestRunAudit:
    async def test_every_module_runs_in_prefix_order_after_an_earlier_red(self, tree, capsys):
        tree.module('alpha', output=_ALPHA_RED, rc=1)

        rc, report = await _audit(tree, capsys)

        assert rc == 1
        assert tree.order() == ['alpha', 'beta', 'tests/scripts']
        assert f'FAILED {_ALPHA_ONE} - AssertionError: one' in report.splitlines(), report

    async def test_the_report_round_trips_through_the_lanes_parser(self, tree, capsys):
        tree.module('alpha', output=_ALPHA_RED, rc=1)
        tree.module('beta', output=_BETA_COLLECTION_ERROR, rc=2)

        _, report = await _audit(tree, capsys)

        parsed = {(failure.node_id, failure.kind) for failure in parse_pytest_failures(report)}
        assert parsed == {
            (str(PytestNode(module, failure.node_id)), failure.kind)
            for module, output in (('alpha', _ALPHA_RED), ('beta', _BETA_COLLECTION_ERROR))
            for failure in parse_pytest_failures(output)
        }, report
        assert {
            (_ALPHA_ONE, FailureKind.FAILED), (_ALPHA_TWO, FailureKind.FAILED), (_BETA_FILE, FailureKind.ERROR),
        } <= parsed, report
        assert all(parse_node(node) for node, _ in parsed), report

    async def test_a_quoted_nested_crash_notice_is_not_reported_as_a_failure(self, tree, capsys):
        tree.module('alpha', output=PYTEST_TRACEBACK_QUOTES_NESTED_CRASH_OUTPUT, rc=1)

        _, report = await _audit(tree, capsys)

        assert {f.node_id for f in parse_pytest_failures(report)} == {f'alpha::{NESTED_CRASH_QUOTING_NODEID}'}, report

    async def test_the_lanes_launch_records_the_qualified_nodes(self, tree, capsys, tmp_path):
        tree.module('alpha', output=_ALPHA_RED, rc=1)
        _, report = await _audit(tree, capsys)

        record = await _lane_record(tmp_path, report)

        assert {_ALPHA_ONE, _ALPHA_TWO} <= {failure.node for failure in record.failures}
        assert all(parse_node(failure.node) for failure in record.failures)
        assert record.session_complete is True

    async def test_a_timed_out_module_is_killed_with_its_group_and_the_next_still_runs(self, tree, capsys):
        alpha = tree.module('alpha', output=_GREEN, rc=0, verify_command_timeout_secs=5)
        (alpha / 'grandchild').touch()
        (alpha / 'sleep').write_text('60')

        rc, report = await _audit(tree, capsys)

        assert rc == 1
        assert tree.order() == ['alpha', 'beta', 'tests/scripts']
        assert '# alpha: rc=' in report and 'ended=timeout' in report, report
        assert not _has_summary(report.splitlines()), report
        grandchild = int((alpha / 'grandchild.pid').read_text())
        await poll_responsive(lambda: not pid_running(grandchild), label=f'grandchild {grandchild} to be reaped')

    @pytest.mark.timing(reason='the module verify timeout expiring is the behaviour under test')
    async def test_a_timed_out_modules_output_so_far_is_quoted_into_the_report(self, tree, capsys, tmp_path):
        alpha = tree.module('alpha', output=_GREEN, rc=0, verify_command_timeout_secs=5)
        (alpha / 'progress').write_text('..F. [ 40%]\nFAILED tests/t.py::hung - echoed\n== 1 failed in 1.0s ==\n')
        (alpha / 'sleep').write_text('60')

        _, report = await _audit(tree, capsys)

        assert (alpha / 'progress.flushed').exists(), f'the fake session was starved of its 5s budget:\n{report}'
        assert _tail_under(report, 'alpha') == [
            f'{_QUOTED}..F. [ 40%]', f'{_QUOTED}FAILED tests/t.py:hung - echoed', f'{_QUOTED}== 1 failed in 1.0s ==',
            _timed_out_cause(tree, 'alpha'),
        ], report
        record = await _lane_record(tmp_path, report)
        assert [failure.node for failure in record.failures] == ['alpha::tests/t.py::hung'], report
        assert record.session_complete is False

    @pytest.mark.timing(reason='the module verify timeout expiring is the behaviour under test')
    async def test_a_timed_out_module_that_printed_nothing_quotes_why_it_ended(self, tree, capsys):
        alpha = tree.module('alpha', output=_GREEN, rc=0, verify_command_timeout_secs=5)
        (alpha / 'sleep').write_text('60')

        _, report = await _audit(tree, capsys)

        assert _tail_under(report, 'alpha') == [_timed_out_cause(tree, 'alpha')], report

    async def test_a_no_verdict_modules_quote_is_the_last_lines_of_its_output(self, tree, capsys):
        output = ''.join(f'line {n}\n' for n in range(audit_run.TAIL_MAX_LINES + 5))
        tree.module('alpha', output=output, rc=2)

        _, report = await _audit(tree, capsys)

        assert _tail_under(report, 'alpha') == [
            f'{_QUOTED}line {n}' for n in range(5, audit_run.TAIL_MAX_LINES + 5)
        ], report

    async def test_a_long_tail_line_is_cut_and_counts_what_it_hid(self, tree, capsys):
        tree.module('alpha', output='x' * (audit_run.TAIL_LINE_MAX_CHARS + 7) + '\n', rc=2)

        _, report = await _audit(tree, capsys)

        assert _tail_under(report, 'alpha') == [f'{_QUOTED}{"x" * audit_run.TAIL_LINE_MAX_CHARS}... 7 more chars'], report

    async def test_a_module_that_reached_a_verdict_quotes_no_output_tail(self, tree, capsys):
        tree.module('alpha', output=_ALPHA_RED, rc=1)

        _, report = await _audit(tree, capsys)

        lines = report.splitlines()
        assert not [line for line in lines if 'reached no verdict' in line], report
        assert not [line for line in lines if line.startswith(_QUOTED)], report

    async def test_a_module_whose_log_could_not_be_written_quotes_why_it_failed(self, tree, tmp_path):
        mc = tree.config().module_configs_or_empty['alpha']

        run = await audit_run.run_module(tree.root, mc, {}, 30.0, tmp_path / 'missing-dir')

        assert not run.completed
        lines = audit_run.render_report([run], 1.0)
        assert any(line.startswith(f'{_QUOTED}Command failed:') for line in lines), lines

    async def test_a_module_killed_by_a_signal_leaves_the_session_incomplete(self, tree, capsys, tmp_path):
        tree.module('alpha', output=_ALPHA_RED, rc=1)
        (tree.module('beta', output=_GREEN, rc=0) / 'signal').touch()

        rc, report = await _audit(tree, capsys)

        assert rc == 1
        assert 'ended=signal' in report, report
        assert not _has_summary(report.splitlines()), report
        assert (await _lane_record(tmp_path, report)).session_complete is False

    async def test_the_module_child_env_is_the_merge_gates_plus_cache_off(self, tree, capsys, monkeypatch):
        monkeypatch.setenv('ORCH_CONFIG_PATH', '/nonexistent/fake.yaml')
        monkeypatch.setenv('ORCH_AUDIT_PROBE', 'leak')
        tree.module('beta', output=_GREEN, rc=0, verify_env={'AUDIT_OVERRIDE': 'module'})

        await audit_run.run_audit(tree.root, tree.config(), ObservationStore(tree.root / 'logs'))

        env = tree.env_of('beta')
        assert env['DF_VERIFY_CACHE'] == 'off'
        assert env['DF_VERIFY_ROLE'] == 'merge'
        assert (env['AUDIT_SHARED'], env['AUDIT_OVERRIDE']) == ('top', 'module')
        assert tree.env_of('alpha')['AUDIT_OVERRIDE'] == 'top'
        assert not [name for name in env if name.startswith('ORCH_')]

    async def test_no_inherited_python_environment_bin_reaches_the_child(self, tree, capsys, monkeypatch, tmp_path):
        main_venv, lane_venv = tmp_path / 'main-venv', tmp_path / 'lane-venv'
        for venv in (main_venv, lane_venv):
            (venv / 'bin').mkdir(parents=True)
            (venv / 'pyvenv.cfg').write_text('home = /usr/bin\n')
        tools = tmp_path / 'tools'
        tools.mkdir()
        monkeypatch.setenv('VIRTUAL_ENV', str(lane_venv))
        monkeypatch.setenv('PATH', os.pathsep.join([
            str(lane_venv / 'bin'), str(main_venv / 'bin'), str(tools), '/usr/bin', '/bin',
        ]))

        await audit_run.run_audit(tree.root, tree.config(), ObservationStore(tree.root / 'logs'))

        assert tree.env_of('alpha')['PATH'].split(os.pathsep) == [str(tools), '/usr/bin', '/bin']

    async def test_each_failures_pytest_section_is_quoted_into_the_report(self, tree, capsys, tmp_path):
        tree.module('alpha', output=_ALPHA_RED_WITH_SECTION, rc=1)

        _, report = await _audit(tree, capsys)

        lines = report.splitlines()
        header = lines.index(f'# failed {_ALPHA_ONE}:')
        assert lines[header + 1:header + 4] == [
            '#   | tests/test_a.py:3: in test_one', '#   |     assert helper()', '#   | E   AssertionError: one',
        ], report
        record = await _lane_record(tmp_path, report)
        assert [failure.node for failure in record.failures] == [_ALPHA_ONE]
        assert record.session_complete is True

    async def test_no_module_declaring_a_test_lint_or_type_command_is_a_failure_never_a_vacuous_green(
        self, tmp_path, capsys,
    ):
        config_path = tmp_path / 'dark-factory-orchestrator.yaml'
        config_path.write_text(yaml.safe_dump({'project_root': str(tmp_path)}))
        (tmp_path / 'commandless').mkdir()
        (tmp_path / 'commandless' / 'orchestrator.yaml').write_text(yaml.safe_dump({'verify_command_timeout_secs': 5}))

        rc = await audit_run.run_audit(tmp_path, load_config(config_path), ObservationStore(tmp_path / 'logs'))
        report = capsys.readouterr().out

        assert rc == 1
        assert not _has_summary(report.splitlines()), report
        assert any(line.startswith('# no module') for line in report.splitlines()), report
        record = await _lane_record(tmp_path, report)
        assert record.session_complete is False
        assert record.failures == ()

    async def test_the_tree_is_provisioned_before_the_first_module_runs(self, tree, capsys):
        rc = await audit_run.run_audit(tree.root, tree.provisioning_config(0), ObservationStore(tree.root / 'logs'))
        report = capsys.readouterr().out

        assert rc == 0
        assert tree.order() == ['provision', 'alpha', 'beta', 'tests/scripts']
        assert (tree.root / 'provisioned').exists()
        assert _has_summary(report.splitlines()), report

    async def test_a_failed_provision_runs_no_module_and_reports_no_test(self, tree, capsys, tmp_path):
        rc = await audit_run.run_audit(tree.root, tree.provisioning_config(1), ObservationStore(tree.root / 'logs'))
        report = capsys.readouterr().out

        assert rc != 0
        assert tree.order() == ['provision']
        lines = report.splitlines()
        assert parse_pytest_failures(report) == (), report
        assert not [line for line in lines if line.startswith(('FAILED', 'ERROR'))], report
        assert not _has_summary(lines), report
        assert any(line.startswith('#') and 'provision' in line and 'failed' in line for line in lines), report
        record = await _lane_record(tmp_path, report)
        assert record.session_complete is False
        assert record.failures == ()

    async def test_each_modules_raw_output_lands_in_its_named_log(self, tree, capsys):
        tree.module('alpha', output=_ALPHA_RED, rc=1)

        _, report = await _audit(tree, capsys)

        logs = tree.root / 'logs'
        alpha_log = _logged(report, 'alpha')
        assert alpha_log.parent.parent == logs
        assert alpha_log.read_text() == _ALPHA_RED
        assert _logged(report, 'tests/scripts').parent == alpha_log.parent

    async def test_a_second_run_never_overwrites_the_firsts_logs(self, tree, capsys):
        tree.module('alpha', output=_ALPHA_RED, rc=1)
        _, first = await _audit(tree, capsys)
        tree.module('alpha', output=_GREEN, rc=0)

        _, second = await _audit(tree, capsys)

        assert _logged(first, 'alpha').read_text() == _ALPHA_RED
        assert _logged(second, 'alpha').read_text() == _GREEN
        assert _logged(first, 'alpha').parent != _logged(second, 'alpha').parent

    async def test_all_green_exits_zero_with_a_summary_and_no_failures(self, tree, capsys):
        rc, report = await _audit(tree, capsys)

        assert rc == 0
        assert parse_pytest_failures(report) == ()
        assert _has_summary(report.splitlines()), report


@pytest.mark.asyncio
class TestAuditLegs:
    """The full run also runs every module's lint and type legs, after its test legs."""

    async def test_a_red_lint_leg_is_one_failure_named_by_its_leg_node(self, tree, capsys, tmp_path):
        tree.leg('alpha', _LINT, output=_RUFF_RED, rc=1)

        rc, report = await _audit(tree, capsys)

        assert rc == 1
        assert f'FAILED {_ALPHA_LINT} - lint_command exited 1: Found 1 error.' in report.splitlines(), report
        assert _summary(report) == (1, 0), report
        record = await _lane_record(tmp_path, report)
        assert [failure.node for failure in record.failures] == [_ALPHA_LINT], report
        assert record.session_complete is True

    async def test_every_leg_runs_after_the_test_legs_in_prefix_order(self, tree, capsys):
        tree.leg('beta', _LINT, output='All checks passed!\n', rc=0)
        tree.leg('alpha', _TYPE, output='0 errors\n', rc=0)
        tree.leg('alpha', _LINT, output=_RUFF_RED, rc=1)

        await _audit(tree, capsys)

        assert tree.order() == ['alpha', 'beta', 'tests/scripts', 'alpha/lint', 'alpha/type', 'beta/lint']

    async def test_green_legs_exit_zero_with_a_summary_and_no_failure(self, tree, capsys):
        tree.leg('alpha', _LINT, output='All checks passed!\n', rc=0)
        tree.leg('alpha', _TYPE, output='0 errors\n', rc=0)

        rc, report = await _audit(tree, capsys)

        assert rc == 0, report
        assert parse_pytest_failures(report) == (), report
        assert _summary(report) == (0, 0), report

    async def test_a_red_legs_output_is_quoted_and_none_of_it_can_be_lifted_as_a_node(self, tree, capsys):
        output = "FAILED tests/t.py::x - echoed\nworker crashed while running 'a.py::b'\nFound 1 error.\n"
        tree.leg('alpha', _LINT, output=output, rc=1)

        _, report = await _audit(tree, capsys)

        assert _quoted_under(report, f'# failed {_ALPHA_LINT}:') == [
            f'{_QUOTED}FAILED tests/t.py:x - echoed', f"{_QUOTED}worker crashed while running 'a.py:b'",
            f'{_QUOTED}Found 1 error.',
        ], report
        assert [failure.node_id for failure in parse_pytest_failures(report)] == [_ALPHA_LINT], report

    @pytest.mark.timing(reason='the module verify timeout expiring is the behaviour under test')
    async def test_a_timed_out_leg_names_no_failure_quotes_its_tail_and_withholds_the_summary(
        self, tree, capsys, tmp_path,
    ):
        tree.module('alpha', output=_GREEN, rc=0, verify_command_timeout_secs=5)
        lint = tree.leg('alpha', _LINT, output='All checks passed!\n', rc=0)
        (lint / 'progress').write_text('checking x.py\n')
        (lint / 'sleep').write_text('60')

        rc, report = await _audit(tree, capsys)

        assert (lint / 'progress.flushed').exists(), f'the fake session was starved of its 5s budget:\n{report}'
        assert rc == 1
        assert parse_pytest_failures(report) == (), report
        assert _quoted_under(report, _leg_no_verdict_header('alpha', _LINT)) == [
            f'{_QUOTED}checking x.py', _timed_out_cause(tree, 'alpha', _LINT),
        ], report
        assert not _has_summary(report.splitlines()), report
        assert (await _lane_record(tmp_path, report)).session_complete is False

    async def test_a_leg_whose_tool_never_ran_names_no_failure_and_withholds_the_summary(self, tree, capsys, tmp_path):
        tree.leg('alpha', _TYPE, output='error: Failed to spawn: `pyright`\n', rc=2)

        rc, report = await _audit(tree, capsys)

        assert rc == 1
        assert parse_pytest_failures(report) == (), report
        assert _quoted_under(report, _leg_no_verdict_header('alpha', _TYPE)) == [
            f'{_QUOTED}error: Failed to spawn: `pyright`',
        ], report
        assert not _has_summary(report.splitlines()), report
        assert (await _lane_record(tmp_path, report)).session_complete is False

    async def test_a_legs_child_env_is_the_merge_gates_plus_cache_off(self, tree, capsys, monkeypatch):
        monkeypatch.setenv('ORCH_CONFIG_PATH', '/nonexistent/fake.yaml')
        monkeypatch.setenv('ORCH_AUDIT_PROBE', 'leak')
        tree.leg('beta', _TYPE, output='0 errors\n', rc=0)
        tree.module('beta', output=_GREEN, rc=0, verify_env={'AUDIT_OVERRIDE': 'module'})

        await audit_run.run_audit(tree.root, tree.config(), ObservationStore(tree.root / 'logs'))

        env = tree.env_of('beta/type')
        assert env['DF_VERIFY_CACHE'] == 'off'
        assert env['DF_VERIFY_ROLE'] == 'merge'
        assert (env['AUDIT_SHARED'], env['AUDIT_OVERRIDE']) == ('top', 'module')
        assert not [name for name in env if name.startswith('ORCH_')]

    async def test_each_legs_raw_output_lands_in_its_own_named_log(self, tree, capsys):
        tree.leg('alpha', _LINT, output=_RUFF_RED, rc=1)
        tree.leg('tests/scripts', _TYPE, output='0 errors\n', rc=0)

        _, report = await _audit(tree, capsys)

        lint_log = _logged(report, 'alpha lint')
        assert lint_log.name == 'alpha.lint.log'
        assert lint_log.read_text() == _RUFF_RED
        assert _logged(report, 'tests/scripts type').name == 'tests--scripts.type.log'
        assert _logged(report, 'alpha').name == 'alpha.log'
        assert lint_log.parent == _logged(report, 'alpha').parent

    async def test_a_module_with_only_a_lint_command_has_its_lint_leg_audited(self, tree, capsys):
        tree.leg('lint_only', _LINT, output=_RUFF_RED, rc=1)

        rc, report = await _audit(tree, capsys)

        assert rc == 1
        assert tree.order() == ['alpha', 'beta', 'tests/scripts', 'lint_only/lint']
        assert [failure.node_id for failure in parse_pytest_failures(report)] == ['lint_only::__leg__.py::lint'], report


_ALPHA_REAL_ONE = 'alpha::tests/test_alpha.py::test_one'
_ALPHA_REAL_TWO = 'alpha::tests/test_alpha.py::test_two'
_ALPHA_REAL_THREE = 'alpha::tests/test_alpha.py::test_three'
_SCRIPTS_REAL = 'tests/scripts::tests/scripts/test_s.py::test_s'


@pytest.mark.asyncio
class TestNarrowedAudit:
    """``run_audit`` given nodes runs only those tests, each in its module's serial confirm form."""

    async def test_only_the_named_tests_of_the_named_modules_run(self, pytest_tree, capsys):
        rc, report = await pytest_tree.audit(capsys, _ALPHA_REAL_ONE, _ALPHA_REAL_TWO, _SCRIPTS_REAL)

        assert rc == 1, report
        assert pytest_tree.logged_modules() == ['alpha.log', 'tests--scripts.log'], report
        failed = [line for line in report.splitlines() if line.startswith('FAILED ')]
        assert [line.partition(' - ')[0] for line in failed] == [
            f'FAILED {_ALPHA_REAL_ONE}', f'FAILED {_SCRIPTS_REAL}',
        ], report
        assert 'test_three' not in report, report
        assert f'# failed {_ALPHA_REAL_ONE}:' in report.splitlines(), report
        assert _summary(report) == (2, 0), report

    async def test_a_named_test_that_passes_is_green_with_a_summary(self, pytest_tree, capsys):
        rc, report = await pytest_tree.audit(capsys, _ALPHA_REAL_TWO)

        assert rc == 0, report
        assert _summary(report) == (0, 0), report

    async def test_the_lane_records_exactly_the_requested_failing_nodes(self, pytest_tree, capsys, tmp_path):
        _, report = await pytest_tree.audit(capsys, _ALPHA_REAL_ONE, _ALPHA_REAL_TWO, _SCRIPTS_REAL)

        record = await _lane_record(tmp_path, report)

        assert [failure.node for failure in record.failures] == [_ALPHA_REAL_ONE, _SCRIPTS_REAL], report
        assert record.session_complete is True

    async def test_a_leg_node_runs_only_that_leg(self, tree, capsys):
        tree.leg('alpha', _LINT, output=_RUFF_RED, rc=1)
        tree.leg('alpha', _TYPE, output='0 errors\n', rc=0)

        rc = await audit_run.run_audit(tree.root, tree.config(), ObservationStore(tree.root / 'logs'), nodes=[_ALPHA_LINT])
        report = capsys.readouterr().out

        assert rc == 1, report
        assert tree.order() == ['alpha/lint'], report
        assert f'FAILED {_ALPHA_LINT} - lint_command exited 1: Found 1 error.' in report.splitlines(), report
        assert _summary(report) == (1, 0), report

    async def test_a_named_leg_that_passes_is_green_with_a_summary(self, tree, capsys):
        tree.leg('alpha', _LINT, output='All checks passed!\n', rc=0)

        rc = await audit_run.run_audit(tree.root, tree.config(), ObservationStore(tree.root / 'logs'), nodes=[_ALPHA_LINT])
        report = capsys.readouterr().out

        assert rc == 0, report
        assert _summary(report) == (0, 0), report

    async def test_a_test_node_and_a_leg_node_both_run(self, tree, capsys):
        (tree.root / 'alpha' / 'tests').mkdir()
        (tree.root / 'alpha' / 'tests' / 'test_a.py').touch()
        tree.leg('alpha', _LINT, output=_RUFF_RED, rc=1)

        await audit_run.run_audit(tree.root, tree.config(), ObservationStore(tree.root / 'logs'), nodes=[_ALPHA_ONE, _ALPHA_LINT])

        assert tree.order() == ['alpha', 'alpha/lint']

    @pytest.mark.parametrize(('node', 'reason'), [
        ('gamma::tests/x.py::t', 'no_such_module'),
        ('tests/x.py::t', 'not_an_audit_node'),
        ('alpha::tests/nope.py::t', 'no_such_file'),
        ('gamma::__leg__.py::lint', 'no_such_module'),
        (_ALPHA_TYPE, 'no_such_leg'),
    ])
    async def test_an_id_the_audit_cannot_run_is_named_and_withholds_the_summary(self, tree, capsys, node, reason):
        rc = await audit_run.run_audit(tree.root, tree.config(), ObservationStore(tree.root / 'logs'), nodes=[node])
        report = capsys.readouterr().out

        assert rc == 1, report
        assert _unrunnable_line(node, reason) in report.splitlines(), report
        assert not _has_summary(report.splitlines()), report
        assert not (tree.root / 'order.txt').exists(), report

    async def test_a_request_naming_no_runnable_id_never_provisions_the_tree(self, tree, capsys):
        rc = await audit_run.run_audit(
            tree.root, tree.provisioning_config(0), ObservationStore(tree.root / 'logs'), nodes=['gamma::tests/x.py::t'],
        )
        report = capsys.readouterr().out

        assert rc == 1, report
        assert not (tree.root / 'provisioned').exists(), report
        assert _unrunnable_line('gamma::tests/x.py::t', 'no_such_module') in report.splitlines(), report
        assert not _has_summary(report.splitlines()), report

    async def test_a_runnable_id_still_runs_beside_an_unrunnable_one_and_the_summary_is_withheld(self, tree, capsys):
        (tree.root / 'alpha' / 'tests').mkdir()
        (tree.root / 'alpha' / 'tests' / 'test_a.py').touch()

        rc = await audit_run.run_audit(
            tree.root, tree.config(), ObservationStore(tree.root / 'logs'), nodes=['gamma::tests/x.py::t', _ALPHA_ONE],
        )
        report = capsys.readouterr().out

        assert rc == 1, report
        assert tree.order() == ['alpha'], report
        assert _unrunnable_line('gamma::tests/x.py::t', 'no_such_module') in report.splitlines(), report
        assert not _has_summary(report.splitlines()), report


@pytest.mark.asyncio
class TestPassRecord:
    """A detect leaves its pass record, and every run its logs, in the main checkout's observation store."""

    async def test_a_detect_records_the_head_and_each_test_legs_cpu_and_end(self, lane_tree, capsys):
        lane_tree.module('alpha', output=_ALPHA_RED, rc=1)
        (lane_tree.module('beta', output=_GREEN, rc=0) / 'signal').touch()
        lane_tree.leg('alpha', _LINT, output=_RUFF_RED, rc=1)
        store = lane_tree.store()

        await audit_run.run_audit(lane_tree.root, lane_tree.config(), store)

        [record] = store.records()
        assert record.head == lane_tree.head()
        assert record.observed is Observed.NO
        assert record.writer is Writer.AUDIT
        assert [(module.module, module.ended, module.completed) for module in record.modules] == [
            ('alpha', EndedBy.EXIT, True), ('beta', EndedBy.SIGNAL, False), ('tests/scripts', EndedBy.EXIT, True),
        ], record
        assert all(module.cpu.user >= 0 and module.cpu.system >= 0 for module in record.modules), record
        alpha_cpu = record.modules[0].cpu
        assert alpha_cpu.user + alpha_cpu.system > 0, record

    async def test_every_log_the_report_names_is_in_the_store_and_none_in_the_tree(self, lane_tree, capsys):
        lane_tree.leg('alpha', _LINT, output=_RUFF_RED, rc=1)
        store = lane_tree.store()

        await audit_run.run_audit(lane_tree.root, lane_tree.config(), store)
        report = capsys.readouterr().out

        logged = _every_logged(report)
        assert len(logged) == 4, report
        assert all(path.is_relative_to(store.root) for path in logged), report
        assert not [path for path in logged if path.resolve().is_relative_to(lane_tree.root.resolve())], report

    async def test_a_narrowed_confirm_records_nothing_and_still_logs_in_the_store(self, lane_tree, capsys):
        lane_tree.module('alpha', output=_ALPHA_RED, rc=1)
        (lane_tree.root / 'alpha' / 'tests').mkdir()
        (lane_tree.root / 'alpha' / 'tests' / 'test_a.py').touch()
        store = lane_tree.store()

        await audit_run.run_audit(lane_tree.root, lane_tree.config(), store, nodes=[_ALPHA_ONE])
        report = capsys.readouterr().out

        assert store.records() == ()
        [logged] = _every_logged(report)
        assert logged.is_relative_to(store.root), report

    async def test_a_run_prunes_the_run_directories_past_retention(self, lane_tree, capsys):
        store = lane_tree.store()
        old, young = store.root / 'old', store.root / 'young'
        for directory in (old, young):
            directory.mkdir(parents=True)
        _aged(old, RETENTION + timedelta(days=1))
        _aged(young, RETENTION - timedelta(days=1))

        await audit_run.run_audit(lane_tree.root, lane_tree.config(), store)

        assert not old.exists()
        assert young.is_dir()

    async def test_a_detect_whose_provision_fails_records_nothing(self, lane_tree, capsys):
        store = lane_tree.store()

        rc = await audit_run.run_audit(lane_tree.root, lane_tree.provisioning_config(1), store)

        assert rc == 1, capsys.readouterr().out
        assert store.records() == ()

    async def test_an_unwritable_store_leaves_the_exit_status_and_the_report_alone(
        self, lane_tree, capsys, tmp_path, monkeypatch,
    ):
        system_temp = tmp_path / 'system-temp'
        system_temp.mkdir()
        monkeypatch.setattr(tempfile, 'tempdir', str(system_temp))
        lane_tree.module('alpha', output=_ALPHA_RED, rc=1)
        working = ObservationStore(tmp_path / 'store')
        blocked = tmp_path / 'blocked'
        blocked.write_text('a file where the store root should be\n')

        recorded, _ = await _audited(lane_tree, working, capsys)
        fallen_back, fallback_dir = await _audited(lane_tree, ObservationStore(blocked), capsys)

        assert recorded == fallen_back
        assert fallback_dir.parent == system_temp
        assert str(blocked) in (fallback_dir / 'store.log').read_text()
        assert len(working.records()) == 1
        assert list(fallback_dir.glob('*.json')) == []

    async def test_a_record_that_cannot_be_written_leaves_the_exit_status_and_the_report_alone(
        self, lane_tree, capsys,
    ):
        lane_tree.module('alpha', output=_ALPHA_RED, rc=1)
        store = lane_tree.store()

        recorded, _ = await _audited(lane_tree, store, capsys)
        (lane_tree.root / '.git').write_text('not a pointer\n')
        unrecorded, unrecorded_dir = await _audited(lane_tree, store, capsys)

        assert recorded == unrecorded
        assert unrecorded_dir.parent == store.root
        assert 'no pass record written' in (unrecorded_dir / 'store.log').read_text()
        assert len(store.records()) == 1


class TestQualifiedTestId:
    def test_a_module_relative_id_is_qualified_by_its_prefix(self, tmp_path):
        (tmp_path / 'alpha' / 'tests').mkdir(parents=True)
        (tmp_path / 'alpha' / 'tests' / 'test_a.py').touch()

        assert audit_run.qualified_test_id(tmp_path, 'alpha', 'tests/test_a.py::t[x]') == 'alpha/tests/test_a.py::t[x]'

    def test_a_tree_rooted_id_stays_verbatim(self, tmp_path):
        (tmp_path / 'scripts').mkdir()
        (tmp_path / 'tests' / 'scripts').mkdir(parents=True)
        (tmp_path / 'tests' / 'scripts' / 'test_s.py').touch()

        assert audit_run.qualified_test_id(tmp_path, 'scripts', 'tests/scripts/test_s.py::t') == (
            'tests/scripts/test_s.py::t'
        )

    def test_an_id_naming_no_file_is_none(self, tmp_path):
        (tmp_path / 'alpha').mkdir()

        assert audit_run.qualified_test_id(tmp_path, 'alpha', 'tests/missing.py::t') is None


class TestRenderReport:
    def test_red_modules_that_named_their_failures_completed(self):
        lines = audit_run.render_report([
            _run('alpha', 1, EndedBy.EXIT, _FAILED_ONE), _run('beta', 0, EndedBy.EXIT),
        ], 2.0)

        assert lines[-1] == '== 1 failed, 0 errors in 2.0s ==', lines

    @pytest.mark.parametrize('run', [
        _run('alpha', 1, EndedBy.EXIT),
        _run('alpha', 2, EndedBy.EXIT),
        _run('alpha', 2, EndedBy.EXIT, _FAILED_ONE),
        _run('alpha', -9, EndedBy.TIMEOUT),
        _run('alpha', 137, EndedBy.SIGNAL, _FAILED_ONE),
    ])
    def test_no_summary_unless_every_module_completed(self, run):
        lines = audit_run.render_report([run, _run('beta', 0, EndedBy.EXIT)], 2.0)

        assert not _has_summary(lines), lines

    def test_a_reason_carries_no_node_id_a_parser_could_lift(self):
        crash = PytestFailure('tests/test_a.py::t', FailureKind.FAILED, "crashed while running 'tests/t.py::x'")

        lines = audit_run.render_report([_run('alpha', 1, EndedBy.EXIT, crash)], 1.0)

        assert [f.node_id for f in parse_pytest_failures('\n'.join(lines))] == ['alpha::tests/test_a.py::t']

    def test_a_quoted_section_carries_no_node_id_a_parser_could_lift(self):
        section = (
            "E   RuntimeError: worker crashed while running 'tests/t.py::x'\n"
            'FAILED tests/t.py::y - echoed by the test\n'
            'ERROR tests/t.py\n'
        )
        run = _run('alpha', 1, EndedBy.EXIT, _FAILED_ONE)

        lines = audit_run.render_report([_with_section(run, section)], 1.0)

        assert [f.node_id for f in parse_pytest_failures('\n'.join(lines))] == [_ALPHA_ONE]
        assert "#   | E   RuntimeError: worker crashed while running 'tests/t.py:x'" in lines, lines

    @pytest.mark.asyncio
    async def test_a_quoted_summary_line_never_completes_the_session(self, tmp_path):
        run = _with_section(_run('alpha', -9, EndedBy.TIMEOUT, _FAILED_ONE), '== 1 failed in 1.0s ==\n')

        report = '\n'.join(audit_run.render_report([run], 1.0)) + '\n'

        assert (await _lane_record(tmp_path, report)).session_complete is False

    @pytest.mark.parametrize(('rc', 'failures'), [(0, ()), (1, (_FAILED_ONE,))])
    def test_a_completed_runs_tail_is_never_quoted(self, rc, failures):
        run = audit_run.ModuleRun(
            'alpha', rc, EndedBy.EXIT, failures, Path('/logs/alpha.log'), {}, ('== 3 passed in 1.0s ==',),
            cpu=CpuTimes(0.0, 0.0),
        )

        lines = audit_run.render_report([run], 1.0)

        assert run.completed
        assert not [line for line in lines if line.startswith(_QUOTED)], lines

    def test_a_no_verdict_run_with_no_tail_renders_no_tail_header(self):
        lines = audit_run.render_report([_run('alpha', 1, EndedBy.TIMEOUT)], 1.0)

        assert _no_verdict_header('alpha') not in lines, lines
        assert not [line for line in lines if line.startswith(_QUOTED)], lines

    def test_a_red_completed_leg_counts_in_the_summarys_failed_count(self):
        lines = audit_run.render_report(
            [_run('beta', 0, EndedBy.EXIT)], 2.0,
            leg_runs=[_leg_run('alpha', _LINT, 1, EndedBy.EXIT, 'Found 1 error.')],
        )

        assert f'FAILED {_ALPHA_LINT} - lint_command exited 1: Found 1 error.' in lines, lines
        assert lines[-1] == '== 1 failed, 0 errors in 2.0s ==', lines

    @pytest.mark.parametrize(('rc', 'ended'), [(-9, EndedBy.TIMEOUT), (137, EndedBy.SIGNAL)])
    def test_a_leg_ended_by_signal_or_timeout_withholds_the_summary(self, rc, ended):
        lines = audit_run.render_report(
            [_run('beta', 0, EndedBy.EXIT)], 2.0, leg_runs=[_leg_run('alpha', _TYPE, rc, ended)],
        )

        assert not _has_summary(lines), lines
        assert parse_pytest_failures('\n'.join(lines)) == (), lines

    @pytest.mark.parametrize('rc', [2, 3, 4, 126, 127])
    def test_a_leg_exit_other_than_violations_found_is_no_verdict(self, rc):
        run = _leg_run('alpha', _TYPE, rc, EndedBy.EXIT, 'pyright: configuration error')

        lines = audit_run.render_report([_run('beta', 0, EndedBy.EXIT)], 2.0, leg_runs=[run])

        assert not run.completed
        assert not run.red
        assert parse_pytest_failures('\n'.join(lines)) == (), lines
        assert _leg_no_verdict_header('alpha', _TYPE) in lines, lines
        assert not _has_summary(lines), lines

    def test_a_long_section_is_cut_and_points_at_the_log(self):
        section = ''.join(f'line {n}\n' for n in range(audit_run.SECTION_MAX_LINES + 5))

        lines = audit_run.render_report([_with_section(_run('alpha', 1, EndedBy.EXIT, _FAILED_ONE), section)], 1.0)

        quoted = [line for line in lines if line.startswith('#   | ')]
        assert len(quoted) == audit_run.SECTION_MAX_LINES + 1
        assert quoted[-1] == '#   | ... 5 more lines in /logs/alpha.log', quoted[-1]


class TestAuditRunCli:
    """On a lane tree, so the store's lookup of the main checkout never walks out of ``tmp_path``."""

    def _invoke(self, tree: _Tree, *nodes: str):
        return CliRunner().invoke(main, ['verify-cache', 'audit-run', '--config', str(tree.config_path), *nodes])

    def test_a_node_argument_narrows_the_run_to_its_module(self, lane_tree):
        lane_tree.module('alpha', output=_ALPHA_RED, rc=1)
        (lane_tree.root / 'alpha' / 'tests').mkdir()
        (lane_tree.root / 'alpha' / 'tests' / 'test_a.py').touch()

        result = self._invoke(lane_tree, _ALPHA_ONE)

        assert result.exit_code == 1, result.output
        assert lane_tree.order() == ['alpha'], result.output
        assert f'FAILED {_ALPHA_ONE} - AssertionError: one' in result.output.splitlines(), result.output

    def test_a_leg_node_argument_runs_only_that_leg(self, lane_tree):
        lane_tree.leg('alpha', _LINT, output=_RUFF_RED, rc=1)
        lane_tree.leg('alpha', _TYPE, output='0 errors\n', rc=0)

        result = self._invoke(lane_tree, _ALPHA_LINT)

        assert result.exit_code == 1, result.output
        assert lane_tree.order() == ['alpha/lint'], result.output
        assert f'FAILED {_ALPHA_LINT} - lint_command exited 1: Found 1 error.' in result.output.splitlines(), result.output

    def test_an_unknown_module_node_exits_one_and_names_it(self, lane_tree):
        result = self._invoke(lane_tree, 'gamma::tests/x.py::t')

        assert result.exit_code == 1, result.output
        assert _unrunnable_line('gamma::tests/x.py::t', 'no_such_module') in result.output.splitlines(), result.output

    def test_a_red_module_prints_qualified_failures_and_exits_one(self, lane_tree):
        lane_tree.module('alpha', output=_ALPHA_RED, rc=1)

        result = self._invoke(lane_tree)

        assert result.exit_code == 1, result.output
        assert f'FAILED {_ALPHA_ONE} - AssertionError: one' in result.output.splitlines(), result.output

    def test_all_green_logs_and_records_in_the_main_checkouts_store_never_in_the_tree(self, lane_tree):
        result = self._invoke(lane_tree)

        assert result.exit_code == 0, result.output
        assert 'FAILED' not in result.output, result.output
        [run_dir] = (lane_tree.checkout / 'data' / 'orchestrator' / 'verify-cache-observations').iterdir()
        assert sorted(path.name for path in run_dir.glob('*.log')) == ['alpha.log', 'beta.log', 'tests--scripts.log']
        assert [record.head for record in lane_tree.store().records()] == [lane_tree.head()]
        assert not (lane_tree.root / '.df-verify-cache-audit').exists()
        assert not (lane_tree.root / 'data').exists()

    def test_the_lane_commands_project_root_never_reaches_a_child(self, lane_tree, monkeypatch):
        monkeypatch.setenv('PROJECT_ROOT', str(lane_tree.root))
        lane_tree.module('beta', output=_GREEN, rc=0, verify_env={'PROJECT_ROOT': '/from/verify_env'})

        result = self._invoke(lane_tree)

        assert result.exit_code == 0, result.output
        assert 'PROJECT_ROOT' not in lane_tree.env_of('alpha')
        assert lane_tree.env_of('beta')['PROJECT_ROOT'] == '/from/verify_env'

    def test_the_lanes_no_verdict_handshake_never_reaches_a_child(self, lane_tree, monkeypatch):
        monkeypatch.setenv(NO_VERDICT_VARIABLE, NO_VERDICT_READ)

        result = self._invoke(lane_tree)

        assert result.exit_code == 0, result.output
        assert NO_VERDICT_VARIABLE not in lane_tree.env_of('alpha')


def _committed_config(monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    """The COMMITTED yaml through the real model, as test_warm_lane_bash_bucket_placement.py loads it."""
    assert DF_CONFIG_PATH.exists(), DF_CONFIG_PATH
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(DF_CONFIG_PATH))
    return OrchestratorConfig()


def _detect_naming_ids() -> RunRecord:
    at = datetime(2026, 11, 14, tzinfo=UTC)
    return RunRecord(
        command=audit_run.AUDIT_COMMAND, leg=Leg.GENERIC.value, head='c0ffee', phase=Phase.DETECT.value,
        started_at=at, ended_at=at, returncode=1, ended_by='exit', output_path='/dev/null', junit_path=None,
        failures=(), ids_available=True, outcomes=None, session_complete=True, probe=None,
    )


def _committed_audit_entries(config: OrchestratorConfig) -> list[LaneCommand]:
    return [entry for entry in config.git.offline_lane_commands if entry.name == audit_run.AUDIT_COMMAND]


class TestCommittedLaneEntry:
    def test_the_audit_entry_is_switched_off_by_leos_ruling(self, monkeypatch):
        entries = _committed_audit_entries(_committed_config(monkeypatch))

        assert len(entries) == 1, entries
        assert entries[0].enabled is False, (
            "the verify-cache-audit entry is switched off by Leo's ruling of 2026-12-10 (task 13559): "
            'the cache replays nothing yet, so the audit protects no replay'
        )

    def test_no_cache_mode_is_on_while_the_audit_entry_is_disabled_or_absent(self, monkeypatch):
        config = _committed_config(monkeypatch)
        audit_runs = any(entry.enabled for entry in _committed_audit_entries(config))
        modes = {name: value for name, value in config.verify_cache if isinstance(value, CacheMode)}

        assert modes, config.verify_cache

        if not audit_runs:
            assert CacheMode.ON not in modes.values(), (
                "Leo's ruling of 2026-12-10 (task 13559) switched the verify-cache-audit entry off: "
                f'nothing may replay while nothing audits it, yet the committed verify_cache modes are {modes}'
            )

    def test_the_lane_runs_the_audit_uncached_against_the_heads_own_config(self, monkeypatch):
        entries = _committed_audit_entries(_committed_config(monkeypatch))

        assert len(entries) == 1, entries
        entry = entries[0]
        assert entry.command.startswith('DF_VERIFY_CACHE=off '), entry.command
        assert 'PROJECT_ROOT="$PWD"' in entry.command, entry.command
        assert (
            'uv run --project orchestrator orchestrator verify-cache audit-run --config dark-factory-orchestrator.yaml'
            in entry.command
        ), entry.command
        assert entry.command.endswith('--config dark-factory-orchestrator.yaml'), (
            f'the narrowed confirm appends node ids after the command, so nothing may follow --config: {entry.command}'
        )
        assert (entry.cwd, entry.fix_task_priority, entry.outage_probe) == ('.', 'high', None)

    def test_the_lane_narrows_the_audits_confirm_to_the_failing_ids(self, monkeypatch):
        (entry,) = _committed_audit_entries(_committed_config(monkeypatch))

        assert entry.confirm_appends_ids is True
        assert confirm_mode(entry, _detect_naming_ids()) is ConfirmMode.NARROWED
        assert reproduce_line(entry, ['m::t.py::x']) == f'cd . && {entry.command} m::t.py::x'

    def test_the_committed_modules_narrow_to_tree_rooted_ids_in_the_serial_form(self, monkeypatch):
        monkeypatch.delenv('ORCH_PROJECT_ROOT', raising=False)
        monkeypatch.setenv('PROJECT_ROOT', str(REPO_ROOT))
        orchestrator_id = 'tests/test_config.py::TestLaneCommandConfirmAppendsIds'
        scripts_id = 'scripts/tests/test_offline_lane_soak_report.py'

        selection = audit_run.select_runs(
            REPO_ROOT, load_config(DF_CONFIG_PATH), [f'orchestrator::{orchestrator_id}', f'scripts::{scripts_id}'],
        )

        commands = {mc.prefix: mc.test_command for mc in selection.modules if mc.test_command}
        assert set(commands) == {'orchestrator', 'scripts'}, selection
        assert selection.unrunnable == (), selection
        assert commands['orchestrator'].endswith(f' orchestrator/{orchestrator_id}'), commands
        assert commands['scripts'].endswith(f' {scripts_id}'), commands
        assert selection.rerooted == frozenset({'orchestrator'}), selection
        for prefix, command in commands.items():
            assert re.search(r'(^| )(-n 0|-p no:xdist)( |$)', command), (prefix, command)
        assert '--directory' not in commands['orchestrator'], commands
        assert f'--timeout {CONFIRM_TEST_TIMEOUT_SECS}' in commands['orchestrator'], commands

    def test_the_committed_modules_rerun_a_named_leg_verbatim(self, monkeypatch):
        monkeypatch.delenv('ORCH_PROJECT_ROOT', raising=False)
        monkeypatch.setenv('PROJECT_ROOT', str(REPO_ROOT))
        config = load_config(DF_CONFIG_PATH)

        selection = audit_run.select_runs(
            REPO_ROOT, config, ['orchestrator::__leg__.py::type', 'scripts::__leg__.py::lint'],
        )

        assert (selection.unrunnable, selection.modules) == ((), ()), selection
        commands = {
            (leg.mc.prefix, leg.leg): getattr(leg.mc, verify_evidence.COMMAND_FIELD_BY_LEG[leg.leg])
            for leg in selection.legs
        }
        committed = config.module_configs_or_empty
        assert commands == {
            ('orchestrator', _TYPE): committed['orchestrator'].type_check_command,
            ('scripts', _LINT): committed['scripts'].lint_command,
        }, selection
