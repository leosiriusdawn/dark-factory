"""Off-gate cost classes (large, host) never run in a gate, and always run on exactly one lane entry.

The warm_lane_bash placement guard (test_warm_lane_bash_bucket_placement.py),
generalised by class. Every expression is resolved the way verify resolves it
(pytest_markers over the governing config), and every command is parsed by the
production parser (verify_cmd.parse_config_command), never matched by name.
The classes themselves are defined in df_pytest_cost_class.py.
"""
from __future__ import annotations

import ast
import os
import shlex
import subprocess
from dataclasses import dataclass
from pathlib import Path

import df_pytest_cost_class
import pytest
from _group_led_probes import ProbeCommand, group_led_probes
from _orch_helpers import env_resolving_running_interpreter
from shared.lane_probe import LANE_ROLE_VARIABLE, OFFLINE_LANE_ROLE
from shared.pytest_mark_grammar import marker_name

from orchestrator.config import LaneCommand, OrchestratorConfig, discover_module_configs
from orchestrator.pytest_markers import (
    OFF_GATE_COST_CLASS_MARKER_NAMES,
    applies_any_marker_anywhere,
    expression_definitely_deselects,
    expression_definitely_selects,
    module_level_marker_names,
    resolve_marker_expression,
)
from orchestrator.verify_cache.modes import VERIFY_ROLES
from orchestrator.verify_cmd import ToolKind, VerifyCmd, parse_config_command
from orchestrator.verify_plan import pytest_config_path_for_command

REPO_ROOT = Path(__file__).resolve().parents[2]
DF_CONFIG_PATH = REPO_ROOT / 'dark-factory-orchestrator.yaml'
pytestmark = pytest.mark.medium

_DEFAULT_TARGETS = ('tests/',)

#: Tests a ruling placed off the gate inside a file that otherwise stays on it (task 12976: they drive real offline-lane passes, each running nested pytest sessions).
_RULED_OFF_GATE_TESTS = {
    'orchestrator/tests/test_verify_cache_integration_gate.py': (
        'test_row_12_audit_leak_evicts_and_files_fix_task',
        'test_row_13_streak_disables_and_files_l2',
        'test_row_14_non_attributable_audit_red',
    ),
}


def _read(relpath: str) -> str | None:
    path = REPO_ROOT / relpath
    return path.read_text(encoding='utf-8') if path.is_file() else None


def _load_committed_config(monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(DF_CONFIG_PATH))
    return OrchestratorConfig()


@dataclass(frozen=True)
class _Run:
    """Where a pytest command runs and what it collects."""

    directory: str
    targets: tuple[str, ...]

    @classmethod
    def of(cls, cmd: VerifyCmd, cwd: str = '.') -> _Run:
        return cls(cmd.cwd_rel or cwd, cmd.targets)


def _pytest_modules() -> dict[str, tuple[str, VerifyCmd]]:
    modules = {}
    for prefix, module in discover_module_configs(REPO_ROOT).items():
        cmd = parse_config_command(module.test_command or '')
        if cmd.tool is ToolKind.PYTEST and cmd.raw is None:
            modules[prefix] = (module.test_command or '', cmd)
    return modules


def _gate_expression(test_command: str, cmd: VerifyCmd) -> str | None:
    config_path = pytest_config_path_for_command(cmd, _read)
    return resolve_marker_expression(_read(config_path) if config_path else None, test_command)


def _selects_every_off_gate_class(expr: str | None) -> bool:
    return all(expression_definitely_selects(expr or '', frozenset({name})) for name in OFF_GATE_COST_CLASS_MARKER_NAMES)


def _deselects_every_off_gate_class(expr: str | None) -> bool:
    return all(expression_definitely_deselects(expr or '', frozenset({name})) for name in OFF_GATE_COST_CLASS_MARKER_NAMES)


def _cost_class_lane_entries(config: OrchestratorConfig) -> list[tuple[LaneCommand, _Run]]:
    entries = []
    for entry in config.git.offline_lane_commands:
        cmd = parse_config_command(entry.command)
        if entry.enabled and _selects_every_off_gate_class(resolve_marker_expression(None, entry.command)):
            entries.append((entry, _Run.of(cmd, entry.cwd or '.')))
    return entries


def test_the_module_discovery_is_not_vacuous() -> None:
    assert {'orchestrator', 'shared', 'tests/scripts', 'tests/repo_guards'} <= set(_pytest_modules())


@pytest.mark.parametrize('prefix', sorted(_pytest_modules()))
def test_every_gate_deselects_every_off_gate_class(prefix: str) -> None:
    test_command, cmd = _pytest_modules()[prefix]
    expression = _gate_expression(test_command, cmd)
    assert _deselects_every_off_gate_class(expression), (
        f'{prefix}: the gate marker expression {expression!r} does not definitely deselect '
        f'{sorted(OFF_GATE_COST_CLASS_MARKER_NAMES)}; append `not large and not host` to the -m '
        'in its governing pyproject addopts'
    )


def test_every_merge_gate_history_clause_deselects_every_off_gate_class(monkeypatch: pytest.MonkeyPatch) -> None:
    command = _load_committed_config(monkeypatch).merge_gate_history_test_command
    assert command, 'merge_gate_history_test_command is not set'
    tokens = shlex.split(command)
    clauses = [shlex.join(clause) for clause in _split_on(tokens, '&&') if 'pytest' in clause]
    assert clauses, f'no pytest clause in {command!r}'
    offenders = [c for c in clauses if not _deselects_every_off_gate_class(resolve_marker_expression(None, c))]
    assert offenders == [], f'these merge_gate_history_test_command clauses run large/host tests: {offenders}'


def _split_on(tokens: list[str], operator: str) -> list[list[str]]:
    clauses: list[list[str]] = [[]]
    for token in tokens:
        if token == operator:
            clauses.append([])
        else:
            clauses[-1].append(token)
    return clauses


def _tracked_python_files(run: _Run) -> list[str]:
    targets = [str(Path(run.directory) / target) for target in run.targets or _DEFAULT_TARGETS]
    listed = subprocess.run(
        ['git', 'ls-files', '--', *(f'{target.rstrip("/")}/*.py' for target in targets)],
        cwd=REPO_ROOT, capture_output=True, text=True, check=True,
    ).stdout
    return listed.split()


def _off_gate_marked_files() -> set[str]:
    """Every tracked test file a module run collects that applies a large or host mark."""
    return {
        relpath
        for _, cmd in _pytest_modules().values()
        for relpath in _tracked_python_files(_Run.of(cmd))
        if applies_any_marker_anywhere(_read(relpath), OFF_GATE_COST_CLASS_MARKER_NAMES)
    }


def _covers(lane: _Run, relpath: str) -> bool:
    return any(
        Path(relpath).is_relative_to(Path(lane.directory) / target)
        for target in lane.targets or _DEFAULT_TARGETS
    )


def test_off_gate_marks_run_on_exactly_one_lane_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    entries = _cost_class_lane_entries(_load_committed_config(monkeypatch))
    marked = _off_gate_marked_files()
    problems = []
    for relpath in sorted(marked):
        carriers = [entry.name for entry, lane in entries if _covers(lane, relpath)]
        if not carriers:
            problems.append(
                f'{relpath} applies a large/host mark but runs nowhere: add a '
                "git.offline_lane_commands entry with -m 'large or host' covering it"
            )
        elif len(carriers) > 1:
            problems.append(f'{relpath} runs twice, on lane entries {carriers}: keep one')
    for entry, lane in entries:
        if not any(_covers(lane, relpath) for relpath in marked):
            problems.append(
                f'lane entry {entry.name!r} selects large/host tests but no file it collects applies '
                'either mark: remove the entry or mark the tests'
            )
    assert problems == [], '\n'.join(problems)


def _top_level_test_marks(source: str) -> dict[str, frozenset[str]]:
    """Each top-level test function's static marker names: the module ``pytestmark`` plus its own decorators."""
    module_marks = module_level_marker_names(source)
    return {
        node.name: module_marks | {name for name in map(marker_name, node.decorator_list) if name}
        for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name.startswith('test')
    }


@pytest.mark.parametrize(
    ('relpath', 'name'),
    [(relpath, name) for relpath, names in _RULED_OFF_GATE_TESTS.items() for name in names],
)
def test_a_ruled_large_test_leaves_every_gate_for_one_lane_entry(
    relpath: str, name: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    item = f'{relpath}::{name}'
    tests = _top_level_test_marks(_read(relpath) or '')
    assert name in tests, f'{item} is not a top-level test; update _RULED_OFF_GATE_TESTS'
    marks = tests[name]
    assert 'large' in marks, f'{item} carries {sorted(marks)}, not large'
    gates = {
        prefix: _gate_expression(test_command, cmd) or ''
        for prefix, (test_command, cmd) in _pytest_modules().items()
        if _covers(_Run.of(cmd), relpath)
    }
    assert gates, f'{item} is collected by no module'
    running = {prefix: expr for prefix, expr in gates.items() if not expression_definitely_deselects(expr, marks)}
    assert running == {}, f'{item} carries {sorted(marks)}, which these gate expressions do not definitely deselect: {running}'
    carriers = [
        entry.name
        for entry, lane in _cost_class_lane_entries(_load_committed_config(monkeypatch))
        if _covers(lane, relpath)
        and expression_definitely_selects(resolve_marker_expression(None, entry.command) or '', marks)
    ]
    assert len(carriers) == 1, f'{item} runs on lane entries {carriers}, not exactly one'


@pytest.mark.large
def test_every_cost_class_lane_entry_collects_something(monkeypatch: pytest.MonkeyPatch) -> None:
    """The entries collect concurrently, so the test costs the slowest one rather than their sum."""
    env = env_resolving_running_interpreter({k: v for k, v in os.environ.items() if k != 'PYTEST_ADDOPTS'})
    commands = {
        entry.name: ProbeCommand((*shlex.split(entry.command), '--collect-only', '-q'), REPO_ROOT / lane.directory)
        for entry, lane in _cost_class_lane_entries(_load_committed_config(monkeypatch))
    }
    failures: list[str] = []
    with group_led_probes(commands, env=env) as probes:
        for name, probe in probes.items():
            stdout, stderr = probe.communicate()
            if probe.returncode != 0:
                failures.append(f'{name}: exit {probe.returncode}\n{stdout}\n{stderr}')
            elif '::' not in stdout:
                failures.append(f'{name} collected nothing:\n{stdout}')
    assert failures == [], '\n\n'.join(failures)


def test_every_offline_lane_entry_a_gate_refusal_names_runs_its_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    cited = df_pytest_cost_class.BUCKET_LANE_ENTRIES
    assert cited, 'no off-gate bucket names an offline-lane entry'
    entries = {entry.name: entry for entry in _load_committed_config(monkeypatch).git.offline_lane_commands}
    problems = []
    for bucket, ref in sorted(cited.items()):
        entry = entries.get(ref.name)
        if entry is None or not entry.enabled:
            problems.append(f'{bucket}: the gate refusal names {ref.name!r}, which is no enabled git.offline_lane_commands entry')
            continue
        directory = _Run.of(parse_config_command(entry.command), entry.cwd or '.').directory
        if directory != ref.cwd:
            problems.append(f'{bucket}: the gate refusal says {ref.name!r} runs in {ref.cwd}, but it runs in {directory}')
        if not expression_definitely_selects(resolve_marker_expression(None, entry.command) or '', frozenset({bucket})):
            problems.append(f'{bucket}: the gate refusal names {ref.name!r}, whose command {entry.command!r} does not select -m {bucket}')
    assert problems == [], '\n'.join(problems)


def test_the_plugin_mirrors_the_verify_role_vocabulary() -> None:
    assert df_pytest_cost_class.VERIFY_ROLE_ENV == LANE_ROLE_VARIABLE
    assert {'task', 'merge'} == df_pytest_cost_class.GATE_ROLES
    assert set(VERIFY_ROLES) >= df_pytest_cost_class.GATE_ROLES
    assert OFFLINE_LANE_ROLE not in df_pytest_cost_class.GATE_ROLES
