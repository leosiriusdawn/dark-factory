"""Run the merge role's per-module test, lint and type legs on one tree, uncached, and report each failure under its module.

A red lint or type leg names no test, so it is reported as one leg node (verify_cache/audit_nodes.py).
Given node ids, the run is the lane's narrowed confirm: only those tests run, each module in
the merge gate's isolated-rerun form, and each named leg reruns whole.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import time
from collections.abc import Collection, Iterable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import NamedTuple

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.offline_lane_confirm import CONFIRM_TEST_TIMEOUT_SECS
from orchestrator.offline_lane_records import EndedBy, classify_exit
from orchestrator.verify import (
    FailureKind,
    PytestFailure,
    _node_id_test_config,
    _provision_main_tip_worktree,
    _resolve_verify_env,
    _run_cmd,
    failure_sections,
    parse_pytest_failures,
)
from orchestrator.verify_cache.audit_nodes import (
    LEG_NODE_LEGS,
    NODE_SEPARATOR,
    LegNode,
    PytestNode,
    parse_node,
)
from orchestrator.verify_cache.modes import VERIFY_CACHE_ENV, CacheMode
from orchestrator.verify_cache.observation_store import (
    CpuTimes,
    ModulePass,
    ObservationStore,
    Observed,
    StoreMissing,
    open_run_directory,
)
from orchestrator.verify_evidence import COMMAND_FIELD_BY_LEG, Leg

AUDIT_COMMAND = 'verify-cache-audit'

# pytest.ExitCode.OK and pytest.ExitCode.TESTS_FAILED; named here so pytest is not imported.
PYTEST_OK = 0
PYTEST_TESTS_FAILED = 1

#: The exit ruff, pyright and the repo's lint helper scripts share for "checked, and found violations".
#: Their other non-zero exits, and uv's failed spawn, mean the tool never checked anything.
LEG_CLEAN = 0
LEG_VIOLATIONS_FOUND = 1

#: How much of one failure's pytest section the report quotes; the rest stays in the module's log.
SECTION_MAX_LINES = 60

#: How much of the end of a no-verdict module's output the report quotes; the rest stays in its log.
TAIL_MAX_LINES = 40

#: How much of one tail line the report quotes, so one long line cannot flood the lane's record.
TAIL_LINE_MAX_CHARS = 500

_QUOTE = '#   | '

# The verify-cache-audit lane command sets these only so the runner's config load resolves
# dark-factory-orchestrator.yaml's project_root to the lane tree; the gate's children never carry them.
RUNNER_ONLY_ENV = ('PROJECT_ROOT',)


@dataclass(frozen=True)
class ModuleRun:
    module: str
    returncode: int
    ended: EndedBy
    failures: tuple[PytestFailure, ...]
    log_path: Path
    sections: Mapping[PytestFailure, str] = field(default_factory=dict)
    output_tail: tuple[str, ...] = ()
    cpu: CpuTimes = field(kw_only=True)

    @property
    def completed(self) -> bool:
        """Whether the module's pytest session reached a verdict: all passed, or named what failed."""
        if self.ended is not EndedBy.EXIT:
            return False
        return self.returncode == PYTEST_OK or (self.returncode == PYTEST_TESTS_FAILED and bool(self.failures))


@dataclass(frozen=True)
class LegRun:
    """One module's lint or type leg run.

    Only a clean exit or LEG_VIOLATIONS_FOUND is a verdict. A tool that never checked anything
    accuses no cache entry, as a test module's collection error does not, though the merge gate
    reads every non-zero exit as red.
    """

    module: str
    leg: Leg
    returncode: int
    ended: EndedBy
    log_path: Path
    output_tail: tuple[str, ...] = ()

    @property
    def completed(self) -> bool:
        return self.ended is EndedBy.EXIT and self.returncode in (LEG_CLEAN, LEG_VIOLATIONS_FOUND)

    @property
    def red(self) -> bool:
        return self.completed and self.returncode == LEG_VIOLATIONS_FOUND

    @property
    def node(self) -> LegNode:
        return LegNode(self.module, self.leg)


def _by_prefix(config: OrchestratorConfig) -> list[ModuleConfig]:
    return sorted(config.module_configs_or_empty.values(), key=lambda mc: mc.prefix)


def audit_modules(config: OrchestratorConfig) -> tuple[ModuleConfig, ...]:
    """The modules whose test leg the full-breadth merge role runs, in prefix order.

    The record lane (verify_cache/record_run.py) shares it, so it means the test leg only;
    ``audit_legs`` lists the lint and type legs.
    """
    return tuple(mc for mc in _by_prefix(config) if mc.test_command)


def _leg_command(mc: ModuleConfig, leg: Leg) -> str | None:
    command: str | None = getattr(mc, COMMAND_FIELD_BY_LEG[leg])
    return command


class AuditLeg(NamedTuple):
    mc: ModuleConfig
    leg: Leg

    @property
    def node(self) -> LegNode:
        return LegNode(self.mc.prefix, self.leg)


def audit_legs(config: OrchestratorConfig) -> tuple[AuditLeg, ...]:
    """Every lint and type leg the full-breadth merge role runs, in prefix order, lint before type."""
    return tuple(AuditLeg(mc, leg) for mc in _by_prefix(config) for leg in LEG_NODE_LEGS if _leg_command(mc, leg))


class UnrunnableReason(StrEnum):
    NOT_AN_AUDIT_NODE = 'not_an_audit_node'
    NO_SUCH_MODULE = 'no_such_module'
    NO_SUCH_FILE = 'no_such_file'
    NO_SUCH_LEG = 'no_such_leg'


@dataclass(frozen=True)
class Unrunnable:
    node: str
    reason: UnrunnableReason


@dataclass(frozen=True)
class AuditSelection:
    """The modules and legs one audit run runs, and the requested ids it cannot run.

    A narrowed module runs from the tree root, and pytest prints its summary ids relative to
    where it was started, so a module whose ids had to be qualified with its prefix prints them
    under it; ``rerooted`` names those modules.
    """

    modules: tuple[ModuleConfig, ...]
    unrunnable: tuple[Unrunnable, ...] = ()
    rerooted: frozenset[str] = frozenset()
    legs: tuple[AuditLeg, ...] = ()


def qualified_test_id(tree: Path, prefix: str, test: str) -> str | None:
    """*test*, a pytest id printed by module *prefix*, relative to *tree*; None when it names no file there.

    A module rooted at its own directory prints ids relative to it, and one rooted at the tree
    prints them relative to the tree, as ``scripts`` does for ``tests/scripts/...``.
    """
    for nodeid in PytestNode(prefix, test).repo_nodeids:
        if (tree / nodeid.split(NODE_SEPARATOR, 1)[0]).exists():
            return nodeid
    return None


class _Located(NamedTuple):
    node: PytestNode
    qualified: str

    @property
    def rerooted(self) -> bool:
        return self.qualified != self.node.test


def _located(
    tree: Path, declared: Mapping[str, ModuleConfig], prefixes: Collection[str], node: str,
) -> _Located | LegNode | Unrunnable:
    """*node* with its tree-relative test id, or the leg it names, or why the audit cannot run it."""
    audit_node = parse_node(node)
    if audit_node is None:
        return Unrunnable(node, UnrunnableReason.NOT_AN_AUDIT_NODE)
    if isinstance(audit_node, LegNode):
        return _declared_leg(declared, audit_node, node)
    if audit_node.module not in prefixes:
        return Unrunnable(node, UnrunnableReason.NO_SUCH_MODULE)
    qualified = qualified_test_id(tree, audit_node.module, audit_node.test)
    if qualified is None:
        return Unrunnable(node, UnrunnableReason.NO_SUCH_FILE)
    return _Located(audit_node, qualified)


def _declared_leg(declared: Mapping[str, ModuleConfig], node: LegNode, text: str) -> LegNode | Unrunnable:
    """*node* when its module declares a command for its leg; otherwise why the audit cannot run *text*."""
    mc = declared.get(node.module)
    if mc is None:
        return Unrunnable(text, UnrunnableReason.NO_SUCH_MODULE)
    if not _leg_command(mc, node.leg):
        return Unrunnable(text, UnrunnableReason.NO_SUCH_LEG)
    return node


def select_runs(tree: Path, config: OrchestratorConfig, nodes: Sequence[str]) -> AuditSelection:
    """Every audit module and leg when *nodes* is empty; otherwise each module *nodes* name, narrowed
    to its named tests, and each leg *nodes* name.

    A narrowed module runs in the merge gate's isolated-rerun form (verify.py::_node_id_test_config):
    scoped to its tests, serial, with the lane confirm's per-test timeout. A leg has no per-test
    narrowing, so a named leg reruns whole, its command verbatim.
    """
    modules = audit_modules(config)
    if not nodes:
        return AuditSelection(modules, legs=audit_legs(config))
    prefixes = {mc.prefix for mc in modules}
    tests: dict[str, list[_Located]] = {}
    named_legs: set[LegNode] = set()
    unrunnable: list[Unrunnable] = []
    for node in dict.fromkeys(nodes):
        located = _located(tree, config.module_configs_or_empty, prefixes, node)
        if isinstance(located, Unrunnable):
            unrunnable.append(located)
        elif isinstance(located, LegNode):
            named_legs.add(located)
        else:
            tests.setdefault(located.node.module, []).append(located)
    narrowed = tuple(
        _node_id_test_config(
            mc, [test.qualified for test in tests[mc.prefix]], tree=tree, timeout_secs=CONFIRM_TEST_TIMEOUT_SECS,
        )
        for mc in modules
        if mc.prefix in tests
    )
    rerooted = frozenset(prefix for prefix, located in tests.items() if any(test.rerooted for test in located))
    legs = tuple(leg for leg in audit_legs(config) if leg.node in named_legs)
    return AuditSelection(narrowed, tuple(unrunnable), rerooted, legs)


def _module_relative(run: ModuleRun, selection: AuditSelection) -> ModuleRun:
    """*run* with each failure named as its module names it in the full audit."""
    if run.module not in selection.rerooted:
        return run
    rebased = {
        failure: replace(failure, node_id=failure.node_id.removeprefix(f'{run.module}/')) for failure in run.failures
    }
    sections = {rebased[failure]: body for failure, body in run.sections.items()}
    return replace(run, failures=tuple(rebased.values()), sections=sections)


def drop_runner_only_env(environ: MutableMapping[str, str]) -> None:
    """Remove from the runner's own *environ* what only its config load needed, before any child inherits it."""
    for name in RUNNER_ONLY_ENV:
        environ.pop(name, None)


def gate_path(path: str) -> str:
    """*path* without any Python environment's ``bin``, as the merge gate's children get it.

    The gate strips the orchestrator's own venv; the runner is itself started under the lane
    tree's venv inside the orchestrator's environment, so it strips every one it inherited.
    """
    return os.pathsep.join(entry for entry in path.split(os.pathsep) if entry and not _is_venv_bin(entry))


def _is_venv_bin(entry: str) -> bool:
    return (Path(entry).parent / 'pyvenv.cfg').is_file()


def module_env_overlay(config: OrchestratorConfig, mc: ModuleConfig) -> dict[str, str]:
    """What *mc*'s child gets on top of verify.py::_target_subprocess_env: the gate's PATH, its verify env, and the cache off."""
    path = {'PATH': gate_path(os.environ['PATH'])} if 'PATH' in os.environ else {}
    return {**path, **_resolve_verify_env(config, mc, role='merge'), VERIFY_CACHE_ENV: CacheMode.OFF.value}


def module_timeout(config: OrchestratorConfig, mc: ModuleConfig) -> float:
    if mc.verify_command_timeout_secs is not None:
        return mc.verify_command_timeout_secs
    return config.verify_command_timeout_secs


async def run_module(tree: Path, mc: ModuleConfig, env: dict[str, str], timeout: float, log_dir: Path) -> ModuleRun:
    """Run *mc*'s test command in *tree* as the merge gate runs a leg (verify.py::_run_cmd), its output in its own log."""
    if not mc.test_command:
        raise ValueError(f'module {mc.prefix!r} declares no test_command')
    log_path = log_dir / f'{_slug(mc.prefix)}.log'
    before = CpuTimes.of_reaped_children()
    returncode, message, timed_out = await _run_cmd(mc.test_command, tree, timeout, env=env, log_path=log_path)
    cpu = CpuTimes.of_reaped_children().since(before)
    log = await asyncio.to_thread(_parse_log, log_path)
    ended = _leg_end(returncode, timed_out)
    return ModuleRun(
        mc.prefix, returncode, ended, log.failures, log_path, log.sections, _output_tail(log.text, message), cpu=cpu,
    )


async def run_leg(tree: Path, mc: ModuleConfig, leg: Leg, env: dict[str, str], timeout: float, log_dir: Path) -> LegRun:
    """Run *mc*'s *leg* command in *tree* as the merge gate runs a leg (verify.py::_run_cmd), its output in its own log."""
    command = _leg_command(mc, leg)
    if not command:
        raise ValueError(f'module {mc.prefix!r} declares no {COMMAND_FIELD_BY_LEG[leg]}')
    log_path = log_dir / f'{_slug(mc.prefix)}.{leg}.log'
    returncode, message, timed_out = await _run_cmd(command, tree, timeout, env=env, log_path=log_path)
    text = await asyncio.to_thread(_log_text, log_path)
    return LegRun(mc.prefix, leg, returncode, _leg_end(returncode, timed_out), log_path, _output_tail(text, message))


def _slug(prefix: str) -> str:
    """*prefix* as one log file name stem."""
    return prefix.replace('/', '--')


def _leg_end(returncode: int, timed_out: bool) -> EndedBy:
    return EndedBy.TIMEOUT if timed_out else classify_exit(returncode)


class _ParsedLog(NamedTuple):
    text: str
    failures: tuple[PytestFailure, ...]
    sections: dict[PytestFailure, str]


def _log_text(log_path: Path) -> str:
    """*log_path*'s text; a log never written holds nothing."""
    return log_path.read_bytes().decode(errors='replace') if log_path.exists() else ''


def _parse_log(log_path: Path) -> _ParsedLog:
    """*log_path*'s text, the failures it names and their sections."""
    text = _log_text(log_path)
    failures = parse_pytest_failures(text)
    return _ParsedLog(text, failures, failure_sections(text, failures))


def _output_tail(output: str, message: str) -> tuple[str, ...]:
    """The last TAIL_MAX_LINES lines of *output*, ending with *message* whenever it is not *output* itself.

    *message* is verify.py::_run_cmd's second slot: the output on a clean exit, otherwise the
    cause of the run's end (its timeout and budget, or the exception that cut it short), which
    no log line records.
    """
    cause = message.rstrip('\n').splitlines() if message != output else []
    lines = [*output.rstrip('\n').splitlines(), *cause][-TAIL_MAX_LINES:]
    return tuple(_clipped(line) for line in lines)


def _clipped(line: str) -> str:
    hidden = len(line) - TAIL_LINE_MAX_CHARS
    return f'{line[:TAIL_LINE_MAX_CHARS]}... {hidden} more chars' if hidden > 0 else line


def render_report(
    runs: Sequence[ModuleRun], elapsed: float, unrunnable: Sequence[Unrunnable] = (), leg_runs: Sequence[LegRun] = (),
) -> list[str]:
    """The report's lines: each failure module-qualified, then each red leg as its leg node, their quoted
    sections and output, the quoted end of each no-verdict module's and leg's output, each requested id
    that could not run, each module's and leg's end, then a pytest-shaped summary.

    The summary line is the lane's proof of a complete session, so it is printed only when every module
    and leg completed and every requested id ran: the lane never reads an id that did not run as cleared.
    """
    red_legs = [run for run in leg_runs if run.red]
    lines = [describe_failure(run.module, failure) for run in runs for failure in run.failures]
    lines += [_leg_failure_line(run) for run in red_legs]
    lines += [line for run in runs for failure in run.failures for line in _section_lines(run, failure)]
    lines += [line for run in red_legs for line in _leg_output_lines(run, f'# failed {run.node}:')]
    lines += [line for run in runs for line in tail_lines(run)]
    lines += [
        line for run in leg_runs if not run.completed
        for line in _leg_output_lines(run, f'# {run.module} {run.leg} leg reached no verdict; its output ended:')
    ]
    lines += [f'# {describe_unrunnable(item)}' for item in unrunnable]
    lines += [f'# {run.module}: rc={run.returncode} ended={run.ended} log={run.log_path}' for run in runs]
    lines += [f'# {run.module} {run.leg}: rc={run.returncode} ended={run.ended} log={run.log_path}' for run in leg_runs]
    if (runs or leg_runs) and not unrunnable and all(run.completed for run in [*runs, *leg_runs]):
        kinds = [failure.kind for run in runs for failure in run.failures]
        failed, errors = kinds.count(FailureKind.FAILED) + len(red_legs), kinds.count(FailureKind.ERROR)
        lines.append(f'== {failed} failed, {errors} errors in {elapsed:.1f}s ==')
    return lines


def describe_failure(module: str, failure: PytestFailure) -> str:
    """*failure* as the audit report names it: its kind, its node qualified by *module*, and its reason on one line."""
    line = f'{failure.kind.upper()} {PytestNode(module, failure.node_id)}'
    reason = _inert(failure.first_line)
    return f'{line} - {reason}' if reason else line


def describe_unrunnable(item: Unrunnable) -> str:
    """*item* as the audit report names it: the requested id, unlinked, and why it cannot run."""
    return f'{_inert(item.node)}: unrunnable ({item.reason})'


def _leg_failure_line(run: LegRun) -> str:
    last = next((line for line in reversed(run.output_tail) if line.strip()), '')
    reason = f'{COMMAND_FIELD_BY_LEG[run.leg]} exited {run.returncode}' + (f': {last}' if last else '')
    return f'{FailureKind.FAILED.upper()} {run.node} - {_inert(reason)}'


def _leg_output_lines(run: LegRun, header: str) -> list[str]:
    """The end of *run*'s output under *header*."""
    return _quoted(header, run.output_tail) if run.output_tail else []


def _section_lines(run: ModuleRun, failure: PytestFailure) -> list[str]:
    """*failure*'s pytest section, quoted so it outlives the tree in the lane's own record of this run."""
    body = run.sections.get(failure)
    if body is None:
        return []
    body_lines = body.strip('\n').splitlines()
    shown = body_lines[:SECTION_MAX_LINES]
    hidden = len(body_lines) - len(shown)
    cut = [f'... {hidden} more lines in {run.log_path}'] if hidden else []
    return _quoted(f'# {failure.kind} {PytestNode(run.module, failure.node_id)}:', [*shown, *cut])


def tail_lines(run: ModuleRun) -> list[str]:
    """The end of *run*'s output if it reached no verdict, quoted so its cause outlives the tree."""
    if run.completed or not run.output_tail:
        return []
    return _quoted(f'# {run.module} reached no verdict; its output ended:', run.output_tail)


def _quoted(header: str, lines: Iterable[str]) -> list[str]:
    """*header*, then *lines* quoted, so they outlive the tree in the lane's own record of this run."""
    return [header, *(f'{_QUOTE}{unlinked(line)}' for line in lines)]


def unlinked(text: str) -> str:
    """*text* with no node separator, so no parser surface, anchored or not, can lift an unqualified id out of it."""
    return text.replace(NODE_SEPARATOR, ':')


def _inert(text: str) -> str:
    """*text* unlinked and on one line."""
    return ' '.join(unlinked(text).split())


def _run_log_dir(log_root: Path) -> Path:
    """A fresh directory under *log_root* for one run, so the lane's detect and confirm never share a log."""
    log_root.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f'{datetime.now(UTC):%Y%m%dT%H%M%SZ}-', dir=log_root))


async def provision(tree: Path, config: OrchestratorConfig) -> bool:
    """Provision *tree* as the merge gate provisions its own (verify.py::_provision_main_tip_worktree);
    False, with the failure printed, when the provision fails."""
    if await _provision_main_tip_worktree(tree, config, role='merge'):
        return True
    print(
        f'# verify_cold_preprovision_command failed in {tree}; no module ran '
        '(see the orchestrator log for its output tail)',
        flush=True,
    )
    return False


async def prepare_run(tree: Path, config: OrchestratorConfig, log_root: Path) -> Path | None:
    """A fresh log directory under *log_root* for one run of *tree*, once the tree is provisioned
    (``provision``); None when the provision fails."""
    log_dir = _run_log_dir(log_root)
    return log_dir if await provision(tree, config) else None


async def run_selected_modules(
    tree: Path, config: OrchestratorConfig, selection: AuditSelection, log_dir: Path,
) -> list[ModuleRun]:
    """Each of *selection*'s modules' test legs run on *tree* in turn, its failures named as the full audit names them."""
    return [
        _module_relative(
            await run_module(tree, mc, module_env_overlay(config, mc), module_timeout(config, mc), log_dir), selection,
        )
        for mc in selection.modules
    ]


async def run_audit(
    tree: Path, config: OrchestratorConfig, store: ObservationStore | StoreMissing, nodes: Sequence[str] = (),
) -> int:
    """Run the audit modules' test legs on *tree* in turn, then every module's lint and type legs, print
    the report, and return 0 iff every run exited 0 and every one of *nodes* ran.

    With no *nodes* every audit module and leg runs. Given *nodes* as the report prints them
    (``<module>::<module-relative node id>`` or ``<module>::__leg__.py::<leg>``), only those tests
    and legs run (``select_runs``); an id that cannot run is reported and fails the run.

    A run with nothing to run is a failure, never a vacuous green, and provisions nothing.
    Otherwise the tree is first provisioned as the merge gate provisions its own
    (verify.py::_provision_main_tip_worktree); a failed provision is a non-zero exit naming
    no test, so the lane reads it as Unconfirmable. Each run's logs go to a new directory of
    *store* (verify_cache/observation_store.py), and a detect also leaves its pass record there;
    no failure of the store changes the exit status or the report (I20).
    """
    selection = select_runs(tree, config, nodes)
    if not selection.modules and not selection.legs:
        if not nodes:
            print(f'# no module under {tree} declares a test, lint or type command', flush=True)
        _print_lines(render_report((), 0.0, selection.unrunnable))
        return 1
    run_dir = await asyncio.to_thread(open_run_directory, store, datetime.now(UTC))
    if not await provision(tree, config):
        return 1
    started = time.monotonic()
    runs = await run_selected_modules(tree, config, selection, run_dir.path)
    leg_runs = [
        await run_leg(tree, mc, leg, module_env_overlay(config, mc), module_timeout(config, mc), run_dir.path)
        for mc, leg in selection.legs
    ]
    _print_lines(render_report(runs, time.monotonic() - started, selection.unrunnable, leg_runs))
    if not nodes:
        modules = [ModulePass(run.module, run.cpu, run.ended, run.completed) for run in runs]
        await asyncio.to_thread(run_dir.record_pass, tree, Observed.NO, modules)
    exits = [run.returncode for run in runs] + [run.returncode for run in leg_runs]
    return 0 if all(rc == 0 for rc in exits) and not selection.unrunnable else 1


def _print_lines(lines: Sequence[str]) -> None:
    for line in lines:
        print(line, flush=True)
