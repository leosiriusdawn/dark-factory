"""Run the merge role's per-module test commands on one tree, uncached, and report each failure under its module.

Given node ids, the run is the lane's narrowed confirm: only those tests run, each module in
the merge gate's isolated-rerun form.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import time
from collections.abc import Collection, Mapping, MutableMapping, Sequence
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
from orchestrator.verify_cache.modes import VERIFY_CACHE_ENV, CacheMode

AUDIT_COMMAND = 'verify-cache-audit'
DEFAULT_LOG_DIR = '.df-verify-cache-audit'

# pytest.ExitCode.OK and pytest.ExitCode.TESTS_FAILED; named here so pytest is not imported.
PYTEST_OK = 0
PYTEST_TESTS_FAILED = 1

#: How much of one failure's pytest section the report quotes; the rest stays in the module's log.
SECTION_MAX_LINES = 60

#: How much of the end of a no-verdict module's output the report quotes; the rest stays in its log.
TAIL_MAX_LINES = 40

#: How much of one tail line the report quotes, so one long line cannot flood the lane's record.
TAIL_LINE_MAX_CHARS = 500

_NODE_SEPARATOR = '::'
_QUOTE = '#   | '

# The verify-cache-audit lane command sets these only so the runner's config load resolves
# dark-factory-orchestrator.yaml's project_root to the lane tree; the gate's children never carry them.
RUNNER_ONLY_ENV = ('PROJECT_ROOT',)


@dataclass(frozen=True)
class AuditNode:
    """An audit failure as the lane sees it: the module prefix, then the module-relative pytest node id."""

    module: str
    test: str

    def __str__(self) -> str:
        return f'{self.module}{_NODE_SEPARATOR}{self.test}'

    @classmethod
    def parse(cls, node: str) -> AuditNode | None:
        """The audit node *node* names, or None for an id the audit never prints."""
        module, separator, test = node.partition(_NODE_SEPARATOR)
        if not separator or not module or not test or module.endswith('.py'):
            return None
        return cls(module, test)


class ModuleEnd(StrEnum):
    EXIT = 'exit'
    SIGNAL = 'signal'
    TIMEOUT = 'timeout'


@dataclass(frozen=True)
class ModuleRun:
    module: str
    returncode: int
    ended: ModuleEnd
    failures: tuple[PytestFailure, ...]
    log_path: Path
    sections: Mapping[PytestFailure, str] = field(default_factory=dict)
    output_tail: tuple[str, ...] = ()

    @property
    def completed(self) -> bool:
        """Whether the module's pytest session reached a verdict: all passed, or named what failed."""
        if self.ended is not ModuleEnd.EXIT:
            return False
        return self.returncode == PYTEST_OK or (self.returncode == PYTEST_TESTS_FAILED and bool(self.failures))


def audit_modules(config: OrchestratorConfig) -> tuple[ModuleConfig, ...]:
    """The modules whose test leg the full-breadth merge role runs, in prefix order.

    Lint and type legs name no test, so the lane could only read their red as unconfirmable.
    """
    declared = (mc for mc in config.module_configs_or_empty.values() if mc.test_command)
    return tuple(sorted(declared, key=lambda mc: mc.prefix))


class UnrunnableReason(StrEnum):
    NOT_AN_AUDIT_NODE = 'not_an_audit_node'
    NO_SUCH_MODULE = 'no_such_module'
    NO_SUCH_FILE = 'no_such_file'


@dataclass(frozen=True)
class Unrunnable:
    node: str
    reason: UnrunnableReason


@dataclass(frozen=True)
class AuditSelection:
    """The modules one audit run runs, and the requested ids it cannot run.

    A narrowed module runs from the tree root, and pytest prints its summary ids relative to
    where it was started, so a module whose ids had to be qualified with its prefix prints them
    under it; ``rerooted`` names those modules.
    """

    modules: tuple[ModuleConfig, ...]
    unrunnable: tuple[Unrunnable, ...] = ()
    rerooted: frozenset[str] = frozenset()


def qualified_test_id(tree: Path, prefix: str, test: str) -> str | None:
    """*test*, a pytest id printed by module *prefix*, relative to *tree*; None when it names no file there.

    A module rooted at its own directory prints ids relative to it, and one rooted at the tree
    prints them relative to the tree, as ``scripts`` does for ``tests/scripts/...``.
    """
    file = test.split(_NODE_SEPARATOR, 1)[0]
    if (tree / prefix / file).exists():
        return f'{prefix}/{test}'
    if (tree / file).exists():
        return test
    return None


class _Located(NamedTuple):
    node: AuditNode
    qualified: str

    @property
    def rerooted(self) -> bool:
        return self.qualified != self.node.test


def _located(tree: Path, prefixes: Collection[str], node: str) -> _Located | Unrunnable:
    """*node* with its tree-relative test id, or why the audit cannot run it."""
    audit_node = AuditNode.parse(node)
    if audit_node is None:
        return Unrunnable(node, UnrunnableReason.NOT_AN_AUDIT_NODE)
    if audit_node.module not in prefixes:
        return Unrunnable(node, UnrunnableReason.NO_SUCH_MODULE)
    qualified = qualified_test_id(tree, audit_node.module, audit_node.test)
    if qualified is None:
        return Unrunnable(node, UnrunnableReason.NO_SUCH_FILE)
    return _Located(audit_node, qualified)


def select_modules(tree: Path, config: OrchestratorConfig, nodes: Sequence[str]) -> AuditSelection:
    """Every audit module when *nodes* is empty; otherwise each module *nodes* name, narrowed to its named tests.

    A narrowed module runs in the merge gate's isolated-rerun form (verify.py::_node_id_test_config):
    scoped to its tests, serial, with the lane confirm's per-test timeout.
    """
    modules = audit_modules(config)
    if not nodes:
        return AuditSelection(modules)
    prefixes = {mc.prefix for mc in modules}
    tests: dict[str, list[_Located]] = {}
    unrunnable: list[Unrunnable] = []
    for node in dict.fromkeys(nodes):
        located = _located(tree, prefixes, node)
        if isinstance(located, Unrunnable):
            unrunnable.append(located)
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
    return AuditSelection(narrowed, tuple(unrunnable), rerooted)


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
    log_path = log_dir / f'{mc.prefix.replace("/", "--")}.log'
    returncode, message, timed_out = await _run_cmd(mc.test_command, tree, timeout, env=env, log_path=log_path)
    log = await asyncio.to_thread(_parse_log, log_path)
    ended = _module_end(returncode, timed_out)
    return ModuleRun(mc.prefix, returncode, ended, log.failures, log_path, log.sections, _output_tail(log.text, message))


def _module_end(returncode: int, timed_out: bool) -> ModuleEnd:
    if timed_out:
        return ModuleEnd.TIMEOUT
    return ModuleEnd.SIGNAL if classify_exit(returncode) is EndedBy.SIGNAL else ModuleEnd.EXIT


class _ParsedLog(NamedTuple):
    text: str
    failures: tuple[PytestFailure, ...]
    sections: dict[PytestFailure, str]


def _parse_log(log_path: Path) -> _ParsedLog:
    """*log_path*'s text, the failures it names and their sections; a log never written holds nothing."""
    text = log_path.read_bytes().decode(errors='replace') if log_path.exists() else ''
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
    runs: Sequence[ModuleRun], elapsed: float, unrunnable: Sequence[Unrunnable] = (),
) -> list[str]:
    """The report's lines: each failure module-qualified, their quoted sections, the quoted end of each
    no-verdict module's output, each requested id that could not run, each module's end, then a
    pytest-shaped summary.

    The summary line is the lane's proof of a complete session, so it is printed only when every module
    completed and every requested id ran: the lane never reads an id that did not run as cleared.
    """
    lines = [_failure_line(run.module, failure) for run in runs for failure in run.failures]
    lines += [line for run in runs for failure in run.failures for line in _section_lines(run, failure)]
    lines += [line for run in runs for line in tail_lines(run)]
    lines += [f'# {_inert(item.node)}: unrunnable ({item.reason})' for item in unrunnable]
    lines += [f'# {run.module}: rc={run.returncode} ended={run.ended} log={run.log_path}' for run in runs]
    if runs and not unrunnable and all(run.completed for run in runs):
        kinds = [failure.kind for run in runs for failure in run.failures]
        failed, errors = kinds.count(FailureKind.FAILED), kinds.count(FailureKind.ERROR)
        lines.append(f'== {failed} failed, {errors} errors in {elapsed:.1f}s ==')
    return lines


def _failure_line(module: str, failure: PytestFailure) -> str:
    line = f'{failure.kind.upper()} {AuditNode(module, failure.node_id)}'
    reason = _inert(failure.first_line)
    return f'{line} - {reason}' if reason else line


def _section_lines(run: ModuleRun, failure: PytestFailure) -> list[str]:
    """*failure*'s pytest section, quoted so it outlives the tree in the lane's own record of this run."""
    body = run.sections.get(failure)
    if body is None:
        return []
    body_lines = body.strip('\n').splitlines()
    shown = body_lines[:SECTION_MAX_LINES]
    hidden = len(body_lines) - len(shown)
    return [
        f'# {failure.kind} {AuditNode(run.module, failure.node_id)}:',
        *(f'{_QUOTE}{unlinked(line)}' for line in shown),
        *([f'{_QUOTE}... {hidden} more lines in {run.log_path}'] if hidden else []),
    ]


def tail_lines(run: ModuleRun) -> list[str]:
    """The end of *run*'s output if it reached no verdict, quoted so its cause outlives the tree."""
    if run.completed or not run.output_tail:
        return []
    return [
        f'# {run.module} reached no verdict; its output ended:',
        *(f'{_QUOTE}{unlinked(line)}' for line in run.output_tail),
    ]


def unlinked(text: str) -> str:
    """*text* with no node separator, so no parser surface, anchored or not, can lift an unqualified id out of it."""
    return text.replace(_NODE_SEPARATOR, ':')


def _inert(text: str) -> str:
    """*text* unlinked and on one line."""
    return ' '.join(unlinked(text).split())


def _run_log_dir(log_root: Path) -> Path:
    """A fresh directory under *log_root* for one run, so the lane's detect and confirm never share a log."""
    log_root.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f'{datetime.now(UTC):%Y%m%dT%H%M%SZ}-', dir=log_root))


async def prepare_run(tree: Path, config: OrchestratorConfig, log_root: Path) -> Path | None:
    """A fresh log directory under *log_root* for one run of *tree*, once the tree is provisioned
    as the merge gate provisions its own (verify.py::_provision_main_tip_worktree); None, with
    the failure printed, when the provision fails."""
    log_dir = _run_log_dir(log_root)
    if not await _provision_main_tip_worktree(tree, config, role='merge'):
        print(
            f'# verify_cold_preprovision_command failed in {tree}; no module ran '
            '(see the orchestrator log for its output tail)',
            flush=True,
        )
        return None
    return log_dir


async def run_audit(tree: Path, config: OrchestratorConfig, log_root: Path, nodes: Sequence[str] = ()) -> int:
    """Run the audit modules on *tree* in turn, print the report, and return 0 iff every module exited 0
    and every one of *nodes* ran.

    With no *nodes* every audit module runs. Given *nodes* as the report prints them
    (``<module>::<module-relative node id>``), only those tests run (``select_modules``); an id that
    cannot run is reported and fails the run.

    A run with no module to run is a failure, never a vacuous green, and provisions nothing.
    Otherwise the tree is first provisioned as the merge gate provisions its own
    (verify.py::_provision_main_tip_worktree); a failed provision is a non-zero exit naming
    no test, so the lane reads it as Unconfirmable. Each run's module logs go to a fresh
    directory under *log_root*.
    """
    selection = select_modules(tree, config, nodes)
    if not selection.modules:
        if not nodes:
            print(f'# no module under {tree} declares a test_command', flush=True)
        _print_lines(render_report((), 0.0, selection.unrunnable))
        return 1
    log_dir = await prepare_run(tree, config, log_root)
    if log_dir is None:
        return 1
    started = time.monotonic()
    runs = [
        _module_relative(
            await run_module(tree, mc, module_env_overlay(config, mc), module_timeout(config, mc), log_dir), selection,
        )
        for mc in selection.modules
    ]
    _print_lines(render_report(runs, time.monotonic() - started, selection.unrunnable))
    return 0 if all(run.returncode == 0 for run in runs) and not selection.unrunnable else 1


def _print_lines(lines: Sequence[str]) -> None:
    for line in lines:
        print(line, flush=True)
