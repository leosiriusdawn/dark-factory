"""Run the merge role's module test legs on one tree with per-test recording on, and record each green module's tests.

It is the offline lane's ``verify-cache-record`` command (plans/verify-result-cache-prd.md A3).
The lane's red-pass hooks never see a green run, so the recordings are written here.
"""

from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.deployed_sha import checkout_head
from orchestrator.verify import PytestFailure
from orchestrator.verify_cache import tree_objects
from orchestrator.verify_cache.audit_nodes import PytestNode
from orchestrator.verify_cache.audit_run import (
    ModuleRun,
    audit_modules,
    describe_failure,
    describe_unrunnable,
    module_env_overlay,
    module_timeout,
    prepare_run,
    run_module,
    run_selected_modules,
    select_runs,
    tail_lines,
    unlinked,
)
from orchestrator.verify_cache.recording import (
    COVERAGE_ENV,
    RECORD_DIR_ENV,
    RECORD_ENV,
    RecordingError,
    RecordOutcome,
    coverage_rc,
    read_shards,
    record_module,
)
from orchestrator.verify_cache.registry import Registry, RegistryError
from orchestrator.verify_cache.toolchain import (
    ToolchainFingerprint,
    ToolchainUnavailable,
    read_toolchain,
)

RECORD_COMMAND = 'verify-cache-record'
DEFAULT_LOG_DIR = '.df-verify-cache-record'

#: How a line about one of a module's tests is set under the module's own line.
_UNDER_MODULE = '#   '

#: The C tracer behind per-test coverage contexts adds about a third to a module's
#: wall (plans/verify-result-cache-prd.md Open question 4), so each module's timeout is scaled.
RECORD_TIMEOUT_FACTOR = 1.5


@dataclass(frozen=True)
class _RecordedTree:
    """The tree a run records against: its checkout, tree oid, head sha and environment."""

    path: Path
    oid: str
    sha: str
    environment: ToolchainFingerprint


@dataclass(frozen=True)
class _ModuleReport:
    """What recording one module came to: its report lines, its unkeyable tests' lines, and whether it failed."""

    lines: tuple[str, ...]
    unkeyable: tuple[str, ...] = ()
    failed: bool = False


async def run_record(tree: Path, config: OrchestratorConfig, log_root: Path, registry: Registry) -> int:
    """Run every recordable module on *tree* in turn with recording on, record each green
    module's tests into *registry*, print the report, and return 0 iff no recording failed.

    A red module's red tests are rerun alone and unrecorded, as the audit's narrowed confirm runs them. A
    module whose red tests are red there too is reported, naming them, and not recorded; that is the
    audit's finding, not this run's. A test red under recording but green rerun alone unrecorded fails
    the run, and so does a red this run cannot rerun unrecorded or whose rerun reaches no verdict.
    A tree with no module to record is a failure, never a vacuous green.
    """
    modules = audit_modules(config)
    if all(mc.verify_cache == 'never' for mc in modules):
        print(unlinked(f'# no module under {tree} declares a test_command that may be recorded'), flush=True)
        return 1
    log_dir = await prepare_run(tree, config, log_root)
    if log_dir is None:
        return 1
    try:
        recorded = await _recorded_tree(tree, config)
    except (tree_objects.TreeReadError, ToolchainUnavailable, subprocess.CalledProcessError, OSError) as exc:
        print(unlinked(f'# recording failed: cannot read the tree {tree}: {exc}'), flush=True)
        return 1
    reports = [await _record_module(recorded, config, mc, log_dir, registry) for mc in modules]
    for line in _report_lines(reports, registry.path):
        print(unlinked(line), flush=True)
    return 1 if any(report.failed for report in reports) else 0


async def _recorded_tree(tree: Path, config: OrchestratorConfig) -> _RecordedTree:
    """*tree*'s HEAD as recordings pin it; the runner runs the head's own code, so its sha is the code identity."""
    oid = await tree_objects.tree_of(tree, 'HEAD')
    sha = await asyncio.to_thread(checkout_head, tree)
    environment = await read_toolchain(
        tree, tree, oid, role='merge', verify_env={},
        preprovision_command=config.verify_cold_preprovision_command, orchestrator_code=sha,
    )
    return _RecordedTree(tree, oid, sha, environment)


async def _record_module(
    recorded: _RecordedTree, config: OrchestratorConfig, mc: ModuleConfig, log_dir: Path, registry: Registry,
) -> _ModuleReport:
    if mc.verify_cache == 'never':
        return _ModuleReport((f'# {mc.prefix}: not recorded: verify_cache never',))
    record_dir = (log_dir / 'record' / mc.prefix.replace('/', '--')).absolute()
    rc_path = await asyncio.to_thread(_write_coverage_rc, recorded.path, record_dir)
    env = {
        **module_env_overlay(config, mc), RECORD_ENV: '1', RECORD_DIR_ENV: str(record_dir), COVERAGE_ENV: str(rc_path),
    }
    run = await run_module(recorded.path, mc, env, module_timeout(config, mc) * RECORD_TIMEOUT_FACTOR, log_dir)
    if not run.completed:
        return _failed(mc.prefix, f'ended={run.ended} rc={run.returncode} log={run.log_path}', tail_lines(run))
    if run.returncode != 0:
        return await _rerun_red_unrecorded(recorded, config, run, log_dir)
    return await _ingest(recorded, mc.prefix, record_dir, registry)


async def _rerun_red_unrecorded(
    recorded: _RecordedTree, config: OrchestratorConfig, red: ModuleRun, log_dir: Path,
) -> _ModuleReport:
    """*red*'s module once its red tests are rerun alone and unrecorded: not recorded when they are red there
    too, and failed when any is green there or the rerun cannot tell.

    The rerun differs from the recording session in isolation as well as recording, so a test green there
    is reported as what was measured, not as broken by recording.
    """
    if not red.failures:
        raise ValueError(f'module {red.module!r}: its red session (rc={red.returncode}) names no failed test to rerun')
    selection = select_runs(recorded.path, config, [str(PytestNode(red.module, f.node_id)) for f in red.failures])
    if selection.unrunnable:
        return _failed(
            red.module, f'its red tests cannot be rerun unrecorded (rc={red.returncode})',
            [f'{_UNDER_MODULE}{describe_unrunnable(item)}' for item in selection.unrunnable],
        )
    rerun_dir = log_dir / 'unrecorded'
    await asyncio.to_thread(rerun_dir.mkdir, exist_ok=True)
    [rerun] = await run_selected_modules(recorded.path, config, selection, rerun_dir)
    if not rerun.completed:
        return _failed(
            red.module,
            f'its red tests reached no verdict rerun unrecorded: ended={rerun.ended} rc={rerun.returncode} '
            f'log={rerun.log_path}',
            (*_red_test_lines(red.module, red.failures), *tail_lines(rerun)),
        )
    red_unrecorded = {failure.node_id for failure in rerun.failures}
    green_alone = [failure for failure in red.failures if failure.node_id not in red_unrecorded]
    if green_alone:
        return _failed(
            red.module,
            f'{len(green_alone)} red under recording, green rerun alone unrecorded '
            f'(rc={red.returncode}, rerun log={rerun.log_path})',
            _red_test_lines(red.module, green_alone),
        )
    return _ModuleReport((
        f'# {red.module}: not recorded: its session ended red (rc={red.returncode})',
        *_red_test_lines(red.module, red.failures),
    ))


def _red_test_lines(module: str, failures: Sequence[PytestFailure]) -> tuple[str, ...]:
    return tuple(f'{_UNDER_MODULE}{describe_failure(module, failure)}' for failure in failures)


def _write_coverage_rc(tree: Path, record_dir: Path) -> Path:
    """The module's coverage rc, written into *record_dir*; its data goes to the dir's ``coverage``."""
    rc_path = record_dir / 'coverage.rc'
    record_dir.mkdir(parents=True, exist_ok=True)
    rc_path.write_text(coverage_rc(tree, record_dir / 'coverage'), encoding='utf-8')
    return rc_path


async def _ingest(recorded: _RecordedTree, module: str, record_dir: Path, registry: Registry) -> _ModuleReport:
    """*module*'s green session's shards as its recordings; a session that recorded no test is a failure."""
    try:
        observations = read_shards(record_dir)
        if not observations:
            return _failed(module, f'its green session recorded no test in {record_dir}')
        outcome = await record_module(
            registry, recorded.path, recorded.oid, module, observations,
            environment=recorded.environment, sha=recorded.sha,
        )
    except (RecordingError, RegistryError, tree_objects.TreeReadError) as exc:
        return _failed(module, str(exc))
    return _ModuleReport((_counts_line(module, outcome),), _unkeyable_lines(module, outcome))


def _failed(module: str, why: str, tail: Sequence[str] = ()) -> _ModuleReport:
    return _ModuleReport((f'# {module}: recording failed: {why}', *tail), failed=True)


def _counts_line(module: str, outcome: RecordOutcome) -> str:
    line = f'# {module}: recorded {outcome.recorded}'
    if not outcome.by_reason:
        return line
    return f'{line}, refused ' + ' '.join(f'{kind}={count}' for kind, count in outcome.by_reason.items())


def _unkeyable_lines(module: str, outcome: RecordOutcome) -> tuple[str, ...]:
    return tuple(f'# unkeyable {module} {refused.nodeid}: {refused.reason}' for refused in outcome.unkeyable)


def _report_lines(reports: Sequence[_ModuleReport], registry_path: Path) -> list[str]:
    """Each module's lines, then every unkeyable test's, then the registry written."""
    return [
        *(line for report in reports for line in report.lines),
        *(line for report in reports for line in report.unkeyable),
        f'# recordings: {registry_path}',
    ]
