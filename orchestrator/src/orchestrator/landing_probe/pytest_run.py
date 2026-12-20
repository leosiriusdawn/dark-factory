"""Run chosen test functions in a nested pytest that carries the defect plugin, and read back its records.

The child runs at background nice, as a new session's leader (so a timeout or a
cancel kills its whole process group), under a private pytest temp root
(``orchestrator/src/orchestrator/pytest_temp_root.py``), with an environment
scrubbed of the parent's interpreter selection, account pool, ``ORCH_*`` and
``PYTEST_*`` settings and git repository overrides. The defect plugin
(``shared/src/shared/_pytest_inject/_df_defect_plugin.py``) writes one record per
node id to a file in a private directory, which ``outcomes.read_plugin_outcomes``
parses. ``--continue-on-collection-errors`` keeps an unimportable test file from
stopping the others in the same run, and when pytest aborts the run anyway (a
node id naming a test inside that file), the remaining node ids run again
without it, so one broken file costs one rerun, not every other result.

Node ids are relative to the run root, the nearest directory above a test file
holding ``pyproject.toml`` or ``pytest.ini`` (else the checkout root);
``nodeid_for`` and ``repo_function_id`` translate between those and the
repo-relative function ids the store keeps.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import tempfile
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from shared.defect_plugin_location import DEFECT_PLUGIN_MODULE, pythonpath_with_defect_plugin
from shared.defects import SideOutcome
from shared.proc_group import spawn_group_leader, terminate_process_group
from shared.python_env import without_python_env_selection
from shared.secret_env import without_account_pool
from shared.verify_admission import nice_prefix

from orchestrator.landing_probe.outcomes import PluginRecord, read_plugin_outcomes
from orchestrator.pytest_temp_root import private_pytest_temp_root
from orchestrator.tree_removal import remove_tree

__all__ = ['PytestRun', 'nodeid_for', 'repo_function_id', 'run_root_for', 'run_test_functions']

_RUN_ROOT_MARKERS = ('pyproject.toml', 'pytest.ini')
_SCRUBBED_PREFIXES = ('ORCH_', 'PYTEST_')
_SCRUBBED_KEYS = frozenset({'GIT_DIR', 'GIT_WORK_TREE', 'GIT_INDEX_FILE'})
_OUTPUT_TAIL_BYTES = 4000


@dataclass(frozen=True)
class PytestRun:
    """One nested pytest run: its records (None when the plugin wrote none), exit status and output tail."""

    records: Mapping[str, PluginRecord] | None
    returncode: int | None
    timed_out: bool
    wall_secs: float
    output_tail: str


def run_root_for(scratch_root: Path, test_path: str) -> Path:
    """The nearest directory above *test_path* (repo-relative), inside *scratch_root*, holding a pytest config file."""
    directory = (scratch_root / test_path).parent
    while directory != scratch_root and scratch_root in directory.parents:
        if any((directory / marker).is_file() for marker in _RUN_ROOT_MARKERS):
            return directory
        directory = directory.parent
    return scratch_root


def nodeid_for(run_root_rel: str, file_path: str, qualname: str) -> str:
    """The node id of *qualname* in repo-relative *file_path*, for a run rooted at repo-relative *run_root_rel*."""
    relative = PurePosixPath(file_path).relative_to(run_root_rel).as_posix()
    return f'{relative}::{qualname}'


def repo_function_id(run_root_rel: str, nodeid: str) -> str:
    """The repo-relative id of *nodeid*, a node id of a run rooted at repo-relative *run_root_rel*."""
    path, separator, rest = nodeid.partition('::')
    return (PurePosixPath(run_root_rel) / path).as_posix() + separator + rest


async def run_test_functions(
    run_root: Path,
    nodeids: Sequence[str],
    *,
    pytest_command: Sequence[str],
    timeout_s: float,
    base_env: Mapping[str, str],
) -> PytestRun:
    """Run *nodeids* with ``pytest_command`` in *run_root*, bounded by *timeout_s*; never raises for the child's failure."""
    private = Path(await asyncio.to_thread(tempfile.mkdtemp, prefix='landing-probe-run-'))
    try:
        async with private_pytest_temp_root() as temp_root:
            env = temp_root.export_into(_scrubbed(base_env))
            run = await _run(run_root, nodeids, private / '0', pytest_command, timeout_s, env)
            attempt = 0
            while run.records is not None and (rerun := _rerun_without_uncollectable(nodeids, run.records)):
                attempt += 1
                again = await _run(run_root, rerun, private / str(attempt), pytest_command, timeout_s, env)
                run = _merged(run, again)
                nodeids = rerun
            return run
    finally:
        await remove_tree(private, ignore_errors=True)


def _rerun_without_uncollectable(nodeids: Sequence[str], records: Mapping[str, PluginRecord]) -> list[str]:
    """The node ids to run again: those with no record, less any whose file's collection errored.

    pytest (9.0) aborts every node id of a run when one names a test in a module that
    fails to import, even under ``--continue-on-collection-errors``, so the run
    that hit it recorded only the collector's error. Each rerun drops at least one
    file, so the reruns end.
    """
    missing = [nodeid for nodeid in nodeids if not _has_case(records, nodeid)]
    errored_files = {
        file for nodeid in missing
        if (record := records.get(file := nodeid.partition('::')[0])) is not None
        and record.side_outcome is not SideOutcome.PASSED
    }
    if not errored_files:
        return []
    return [nodeid for nodeid in missing if nodeid.partition('::')[0] not in errored_files]


def _has_case(records: Mapping[str, PluginRecord], nodeid: str) -> bool:
    return nodeid in records or any(key.startswith(nodeid + '[') for key in records)


def _merged(first: PytestRun, second: PytestRun) -> PytestRun:
    records = None if second.records is None else {**(first.records or {}), **second.records}
    return PytestRun(
        records=records,
        returncode=second.returncode,
        timed_out=second.timed_out,
        wall_secs=first.wall_secs + second.wall_secs,
        output_tail=second.output_tail,
    )


def _scrubbed(base_env: Mapping[str, str]) -> dict[str, str]:
    env = {
        key: value
        for key, value in without_account_pool(without_python_env_selection(base_env)).items()
        if not key.startswith(_SCRUBBED_PREFIXES) and key not in _SCRUBBED_KEYS
    }
    env['PYTHONUNBUFFERED'] = '1'
    env['PYTHONPATH'] = pythonpath_with_defect_plugin(env.get('PYTHONPATH'))
    return env


async def _terminate_group(proc: asyncio.subprocess.Process) -> None:
    await terminate_process_group(proc, proc.pid)


async def _run(
    run_root: Path,
    nodeids: Sequence[str],
    private: Path,
    pytest_command: Sequence[str],
    timeout_s: float,
    env: Mapping[str, str],
) -> PytestRun:
    await asyncio.to_thread(private.mkdir)
    outcomes_file = private / 'outcomes.json'
    log_path = private / 'pytest.log'
    argv = [
        *nice_prefix('background'),
        *pytest_command,
        '-p', DEFECT_PLUGIN_MODULE,
        f'--df-defect-outcomes={outcomes_file}',
        f'--rootdir={run_root}',
        '--continue-on-collection-errors',
        *nodeids,
    ]
    started = time.monotonic()
    log = await asyncio.to_thread(open, log_path, 'wb')
    try:
        proc = await spawn_group_leader(
            *argv,
            kill_group=_terminate_group,
            cwd=str(run_root),
            env=env,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=log.fileno(),
            stderr=asyncio.subprocess.STDOUT,
        )
    finally:
        await asyncio.to_thread(log.close)
    timed_out = False
    try:
        await asyncio.wait_for(proc.wait(), timeout_s)
    except TimeoutError:
        timed_out = True
        await _terminate_group(proc)
        await proc.wait()
    except asyncio.CancelledError:
        await _terminate_group(proc)
        with contextlib.suppress(asyncio.CancelledError):
            await proc.wait()
        raise
    wall_secs = time.monotonic() - started
    output_tail = await asyncio.to_thread(_tail, log_path)
    records = None if timed_out else await asyncio.to_thread(read_plugin_outcomes, outcomes_file)
    return PytestRun(
        records=records,
        returncode=None if timed_out else proc.returncode,
        timed_out=timed_out,
        wall_secs=wall_secs,
        output_tail=output_tail,
    )


def _tail(path: Path) -> str:
    try:
        with path.open('rb') as handle:
            handle.seek(0, os.SEEK_END)
            handle.seek(max(0, handle.tell() - _OUTPUT_TAIL_BYTES))
            return handle.read().decode(errors='replace')
    except OSError:
        return ''
