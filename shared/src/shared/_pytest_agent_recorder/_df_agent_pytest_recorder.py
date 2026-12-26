"""The pytest plugin that records an agent's own pytest sessions in its task worktree.

It loads through the pytest11 entry point of the dist-info that
``shared/src/shared/agent_pytest_recording.py`` writes into the record dir, when
both the record dir and this module's directory are on ``PYTHONPATH``. It
imports the standard library and pytest only, and it needs Python 3.9 or later
and pytest 7 or later. ``shared/pyproject.toml`` lints this directory at that
Python floor.

At configure, every session that loads this module first removes the
recorder's own env from ``os.environ`` (``DF_AGENT_PYTEST_RECORD_DIR`` and the
``PYTHONPATH`` entries of this directory and the record dir, the rule of
``shared.agent_pytest_recording.without_agent_pytest_recording``), so the tests
see the env of an unrecorded run and no child process records. A session then
records only when that env named a record dir, the process is not an xdist
worker, and ``PYTEST_CURRENT_TEST`` is unset (it is not nested in a test).
Workers load this module too, so the module-level hook only registers a
recorder object, on the controller, which sees every test through the reports
the workers forward.

The recorder never raises and never prints. When a hook fails (a session file
it cannot write, say), it stops recording that session and appends
``{"run_key", "error"}`` to ``<record dir>/write-errors.jsonl``, if it can.

THE SESSION FILE. ``<record dir>/<run_key>.jsonl``, one JSON object per line,
each line appended and closed on its own, so a killed session keeps every line
already written:

- ``{"kind": "session", "run_key", "started_at", "args", "invocation_dir",
  "rootdir", "toplevel", "head", "dirty_files"}``. ``toplevel``, ``head`` and
  ``dirty_files`` (tracked files differing from HEAD) are null when git could
  not answer.
- ``{"kind": "test", "nodeid", "outcome", "seconds", "detail"}`` per test,
  once its teardown is reported. ``outcome`` is ``fail``, ``error``, ``skip`` or
  ``pass``: of a test's phases the first in that order wins, a failed call
  being ``fail`` and a failed setup or teardown ``error``. ``seconds`` sums the
  phases. ``detail``, for fail and error only, is the crash line and the
  traceback's ``E`` lines. A collector that fails to collect is an ``error``
  of its own node id.
- ``{"kind": "finish", "exitstatus"}``, absent when the session never finished.
"""

from __future__ import annotations

import json
import os
import subprocess
import uuid
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable

    import pytest

_RECORD_DIR_ENV = 'DF_AGENT_PYTEST_RECORD_DIR'
_WRITE_ERRORS = 'write-errors.jsonl'
_RECORDER_NAME = 'df_agent_pytest_session_recorder'
_PHASES = ('setup', 'call', 'teardown')
_PRECEDENCE = ('fail', 'error', 'skip', 'pass')
_DETAIL_MAX_CHARS = 4000
_GIT_TIMEOUT_SECONDS = 10


def pytest_configure(config: pytest.Config) -> None:
    record_dir = os.environ.pop(_RECORD_DIR_ENV, None)
    _drop_recorder_pythonpath_entries(record_dir)
    if not record_dir or hasattr(config, 'workerinput') or 'PYTEST_CURRENT_TEST' in os.environ:
        return
    config.pluginmanager.register(_SessionRecorder(config, record_dir), _RECORDER_NAME)


def _drop_recorder_pythonpath_entries(record_dir: str | None) -> None:
    pythonpath = os.environ.get('PYTHONPATH')
    if not pythonpath:
        return
    entries = pythonpath.split(os.pathsep)
    dropped = {os.path.dirname(os.path.abspath(__file__)), record_dir}
    kept = [entry for entry in entries if entry not in dropped]
    if kept == entries:
        return
    if kept:
        os.environ['PYTHONPATH'] = os.pathsep.join(kept)
    else:
        del os.environ['PYTHONPATH']


class _SessionRecorder:
    def __init__(self, config: pytest.Config, record_dir: str) -> None:
        self._config = config
        self._record_dir = record_dir
        self._run_key: str | None = None
        self._path: str | None = None
        self._stopped = False
        self._pending: dict[str, dict[str, Any]] = {}
        self._collect_errors: set[str] = set()

    def pytest_sessionstart(self, session: pytest.Session) -> None:
        del session
        self._guarded(self._start)

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        self._guarded(self._on_test_report, report)

    def pytest_collectreport(self, report: pytest.CollectReport) -> None:
        self._guarded(self._on_collect_report, report)

    def pytest_sessionfinish(self, session: pytest.Session, exitstatus: int | pytest.ExitCode) -> None:
        del session
        self._guarded(self._append, {'kind': 'finish', 'exitstatus': int(exitstatus)})

    def _guarded(self, hook: Callable[..., None], *args: object) -> None:
        if self._stopped:
            return
        try:
            hook(*args)
        except Exception as exc:
            self._stopped = True
            _note_write_error(self._record_dir, self._run_key, exc)

    def _start(self) -> None:
        run_key = self._run_key = uuid.uuid4().hex
        self._path = os.path.join(self._record_dir, f'{run_key}.jsonl')
        params = self._config.invocation_params
        invocation_dir = str(params.dir)
        toplevel, head = _toplevel_and_head(invocation_dir)
        self._append({
            'kind': 'session',
            'run_key': run_key,
            'started_at': datetime.now(timezone.utc).isoformat(),
            'args': [str(arg) for arg in params.args],
            'invocation_dir': invocation_dir,
            'rootdir': str(self._config.rootpath),
            'toplevel': toplevel,
            'head': head,
            'dirty_files': None if toplevel is None else _dirty_files(toplevel),
        })

    def _on_test_report(self, report: pytest.TestReport) -> None:
        state = self._pending.setdefault(report.nodeid, {'outcome': 'pass', 'seconds': 0.0, 'detail': None})
        outcome = _phase_outcome(report)
        state['seconds'] += float(getattr(report, 'duration', 0.0) or 0.0)
        if _PRECEDENCE.index(outcome) < _PRECEDENCE.index(state['outcome']):
            state['outcome'] = outcome
            state['detail'] = _detail(report) if outcome in ('fail', 'error') else None
        if report.when == 'teardown' or report.when not in _PHASES:
            del self._pending[report.nodeid]
            self._append({'kind': 'test', 'nodeid': report.nodeid, **state})

    def _on_collect_report(self, report: pytest.CollectReport) -> None:
        if not report.failed or not report.nodeid or report.nodeid in self._collect_errors:
            return
        self._collect_errors.add(report.nodeid)
        self._append({
            'kind': 'test',
            'nodeid': report.nodeid,
            'outcome': 'error',
            'seconds': float(getattr(report, 'duration', 0.0) or 0.0),
            'detail': _detail(report),
        })

    def _append(self, line: dict[str, Any]) -> None:
        if self._path is None:
            return
        with open(self._path, 'a', encoding='utf-8') as handle:
            handle.write(json.dumps(line) + '\n')


def _note_write_error(record_dir: str, run_key: str | None, exc: Exception) -> None:
    try:
        with open(os.path.join(record_dir, _WRITE_ERRORS), 'a', encoding='utf-8') as handle:
            handle.write(json.dumps({'run_key': run_key, 'error': f'{type(exc).__name__}: {exc}'}) + '\n')
    except Exception:
        pass


def _phase_outcome(report: pytest.TestReport) -> str:
    if report.failed:
        return 'fail' if report.when == 'call' else 'error'
    if report.skipped:
        return 'skip'
    return 'pass'


def _detail(report: pytest.TestReport | pytest.CollectReport) -> str:
    text = report.longreprtext or ''
    crash = getattr(getattr(report, 'longrepr', None), 'reprcrash', None)
    crash_line = getattr(crash, 'message', None) or text.partition('\n')[0]
    e_lines = [line for line in text.splitlines() if line.startswith('E ')]
    return '\n'.join([crash_line, *e_lines])[:_DETAIL_MAX_CHARS]


def _git(*args: str) -> str | None:
    try:
        done = subprocess.run(
            ['git', *args],
            capture_output=True, text=True, timeout=_GIT_TIMEOUT_SECONDS, check=False,
            env={**os.environ, 'GIT_OPTIONAL_LOCKS': '0'},
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return done.stdout if done.returncode == 0 else None


def _toplevel_and_head(invocation_dir: str) -> tuple[str | None, str | None]:
    out = _git('-C', invocation_dir, 'rev-parse', '--show-toplevel', 'HEAD')
    lines = out.splitlines() if out else []
    if len(lines) != 2:
        return None, None
    return lines[0], lines[1]


def _dirty_files(toplevel: str) -> list[str] | None:
    out = _git('-C', toplevel, 'diff', '--name-only', '--no-renames', '-z', 'HEAD', '--')
    return None if out is None else [name for name in out.split('\0') if name]
