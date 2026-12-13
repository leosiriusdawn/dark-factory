"""The pytest plugin that records an agent's own pytest sessions in its task worktree.

It loads through the pytest11 entry point of the dist-info directory beside it,
when that directory is on ``PYTHONPATH`` (``shared/src/shared/agent_pytest_recording.py``),
and imports the standard library and pytest only, so it loads under any
interpreter the agent runs pytest with. It needs pytest 7 or later.

A session records only when ``DF_AGENT_PYTEST_RECORD_DIR`` names a directory
and the process is not an xdist worker. Workers load this module too, so the
module-level hook only registers a recorder object, on the controller, which
sees every test through the reports the workers forward.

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
from datetime import UTC, datetime
from typing import Any

_RECORD_DIR_ENV = 'DF_AGENT_PYTEST_RECORD_DIR'
_RECORDER_NAME = 'df_agent_pytest_session_recorder'
_PHASES = ('setup', 'call', 'teardown')
_PRECEDENCE = ('fail', 'error', 'skip', 'pass')
_DETAIL_MAX_CHARS = 4000
_GIT_TIMEOUT_SECONDS = 10


def pytest_configure(config: Any) -> None:
    record_dir = os.environ.get(_RECORD_DIR_ENV)
    if not record_dir or hasattr(config, 'workerinput'):
        return
    config.pluginmanager.register(_SessionRecorder(config, record_dir), _RECORDER_NAME)


class _SessionRecorder:
    def __init__(self, config: Any, record_dir: str) -> None:
        self._config = config
        self._record_dir = record_dir
        self._path: str | None = None
        self._pending: dict[str, dict[str, Any]] = {}
        self._collect_errors: set[str] = set()

    def pytest_sessionstart(self, session: Any) -> None:
        del session
        run_key = uuid.uuid4().hex
        self._path = os.path.join(self._record_dir, f'{run_key}.jsonl')
        params = self._config.invocation_params
        invocation_dir = str(params.dir)
        toplevel, head = _toplevel_and_head(invocation_dir)
        self._append({
            'kind': 'session',
            'run_key': run_key,
            'started_at': datetime.now(UTC).isoformat(),
            'args': [str(arg) for arg in params.args],
            'invocation_dir': invocation_dir,
            'rootdir': str(self._config.rootpath),
            'toplevel': toplevel,
            'head': head,
            'dirty_files': None if toplevel is None else _dirty_files(toplevel),
        })

    def pytest_runtest_logreport(self, report: Any) -> None:
        state = self._pending.setdefault(report.nodeid, {'outcome': 'pass', 'seconds': 0.0, 'detail': None})
        outcome = _phase_outcome(report)
        state['seconds'] += float(getattr(report, 'duration', 0.0) or 0.0)
        if _PRECEDENCE.index(outcome) < _PRECEDENCE.index(state['outcome']):
            state['outcome'] = outcome
            state['detail'] = _detail(report) if outcome in ('fail', 'error') else None
        if report.when == 'teardown' or report.when not in _PHASES:
            del self._pending[report.nodeid]
            self._append({'kind': 'test', 'nodeid': report.nodeid, **state})

    def pytest_collectreport(self, report: Any) -> None:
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

    def pytest_sessionfinish(self, session: Any, exitstatus: Any) -> None:
        del session
        self._append({'kind': 'finish', 'exitstatus': int(exitstatus)})

    def _append(self, line: dict[str, Any]) -> None:
        if self._path is None:
            return
        with open(self._path, 'a', encoding='utf-8') as handle:
            handle.write(json.dumps(line) + '\n')


def _phase_outcome(report: Any) -> str:
    if report.failed:
        return 'fail' if report.when == 'call' else 'error'
    if report.skipped:
        return 'skip'
    return 'pass'


def _detail(report: Any) -> str:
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
