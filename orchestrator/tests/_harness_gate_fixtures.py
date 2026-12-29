"""Builders shared by the harness-gate would-take tests: a manifest, a fake guard, committed changes and an event store."""
from __future__ import annotations

import shlex
import subprocess
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, NamedTuple

from _orch_helpers import git_env_with_ceiling

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_lane.harness_gate_would_take import MANIFEST_PATH
from orchestrator.verify import PIPELINE_GUARD_SCRIPT

_FAKE_GUARD = """#!/usr/bin/env bash
printf '%s\\n' "$*" >> {log}
listed=({listed})
if [ "$1" = "--list" ]; then
  sleep {list_sleep}
  printf '%s\\n' "${{listed[@]}}"
  exit {list_rc}
fi
if [ "$1" = "requires-full-gate" ]; then
  shift
  {rfg_override}
  for arg in "$@"; do
    for known in "${{listed[@]}}"; do
      if [ "$arg" = "$known" ]; then echo "$arg"; exit 0; fi
    done
    if [[ "$arg" =~ ^tests/infra/[^/]*\\.(sh|py)$ ]]; then echo "$arg"; exit 0; fi
  done
  exit 1
fi
exit 2
"""


def write_manifest(root: Path, lines: Iterable[str]) -> Path:
    """Write *lines* as the harness-lane manifest under *root*, returning its path."""
    path = root / MANIFEST_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(''.join(f'{line}\n' for line in lines), encoding='utf-8')
    return path


def write_fake_guard(
    root: Path,
    *,
    listed: Iterable[str],
    log_path: Path,
    list_rc: int = 0,
    list_sleep_secs: float = 0,
    rfg_rc: int | None = None,
) -> Path:
    """An executable guard: `--list` prints *listed*; `requires-full-gate` models reify's #5256 glob.

    Every call appends its argv as one line to the absolute *log_path*.
    """
    script = root / PIPELINE_GUARD_SCRIPT
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(_FAKE_GUARD.format(
        log=shlex.quote(str(log_path.resolve())),
        listed=' '.join(shlex.quote(path) for path in listed),
        list_sleep=list_sleep_secs,
        list_rc=list_rc,
        rfg_override='' if rfg_rc is None else f'exit {rfg_rc}',
    ), encoding='utf-8')
    script.chmod(0o755)
    return script


def guard_calls(log_path: Path) -> list[str]:
    """The argv lines the fake guard logged, oldest first; none when it never ran."""
    if not log_path.exists():
        return []
    return log_path.read_text(encoding='utf-8').splitlines()


def commit_files(repo: Path, files: Mapping[str, str]) -> str:
    """Write *files* into *repo*, commit everything on disk (modes included) and return the new HEAD sha."""
    for relpath, text in files.items():
        target = repo / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding='utf-8')
    env = git_env_with_ceiling(repo)
    for args in (['add', '-A'], ['commit', '-q', '-m', f'commit {sorted(files)}']):
        subprocess.run(['git', *args], cwd=repo, env=env, check=True, capture_output=True, text=True)
    head = subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=repo, env=env, check=True, capture_output=True, text=True,
    )
    return head.stdout.strip()


class EmittedEvent(NamedTuple):
    event_type: EventType
    task_id: str | None
    role: str | None
    data: dict[str, Any]


class RecordingEventStore(EventStore):
    """An EventStore that keeps every emit in ``events`` and opens no sqlite file."""

    def __init__(self, run_id: str = 'hgw-run') -> None:
        object.__init__(self)
        self.run_id = run_id
        self.events: list[EmittedEvent] = []

    def emit(
        self,
        event_type: EventType,
        *,
        task_id: str | None = None,
        phase: str | None = None,
        role: str | None = None,
        data: dict | None = None,
        cost_usd: float | None = None,
        duration_ms: int | None = None,
    ) -> int | None:
        self.events.append(EmittedEvent(event_type, task_id, role, dict(data or {})))
        return len(self.events)

    def would_takes(self) -> list[dict[str, Any]]:
        """The data of every merge_gate_would_take row, oldest first."""
        return [event.data for event in self.events if event.event_type == EventType.merge_gate_would_take]
