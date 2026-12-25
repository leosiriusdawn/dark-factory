"""``orchestrator landing-probe``: run a probe pass by hand and read the probe's store as JSON.

``run`` is a manual pass or backfill, whether or not ``landing_test_probe.enabled``
is set; it takes the same single-flight lock as the harness's service, so it
skips while a pass is running. The read commands print the store at
``shared/src/shared/project_layout.py::landing_test_probe_db``: one JSON object
for ``landing``, one JSON line per row for the rest. They never create it: with
no store, ``landing`` exits 1 and the rest print nothing. Enums print as their
values and datetimes as ISO 8601 with their offset. What the rows mean is
docs/landing-test-probe.md.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import sys
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import click
from shared.project_layout import landing_test_probe_db

from orchestrator.cli_config import pass_config
from orchestrator.config import OrchestratorConfig
from orchestrator.landing_probe.probe import run_landing_probe_pass
from orchestrator.landing_probe.store import LandingProbeStore

__all__ = ['landing_probe_cli']


@click.group('landing-probe')
def landing_probe_cli() -> None:
    """Probe landings' pre-edit tests against the landed source; read what was recorded."""


@landing_probe_cli.command('run')
@click.option('--limit', type=click.IntRange(min=1), default=None,
              help='Most landings to probe in this pass (default: landing_test_probe.max_landings_per_pass).')
@pass_config()
def run_command(limit: int | None, config: OrchestratorConfig) -> None:
    """Run one probe pass now and print its report."""
    report = asyncio.run(run_landing_probe_pass(
        Path(config.project_root),
        config.landing_test_probe,
        main_branch=config.git.main_branch,
        now=datetime.now(UTC),
        limit=limit,
    ))
    _echo(report)


@landing_probe_cli.command('landing')
@click.argument('merge_sha')
@pass_config()
def landing_command(merge_sha: str, config: OrchestratorConfig) -> None:
    """Print the landing recorded for MERGE_SHA and its per-function results."""
    store = _existing_store(config)
    probed = store.landing(merge_sha) if store is not None else None
    if probed is None:
        click.echo(f'No landing recorded for {merge_sha} in {_store_path(config)}', err=True)
        sys.exit(1)
    _echo(probed)


@landing_probe_cli.command('tests')
@click.option('--file', 'file_path', default=None, help='Only the functions of this repo-relative test file.')
@pass_config()
def tests_command(file_path: str | None, config: OrchestratorConfig) -> None:
    """One line per test function: landings probed, landings broken, broken ones by exception type."""
    if (store := _existing_store(config)) is not None:
        for summary in store.test_function_summary(file_path):
            _echo(summary)


@landing_probe_cli.command('files')
@pass_config()
def files_command(config: OrchestratorConfig) -> None:
    """One line per test file: landings probed, landings broken, broken results by exception type."""
    if (store := _existing_store(config)) is not None:
        for summary in store.test_file_summary():
            _echo(summary)


@landing_probe_cli.command('exceptions')
@pass_config()
def exceptions_command(config: OrchestratorConfig) -> None:
    """One line per exception type with its count of broken results."""
    if (store := _existing_store(config)) is not None:
        for exc_type, count in store.exception_type_counts().items():
            _echo({'exc_type': exc_type, 'count': count})


def _store_path(config: OrchestratorConfig) -> Path:
    return landing_test_probe_db(Path(config.project_root))


def _existing_store(config: OrchestratorConfig) -> LandingProbeStore | None:
    """The project's store, or None when no pass has made it; a read never creates one."""
    path = _store_path(config)
    return LandingProbeStore(path) if path.is_file() else None


def _echo(value: Any) -> None:
    click.echo(json.dumps(_jsonable(value), default=_json_default))


def _jsonable(value: Any) -> Any:
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _jsonable(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, Mapping):
        return {key: _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def _json_default(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f'{type(value).__name__} is not JSON serialisable')
