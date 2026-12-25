"""``orchestrator known-red list | clear``: the known-red book's open entries, read and cleared on runs.db.

Contract: plans/rotating-merge-test-schedule-prd.md §6.11 (Surfaces). Both commands work on the
tables of ``config.project_root``'s runs.db and need no running orchestrator: a clear writes
the tables and its own ``cleared`` event rows, and the running book drops the entries at its
next tick.
"""
from __future__ import annotations

import getpass
import json
import sys
from datetime import UTC, datetime

import click
from shared.project_layout import runs_db

from orchestrator.cli_config import pass_config
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType

#: The run id of the event rows an operator clear writes.
CLI_RUN_ID = 'known-red-cli'


@click.group('known-red')
def known_red_group() -> None:
    """The known-red book: checks failing on main, since which commit, owned by which fix task."""


def _open_items(config: OrchestratorConfig) -> list[dict]:
    # Deferred: the known-red modules pull in the merge lane (git_ops, verify, ...), which
    # ``orchestrator.cli`` must not load at import time (tests/repo_guards/test_deferred_import_gate.py).
    from orchestrator.merge_lane.known_red import KnownRedLoadError, status_entries
    from orchestrator.merge_lane.known_red_store import KnownRedStore

    db = runs_db(config.project_root)
    if not db.exists():
        return []
    try:
        loaded = KnownRedStore(db).load()
    except KnownRedLoadError as exc:
        click.echo(f'Error: the known-red book cannot be read: {exc}', err=True)
        sys.exit(1)
    return status_entries((row.entry for row in loaded.rows if row.is_open), datetime.now(UTC))


@known_red_group.command('list')
@click.option('--json', 'as_json', is_flag=True, help='Print the open entries as a JSON list.')
@pass_config()
def list_command(*, config: OrchestratorConfig, as_json: bool) -> None:
    """Print the open entries, one per (episode, file)."""
    items = _open_items(config)
    if as_json:
        click.echo(json.dumps(items, indent=2))
        return
    if not items:
        click.echo('known-red book: no open entries')
        return
    for item in items:
        click.echo(
            f"{item['file']}  first red {item['first_red_sha']}  age {item['age_secs']}s  "
            f"fix task {item['fix_task_id'] or '-'}  passed over {item['passed_over']}",
        )
        for test_id in item['test_ids']:
            click.echo(f'    {test_id}')


@known_red_group.command('clear')
@click.argument('file')
@click.option('--test-id', default=None, help='Clear only this module-relative test id of FILE.')
@click.option('--reason', required=True, help='Why the entries are cleared; recorded on the rows.')
@click.option('--by', 'by', default=None, help='The operator clearing them (default: the OS user).')
@pass_config()
def clear_command(
    file: str, *, config: OrchestratorConfig, test_id: str | None, reason: str, by: str | None,
) -> None:
    """Clear the open entries of FILE (or of one test) with reason OPERATOR."""
    # Deferred for the same reason as in _open_items.
    from orchestrator.merge_lane.known_red import (
        ClearReason,
        KnownRedWriteError,
        Transition,
        group_by_episode_file,
        known_red_event_data,
    )
    from orchestrator.merge_lane.known_red_store import KnownRedStore

    if not reason.strip():
        raise click.BadParameter('a reason text is required', param_hint='--reason')
    operator = by or getpass.getuser()
    db = runs_db(config.project_root)
    try:
        cleared = () if not db.exists() else KnownRedStore(db).clear_open(
            file, test_id=test_id, reason=ClearReason.OPERATOR, by=operator, note=reason, at=datetime.now(UTC),
        )
    except KnownRedWriteError as exc:
        click.echo(f'Error: the known-red book cannot be written: {exc}', err=True)
        sys.exit(1)
    if not cleared:
        target = file if test_id is None else f'{file} ({test_id})'
        click.echo(f'Error: no open known-red entry for {target}', err=True)
        sys.exit(1)
    events = EventStore(db, CLI_RUN_ID)
    entries = [row.entry for row in cleared]
    for group in group_by_episode_file(entries):
        data = known_red_event_data(Transition.CLEARED, group, reason=ClearReason.OPERATOR, by=operator)
        events.emit(EventType.main_known_red, task_id=data['fix_task_id'], data=data)
    click.echo(f'cleared {len(entries)} known-red entr{"y" if len(entries) == 1 else "ies"} of {file}')
