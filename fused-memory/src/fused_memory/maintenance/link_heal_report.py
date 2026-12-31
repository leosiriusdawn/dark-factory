"""Rendering one link-heal sweep run's records as a JSON and Markdown report.

The renderer is pure and writes no files: the sweep decides what a run did,
builds a :class:`SweepRunView` of it, and writes what :func:`render_run_report`
returns. The records themselves stay in the ledger; a report counts them and
names the ledger rows they are read from.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from fused_memory.maintenance.link_heal import RunCounts
from fused_memory.maintenance.link_heal_executor import undo_command
from fused_memory.maintenance.link_heal_ledger import (
    ActionRow,
    ActionState,
    CandidateRecord,
    SweptWindow,
    UnreadLink,
)
from fused_memory.maintenance.link_heal_store import parse_record_time

SWEEP_REPORT_FORMAT = 'link-heal-sweep-report/2'

#: A cell of a record with no verdict, no applied action, or no staged heal.
NONE_CELL = 'none'


class WritesWithheld(StrEnum):
    """Why a sweep made no apply run."""

    #: ``link_heal.writes`` is false.
    WRITES_OFF = 'writes_off'
    #: The run was asked for with ``--dry-run``; outranks :attr:`WRITES_OFF`.
    DRY_RUN = 'dry_run'
    #: No calibration of the adjudicator's model and prompt version exists.
    UNCALIBRATED = 'uncalibrated'
    #: The latest calibration of the adjudicator's model and prompt version failed.
    CALIBRATION_FAILED = 'calibration_failed'
    #: The sweep's own plan run stopped, so its examinations were not recorded.
    PLAN_STOPPED = 'plan_stopped'

    @property
    def is_dry_run(self) -> bool:
        return self in (WritesWithheld.WRITES_OFF, WritesWithheld.DRY_RUN)


@dataclass(frozen=True)
class LedgerRun:
    """A ledger run by id, with the counts it disclosed."""

    run_id: str
    counts: RunCounts

    def as_json(self) -> dict[str, Any]:
        return {'run_id': self.run_id, 'counts': self.counts.as_json()}


@dataclass(frozen=True)
class CalibrationStatus:
    """The calibration a sweep's writes were gated on: the adjudicator it asked
    for, and the latest calibration of it, if any."""

    model: str
    prompt_sha256: str
    calibration_run_id: str | None
    passed: bool

    def __post_init__(self) -> None:
        if self.passed and self.calibration_run_id is None:
            raise ValueError('a passed calibration names its calibration run')

    def as_json(self) -> dict[str, Any]:
        return {
            'model': self.model,
            'prompt_sha256': self.prompt_sha256,
            'calibration_run_id': self.calibration_run_id,
            'passed': self.passed,
        }


@dataclass(frozen=True)
class SweepRunView:
    """Everything one sweep run's report says: its plan run and records, its apply
    run or why it made none, its window in each project and its calibration, and the
    ledger.

    *carried* are the records of the heals an earlier plan run staged that this
    run's plan or apply run acted on (applied, failed, skipped, withheld or
    superseded), so the counts cover every heal the run acted on, not only those
    of the links its own windows examined.

    *apply_actions* are the heal rows the apply run itself executed, in any state.

    *revisited* are the earlier sweep heals that ended withheld, stale or failed
    whose link this run set out to re-read whatever its windows admitted (task
    9602), taken before the run: they include links whose read then failed, that
    no longer read as a link, or that the adjudication cap left unexamined.

    *unread* are the links this run could not read, each with how many sweeps
    running have failed to read it, a dry run not counted.
    """

    plan: LedgerRun
    apply: LedgerRun | None
    records: tuple[CandidateRecord, ...]
    windows: tuple[SweptWindow, ...]
    calibration: CalibrationStatus
    withheld: WritesWithheld | None
    ledger_path: Path
    carried: tuple[CandidateRecord, ...] = ()
    apply_actions: tuple[ActionRow, ...] = ()
    revisited: tuple[ActionRow, ...] = ()
    unread: tuple[UnreadLink, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'records', tuple(self.records))
        object.__setattr__(self, 'windows', tuple(self.windows))
        object.__setattr__(self, 'carried', tuple(self.carried))
        object.__setattr__(self, 'apply_actions', tuple(self.apply_actions))
        object.__setattr__(self, 'revisited', tuple(self.revisited))
        object.__setattr__(self, 'unread', tuple(self.unread))
        if (self.apply is None) == (self.withheld is None):
            raise ValueError('a sweep run has an apply run exactly when no write was withheld')
        if self.apply is None:
            if self.apply_actions:
                raise ValueError(
                    'only an apply run executes actions; sweep run '
                    f'{self.plan.run_id} made none but was given apply actions',
                )
            return
        strangers = sorted({
            row.executed_run_id or 'none' for row in self.apply_actions
            if row.executed_run_id != self.apply.run_id
        })
        if strangers:
            raise ValueError(
                f'apply actions are those apply run {self.apply.run_id} executed; '
                f'some were executed by {", ".join(strangers)}',
            )

    @property
    def undo_run_id(self) -> str | None:
        """The run to undo: the apply run, once it applied a heal."""
        if self.apply is None or self.apply.counts.applied == 0:
            return None
        return self.apply.run_id

    @property
    def runs(self) -> tuple[LedgerRun, ...]:
        return (self.plan,) if self.apply is None else (self.plan, self.apply)

    def withheld_heals(self) -> dict[str, Any]:
        """How many heals the run withheld as uncalibrated, and the earliest creation
        time among their children: a ``sweep --since`` from it re-examines them all."""
        withheld = [
            record for record in (*self.records, *self.carried)
            if record.action_state is ActionState.WITHHELD_UNCALIBRATED
        ]
        created = [parse_record_time(record.before_child.created_at) for record in withheld]
        known = [time for time in created if time is not None]
        return {
            'count': sum(run.counts.withheld_uncalibrated for run in self.runs),
            'oldest_child_created_at': min(known).isoformat() if known else None,
        }


def render_run_report(view: SweepRunView) -> tuple[str, str]:
    """The report's JSON text and Markdown page; the same view renders the same bytes."""
    document = _document(view)
    return json.dumps(document, sort_keys=True, indent=2) + '\n', _markdown(view, document)


def report_paths(reports_dir: Path, now: datetime, plan_run_id: str) -> tuple[Path, Path]:
    """Where a sweep run's JSON and Markdown reports go, dated by *now*'s UTC day."""
    if now.tzinfo is None:
        raise ValueError(f'a report is dated by a timezone-aware now; got {now.isoformat()}')
    stem = f'link-heal-sweep-{now.astimezone(UTC).date().isoformat()}-{plan_run_id[:8]}'
    return reports_dir / f'{stem}.json', reports_dir / f'{stem}.md'


_CROSS_TAB_KEYS = ('project', 'decision', 'verdict', 'action_taken', 'action_state')


def _cells(record: CandidateRecord) -> tuple[str, str, str, str, str]:
    return (
        record.project_id,
        record.decision.value,
        NONE_CELL if record.verdict is None else record.verdict.value,
        NONE_CELL if record.action_taken is None else record.action_taken.value,
        NONE_CELL if record.action_state is None else record.action_state.value,
    )


def run_headline(view: SweepRunView) -> dict[str, Any]:
    """The facts a run's report leads with: its runs, its windows and its writes."""
    return {
        'plan_run_id': view.plan.run_id,
        'apply_run_id': None if view.apply is None else view.apply.run_id,
        'undo_run_id': view.undo_run_id,
        'windows': {
            swept.project_id: {
                'since': swept.window.since.isoformat(),
                'until': swept.window.until.isoformat(),
                'complete': swept.complete,
            }
            for swept in view.windows
        },
        'writes': {
            'mode': _writes_mode(view),
            'withheld': None if view.withheld is None else view.withheld.value,
        },
        'withheld_heals': view.withheld_heals(),
        'revisited': _revisited(view),
        'unread': _unread(view),
    }


def _document(view: SweepRunView) -> dict[str, Any]:
    return {
        'format': SWEEP_REPORT_FORMAT,
        **run_headline(view),
        'calibration': view.calibration.as_json(),
        'runs': {
            'plan': view.plan.as_json(),
            'apply': None if view.apply is None else view.apply.as_json(),
        },
        'counts': _counts(view.records, view.carried),
        'actions_taken': _actions_taken(view),
        'escapes': {
            'filed': [
                {'run_id': run.run_id, **entry} for run in view.runs for entry in run.counts.escaped
            ],
            'would_escape': [
                {'run_id': run.run_id, 'anchor': anchor}
                for run in view.runs
                for anchor in run.counts.would_escape
            ],
        },
        'records_ref': {
            'ledger': str(view.ledger_path),
            'plan_run_id': view.plan.run_id,
            'apply_run_id': None if view.apply is None else view.apply.run_id,
        },
    }


_ACTION_KEYS = ('project', 'action', 'state')
_REVISIT_KEYS = ('project', 'state')


def _count_rows(keys: Sequence[str], cells: Counter[tuple[str, ...]]) -> list[dict[str, Any]]:
    """One row per cell of *cells*, in cell order: *keys* naming its parts, plus its count."""
    return [
        {**dict(zip(keys, cell, strict=True)), 'count': cells[cell]} for cell in sorted(cells)
    ]


def _revisited(view: SweepRunView) -> dict[str, Any]:
    """The earlier heals whose link the run set out to re-read, by project and state."""
    cells = Counter((row.planned.project_id, row.state.value) for row in view.revisited)
    return {
        'count': len(view.revisited),
        'rows': _count_rows(_REVISIT_KEYS, cells),
    }


def _unread(view: SweepRunView) -> dict[str, Any]:
    """How many of the links the run could not read the next sweeps re-read, how many they
    do not because only a dry run failed to read them, and which are given up on."""
    carried = [link for link in view.unread if link.carried]
    given_up = [link for link in view.unread if link.given_up]
    return {
        'carried': len(carried),
        'not_carried': len(view.unread) - len(carried) - len(given_up),
        'given_up': [
            {'project': link.project_id, 'child_id': link.child_id, 'failures': link.failures}
            for link in given_up
        ],
    }


def _actions_taken(view: SweepRunView) -> dict[str, Any] | None:
    """The apply run's own rows by project, action and state, and the heals it left."""
    if view.apply is None:
        return None
    cells = Counter(
        (row.planned.project_id, row.planned.action.value, row.state.value)
        for row in view.apply_actions
    )
    counts = view.apply.counts
    return {
        'apply_run_id': view.apply.run_id,
        'rows': _count_rows(_ACTION_KEYS, cells),
        'left_out_of_scope': dict(counts.left_out_of_scope),
        'left_dry_run_only': dict(counts.left_dry_run_only),
    }


def _writes_mode(view: SweepRunView) -> str:
    if view.withheld is None:
        return 'applied'
    return 'dry_run' if view.withheld.is_dry_run else 'withheld'


def _counts(
    records: Sequence[CandidateRecord], carried: Sequence[CandidateRecord],
) -> dict[str, Any]:
    cells = Counter(_cells(record) for record in (*records, *carried))
    by_project: dict[str, Counter[str]] = {}
    for (project, decision, _verdict, _action, _state), count in cells.items():
        by_project.setdefault(project, Counter())[decision] += count
    return {
        'records': len(records) + len(carried),
        'examined': len(records),
        'carried_from_earlier_plans': len(carried),
        'by_project': {project: dict(tally) for project, tally in by_project.items()},
        'by_verdict': dict(_tally(cells, 2)),
        'by_action': dict(_tally(cells, 3)),
        'by_action_state': dict(_tally(cells, 4)),
        'cross_tab': _count_rows(_CROSS_TAB_KEYS, cells),
    }


def _tally(cells: Mapping[tuple[str, ...], int], column: int) -> Counter[str]:
    tally: Counter[str] = Counter()
    for cell, count in cells.items():
        tally[cell[column]] += count
    return tally


def _markdown(view: SweepRunView, document: Mapping[str, Any]) -> str:
    plan_counts = view.plan.counts
    lines = [
        f'# Link-heal sweep {view.plan.run_id[:8]}',
        '',
        *_window_lines(document['windows']),
        f'- plan run: `{view.plan.run_id}`: examined {plan_counts.examined}, '
        f'staged {plan_counts.planned}, not enabled {plan_counts.not_enabled}, '
        f'superseded {plan_counts.superseded}, '
        f'adjudication failed {plan_counts.adjudication_failed}, '
        f'adjudication capped {plan_counts.adjudication_capped}, '
        f'read failed {plan_counts.read_failed}',
        f'- calibration: {_calibration_line(view.calibration)}',
        f'- Writes: {_writes_line(view)}',
        *([] if view.undo_run_id is None else [
            f'- Undo: `{undo_command(view.undo_run_id)}`',
        ]),
        f'- records: ledger `{view.ledger_path}`, plan run `{view.plan.run_id}`'
        + ('' if view.apply is None else f', apply run `{view.apply.run_id}`'),
        *_revisited_lines(document['revisited']),
        *_unread_lines(document['unread']),
        *([] if not view.carried else [
            f'- carried: {len(view.carried)} heal(s) staged by earlier plan runs that this '
            'run applied, withheld or superseded; the tables count them too',
        ]),
        '',
        '## Escapes',
        '',
        *(_escape_lines(document['escapes']) or ['None.']),
        '',
        *_actions_taken_lines(document['actions_taken']),
        *_project_tables(document['counts']['cross_tab']),
    ]
    return '\n'.join(lines)


def _window_lines(windows: Mapping[str, Mapping[str, Any]]) -> list[str]:
    return [
        f'- window: {project} `{window["since"]}` to `{window["until"]}`'
        + ('' if window['complete'] else ', incomplete')
        for project, window in windows.items()
    ]


def _revisited_lines(revisited: Mapping[str, Any]) -> list[str]:
    if not revisited['count']:
        return []
    named = ', '.join(
        f'{row["project"]} {row["state"]} {row["count"]}' for row in revisited['rows']
    )
    return [
        f'- revisited: {revisited["count"]} earlier heal(s) whose link this run set out '
        f'to re-read: {named}',
    ]


def _unread_lines(unread: Mapping[str, Any]) -> list[str]:
    return [
        *([] if not unread['carried'] else [
            f'- unread: {unread["carried"]} link(s) this run could not read; '
            'the next sweeps re-read them',
        ]),
        *([] if not unread['not_carried'] else [
            f'- unread, not carried: {unread["not_carried"]} link(s) this dry run could not '
            'read; a later sweep reads one only if its window admits it',
        ]),
        *(
            f'- given up: `{link["child_id"]}` in {link["project"]}, unread in '
            f'{link["failures"]} sweeps running; no longer carried: once its project\'s '
            'window completes, only a `sweep --since` from before its creation re-reads it'
            for link in unread['given_up']
        ),
    ]


def _calibration_line(calibration: CalibrationStatus) -> str:
    adjudicator = f'model `{calibration.model}`, prompt `{calibration.prompt_sha256}`'
    if calibration.calibration_run_id is None:
        return f'{adjudicator}: none'
    outcome = 'passed' if calibration.passed else 'failed'
    return f'{adjudicator}: {outcome} (run `{calibration.calibration_run_id}`)'


def _writes_line(view: SweepRunView) -> str:
    apply, withheld = view.apply, view.withheld
    if apply is not None:
        applied = f'applied: apply run `{apply.run_id}` applied {apply.counts.applied} heal(s)'
        withheld_heals = view.withheld_heals()
        if not withheld_heals['count']:
            return applied
        oldest = withheld_heals['oldest_child_created_at']
        return (
            f'{applied}, withheld {withheld_heals["count"]} heal(s) whose adjudicator is '
            f'uncalibrated' + ('' if oldest is None else f' (oldest child created {oldest})')
        )
    if withheld is not None and withheld.is_dry_run:
        return f'dry-run ({withheld})'
    return f'withheld ({withheld})'


_ACTIONS_TAKEN_NOTE = (
    "The per-project tables count this window's examinations and the heals carried "
    'from earlier plans, one row per examined link; this section counts the apply '
    "run's own ledger rows."
)
_LEFT_LABELS = (
    ('left_out_of_scope', "Left pending outside this run's projects"),
    ('left_dry_run_only', 'Left pending, staged only by a dry run'),
)


def _actions_taken_lines(taken: Mapping[str, Any] | None) -> list[str]:
    heading = ['## Actions this run took', '', _ACTIONS_TAKEN_NOTE, '']
    if taken is None:
        return [*heading, 'No apply run.', '']
    return [*heading, *_actions_table(taken['rows']), *_left_lines(taken), '']


def _actions_table(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    if not rows:
        return ['None.']
    return [
        '| project | action | state | count |',
        '|---|---|---|---|',
        *(
            f'| {row["project"]} | {row["action"]} | {row["state"]} | {row["count"]} |'
            for row in rows
        ),
    ]


def _left_lines(taken: Mapping[str, Any]) -> list[str]:
    lines = []
    for key, label in _LEFT_LABELS:
        left = taken[key]
        if left:
            named = ', '.join(f'{project} {count}' for project, count in sorted(left.items()))
            lines.append(f'{label}: {named}')
    return ['', *lines] if lines else []


def _escape_lines(escapes: Mapping[str, Sequence[Mapping[str, Any]]]) -> list[str]:
    return [
        *(
            f'- filed: `{entry["anchor"]}` as `{entry["escalation_id"]}` (run `{entry["run_id"][:8]}`)'
            for entry in escapes['filed']
        ),
        *(
            f'- would escape: `{entry["anchor"]}` (run `{entry["run_id"][:8]}`)'
            for entry in escapes['would_escape']
        ),
    ]


def _project_tables(cross_tab: Iterable[Mapping[str, Any]]) -> list[str]:
    rows_by_project: dict[str, list[Mapping[str, Any]]] = {}
    for row in cross_tab:
        rows_by_project.setdefault(row['project'], []).append(row)
    if not rows_by_project:
        return ['No links were examined.', '']
    lines: list[str] = []
    for project in sorted(rows_by_project):
        lines += [
            f'## {project}',
            '',
            '| decision | verdict | action | action state | count |',
            '|---|---|---|---|---|',
            *(
                f'| {row["decision"]} | {row["verdict"]} | {row["action_taken"]} '
                f'| {row["action_state"]} | {row["count"]} |'
                for row in rows_by_project[project]
            ),
            '',
        ]
    return lines
