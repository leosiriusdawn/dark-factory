"""What the nightly sweep said about each baseline link, read once from ``link_heal.db`` (PRD write-triage-shadow §4).

The audit pairs every baseline link of a shadow epoch with the EARLIEST
completed nightly examination of exactly that link: same project, child id,
parent id and both write-time text hashes, from a finished sweep run that was
not a ``--dry-run``. The lowest ``examinations.id`` breaks a tie, since it is
the ledger's durable identity. Nothing substitutes: not a later rating, not an
examination at other texts, not a plan run's. A verdict is taken only from the
adjudication the examination's adjudicator basis names; one made by an
adjudicator other than the expected one is DRIFTED, counted and never decisive.

The ledger is opened ``mode=ro`` through
:func:`fused_memory.maintenance.link_heal_ledger.open_read_only`, so the column
check that refuses an outdated ledger has one home. Both reads are synchronous:
a caller on the event loop runs them with ``asyncio.to_thread`` under its own
deadline.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Collection, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path

from fused_memory.maintenance.link_heal import (
    BELONGS_VERDICTS,
    MISFILE_VERDICTS,
    BasisSource,
    Verdict,
)
from fused_memory.maintenance.link_heal_ledger import (
    PENDING_STATES,
    LedgerOutdated,
    RunSource,
    open_read_only,
)

#: A pending heal, or a project's last sweep, older than this is overdue.
OVERDUE_AFTER = timedelta(hours=48)
#: Links per bounded query.
PAGE = 256

_PENDING_VALUES = tuple(sorted(state.value for state in PENDING_STATES))


class SweepEvidenceUnavailable(RuntimeError):
    """``link_heal.db`` cannot be read: missing, outdated or unreadable."""


class SweepRating(StrEnum):
    #: RELATED or UNRELATED: the link was wrong.
    WRONG = 'wrong'
    #: SAME, SUBSUMED, EXTENDS or CORRECTS: the link was useful.
    USEFUL = 'useful'
    UNCLEAR = 'unclear'
    #: Examined, but decided on a basis that carries no verdict over the two texts.
    VERDICTLESS = 'verdictless'
    #: No finished sweep has examined this exact link.
    MISSING = 'missing'
    #: Judged by an adjudicator other than the expected one.
    DRIFTED = 'drifted'


@dataclass(frozen=True, slots=True)
class BaselineLink:
    """One link a baseline decision made, at the texts it was made over."""

    project_id: str
    child_id: str
    parent_id: str
    child_sha256: str
    parent_sha256: str


@dataclass(frozen=True, slots=True)
class AdjudicatorFingerprint:
    """The sweep adjudicator: its model and prompt version (``None`` on a legacy row)."""

    model: str
    prompt_sha256: str | None


@dataclass(frozen=True, slots=True)
class SweepMatch:
    """*link* with the earliest exact examination, or MISSING with no identity."""

    link: BaselineLink
    rating: SweepRating
    examination_id: int | None = None
    run_id: str | None = None
    verdict: Verdict | None = None
    fingerprint: AdjudicatorFingerprint | None = None

    @property
    def corrects(self) -> bool:
        """Whether the sweep judged the child a correction of its parent."""
        return self.verdict is Verdict.CORRECTS


@dataclass(frozen=True, slots=True)
class ProjectBacklog:
    """One project's repair backlog: overdue pending heals, and how recent its last sweep is."""

    project_id: str
    overdue_heals: int
    last_sweep_finished_at: datetime | None
    sweep_overdue: bool


def _open(ledger_path: Path) -> sqlite3.Connection:
    if not ledger_path.is_file():
        raise SweepEvidenceUnavailable(f'no link-heal ledger at {ledger_path}')
    try:
        return open_read_only(ledger_path)
    except LedgerOutdated as exc:
        raise SweepEvidenceUnavailable(str(exc)) from exc
    except sqlite3.Error as exc:
        raise SweepEvidenceUnavailable(f'link-heal ledger {ledger_path} unreadable: {exc}') from exc


#: The earliest qualifying examination of each wanted link, with the adjudication it names.
#: Binds, in order: the wanted rows, the sweep source, the adjudicator basis.
_FIRST_SQL = """
WITH wanted(ord, project_id, child_id, parent_id, child_sha256, parent_sha256) AS (VALUES {rows})
SELECT wanted.ord, e.id AS examination_id, e.run_id, e.basis_source,
       a.id AS adjudication_id, a.verdict, a.model, a.prompt_sha256
FROM wanted
JOIN examinations AS e ON e.id = (
    SELECT MIN(x.id) FROM examinations AS x
    JOIN runs AS r ON r.run_id = x.run_id
    JOIN snapshots AS cs ON cs.id = x.child_snapshot_id
    JOIN snapshots AS ps ON ps.id = x.parent_snapshot_id
    WHERE x.project_id = wanted.project_id AND x.child_id = wanted.child_id
      AND x.parent_id = wanted.parent_id
      AND cs.content_sha256 = wanted.child_sha256 AND ps.content_sha256 = wanted.parent_sha256
      AND r.source = ? AND r.finished_at IS NOT NULL AND r.dry_run = 0
)
LEFT JOIN adjudications AS a
    ON e.basis_source = ? AND a.id = CAST(e.basis_key AS INTEGER)
"""


def first_examinations(
    ledger_path: Path,
    links: Sequence[BaselineLink],
    *,
    expected: AdjudicatorFingerprint,
) -> list[SweepMatch]:
    """One :class:`SweepMatch` per link of *links*, in their order.

    Raises ``ValueError`` on a duplicate link (its answer would be ambiguous)
    and :class:`SweepEvidenceUnavailable` when the ledger cannot be read.
    """
    if len(set(links)) != len(links):
        raise ValueError('duplicate baseline links in one sweep-evidence read')
    with closing(_open(ledger_path)) as conn:
        try:
            matches: list[SweepMatch] = []
            for start in range(0, len(links), PAGE):
                matches.extend(_page(conn, links[start:start + PAGE], expected))
            return matches
        except sqlite3.Error as exc:
            raise SweepEvidenceUnavailable(f'link-heal ledger {ledger_path} unreadable: {exc}') from exc


def _page(
    conn: sqlite3.Connection, links: Sequence[BaselineLink], expected: AdjudicatorFingerprint,
) -> list[SweepMatch]:
    params: list[object] = []
    for ordinal, link in enumerate(links):
        params.extend((
            ordinal, link.project_id, link.child_id, link.parent_id,
            link.child_sha256, link.parent_sha256,
        ))
    sql = _FIRST_SQL.format(rows=', '.join('(?, ?, ?, ?, ?, ?)' for _ in links))
    rows = conn.execute(sql, (*params, RunSource.SWEEP.value, BasisSource.ADJUDICATOR.value))
    found = {row['ord']: row for row in rows}
    return [
        _match(link, found.get(ordinal), expected) for ordinal, link in enumerate(links)
    ]


def _match(
    link: BaselineLink, row: sqlite3.Row | None, expected: AdjudicatorFingerprint,
) -> SweepMatch:
    if row is None:
        return SweepMatch(link, SweepRating.MISSING)
    identity = {'examination_id': row['examination_id'], 'run_id': row['run_id']}
    if row['basis_source'] != BasisSource.ADJUDICATOR.value:
        return SweepMatch(link, SweepRating.VERDICTLESS, **identity)
    if row['adjudication_id'] is None:
        raise SweepEvidenceUnavailable(
            f'link-heal examination {row["examination_id"]} names an adjudication '
            'the ledger does not hold',
        )
    verdict = Verdict(row['verdict'])
    fingerprint = AdjudicatorFingerprint(row['model'], row['prompt_sha256'])
    rating = SweepRating.DRIFTED if fingerprint != expected else _rating(verdict)
    return SweepMatch(link, rating, verdict=verdict, fingerprint=fingerprint, **identity)


def _rating(verdict: Verdict) -> SweepRating:
    if verdict in MISFILE_VERDICTS:
        return SweepRating.WRONG
    if verdict in BELONGS_VERDICTS:
        return SweepRating.USEFUL
    return SweepRating.UNCLEAR


def repair_backlog(
    ledger_path: Path, *, projects: Collection[str], now: datetime,
) -> Mapping[str, ProjectBacklog]:
    """Each project's pending heals older than :data:`OVERDUE_AFTER` and its latest
    finished sweep without ``--dry-run``; a sweep run with no recorded project
    scope covers every project."""
    with closing(_open(ledger_path)) as conn:
        try:
            return {
                project_id: _backlog(conn, project_id, now) for project_id in sorted(set(projects))
            }
        except sqlite3.Error as exc:
            raise SweepEvidenceUnavailable(f'link-heal ledger {ledger_path} unreadable: {exc}') from exc


def _backlog(conn: sqlite3.Connection, project_id: str, now: datetime) -> ProjectBacklog:
    pending = conn.execute(
        f'SELECT at FROM actions WHERE project_id = ? AND basis_source != ? '
        f'AND state IN ({", ".join("?" for _ in _PENDING_VALUES)})',
        (project_id, BasisSource.UNDO.value, *_PENDING_VALUES),
    )
    overdue = sum(1 for (at,) in pending if now - datetime.fromisoformat(at) > OVERDUE_AFTER)
    last = _last_sweep(conn, project_id)
    return ProjectBacklog(
        project_id=project_id,
        overdue_heals=overdue,
        last_sweep_finished_at=last,
        sweep_overdue=last is None or now - last > OVERDUE_AFTER,
    )


def _last_sweep(conn: sqlite3.Connection, project_id: str) -> datetime | None:
    rows = conn.execute(
        'SELECT finished_at, projects_json FROM runs WHERE source = ? '
        'AND finished_at IS NOT NULL AND dry_run = 0',
        (RunSource.SWEEP.value,),
    )
    finished = [
        datetime.fromisoformat(finished_at)
        for finished_at, projects_json in rows
        if projects_json is None or project_id in json.loads(projects_json)
    ]
    return max(finished, default=None)
