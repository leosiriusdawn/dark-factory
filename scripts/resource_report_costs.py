"""The ``costs`` report: what verify runs and agent attempts cost, per project, role and host.

PRD ``plans/per-consumer-resource-recording-prd.md`` leaf 8. Each named project
root's runs.db is opened read-only. The project is that root, never a field of
the rows it holds. The report is rendered as text and JSON by
scripts/resource_report_costs_render.py.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import _checkout as _checkout
from resource_report_holds import RootStatus
from shared.project_layout import runs_db

__all__ = ['CostsReport', 'RootCosts', 'read_costs_report']


def _read_only(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f'{path.absolute().as_uri()}?mode=ro', uri=True)


@dataclass(frozen=True)
class RootCosts:
    """One root's runs.db, and whether it was read."""

    root: Path
    runs_db: Path
    status: RootStatus
    detail: str | None


@dataclass(frozen=True)
class CostsReport:
    roots: tuple[RootCosts, ...]
    since: datetime


def _read_root(root: Path, since: datetime) -> RootCosts:
    path = runs_db(root)
    if not path.is_file():
        return RootCosts(root, path, RootStatus.MISSING, None)
    try:
        conn = _read_only(path)
        try:
            conn.execute('SELECT name FROM sqlite_master').fetchall()
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return RootCosts(root, path, RootStatus.UNREADABLE, f'{type(exc).__name__}: {exc}')
    return RootCosts(root, path, RootStatus.READ, None)


def read_costs_report(roots: Sequence[Path], *, since: datetime) -> CostsReport:
    """What each of *roots* recorded at or after *since*, the roots in the order given."""
    return CostsReport(tuple(_read_root(root, since) for root in roots), since)
