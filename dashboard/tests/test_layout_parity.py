"""Every dashboard store path is the one ``shared.project_layout`` derives (S14 κ, B2).

The dashboard reads per-project stores (runs.db, the escalation queue) out of
every root it knows, and reads the known-roots list from the environment.
``shared/src/shared/project_layout.py`` is the one home of those derivations,
so each case below compares the dashboard's answer with the layout's for two
roots. The project_dbs helpers take a layout locator, a function of the root,
rather than a relative path of their own (task 6722).
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path

import pytest
from shared.project_layout import escalation_queue_dir, known_project_roots, runs_db

from dashboard.config import DashboardConfig
from dashboard.data.db import DbPool
from dashboard.data.escalation_corpus import QueueKind, corpus_queues
from dashboard.project_dbs import _project_scoped_dbs_labeled, roots_without_file


@pytest.fixture()
def roots(tmp_path: Path) -> tuple[Path, Path]:
    a, b = tmp_path / 'a', tmp_path / 'b'
    for root in (a, b):
        root.mkdir()
    return a.resolve(), b.resolve()


def _config(roots: tuple[Path, Path]) -> DashboardConfig:
    a, b = roots
    return DashboardConfig(project_root=a, known_project_roots=[b])


def test_config_store_paths_are_the_layouts(roots):
    a, _ = roots
    config = _config(roots)

    assert config.runs_db == runs_db(a)
    assert config.escalations_dir == escalation_queue_dir(a)


def test_every_orchestrator_queue_is_the_layouts(roots):
    queues = [q for q in corpus_queues(_config(roots)) if q.kind is QueueKind.ORCHESTRATOR]

    assert [(q.directory, q.runs_db) for q in queues] == [
        (escalation_queue_dir(root), runs_db(root)) for root in roots
    ]


async def test_project_dbs_helpers_take_a_layout_locator(roots):
    a, b = roots
    config = _config(roots)
    runs_db(a).parent.mkdir(parents=True)
    sqlite3.connect(runs_db(a)).close()

    assert roots_without_file(config, runs_db) == frozenset({str(b)})

    pool = DbPool()
    try:
        labeled = dict(await _project_scoped_dbs_labeled(config, pool, runs_db))
    finally:
        await pool.close_all()
    assert set(labeled) == {str(a), str(b)}
    assert labeled[str(a)] is not None
    assert labeled[str(b)] is None


def test_known_project_roots_env_is_parsed_by_the_layout(roots, monkeypatch):
    a, b = roots
    monkeypatch.setenv('DASHBOARD_PROJECT_ROOT', str(a))
    monkeypatch.setenv('DASHBOARD_KNOWN_PROJECT_ROOTS', f' {a} , ,{b}')

    config = DashboardConfig.from_env()

    assert config.known_project_roots == [p.resolve() for p in known_project_roots(os.environ)]
    assert config.known_project_roots == [a, b]
