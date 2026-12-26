"""Builders the selection-recall tests share: orchestrator/tests/test_selection_recall.py, for the metric layer,
and scripts/tests/test_selection_recall_weekly.py, for the report around it (task 8396).

It lives in ``cross_suite_helpers/`` so both suites read one copy; see ``_fake_t3_server.py`` for why.

:class:`RecallScene` is a real project, one week's worth of evidence: a git tree with
one verify module, two task-role verifies that narrowed it, two landings, a
main-health red on task B, a host skew on ``laptop``, four merge-gate reds (two det
on task A, one flaky on task B, one unconfirmable on ``laptop``), and an outcome store
holding one red task-stage run.
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from shared.project_layout import runs_db, verify_outcomes_db

from orchestrator.config import ModuleConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.flake_ledger import (
    FlakeCallSite,
    FlakeOccurrenceRow,
    FlakeSuppression,
    FlakeVerdict,
    record_flake_occurrence,
)
from orchestrator.red_node_attribution import DiffCause, RedNodeAttribution
from orchestrator.selection_recall import WeeklyMetrics, weekly_metrics
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import VerifySite, workflow_verify_event_data
from orchestrator.verify_outcome_store import NodeExecution, Outcome, RunIdentity, Stage, record_leg
from orchestrator.verify_plan import derive_verify_plan
from orchestrator.verify_selection import (
    FLOOR_SELECTOR,
    LegDisposition,
    LegSelection,
    SelectedFile,
    SelectionReason,
    SelectorContext,
    SelectorMode,
    TaskSelectionRecord,
)

AT = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
TOUCHED = 'orchestrator/tests/test_touched.py'
OTHER = 'orchestrator/tests/test_other.py'
SIBLING = 'shared/tests/test_sibling.py'
COLD = 'orchestrator/tests/test_cold.py'


def occurrence(*, task_id: str = '8403', runner: str = 'laptop', observed_at: datetime = AT) -> FlakeOccurrenceRow:
    return FlakeOccurrenceRow(
        id=1, observed_at=observed_at.isoformat(), test_id='tests/test_other.py::test_x', project_id='dark_factory',
        verdict='fails_in_isolation', call_site='merge_gate', runner=runner, merge_sha='m' * 40, task_id=task_id,
        psi_cpu_some10=None, detail='{}',
    )


def attribution(
    occurrence_id: int,
    *,
    merge_sha: str = 'm1',
    test_file: str | None = OTHER,
    skipped: bool | None = True,
    cause: DiffCause | None = DiffCause.DET,
    would_skip: bool | None = None,
) -> RedNodeAttribution:
    return RedNodeAttribution(
        occurrence_id=occurrence_id, task_id='8403', merge_sha=merge_sha, observed_at=AT.isoformat(),
        test_file=test_file, prev_role_plan_id=None if skipped is None else 5, skipped_at_prev_role=skipped,
        skip_reason_at_prev_role=None if skipped is None else (
            SelectionReason.NARROWED_OUT if skipped else SelectionReason.TOUCHED_KEPT
        ),
        diff_caused=cause,
        would_skip_at_prev_role=would_skip,
        would_reason_at_prev_role=None if would_skip is None else (
            SelectionReason.UNREACHABLE if would_skip else SelectionReason.WINDOW_KEPT
        ),
    )


def narrowed_verify() -> TaskSelectionRecord:
    return TaskSelectionRecord(FLOOR_SELECTOR, (
        LegSelection('orchestrator', LegDisposition.RAN_NARROWED, (SelectedFile(TOUCHED, SelectionReason.TOUCHED_KEPT),)),
        LegSelection('shared', LegDisposition.NOT_RUN),
    ))


def logged_verify() -> TaskSelectionRecord:
    """narrowed_verify's legs under a logging selector that would also keep OTHER and would skip COLD."""
    selector = SelectorContext(
        'task-c1-v1', SelectorMode.LOG, 'g' * 40, 'r' * 64, 28,
        would_select=(LegSelection('orchestrator', LegDisposition.RAN_NARROWED, (
            SelectedFile(TOUCHED, SelectionReason.TOUCHED_KEPT), SelectedFile(OTHER, SelectionReason.WINDOW_KEPT),
        )),),
        full_reasons={},
    )
    return TaskSelectionRecord(selector, narrowed_verify().legs)


def metrics(**overrides: Any) -> WeeklyMetrics:
    """weekly_metrics over one narrowed verify, three priced files and 50 landings, with *overrides*."""
    inputs: dict[str, Any] = {
        'verifies': [narrowed_verify()],
        'runtimes': {TOUCHED: 2.0, OTHER: 3.0, SIBLING: 5.0},
        'attributions': [],
        'landings': 50,
        'task_role_reds': 0,
        'guard_member': lambda _sha, _path: True,
        **overrides,
    }
    return weekly_metrics(**inputs)


FLAKY = 'orchestrator/tests/test_flaky.py'
GUARD = 'orchestrator/tests/test_guard.py'
SOURCE = 'orchestrator/src/orchestrator/core.py'
SCENE_TREE = {
    'orchestrator/orchestrator.yaml': '',
    SOURCE: 'X = 1\n',
    TOUCHED: 'def test_touched():\n    pass\n',
    OTHER: 'def test_other():\n    pass\n',
    FLAKY: 'def test_flaky():\n    pass\n',
    GUARD: 'import pytest\npytestmark = pytest.mark.whole_tree_guard\n\n\ndef test_tree():\n    pass\n',
}
SCENE_MODULE = ModuleConfig(prefix='orchestrator', test_command='uv run --project orchestrator pytest orchestrator/tests')

_GIT_IDENTITY = {
    'GIT_AUTHOR_NAME': 'Selection Recall Test',
    'GIT_AUTHOR_EMAIL': 'selection-recall@example.invalid',
    'GIT_COMMITTER_NAME': 'Selection Recall Test',
    'GIT_COMMITTER_EMAIL': 'selection-recall@example.invalid',
}


def git_tree(root: Path, files: Mapping[str, str]) -> Path:
    """Write *files* under *root*, commit them all to a fresh repo, return *root*."""
    for relative, content in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    for args in (('init', '-q'), ('add', '-A'), ('commit', '-q', '-m', 'fixture')):
        subprocess.run(['git', *args], cwd=root, check=True, capture_output=True, env={**os.environ, **_GIT_IDENTITY})
    return root


def _task_verify_data() -> dict:
    plan = derive_verify_plan(
        [SOURCE, TOUCHED], [SCENE_MODULE], None, SCENE_TREE.get, role='task',
        list_py_under=lambda path: sorted(p for p in SCENE_TREE if p.startswith(f'{path}/')),
    )
    result = VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='', plan=plan.to_dict(), duration_secs=4.0,
    )
    return workflow_verify_event_data(
        True, tip_sha='t' * 40, base_sha='b' * 40, branch='task/x', result=result, site=VerifySite.IMPLEMENT,
        runner='local',
    )


def _red(root: Path, task_id: str, test_id: str, verdict: FlakeVerdict, at: datetime, merge_sha: str, runner: str) -> None:
    record_flake_occurrence(
        runs_db(root), 'fixture',
        FlakeSuppression(
            verdict=verdict, test_ids=(test_id,), observed_at=at.isoformat(), call_site=FlakeCallSite.merge_gate,
            runner=runner, psi_cpu_some10=None,
            unconfirmable_reason='could not re-run' if verdict is FlakeVerdict.unconfirmable else None,
        ),
        merge_sha=merge_sha, task_id=task_id,
    )


class RecallScene:
    """The project the module docstring describes; ``since`` and ``until`` bound its window as ISO-8601 text."""

    def __init__(self, root: Path) -> None:
        git_tree(root, SCENE_TREE)
        self.root = root
        self.merge_sha = subprocess.run(
            ['git', 'rev-parse', 'HEAD'], cwd=root, check=True, capture_output=True, text=True,
        ).stdout.strip()
        store = EventStore(runs_db(root), run_id='weekly-fixture')
        self.verify_ids = {
            task: store.emit(EventType.workflow_verify, task_id=task, data=_task_verify_data()) for task in ('A', 'B')
        }
        for task in ('A', 'B'):
            store.emit(EventType.merge_attempt, task_id=task, data={'outcome': 'done'})
        store.emit(EventType.merge_attempt, task_id='B', data={'outcome': 'main_health_red'})
        store.emit(EventType.verify_host_skew, data={'host': 'laptop', 'kind': 'disk_full'})
        self.now = now = datetime.now(UTC)
        self.since = (now - timedelta(minutes=1)).isoformat()
        self.until = (now + timedelta(hours=1)).isoformat()
        sha = self.merge_sha
        _red(root, 'A', 'tests/test_other.py::test_other', FlakeVerdict.fails_in_isolation, now + timedelta(minutes=1), sha, 'local')
        _red(root, 'A', 'tests/test_touched.py::test_touched', FlakeVerdict.fails_in_isolation, now + timedelta(minutes=2), sha, 'local')
        _red(root, 'B', 'tests/test_flaky.py::test_flaky', FlakeVerdict.passes_in_isolation, now + timedelta(minutes=3), sha, 'local')
        _red(root, 'A', 'tests/test_other.py::test_other', FlakeVerdict.unconfirmable, now + timedelta(minutes=4), sha, 'laptop')
        _record_task_outcomes(root, now)


def _record_task_outcomes(root: Path, now: datetime) -> None:
    """One red task-stage run failing twice, one green task-stage run, and one red merge-stage run."""
    runs: Sequence[tuple[Stage, str, list[Outcome]]] = [
        (Stage.TASK, 'red-task', [Outcome.FAIL, Outcome.ERROR]),
        (Stage.TASK, 'green-task', [Outcome.PASS, Outcome.PASS]),
        (Stage.MERGE, 'red-merge', [Outcome.FAIL, Outcome.PASS]),
    ]
    for stage, run_key, outcomes in runs:
        identity = RunIdentity(
            run_key, stage, 'local', 'A', 1, 't' * 40, 'b' * 40 if stage is Stage.TASK else None, None,
        )
        executions = [
            NodeExecution(
                f'orchestrator/tests/test_touched.py::test_{index}', outcome, 1.0,
                exc_type='AssertionError' if outcome is not Outcome.PASS else None,
            )
            for index, outcome in enumerate(outcomes)
        ]
        assert record_leg(
            verify_outcomes_db(root), identity, leg='orchestrator', segment=None, executions=executions,
            recorded_at=now,
        )


def bare_landing_project(root: Path) -> Path:
    """A project with one landing and no outcome store."""
    git_tree(root, {'README.md': 'x\n'})
    EventStore(runs_db(root), run_id='weekly-fixture').emit(EventType.merge_attempt, task_id='A', data={'outcome': 'done'})
    return root

