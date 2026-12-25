"""Tests for scripts/leaf_owner_trial_report.py, the leaf-owner trial's read-only instrument.

Hermetic. Every runs.db is created by the production writers
(``orchestrator.event_store.EventStore``, ``orchestrator.run_store.RunStore`` and
``shared.cost_store.CostStore``), so the script reads the schema a live store
carries rather than a hand-copied one. Event rows are inserted with fixed
timestamps, because ``EventStore.emit`` stamps the wall clock. Each landing is
a real ``--no-ff`` merge in a tmp git repo, whose diff the footprint reads.

The pre-registration these numbers implement is docs/leaf-owner-trial.md.
"""
from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import leaf_owner_trial_report as report
import pytest
from orchestrator.event_store import EventStore
from orchestrator.run_reports import TaskReport
from orchestrator.run_store import RunStore
from orchestrator.workflow_types import WorkflowOutcome
from shared.cli_result import CliSubtype
from shared.cost_store import CapReason, CostStore
from shared.execution_path import ExecutionPath
from shared.merge_state import MergeState
from shared.run_events import EventType

from df_pytest_isolation import git_ceiling_value

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

T0 = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
SINCE = T0 - timedelta(days=1)
LEAF = ExecutionPath.LEAF_OWNER
PIPE = ExecutionPath.PIPELINE


def _at(**offset) -> str:
    """An ISO-8601 instant *offset* from T0, spelled as the stores write it."""
    return (T0 + timedelta(**offset)).isoformat()


class TrialRepo:
    """A tmp git repo where each landed task is a ``Merge task/<id> into main`` merge."""

    def __init__(self, root: Path) -> None:
        root.mkdir(parents=True, exist_ok=True)
        self.root = root
        self._env = dict(os.environ)
        self._env['GIT_CEILING_DIRECTORIES'] = git_ceiling_value(
            root.resolve().parent, existing=self._env.get('GIT_CEILING_DIRECTORIES'),
        )
        self._git('init', '-b', 'main')
        (root / 'README').write_text('seed\n')
        self._git('add', '-A')
        self._git('commit', '-m', 'seed')

    def _git(self, *args: str) -> str:
        completed = subprocess.run(
            ['git', '-c', 'user.email=t@e', '-c', 'user.name=t', '-c', 'commit.gpgsign=false',
             '-c', 'core.hooksPath=/dev/null', *args],
            cwd=self.root, env=self._env, capture_output=True, text=True, timeout=30,
            check=True,
        )
        return completed.stdout.strip()

    def land(self, task_id: str, files: list[str]) -> str:
        """Commit *files* on ``task/<task_id>``, merge it into main, return the merge sha."""
        branch = f'task/{task_id}'
        self._git('checkout', '-b', branch, 'main')
        for rel in files:
            target = self.root / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(f'{task_id}:{rel}\n')
        self._git('add', '-A')
        self._git('commit', '-m', f'work on {task_id}')
        self._git('checkout', 'main')
        self._git('merge', '--no-ff', '-m', f'Merge {branch} into main', branch)
        return self._git('rev-parse', 'HEAD')


class TrialScene:
    """A runs.db created by the production stores, plus row writers for one scenario."""

    def __init__(self, path: Path) -> None:
        EventStore(path, 'run-1')
        RunStore(path).start_run('run-1', 'dark_factory', _at(days=-1))

        async def open_cost_store() -> None:
            async with CostStore(path):
                pass

        asyncio.run(open_cost_store())
        self.path = path

    def event(self, task_id: str, event_type: EventType, at: str, data: dict) -> None:
        conn = sqlite3.connect(self.path)
        try:
            conn.execute(
                'INSERT INTO events (timestamp, run_id, task_id, event_type, data) '
                'VALUES (?, ?, ?, ?, ?)',
                (at, 'run-1', task_id, event_type.value, json.dumps(data)),
            )
            conn.commit()
        finally:
            conn.close()

    def select(
        self, task_id: str, at: str, *, arm: ExecutionPath | None,
        path: ExecutionPath | None = None, declared_files: list[str] | None = None,
    ) -> None:
        chosen = path if path is not None else (arm if arm is not None else PIPE)
        self.event(task_id, EventType.execution_path_selected, at, {
            'path': chosen.value,
            'reason': 'trial_arm' if arm is not None else 'undeclared',
            'trial_arm': None if arm is None else arm.value,
            'declared_execution_path': 'leaf_owner' if arm is not None else None,
            'declared_files': list(declared_files or []),
        })

    def merge(self, task_id: str, at: str, state: MergeState, merge_sha: str | None = None) -> None:
        self.event(task_id, EventType.merge_finalized, at, {
            'request_id': f'req-{task_id}-{at}', 'branch': f'task/{task_id}',
            'state': state.value, 'merge_sha': merge_sha,
        })

    def escalation(self, task_id: str, at: str, category: str) -> None:
        self.event(task_id, EventType.escalation_created, at, {
            'escalation_id': f'esc-{task_id}-1', 'category': category,
        })

    def invocation_end(self, task_id: str, at: str, subtype: str) -> None:
        self.event(task_id, EventType.invocation_end, at, {'subtype': subtype, 'success': False})

    def invocation(
        self, task_id: str, *, role: str, cost_usd: float, started_at: str,
        capped: bool = False, invocation_id: str | None = None, attempt: int = 1,
        returned: bool = True,
    ) -> None:
        async def write() -> None:
            async with CostStore(self.path) as store:
                await store.save_invocation(
                    run_id='run-1', task_id=task_id, project_id='dark_factory',
                    account_name='max-a', model='opus', role=role, cost_usd=cost_usd,
                    input_tokens=None, output_tokens=None, cache_read_tokens=None,
                    cache_create_tokens=None, duration_ms=1000, capped=capped,
                    capped_reason=CapReason.TURNS if capped else None,
                    started_at=started_at, completed_at=started_at,
                    invocation_id=invocation_id, attempt=attempt, returned=returned,
                )

        asyncio.run(write())

    def task_result(
        self, task_id: str, outcome: WorkflowOutcome, completed_at: str, *,
        run_id: str = 'run-1', verify_attempts: int = 0,
    ) -> None:
        store = RunStore(self.path)
        store.start_run(run_id, 'dark_factory', _at(days=-1))
        store.save_task_result(
            run_id,
            TaskReport(task_id=task_id, title=f'task {task_id}', outcome=outcome,
                       verify_attempts=verify_attempts, completed_at=completed_at),
            'dark_factory',
        )


@pytest.fixture
def scene(tmp_path) -> TrialScene:
    return TrialScene(tmp_path / 'runs.db')


@pytest.fixture
def repo(tmp_path) -> TrialRepo:
    return TrialRepo(tmp_path / 'repo')


def _load(scene: TrialScene, repo: TrialRepo, since: datetime = SINCE):
    conn = report.connect_ro(scene.path)
    try:
        return {r.task_id: r for r in report.load_trial_records(conn, repo.root, since)}
    finally:
        conn.close()


# --- (a) population: intention to treat on the first selection -------------


def test_population_is_the_tasks_whose_first_selection_carries_an_arm(scene, repo):
    scene.select('10', _at(minutes=1), arm=LEAF)
    scene.select('11', _at(minutes=2), arm=PIPE)
    scene.select('12', _at(minutes=3), arm=None)
    # A first selection without an arm keeps the task out, whatever follows.
    scene.select('16', _at(minutes=4), arm=None)
    scene.select('16', _at(minutes=40), arm=LEAF)

    records = _load(scene, repo)

    assert sorted(records) == ['10', '11']
    assert records['10'].arm is LEAF
    assert records['11'].arm is PIPE


def test_a_later_redispatch_does_not_move_the_arm(scene, repo):
    scene.select('14', _at(minutes=1), arm=LEAF, declared_files=['a.py'])
    scene.select('14', _at(hours=2), arm=PIPE, path=PIPE, declared_files=['other.py'])

    record = _load(scene, repo)['14']

    assert record.arm is LEAF
    assert record.assigned_at == _at(minutes=1)
    assert record.declared_files == ('a.py',)


def test_a_task_first_assigned_before_since_is_not_in_the_population(scene, repo):
    scene.select('20', _at(days=-3), arm=LEAF)
    scene.select('20', _at(minutes=1), arm=LEAF)
    scene.select('21', _at(minutes=2), arm=LEAF)

    assert sorted(_load(scene, repo)) == ['21']


# --- (b) per-task metrics -----------------------------------------------------


def test_invocations_cost_and_verify_attempts_are_summed_per_task(scene, repo):
    scene.select('30', _at(), arm=LEAF)
    scene.invocation('30', role='leaf_owner', cost_usd=6.0, started_at=_at(minutes=1))
    scene.invocation('30', role='reviewer', cost_usd=1.5, started_at=_at(minutes=30))
    # A discarded attempt was still spent, but is not another invocation.
    scene.invocation('30', role='merger', cost_usd=0.25, started_at=_at(minutes=40),
                     invocation_id='inv-m', attempt=1, returned=False)
    scene.invocation('30', role='merger', cost_usd=0.75, started_at=_at(minutes=41),
                     invocation_id='inv-m', attempt=2, returned=True)
    scene.invocation('31', role='architect', cost_usd=9.0, started_at=_at(minutes=2))
    scene.select('32', _at(minutes=3), arm=PIPE)
    scene.task_result('32', WorkflowOutcome.REQUEUED, _at(minutes=50))
    scene.task_result('30', WorkflowOutcome.REQUEUED, _at(minutes=20), run_id='run-1',
                      verify_attempts=2)
    scene.task_result('30', WorkflowOutcome.DONE, _at(hours=2), run_id='run-2',
                      verify_attempts=1)

    records = _load(scene, repo)
    record = records['30']

    assert record.invocations == 3
    assert record.cost_usd == pytest.approx(8.5)
    assert record.verify_attempts == 3
    assert record.dispatch_to_done_secs == pytest.approx(7200.0)
    assert record.terminal_outcome == WorkflowOutcome.DONE.value
    # A requeue is not terminal, so it is no outcome for the sample.
    assert records['32'].terminal_outcome is None
    assert records['32'].has_outcome is False


def test_review_issues_is_any_review_issues_escalation(scene, repo):
    scene.select('40', _at(), arm=LEAF)
    scene.select('41', _at(minutes=1), arm=PIPE)
    scene.escalation('40', _at(minutes=10), 'infra_issue')
    scene.escalation('40', _at(minutes=20), 'review_issues')
    scene.escalation('41', _at(minutes=10), 'infra_issue')

    records = _load(scene, repo)

    assert records['40'].review_issues is True
    assert records['41'].review_issues is False


def test_first_enqueue_landed_reads_the_earliest_merge_finalized(scene, repo):
    scene.select('50', _at(), arm=LEAF)
    scene.merge('50', _at(hours=1), MergeState.done)
    scene.select('51', _at(minutes=1), arm=PIPE)
    scene.merge('51', _at(hours=1), MergeState.conflict)
    scene.merge('51', _at(hours=3), MergeState.done)
    scene.select('52', _at(minutes=2), arm=PIPE)

    records = _load(scene, repo)

    assert records['50'].first_enqueue_landed is True
    assert records['51'].first_enqueue_landed is False
    assert records['52'].first_enqueue_landed is None


def test_cap_kills_count_turn_and_budget_subtypes_and_never_read_the_capped_column(scene, repo):
    scene.select('60', _at(), arm=LEAF)
    # The capped column says the opposite of what happened on every row.
    scene.invocation('60', role='leaf_owner', cost_usd=25.0, started_at=_at(minutes=1),
                     capped=False)
    scene.invocation('60', role='architect', cost_usd=3.0, started_at=_at(hours=4),
                     capped=False)
    scene.invocation('60', role='reviewer', cost_usd=1.0, started_at=_at(hours=5),
                     capped=True)
    scene.invocation_end('60', _at(hours=4), CliSubtype.ERROR_MAX_TURNS.value)
    scene.invocation_end('60', _at(hours=5), CliSubtype.ERROR_MAX_BUDGET_USD.value)
    scene.invocation_end('60', _at(hours=6), 'success')

    assert _load(scene, repo)['60'].cap_kills == 2


# --- (c) footprint: declared versus touched ---------------------------------


def test_footprint_compares_declared_files_with_the_landing_merge_diff(scene, repo):
    widened_sha = repo.land('70', ['pkg/a.py', 'pkg/b.py'])
    kept_sha = repo.land('71', ['pkg/c.py'])
    scene.select('70', _at(), arm=LEAF, declared_files=['pkg/a.py'])
    scene.merge('70', _at(hours=1), MergeState.done, widened_sha)
    scene.select('71', _at(minutes=1), arm=PIPE, declared_files=['pkg/c.py', 'pkg/d.py'])
    scene.merge('71', _at(hours=1), MergeState.conflict)
    scene.merge('71', _at(hours=2), MergeState.done, kept_sha)

    records = _load(scene, repo)

    assert records['70'].touched_files == ('pkg/a.py', 'pkg/b.py')
    assert records['70'].undeclared_files == ('pkg/b.py',)
    assert records['70'].widened is True
    assert records['71'].touched_files == ('pkg/c.py',)
    assert records['71'].undeclared_files == ()
    assert records['71'].widened is False


def test_an_unknown_merge_sha_leaves_the_footprint_unknown(scene, repo):
    scene.select('72', _at(), arm=LEAF, declared_files=['pkg/a.py'])
    scene.merge('72', _at(hours=1), MergeState.done, 'f' * 40)
    scene.select('73', _at(minutes=1), arm=LEAF)

    records = _load(scene, repo)

    for task_id in ('72', '73'):
        assert records[task_id].touched_files is None
        assert records[task_id].undeclared_files is None
        assert records[task_id].widened is None


# --- (d) the pre-registered kill rule ---------------------------------------


def _record(
    task_id: int, arm: ExecutionPath, *, minute: int, landed: bool | None = True,
    review_issues: bool = False, outcome: str | None = None,
) -> report.TaskTrialRecord:
    return report.TaskTrialRecord(
        task_id=str(task_id), arm=arm, assigned_at=_at(minutes=minute), declared_files=(),
        invocations=0, cost_usd=0.0, verify_attempts=0, review_issues=review_issues,
        first_enqueue_landed=landed, dispatch_to_done_secs=None, cap_kills=0,
        terminal_outcome=outcome, landing_merge_sha=None, touched_files=None,
        undeclared_files=None, widened=None,
    )


def _balanced(count: int, *, start: int = 0) -> list[report.TaskTrialRecord]:
    """*count* landed records, even ids on the leaf-owner arm and odd on the pipeline."""
    return [
        _record(i, LEAF if i % 2 == 0 else PIPE, minute=i)
        for i in range(start, start + count)
    ]


def test_the_pre_registered_constants():
    assert report.TRIAL_SAMPLE_SIZE == 40
    assert (report.TRIAL_WINDOW.days, report.TRIAL_WINDOW.seconds) == (21, 0)
    assert report.YIELD_KILL_MARGIN_PP == 10
    assert report.REVIEW_ISSUES_KILL_MARGIN_PP == 10


def _pending(task_id: int, arm: ExecutionPath, *, minute: int) -> report.TaskTrialRecord:
    """A trial task still in flight: no merge outcome and no terminal result."""
    return _record(task_id, arm, minute=minute, landed=None, outcome=None)


@pytest.mark.parametrize('window_closed', [False, True], ids=['window-open', 'window-closed'])
def test_fewer_than_the_sample_size_assigned_is_insufficient(window_closed):
    assert report.evaluate_kill_rule(
        _balanced(39), window_closed=window_closed,
    ) is report.TrialVerdict.INSUFFICIENT


def test_a_terminal_outcome_without_a_merge_counts_toward_the_sample():
    blocked = _record(39, PIPE, minute=39, landed=None, outcome=WorkflowOutcome.BLOCKED.value)

    # The blocked task never enqueued, so it counts as a first enqueue that did not land.
    assert report.evaluate_kill_rule(
        _balanced(39) + [blocked], window_closed=False,
    ) is report.TrialVerdict.NO_KILL


def test_equal_arms_over_the_sample_do_not_kill():
    assert report.evaluate_kill_rule(_balanced(40), window_closed=False) is report.TrialVerdict.NO_KILL


def test_the_sample_is_the_first_forty_by_first_assignment():
    late_failures = [
        _record(200 + i, LEAF, minute=200 + i, landed=False, review_issues=True)
        for i in range(10)
    ]
    assert report.evaluate_kill_rule(
        late_failures + _balanced(40), window_closed=False,
    ) is report.TrialVerdict.NO_KILL


def test_an_early_task_still_in_flight_is_not_displaced_by_a_later_finisher():
    in_flight = _pending(0, LEAF, minute=0)
    later = _balanced(40, start=1)

    sample = report.trial_sample(later + [in_flight])

    assert len(sample) == report.TRIAL_SAMPLE_SIZE
    assert sample[0] == in_flight
    assert report.evaluate_kill_rule(later + [in_flight], window_closed=False) is report.TrialVerdict.INSUFFICIENT


@pytest.mark.parametrize(('window_closed', 'verdict'), [
    (False, report.TrialVerdict.INSUFFICIENT),
    (True, report.TrialVerdict.KILL),
], ids=['window-open', 'window-closed'])
def test_stragglers_hold_the_verdict_until_the_window_closes_then_count_as_not_landed(
    window_closed, verdict,
):
    # 18 of 22 leaf-owner tasks land against the pipeline's 18 of 18 once the four stragglers count.
    records = _balanced(36) + [_pending(36 + i, LEAF, minute=36 + i) for i in range(4)]

    assert report.evaluate_kill_rule(records, window_closed=window_closed) is verdict


@pytest.mark.parametrize(('as_of', 'closed'), [
    (SINCE + timedelta(weeks=3) - timedelta(seconds=1), False),
    (SINCE + timedelta(weeks=3), True),
], ids=['a-second-before', 'at-three-weeks'])
def test_the_window_closes_three_weeks_after_enablement(as_of, closed):
    assert report.trial_window_closed(SINCE, as_of) is closed


def test_a_ten_point_yield_gap_over_the_sample_kills():
    records = _balanced(40)
    # Leaf-owner arm: 18 of 20 land first time against the pipeline's 20 of 20.
    records = [
        replace(r, first_enqueue_landed=False) if r.task_id in {'0', '2'} else r
        for r in records
    ]
    assert report.evaluate_kill_rule(records, window_closed=False) is report.TrialVerdict.KILL


def _arms(*, pipe: tuple[int, int, int], leaf: tuple[int, int, int]):
    """Summaries of (tasks, first-enqueue landed, review_issues) per arm."""
    records = []
    for arm, (tasks, landed, reviews) in ((PIPE, pipe), (LEAF, leaf)):
        for i in range(tasks):
            records.append(_record(
                len(records), arm, minute=len(records),
                landed=i < landed, review_issues=i < reviews,
            ))
    return report.summarize(records)


@pytest.mark.parametrize(('leaf_landed', 'verdict'), [
    (901, report.TrialVerdict.NO_KILL),  # 9.9 pp below the pipeline
    (900, report.TrialVerdict.KILL),     # 10.0 pp below
])
def test_the_yield_margin_edge(leaf_landed, verdict):
    summaries = _arms(pipe=(100, 100, 0), leaf=(1000, leaf_landed, 0))
    assert report.compare_arms(summaries) is verdict


@pytest.mark.parametrize(('leaf_reviews', 'verdict'), [
    (99, report.TrialVerdict.NO_KILL),   # 9.9 pp above the pipeline
    (100, report.TrialVerdict.KILL),     # 10.0 pp above
])
def test_the_review_issues_margin_edge(leaf_reviews, verdict):
    summaries = _arms(pipe=(100, 100, 0), leaf=(1000, 1000, leaf_reviews))
    assert report.compare_arms(summaries) is verdict


def test_an_empty_arm_is_insufficient():
    summaries = _arms(pipe=(40, 40, 0), leaf=(0, 0, 0))
    assert report.compare_arms(summaries) is report.TrialVerdict.INSUFFICIENT


def test_summarize_aggregates_per_arm():
    records = [
        replace(_record(1, LEAF, minute=1), invocations=4, cost_usd=20.0, verify_attempts=1,
                cap_kills=1, dispatch_to_done_secs=100.0, widened=True),
        replace(_record(2, LEAF, minute=2, landed=False), invocations=6, cost_usd=10.0,
                verify_attempts=3, dispatch_to_done_secs=300.0, widened=False),
        replace(_record(3, PIPE, minute=3), invocations=9, cost_usd=12.0, verify_attempts=4),
    ]

    summaries = report.summarize(records)

    leaf = summaries[LEAF]
    assert (leaf.tasks, leaf.first_enqueue_landed, leaf.invocations) == (2, 1, 10)
    assert leaf.cost_usd == pytest.approx(30.0)
    assert (leaf.verify_attempts, leaf.cap_kills) == (4, 1)
    assert (leaf.widened, leaf.footprint_known) == (1, 2)
    assert leaf.median_dispatch_to_done_secs == pytest.approx(200.0)
    assert summaries[PIPE].tasks == 1
    assert summaries[PIPE].median_dispatch_to_done_secs is None


# --- (e) the CLI ---------------------------------------------------------------


def _seed_landed_trial(scene: TrialScene, count: int, *, leaf_misses: int = 0) -> None:
    """*count* trial tasks with a merge outcome; the first *leaf_misses* even ids miss."""
    misses = 0
    for i in range(count):
        arm = LEAF if i % 2 == 0 else PIPE
        scene.select(str(1000 + i), _at(minutes=i), arm=arm)
        state = MergeState.done
        if arm is LEAF and misses < leaf_misses:
            state = MergeState.conflict
            misses += 1
        scene.merge(str(1000 + i), _at(hours=1, minutes=i), state)


# A readout instant inside the three-week window, so no test depends on the wall clock.
_WINDOW_OPEN = SINCE + timedelta(days=2)


def _main(scene: TrialScene, repo: TrialRepo, *extra: str, as_of: datetime = _WINDOW_OPEN) -> int:
    return report.main([
        '--runs-db', str(scene.path), '--repo', str(repo.root),
        '--since', SINCE.isoformat(), '--as-of', as_of.isoformat(), *extra,
    ])


def test_json_renders_per_arm_aggregates_and_per_task_rows(scene, repo, capsys):
    sha = repo.land('80', ['pkg/a.py'])
    scene.select('80', _at(), arm=LEAF, declared_files=['pkg/a.py'])
    scene.merge('80', _at(hours=1), MergeState.done, sha)
    scene.select('81', _at(minutes=1), arm=PIPE)

    assert _main(scene, repo, '--format', 'json') == 0

    rendered = json.loads(capsys.readouterr().out)
    assert rendered['verdict'] == report.TrialVerdict.INSUFFICIENT.value
    assert rendered['sample_size'] == report.TRIAL_SAMPLE_SIZE
    assert (rendered['sampled'], rendered['sampled_with_outcome']) == (2, 1)
    assert rendered['window_closed'] is False
    assert rendered['arms']['leaf_owner']['tasks'] == 1
    assert rendered['arms']['leaf_owner']['first_enqueue_yield'] == pytest.approx(1.0)
    assert {row['task_id']: row['arm'] for row in rendered['tasks']} == {
        '80': 'leaf_owner', '81': 'pipeline',
    }
    row = next(row for row in rendered['tasks'] if row['task_id'] == '80')
    assert row['touched_files'] == ['pkg/a.py']
    assert row['widened'] is False
    assert row['in_sample'] is True


def test_markdown_is_the_default_format(scene, repo, capsys):
    scene.select('82', _at(), arm=LEAF)

    assert _main(scene, repo) == 0

    out = capsys.readouterr().out
    assert 'leaf_owner' in out
    assert report.TrialVerdict.INSUFFICIENT.value in out


@pytest.mark.parametrize(('count', 'leaf_misses', 'code'), [
    (40, 0, 0),
    (40, 2, 1),
    (39, 0, 2),
])
def test_verdict_exit_codes(scene, repo, count, leaf_misses, code):
    _seed_landed_trial(scene, count, leaf_misses=leaf_misses)

    assert _main(scene, repo, '--verdict') == code


@pytest.mark.parametrize(('as_of', 'code'), [
    (_WINDOW_OPEN, 2),
    (SINCE + timedelta(weeks=3), 1),
], ids=['window-open', 'window-closed'])
def test_the_as_of_instant_decides_whether_stragglers_count(scene, repo, as_of, code):
    _seed_landed_trial(scene, 36)
    for i in range(36, 40):
        scene.select(str(1000 + i), _at(minutes=i), arm=LEAF)

    assert _main(scene, repo, '--verdict', as_of=as_of) == code


def test_a_missing_runs_db_fails_loudly_and_creates_nothing(tmp_path, repo):
    missing = tmp_path / 'absent' / 'runs.db'

    with pytest.raises(sqlite3.OperationalError):
        report.main(['--runs-db', str(missing), '--repo', str(repo.root),
                     '--since', SINCE.isoformat()])

    assert not missing.exists()
