"""The check that an offline-lane entry ran a path's tests green at a head holding it: πT of
plans/verify-result-cache-prd-a7-per-test.md A7.20, scripts/check_lane_entry_green.py.

Records are written through orchestrator.offline_lane_records.RunRecordStore into a tmp git
repository, so these tests read the real record format.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import check_lane_entry_green
import pytest
from orchestrator.offline_lane_records import (
    EndedBy,
    FailureRecord,
    Leg,
    Phase,
    RunRecord,
    RunRecordStore,
)

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

COMMAND = 'cost-class-off-gate-scripts'
HOST_TEST = 'tests/scripts/test_x_host.py'
HOST_NODE = f'{HOST_TEST}::test_traced'
SIBLING_NODE = 'tests/scripts_other/test_y.py::test_other'
T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
SCRIPT = Path(str(check_lane_entry_green.__file__))


def _git(repo: Path, *args: str) -> str:
    completed = subprocess.run(
        ['git', '-c', 'user.name=t', '-c', 'user.email=t@example.invalid', *args],
        cwd=repo, check=True, capture_output=True, text=True,
    )
    return completed.stdout.strip()


def _commit(repo: Path, files: Mapping[str, str], message: str) -> str:
    for relpath, text in files.items():
        path = repo / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding='utf-8')
    _git(repo, 'add', '--all')
    _git(repo, 'commit', '--quiet', '-m', message)
    return _git(repo, 'rev-parse', 'HEAD')


@dataclass(frozen=True)
class _Repo:
    """A main checkout: OLD lacks HOST_TEST, NEW holds it; both hold a sibling tests/scripts_other."""

    root: Path
    old: str
    new: str

    def lane_pass(
        self, hours: int, *, head: str | None = None, detect: bool = True, failures: Sequence[str] = (),
        outcomes: Mapping[str, str] | None = None, session_complete: bool = True,
    ) -> str:
        """Writes one pass started *hours* after T0 at *head* (default NEW); returns its pass id."""
        started_at = T0 + timedelta(hours=hours)
        head = self.new if head is None else head
        store = RunRecordStore(self.root, clock=lambda: started_at)
        lane_pass = store.allocate_pass(COMMAND, Leg.GENERIC, head)
        if detect:
            store.write_run(lane_pass, RunRecord(
                command=COMMAND, leg=Leg.GENERIC.value, head=head, phase=Phase.DETECT.value,
                started_at=started_at, ended_at=started_at + timedelta(minutes=5),
                returncode=1 if failures else 0, ended_by=EndedBy.EXIT.value, output_path='/dev/null',
                junit_path=None, failures=tuple(FailureRecord(node, 'failed', 'E assert') for node in failures),
                ids_available=True, outcomes=None if outcomes is None else dict(outcomes),
                session_complete=session_complete, probe=None,
            ))
        return lane_pass.pass_id


@pytest.fixture(scope='module')
def _committed(tmp_path_factory: pytest.TempPathFactory) -> _Repo:
    root = tmp_path_factory.mktemp('committed') / 'main'
    root.mkdir()
    _git(root, 'init', '--quiet')
    old = _commit(root, {'tests/scripts_other/test_y.py': 'def test_other(): pass\n'}, 'older')
    new = _commit(root, {HOST_TEST: 'def test_traced(): pass\n'}, 'newer')
    return _Repo(root, old, new)


@pytest.fixture
def repo(_committed: _Repo, tmp_path: Path) -> _Repo:
    """A copy of the committed repository per test, so each writes its own run records."""
    root = tmp_path / 'main'
    shutil.copytree(_committed.root, root, symlinks=True)
    return replace(_committed, root=root)


Run = Callable[..., tuple[int | str | None, list[str]]]


@pytest.fixture
def run(repo: _Repo, capsys: pytest.CaptureFixture[str]) -> Run:
    """The check over *repo* for a path: its exit status (a usage error's SystemExit code
    included) and the lines it printed on stdout."""

    def checked(tree_holds: str = HOST_TEST) -> tuple[int | str | None, list[str]]:
        argv = ['--command', COMMAND, '--tree-holds', tree_holds, '--project-root', str(repo.root)]
        try:
            code: int | str | None = check_lane_entry_green.main(argv)
        except SystemExit as exc:
            code = exc.code
        return code, capsys.readouterr().out.splitlines()
    return checked


def _verdict(outcome: tuple[int | str | None, list[str]]) -> tuple[int | str | None, dict[str, object]]:
    code, lines = outcome
    return code, json.loads(lines[-1])


def test_no_record_is_not_yet(repo: _Repo, run: Run) -> None:
    code, verdict = _verdict(run())
    assert (code, verdict['verdict'], verdict['pass_id']) == (75, 'not yet', None)


def test_a_pass_in_flight_is_skipped_and_the_older_ended_pass_decides(repo: _Repo, run: Run) -> None:
    decided = repo.lane_pass(1, outcomes={HOST_NODE: 'passed'})
    repo.lane_pass(2, detect=False)
    code, verdict = _verdict(run())
    assert (code, verdict['verdict'], verdict['pass_id']) == (0, 'pass', decided)


def test_a_newer_pass_at_a_head_lacking_the_path_is_skipped_for_an_older_one_holding_it(repo: _Repo, run: Run) -> None:
    decided = repo.lane_pass(1, outcomes={HOST_NODE: 'passed'})
    repo.lane_pass(2, head=repo.old, failures=[f'{HOST_TEST}::test_gone'])
    code, verdict = _verdict(run())
    assert (code, verdict['pass_id'], verdict['head']) == (0, decided, repo.new)


def test_a_passed_test_under_the_path_and_an_unrelated_failure_pass(repo: _Repo, run: Run) -> None:
    repo.lane_pass(1, failures=[SIBLING_NODE], outcomes={HOST_NODE: 'passed'})
    code, verdict = _verdict(run())
    assert (code, verdict['verdict'], verdict['passed'], verdict['failed']) == (0, 'pass', 1, 0)


def test_a_failure_under_the_path_fails(repo: _Repo, run: Run) -> None:
    repo.lane_pass(1, failures=[HOST_NODE], outcomes={f'{HOST_TEST}::test_other': 'passed'})
    code, verdict = _verdict(run())
    assert (code, verdict['verdict'], verdict['failed'], verdict['shown']) == (1, 'fail', 1, [HOST_NODE])


def test_a_skipped_test_under_the_path_is_not_yet(repo: _Repo, run: Run) -> None:
    repo.lane_pass(1, outcomes={HOST_NODE: 'skipped', f'{HOST_TEST}::test_other': 'passed'})
    code, verdict = _verdict(run())
    assert (code, verdict['verdict'], verdict['skipped']) == (75, 'not yet', 1)


def test_an_incomplete_session_is_not_yet(repo: _Repo, run: Run) -> None:
    repo.lane_pass(1, outcomes={HOST_NODE: 'passed'}, session_complete=False)
    assert _verdict(run())[0] == 75


@pytest.mark.parametrize('outcomes', [None, {SIBLING_NODE: 'passed'}], ids=['no-outcomes', 'none-under-path'])
def test_no_outcome_under_the_path_is_not_yet(repo: _Repo, run: Run, outcomes: Mapping[str, str] | None) -> None:
    repo.lane_pass(1, outcomes=outcomes)
    code, verdict = _verdict(run())
    assert (code, verdict['verdict'], verdict['passed']) == (75, 'not yet', 0)


def test_a_directory_path_matches_the_tests_beneath_it_and_not_a_sibling_prefix(repo: _Repo, run: Run) -> None:
    repo.lane_pass(1, outcomes={SIBLING_NODE: 'passed'})
    assert _verdict(run('tests/scripts'))[0] == 75
    repo.lane_pass(2, failures=[SIBLING_NODE], outcomes={HOST_NODE: 'passed'})
    code, verdict = _verdict(run('tests/scripts'))
    assert (code, verdict['passed'], verdict['failed']) == (0, 1, 0)


def test_a_malformed_record_newer_than_the_deciding_one_is_an_error(repo: _Repo, run: Run) -> None:
    repo.lane_pass(1, outcomes={HOST_NODE: 'passed'})
    malformed = repo.lane_pass(2, detect=False)
    record = repo.root / 'data' / 'orchestrator' / 'offline-lane' / COMMAND / malformed / 'record.json'
    record.write_text('{"command": ', encoding='utf-8')
    code, verdict = _verdict(run())
    assert (code, verdict['verdict'], verdict['pass_id']) == (1, 'error', malformed)


def test_a_head_git_cannot_read_is_an_error(repo: _Repo, run: Run) -> None:
    repo.lane_pass(1, head='0' * 40, outcomes={HOST_NODE: 'passed'})
    code, verdict = _verdict(run())
    assert (code, verdict['verdict']) == (1, 'error')


@pytest.mark.parametrize('tree_holds', ['/abs/tests/scripts', 'tests/../scripts', '../tests'])
def test_an_absolute_or_parent_path_is_a_usage_error_exiting_1(repo: _Repo, run: Run, tree_holds: str) -> None:
    code, _ = run(tree_holds)
    assert code == 1


def test_the_last_line_is_compact_json_under_the_note_cap_with_200_failures(repo: _Repo, run: Run) -> None:
    failures = [f'{HOST_TEST}::test_case_number_{index:03d}_with_a_long_descriptive_name' for index in range(200)]
    pass_id = repo.lane_pass(1, failures=failures, outcomes={HOST_NODE: 'passed'})
    code, lines = run()
    verdict = json.loads(lines[-1])
    assert code == 1
    assert len(lines[-1]) < 400
    assert {key: verdict[key] for key in ('verdict', 'pass_id', 'head', 'passed', 'skipped', 'failed')} == {
        'verdict': 'fail', 'pass_id': pass_id, 'head': repo.new, 'passed': 1, 'skipped': 0, 'failed': 200,
    }
    assert verdict['shown'] and verdict['shown'] == failures[: len(verdict['shown'])]


def test_the_script_is_executable() -> None:
    assert os.access(SCRIPT, os.X_OK)
