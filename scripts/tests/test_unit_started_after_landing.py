"""scripts/unit_started_after_landing.py: did a systemd unit start after a task's merge landed on main?

systemctl is a fake_recorder on PATH; main is a real tmp git repo whose
landings come from throughput_cohort_fixtures (a merge marker, a fast-forward
or a rebase). The task store is a real one, served over MCP by StubMcpServer;
a row that serves none sees a refused port, never the live fused-memory.
"""
from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import unit_started_after_landing as predicate
from committed_git_repo import committed_repo
from real_task_store import FixtureStore
from shared.testing_mcp_stub import StubMcpServer
from shared.testing_own_time import run_on_own_time
from shared.testing_sockets import refused_port
from throughput_cohort_fixtures import land_branch, land_fast_forward, land_rebased, leave_unmerged

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

UNIT = 'fused-memory.service'
LANDED = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
M = int(LANDED.timestamp())
LINEAR = LANDED + timedelta(hours=1)
L = int(LINEAR.timestamp())
AUTHORED = LANDED + timedelta(hours=2)
REBASED = LANDED + timedelta(hours=3)
STARTED_AFTER = 0
NOT_YET = 75
ERROR = 1
SYSTEMCTL_ARGV = [
    '--user', 'show', UNIT, '-p', 'ExecMainStartTimestamp', '--timestamp=unix', '--value',
]


@pytest.fixture
def repo(tmp_path) -> Path:
    """A repo whose main carries one landing of task/42, committed at M."""
    root = tmp_path / 'repo'
    committed_repo(root, {})
    land_branch(root, 42, LANDED)
    return root


@pytest.fixture(autouse=True)
def _no_live_task_store(monkeypatch) -> Iterator[None]:
    """Every row's task store is a refused port unless the row serves one."""
    with refused_port() as port:
        monkeypatch.setenv('FUSED_MEMORY_MCP_URL', f'http://127.0.0.1:{port}')
        yield


@pytest.fixture
def store(tmp_path) -> Iterator[FixtureStore]:
    fixture = FixtureStore(tmp_path)
    try:
        yield fixture
    finally:
        fixture.close()


SeedTask = Callable[..., int]


@pytest.fixture
def seed_task(store, repo, monkeypatch) -> Iterator[SeedTask]:
    """Factory: add a task under *repo*'s own root to a store served at FUSED_MEMORY_MCP_URL; return its id."""
    def _seed(status: str, metadata: Mapping[str, Any] | None = None) -> int:
        return store.seed(root=str(repo.resolve()), status=status, metadata=metadata)

    with StubMcpServer(stateful=False, tools=store.call_tool) as stub:
        monkeypatch.setenv('FUSED_MEMORY_MCP_URL', stub.url)
        yield _seed


def _merged(commit: str) -> dict[str, Any]:
    return {'done_provenance': {'kind': 'merged', 'commit': commit}}


@pytest.fixture
def systemctl(fake_recorder, monkeypatch):
    """Factory: a fake systemctl first on PATH, answering ExecMainStartTimestamp with *stdout*."""
    def _install(stdout: str, exit_code: int = 0):
        fake = fake_recorder('systemctl', replies={
            'ExecMainStartTimestamp': {'stdout': stdout, 'exit_code': exit_code},
        })
        monkeypatch.setenv('PATH', f'{fake.bin_dir}:{os.environ["PATH"]}')
        return fake

    return _install


def _started_at(epoch: int) -> str:
    return f'@{epoch}\n'


def _run(*argv: str) -> int:
    """The predicate's exit status, whether main returns it or its parser raises it."""
    try:
        return predicate.main(list(argv))
    except SystemExit as exc:
        assert isinstance(exc.code, int)
        return exc.code


def _evidence(kind: predicate.LandingEvidence, commit: str) -> str:
    return f'({kind} {commit})'


def _main_tip(repo: Path) -> str:
    return subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', 'main'],
        check=True, capture_output=True, text=True, timeout=30,
    ).stdout.strip()


def test_a_unit_started_after_the_landing_passes(repo, systemctl, capsys):
    fake = systemctl(_started_at(M + 60))

    assert _run(UNIT, '42', '--repo', str(repo)) == STARTED_AFTER

    assert fake.calls() == [SYSTEMCTL_ARGV]
    out = capsys.readouterr().out
    assert LANDED.isoformat() in out
    assert (LANDED + timedelta(seconds=60)).isoformat() in out
    assert _evidence(predicate.LandingEvidence.MERGE_MARKER, _main_tip(repo)) in out


@pytest.mark.parametrize('start', [M - 60, M], ids=['before', 'same-second'])
def test_a_unit_started_before_or_in_the_landing_second_is_not_yet(repo, systemctl, start):
    systemctl(_started_at(start))

    assert _run(UNIT, '42', '--repo', str(repo)) == NOT_YET


@pytest.mark.parametrize('a_longer_id_landed', [True, False], ids=['id-prefixes-a-landed-id', 'no-landing'])
def test_a_task_without_its_own_merge_on_main_is_not_yet(repo, systemctl, seed_task, a_longer_id_landed):
    task_id = seed_task('pending')
    if a_longer_id_landed:
        land_branch(repo, f'{task_id}0', LANDED)
    systemctl(_started_at(M + 60))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == NOT_YET


def test_the_latest_of_two_landings_is_the_one_compared(repo, systemctl):
    land_branch(repo, 42, LANDED + timedelta(hours=1))
    systemctl(_started_at(M + 60))

    assert _run(UNIT, '42', '--repo', str(repo)) == NOT_YET


def test_an_empty_start_value_is_an_error_naming_the_unit(repo, systemctl, capsys):
    systemctl('\n')

    assert _run(UNIT, '42', '--repo', str(repo)) == ERROR

    assert UNIT in capsys.readouterr().err


def test_a_failing_systemctl_is_an_error(repo, systemctl):
    systemctl(_started_at(M + 60), exit_code=1)

    assert _run(UNIT, '42', '--repo', str(repo)) == ERROR


def test_a_repo_path_that_is_not_a_repo_is_an_error(tmp_path, systemctl):
    systemctl(_started_at(M + 60))
    not_a_repo = tmp_path / 'plain'
    not_a_repo.mkdir()

    assert _run(UNIT, '42', '--repo', str(not_a_repo)) == ERROR


@pytest.mark.parametrize('argv', [(UNIT,), (UNIT, 'forty-two')], ids=['missing', 'non-integer'])
def test_a_bad_command_line_is_an_error(repo, systemctl, argv):
    systemctl(_started_at(M + 60))

    assert _run(*argv, '--repo', str(repo)) == ERROR


_CHILD_BUDGET_S = 60.0  # own time; the child needs well under a second


def test_a_real_child_process_passes_when_the_unit_started_after(repo, systemctl):
    systemctl(_started_at(M + 60))

    completed = run_on_own_time(
        [sys.executable, predicate.__file__, UNIT, '42', '--repo', str(repo)],
        budget=_CHILD_BUDGET_S,
    )

    assert completed.returncode == STARTED_AFTER, completed.stderr


# ── Linear landings: no merge marker, so the done task's done_provenance commit is the landing ──

def test_a_unit_started_after_a_fast_forward_landing_passes(repo, systemctl, seed_task, capsys):
    landed = land_fast_forward(repo, 'ff', LINEAR)
    task_id = seed_task('done', _merged(landed))
    systemctl(_started_at(L + 60))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == STARTED_AFTER

    out = capsys.readouterr().out
    assert LINEAR.isoformat() in out
    assert _evidence(predicate.LandingEvidence.DONE_PROVENANCE, landed) in out


@pytest.mark.parametrize('start', [L - 60, L], ids=['before', 'same-second'])
def test_a_unit_started_before_or_in_a_fast_forward_landing_second_is_not_yet(
    repo, systemctl, seed_task, start,
):
    task_id = seed_task('done', _merged(land_fast_forward(repo, 'ff', LINEAR)))
    systemctl(_started_at(start))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == NOT_YET


def _author_and_committer_epochs(repo: Path, commit: str) -> list[int]:
    shown = subprocess.run(
        ['git', '-C', str(repo), 'show', '-s', '--format=%at %ct', commit],
        check=True, capture_output=True, text=True, timeout=30,
    )
    return [int(epoch) for epoch in shown.stdout.split()]


@pytest.fixture
def rebased_landing(repo) -> tuple[str, str]:
    """(landed_sha, pre_rebase_sha) of a task authored at AUTHORED and rebased onto main at REBASED."""
    landed, pre_rebase = land_rebased(repo, 'rebased', authored_at=AUTHORED, rebased_at=REBASED)
    assert _author_and_committer_epochs(repo, landed) == [
        int(AUTHORED.timestamp()), int(REBASED.timestamp()),
    ]
    return landed, pre_rebase


@pytest.mark.parametrize(('start', 'expected'), [
    (AUTHORED + timedelta(minutes=30), NOT_YET),
    (REBASED + timedelta(minutes=1), STARTED_AFTER),
], ids=['between-authored-and-rebased', 'after-rebased'])
def test_a_rebased_landing_lands_at_its_committer_time(
    repo, systemctl, seed_task, rebased_landing, capsys, start, expected,
):
    landed, _ = rebased_landing
    task_id = seed_task('done', _merged(landed))
    systemctl(_started_at(int(start.timestamp())))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == expected

    out = capsys.readouterr().out
    assert REBASED.isoformat() in out
    assert AUTHORED.isoformat() not in out
    assert _evidence(predicate.LandingEvidence.DONE_PROVENANCE, landed) in out


def test_a_real_child_process_sees_a_fast_forward_landing(repo, systemctl, seed_task):
    task_id = seed_task('done', _merged(land_fast_forward(repo, 'ff', LINEAR)))
    systemctl(_started_at(L + 60))

    completed = run_on_own_time(
        [sys.executable, predicate.__file__, UNIT, str(task_id), '--repo', str(repo)],
        budget=_CHILD_BUDGET_S,
    )

    assert completed.returncode == STARTED_AFTER, completed.stderr


# ── The fallback's not-yet guards and its errors; every unit starts well after any landing ──

FAR_AFTER = int((REBASED + timedelta(days=1)).timestamp())
UNKNOWN_SHA = 'deadbeef' * 5


def _not_landed(out: str, task_id: int) -> bool:
    return f'task/{task_id} has not landed' in out


@pytest.mark.parametrize('metadata', [
    {'done_provenance': {'kind': 'deterministic-gate', 'escalation_id': 'esc-1-1'}},
    {},
], ids=['provenance-without-commit', 'no-provenance'])
def test_a_done_task_whose_provenance_names_no_commit_is_not_yet(
    repo, systemctl, seed_task, capsys, metadata,
):
    task_id = seed_task('done', metadata)
    systemctl(_started_at(FAR_AFTER))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == NOT_YET

    assert _not_landed(capsys.readouterr().out, task_id)


def test_a_done_task_whose_commit_is_not_on_main_is_not_yet(
    repo, systemctl, seed_task, rebased_landing, capsys,
):
    _, pre_rebase = rebased_landing
    task_id = seed_task('done', _merged(pre_rebase))
    systemctl(_started_at(FAR_AFTER))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == NOT_YET

    assert _not_landed(capsys.readouterr().out, task_id)


def test_a_done_task_whose_commit_the_repo_lacks_is_not_yet(repo, systemctl, seed_task, capsys):
    task_id = seed_task('done', _merged(UNKNOWN_SHA))
    systemctl(_started_at(FAR_AFTER))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == NOT_YET

    assert _not_landed(capsys.readouterr().out, task_id)


def test_a_pending_task_with_an_unmerged_branch_is_not_yet(repo, systemctl, seed_task, capsys):
    task_id = seed_task('pending')
    leave_unmerged(repo, task_id, LINEAR)
    systemctl(_started_at(FAR_AFTER))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == NOT_YET

    assert _not_landed(capsys.readouterr().out, task_id)


def test_an_unreachable_task_store_is_an_error_naming_the_task(repo, systemctl, capsys):
    systemctl(_started_at(FAR_AFTER))

    assert _run(UNIT, '909', '--repo', str(repo)) == ERROR

    assert 'task 909' in capsys.readouterr().err


def test_a_task_the_store_does_not_hold_is_an_error_naming_it(repo, systemctl, seed_task, capsys):
    absent = seed_task('done', _merged(UNKNOWN_SHA)) + 1
    systemctl(_started_at(FAR_AFTER))

    assert _run(UNIT, str(absent), '--repo', str(repo)) == ERROR

    assert f'task {absent}' in capsys.readouterr().err


@pytest.mark.parametrize('commit', ['main', '--output=/tmp/x'], ids=['ref', 'option-shaped'])
def test_a_provenance_commit_that_is_not_a_hex_object_id_is_an_error(
    repo, systemctl, seed_task, capsys, commit,
):
    task_id = seed_task('done', _merged(commit))
    systemctl(_started_at(FAR_AFTER))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == ERROR

    assert f'task {task_id}' in capsys.readouterr().err


def test_a_provenance_that_is_not_an_object_is_an_error(repo, systemctl, seed_task, capsys):
    task_id = seed_task('done', {'done_provenance': 'merged'})
    systemctl(_started_at(FAR_AFTER))

    assert _run(UNIT, str(task_id), '--repo', str(repo)) == ERROR

    assert f'task {task_id}' in capsys.readouterr().err


def test_a_merge_marker_landing_needs_no_task_store(repo, systemctl):
    systemctl(_started_at(M + 60))

    assert _run(UNIT, '42', '--repo', str(repo)) == STARTED_AFTER
