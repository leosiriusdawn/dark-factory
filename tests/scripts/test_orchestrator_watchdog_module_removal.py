"""Tests for the module-removal probe behind the fleet row's RemovalWaiver (task 7198).

A watched commit that deletes or renames a Python module arms a
ModuleNotFoundError in every running orchestrator that started before it and
imports it lazily. scripts/_watched_module_removals.py::removals_since finds such
removals; these tests run it against real git. The waiver gate it feeds is
pinned on the engine in tests/scripts/test_supervision.py::TestRemovalWaiver,
and the fleet row's waiver value and boundary row 19 in
tests/scripts/test_orchestrator_watchdog.py. OPERATIONS.md section 8 ("Fleet
redeploy & watchdog") describes the behaviour.
"""

from __future__ import annotations

import os
import pathlib
import subprocess
from collections.abc import Callable, Sequence

import pytest
from _systemd import RunResult, default_runner
from _watched_module_removals import ModuleRemovals, removals_since
from shared.fleet_coordination import WATCH_CLOSURE, Tier

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

# Saved before any test wraps subprocess.run, so the fixture's own git calls
# and the pass-through wrappers below always reach the real binary.
_REAL_RUN = subprocess.run

T0 = 1_900_000_000
DEPLOY = T0 + 100
STARTED = DEPLOY + 10
CHANGE = T0 + 3600

GONE = "orchestrator/src/orchestrator/gone.py"
MOVED = "orchestrator/src/orchestrator/moved.py"
KEPT = "orchestrator/src/orchestrator/kept.py"
NEW = "orchestrator/src/orchestrator/new.py"
DATA = "orchestrator/src/orchestrator/data.json"
HELPER = "shared/src/shared/helper.py"
TEST_GONE = "orchestrator/tests/test_gone.py"
TOOL = "scripts/tool.py"


def _git(repo: pathlib.Path, epoch: int, *args: str) -> str:
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env["GIT_AUTHOR_DATE"] = env["GIT_COMMITTER_DATE"] = f"@{epoch} +0000"
    result = _REAL_RUN(
        [
            "git",
            "-c", "user.name=t",
            "-c", "user.email=t@t",
            "-c", "commit.gpgsign=false",
            "-c", "core.hooksPath=/dev/null",
            *args,
        ],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


def _build_repo(tmp_path: pathlib.Path) -> pathlib.Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, T0, "init", "-q", "-b", "main")
    for rel in (GONE, KEPT, DATA, HELPER, TEST_GONE, TOOL):
        path = repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"# {rel}\n")
    _git(repo, T0, "add", "-A")
    _git(repo, T0, "commit", "-q", "-m", "initial")
    return repo


def _commit(repo: pathlib.Path, epoch: int, message: str) -> None:
    _git(repo, epoch, "commit", "-q", "-m", message)


def _edit(repo: pathlib.Path, epoch: int, rel: str = KEPT) -> None:
    with (repo / rel).open("a") as handle:
        handle.write(f"# edited at {epoch}\n")
    _git(repo, epoch, "add", rel)
    _commit(repo, epoch, f"edit {rel}")


def _delete(repo: pathlib.Path, epoch: int, rel: str = GONE) -> None:
    _git(repo, epoch, "rm", "-q", rel)
    _commit(repo, epoch, f"delete {rel}")


def _rename(repo: pathlib.Path, epoch: int) -> None:
    _git(repo, epoch, "mv", GONE, MOVED)
    _commit(repo, epoch, "rename gone.py")


def _turn_into_package(repo: pathlib.Path, epoch: int) -> None:
    _git(repo, epoch, "rm", "-q", GONE)
    package_init = repo / GONE.removesuffix(".py") / "__init__.py"
    package_init.parent.mkdir()
    package_init.write_text("# now a package\n")
    _git(repo, epoch, "add", "-A")
    _commit(repo, epoch, "turn gone.py into a package")


def _add(repo: pathlib.Path, epoch: int) -> None:
    (repo / NEW).write_text("# new\n")
    _git(repo, epoch, "add", NEW)
    _commit(repo, epoch, "add new.py")


def _delete_outside_watched_with_edit(repo: pathlib.Path, epoch: int) -> None:
    _git(repo, epoch, "rm", "-q", TEST_GONE)
    with (repo / KEPT).open("a") as handle:
        handle.write("# edited\n")
    _git(repo, epoch, "add", KEPT)
    _commit(repo, epoch, "delete a test, edit kept.py")


Scenario = Callable[[pathlib.Path, int], None]

TRIGGERS = [
    pytest.param(_delete, (GONE,), id="delete"),
    pytest.param(_rename, (GONE,), id="rename"),
    pytest.param(lambda repo, epoch: _delete(repo, epoch, HELPER), (HELPER,), id="shared-delete"),
]

NON_TRIGGERS = [
    pytest.param(_edit, id="edit"),
    pytest.param(_add, id="add"),
    pytest.param(lambda repo, epoch: _delete(repo, epoch, DATA), id="non-py-delete"),
    pytest.param(_delete_outside_watched_with_edit, id="outside-watched-delete"),
]


class _RecordingLog:
    def __init__(self) -> None:
        self.warnings: list[str] = []

    def warning(self, msg: str) -> None:
        self.warnings.append(msg)


def _probe(
    repo_dir: pathlib.Path, since: float = STARTED, log: _RecordingLog | None = None
) -> ModuleRemovals | None:
    return removals_since(
        str(repo_dir), since, WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET], log or _RecordingLog()
    )


@pytest.mark.parametrize(("scenario", "expected"), TRIGGERS)
def test_removed_watched_module_is_reported_with_its_landing_time(
    tmp_path: pathlib.Path, scenario: Scenario, expected: tuple[str, ...]
) -> None:
    repo = _build_repo(tmp_path)
    scenario(repo, CHANGE)
    assert _probe(repo) == ModuleRemovals(expected, CHANGE)


@pytest.mark.parametrize("scenario", NON_TRIGGERS)
def test_change_that_removes_no_watched_module_reports_nothing(
    tmp_path: pathlib.Path, scenario: Scenario
) -> None:
    repo = _build_repo(tmp_path)
    scenario(repo, CHANGE)
    assert _probe(repo) is None


def test_module_turned_into_a_package_reads_as_a_removal(tmp_path: pathlib.Path) -> None:
    repo = _build_repo(tmp_path)
    _turn_into_package(repo, CHANGE)
    assert _probe(repo) == ModuleRemovals((GONE,), CHANGE)


def test_side_branch_removal_is_dated_by_its_merge_onto_main(tmp_path: pathlib.Path) -> None:
    repo = _build_repo(tmp_path)
    _git(repo, CHANGE - 1000, "checkout", "-q", "-b", "side")
    _delete(repo, CHANGE - 1000)
    _git(repo, CHANGE, "checkout", "-q", "main")
    _git(repo, CHANGE, "merge", "-q", "--no-ff", "-m", "merge side", "side")
    assert _probe(repo) == ModuleRemovals((GONE,), CHANGE)


def test_removal_before_the_baseline_is_not_reported(tmp_path: pathlib.Path) -> None:
    repo = _build_repo(tmp_path)
    _delete(repo, T0 + 50)
    assert _probe(repo) is None


def test_a_later_removal_does_not_defer_the_first(tmp_path: pathlib.Path) -> None:
    repo = _build_repo(tmp_path)
    _delete(repo, CHANGE)
    _delete(repo, CHANGE + 570, HELPER)
    assert _probe(repo) == ModuleRemovals((GONE, HELPER), CHANGE)


def test_the_probe_runs_git_through_the_injected_runner(tmp_path: pathlib.Path) -> None:
    repo = _build_repo(tmp_path)
    _delete(repo, CHANGE)
    argvs: list[list[str]] = []

    def recording_runner(
        argv: Sequence[str], timeout: float, *, stdin: str | None = None
    ) -> RunResult:
        argvs.append(list(argv))
        return default_runner(argv, timeout, stdin=stdin)

    removals = removals_since(
        str(repo), STARTED, WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET], _RecordingLog(),
        run=recording_runner,
    )

    assert removals == ModuleRemovals((GONE,), CHANGE)
    assert [argv[:4] for argv in argvs] == [
        ["git", "-C", str(repo), command] for command in ("rev-list", "diff", "log")
    ]


ProbeBreaker = Callable[[pytest.MonkeyPatch, pathlib.Path, pathlib.Path], tuple[pathlib.Path, float]]


def _a_non_repo(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, repo: pathlib.Path
) -> tuple[pathlib.Path, float]:
    not_a_repo = tmp_path / "not-a-repo"
    not_a_repo.mkdir()
    return not_a_repo, STARTED


def _git_raising(exc: Exception) -> ProbeBreaker:
    def breaker(
        monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, repo: pathlib.Path
    ) -> tuple[pathlib.Path, float]:
        def run(argv, *args, **kwargs):
            if argv[0] == "git":
                raise exc
            return _REAL_RUN(argv, *args, **kwargs)

        monkeypatch.setattr(subprocess, "run", run)
        return repo, STARTED

    return breaker


def _a_baseline_before_all_history(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, repo: pathlib.Path
) -> tuple[pathlib.Path, float]:
    return repo, T0 - 1000


@pytest.mark.parametrize(
    "breaker",
    [
        pytest.param(_a_non_repo, id="not-a-repo"),
        pytest.param(_git_raising(FileNotFoundError("git")), id="git-missing"),
        pytest.param(_git_raising(subprocess.TimeoutExpired(["git"], 5)), id="git-timeout"),
        pytest.param(_a_baseline_before_all_history, id="no-mainline-base"),
    ],
)
def test_failed_probe_reports_nothing_and_warns(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    breaker: ProbeBreaker,
) -> None:
    repo = _build_repo(tmp_path)
    _delete(repo, CHANGE)
    repo_dir, since = breaker(monkeypatch, tmp_path, repo)
    log = _RecordingLog()
    assert _probe(repo_dir, since, log) is None
    assert log.warnings
