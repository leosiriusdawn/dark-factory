"""Tests for the watchdog's module-removal waiver tier (task 7198).

A watched commit that deletes or renames a Python module arms a
ModuleNotFoundError in every running orchestrator that started before it and
imports it lazily, so the fleet row's RemovalWaiver in
scripts/orchestrator-watchdog.py lets such a removal bypass the fleet-deploy
clock gates once a short grace has passed; scripts/_supervision.py runs the
gate. The git probe itself lives in scripts/_watched_module_removals.py. OPERATIONS.md
section 8 ("Fleet redeploy & watchdog") describes the behaviour.
"""

from __future__ import annotations

import importlib.util
import os
import pathlib
import subprocess
from collections.abc import Callable, Sequence
from types import ModuleType

import _supervision as supervision
import pytest
from _supervision import RemovalProbe, StalenessOutcome
from _systemd import RunResult, default_runner
from _watched_module_removals import ModuleRemovals, removals_since
from fake_watchdog_host import Answers, FakeHost, held_lease
from shared.fleet_coordination import FLEET_DEPLOY_CLOCK, WATCH_CLOSURE, Tier

from df_pytest_isolation import synthetic_unit

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO_ROOT = pathlib.Path(__file__).parents[2]

# Saved before any test wraps subprocess.run, so the fixture's own git calls
# and the pass-through wrappers below always reach the real binary.
_REAL_RUN = subprocess.run

T0 = 1_900_000_000
DEPLOY = T0 + 100
STARTED = DEPLOY + 10
CHANGE = T0 + 3600
STALE = synthetic_unit("stale")

GONE = "orchestrator/src/orchestrator/gone.py"
MOVED = "orchestrator/src/orchestrator/moved.py"
KEPT = "orchestrator/src/orchestrator/kept.py"
NEW = "orchestrator/src/orchestrator/new.py"
DATA = "orchestrator/src/orchestrator/data.json"
HELPER = "shared/src/shared/helper.py"
TEST_GONE = "orchestrator/tests/test_gone.py"
TOOL = "scripts/tool.py"


def _load_watchdog() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "orchestrator_watchdog", REPO_ROOT / "scripts" / "orchestrator-watchdog.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_module_removal_grace_defaults_to_600(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ORCH_MODULE_REMOVAL_GRACE_SECS", raising=False)
    assert _load_watchdog().MODULE_REMOVAL_GRACE_SECS == 600


def test_module_removal_grace_reads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ORCH_MODULE_REMOVAL_GRACE_SECS", "42")
    assert _load_watchdog().MODULE_REMOVAL_GRACE_SECS == 42


def test_malformed_module_removal_grace_falls_back_to_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ORCH_MODULE_REMOVAL_GRACE_SECS", "ten-minutes")
    assert _load_watchdog().MODULE_REMOVAL_GRACE_SECS == 600


@pytest.fixture
def wdog(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.delenv("ORCH_MODULE_REMOVAL_GRACE_SECS", raising=False)
    return _load_watchdog()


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




# The waiver on the fleet row: wdog.FLEET_TIER's RemovalWaiver, run by the
# engine's staleness pass on FakeHost, which answers the probe with
# host.removals. The probe itself is exercised against real git above.

NOW = 2_000_000_000


def _held_fleet(wdog: ModuleType, *units: str, clock_age: float = 100) -> FakeHost:
    """*units* installed, enabled and running since before a watched commit, with the fleet min interval holding."""
    host = FakeHost(now=NOW)
    for port, unit in enumerate(units or (STALE,), start=8190):
        host.install_socket(unit, port, ago_secs=wdog.STALENESS_GRACE_SECS + 3600)
    host.commit_epoch = NOW - wdog.STALENESS_GRACE_SECS - 100
    host.clocks[FLEET_DEPLOY_CLOCK] = NOW - clock_age
    return host


def _removed(wdog: ModuleType, *paths: str, landed_ago: float | None = None) -> RemovalProbe:
    """A probe answer whose first removal landed *landed_ago* seconds ago, by default exactly the grace."""
    ago = wdog.MODULE_REMOVAL_GRACE_SECS if landed_ago is None else landed_ago
    return RemovalProbe(ModuleRemovals(paths or (GONE,), int(NOW - ago)))


def _tick(wdog: ModuleType, host: FakeHost) -> supervision.TierDecision:
    decision = supervision.staleness_pass(wdog.FLEET_TIER, host)
    host.advance(60)
    return decision


def _redeploys(wdog: ModuleType, host: FakeHost) -> list[tuple[str, tuple[str, ...]]]:
    redeploy = wdog.FLEET_TIER.staleness.redeploy
    assert all(
        (unit, argv) == (redeploy.transient_unit, redeploy.argv)
        for unit, argv, _env in host.systemd.registrations
    ), host.systemd.registrations
    return [(unit, argv) for unit, argv, _env in host.systemd.registrations]


@pytest.mark.parametrize(
    ("offset", "kind"),
    [(-1, StalenessOutcome.MIN_INTERVAL), (0, StalenessOutcome.DELEGATED)],
    ids=["inside-grace", "grace-elapsed"],
)
def test_removal_becomes_due_exactly_when_grace_elapses(
    wdog: ModuleType, offset: int, kind: StalenessOutcome
) -> None:
    host = _held_fleet(wdog)
    host.removals = _removed(wdog, landed_ago=wdog.MODULE_REMOVAL_GRACE_SECS + offset)

    assert _tick(wdog, host).kind is kind
    assert len(_redeploys(wdog, host)) == (1 if kind is StalenessOutcome.DELEGATED else 0)


@pytest.mark.parametrize("old_unit_enabled", [True, False], ids=["enabled", "disabled"])
def test_the_probe_is_anchored_on_the_oldest_enabled_running_unit(
    wdog: ModuleType, old_unit_enabled: bool
) -> None:
    old, young = synthetic_unit("old"), synthetic_unit("young")
    host = _held_fleet(wdog, old)
    host.install_socket(young, 8191, ago_secs=600)
    if not old_unit_enabled:
        host.systemd.enabled.discard(old)
    host.removals = _removed(wdog)

    _tick(wdog, host)

    anchor = old if old_unit_enabled else young
    started = int(host.systemd.props[anchor]["ExecMainStartTimestamp"].removeprefix("@"))
    assert set(host.called("removed_modules_since")) == {
        (started, WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET])
    }, "the pre-delegation re-check re-probes from the same anchor"
    assert len(_redeploys(wdog, host)) == (1 if old_unit_enabled else 0)


def test_no_running_unit_probes_nothing(wdog: ModuleType) -> None:
    host = _held_fleet(wdog)
    host.systemd.running.clear()
    host.removals = _removed(wdog)

    assert _tick(wdog, host).kind is StalenessOutcome.MIN_INTERVAL
    assert host.called("removed_modules_since") == []


@pytest.mark.parametrize("removed", [GONE, HELPER], ids=["orchestrator", "shared"])
def test_due_removal_delegates_one_fleet_redeploy_inside_the_min_interval(
    wdog: ModuleType, removed: str
) -> None:
    host = _held_fleet(wdog)
    host.removals = _removed(wdog, removed)

    decision = _tick(wdog, host)

    assert decision.kind is StalenessOutcome.DELEGATED and decision.waived
    assert len(_redeploys(wdog, host)) == 1
    (line,) = [line for line in host.lines if "delegated" in line]
    assert "module-removal waiver" in line and removed in line, line


@pytest.mark.parametrize(("due", "delegated"), [(True, 1), (False, 0)], ids=["removal", "edit-only"])
def test_due_removal_delegates_while_the_coordinator_head_start_holds(
    wdog: ModuleType, due: bool, delegated: int
) -> None:
    host = _held_fleet(wdog, clock_age=wdog.ORCH_RESTART_MIN_INTERVAL_SECS + 60)
    host.removals = _removed(wdog) if due else RemovalProbe(None)

    _tick(wdog, host)

    assert len(_redeploys(wdog, host)) == delegated


def test_removal_landing_before_the_deploy_stamp_redeploys_units_started_before_it(
    wdog: ModuleType,
) -> None:
    """The clock is stamped when a sweep finishes, so a removal landing mid-sweep predates it."""
    host = _held_fleet(wdog, clock_age=wdog.MODULE_REMOVAL_GRACE_SECS - 60)
    host.removals = _removed(wdog)

    _tick(wdog, host)

    assert len(_redeploys(wdog, host)) == 1


def test_stale_fleet_without_a_removal_still_waits_out_the_min_interval(wdog: ModuleType) -> None:
    host = _held_fleet(wdog)

    assert _tick(wdog, host).kind is StalenessOutcome.MIN_INTERVAL
    assert _redeploys(wdog, host) == []


def test_live_lease_still_blocks_a_due_removal(wdog: ModuleType) -> None:
    host = _held_fleet(wdog)
    host.removals = _removed(wdog)
    host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(
        synthetic_unit("held"), tier=Tier.ORCHESTRATOR_FLEET, started_ts=NOW - 60
    )

    assert _tick(wdog, host).kind is StalenessOutcome.LEASED
    assert _redeploys(wdog, host) == []
    assert any("lease" in line for line in host.lines), host.lines


def test_due_removal_waives_the_commit_grace(wdog: ModuleType) -> None:
    host = _held_fleet(wdog)
    host.commit_epoch = NOW - 60
    host.removals = _removed(wdog)

    assert _tick(wdog, host).kind is StalenessOutcome.DELEGATED
    assert len(_redeploys(wdog, host)) == 1


def test_waiver_stops_once_the_redeploy_restarts_the_units(wdog: ModuleType) -> None:
    host = _held_fleet(wdog)
    host.removals = _removed(wdog)
    _tick(wdog, host)
    assert len(_redeploys(wdog, host)) == 1

    host.advance(300)
    host.start_unit(STALE, ago_secs=200)
    host.clocks[FLEET_DEPLOY_CLOCK] = host.now()
    _tick(wdog, host)

    assert len(_redeploys(wdog, host)) == 1


def test_units_restarted_mid_pass_cancel_the_waiver_delegation(wdog: ModuleType) -> None:
    host = _held_fleet(wdog)
    host.removals = Answers(_removed(wdog), RemovalProbe(None))

    decision = _tick(wdog, host)

    assert decision.kind is StalenessOutcome.RECHECK_HELD
    assert _redeploys(wdog, host) == []
    assert any("no longer finds the removal due" in line for line in host.lines), host.lines


def test_failed_probe_delegates_nothing_and_warns_once_per_skip_log_interval(
    wdog: ModuleType,
) -> None:
    host = _held_fleet(wdog)
    host.removals = RemovalProbe(None, ("module-removal probe: git exploded",))

    for _ in range(2 * supervision.SKIP_LOG_INTERVAL_SECS // 60):
        _tick(wdog, host)

    assert _redeploys(wdog, host) == []
    warnings = [line for line in host.lines if line.startswith("WARNING:")]
    assert len(warnings) == 2 and all("git exploded" in line for line in warnings), warnings
