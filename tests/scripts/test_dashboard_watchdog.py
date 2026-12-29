"""Tests for scripts/dashboard-watchdog.py, the dashboard tier's row on the supervision engine.

The module has a hyphenated filename, so it is loaded by path, the same idiom
as tests/scripts/test_orchestrator_watchdog.py.

Behaviour (boundary rows B1-B6, I5, 21 and 21b) is replayed through
tests/scripts/fake_watchdog_host.py's FakeHost against mod.DASHBOARD_TIER via
the real entry point, mod.main(host=...). The engine's own mechanics are pinned
in tests/scripts/test_supervision.py and the real host's in
tests/scripts/test_watchdog_host.py. End-to-end wiring is covered by direct
executions of the script with PATH shims and a fake uv, and, against the REAL
born-at-L2 ``escalation.submit`` writer, by
dashboard/tests/test_dashboard_watchdog_storm_escape.py.

This file runs in the ``scripts/`` verify lane, whose environment is the
``shared`` project's: ``shared`` does not depend on ``escalation``, so nothing
here may import it. ``yaml`` and ``orchestrator.config`` are reachable there,
which the queue-dir pins below rely on.
"""

import inspect
import json
import os
import pathlib
import re
import socket
import subprocess
import sys
import time
import types
import urllib.parse
from collections.abc import Callable

import _supervision as supervision
import _watchdog_crash_loop
import pytest
import yaml
from _supervision import TierState, UnitState
from _systemd import JournalLog, Phase, ReviveOutcome
from _watchdog_host import WatchdogHost
from fake_uv import argv_flag, recorded_argvs, write_fake_uv
from fake_watchdog_host import FakeHost
from orchestrator.config import YamlSettingsSource, _deep_merge, _load_defaults
from shared.fleet_coordination import SUPERVISION_STATE
from systemd_doubles import recording_journal

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO_ROOT = pathlib.Path(__file__).parents[2]
WATCHDOG_PATH = REPO_ROOT / "scripts" / "dashboard-watchdog.py"


_KNOBS = (
    "DASHBOARD_WATCHDOG_PROBE_URL",
    "DASHBOARD_WATCHDOG_PROBE_TIMEOUT",
    "DASHBOARD_WATCHDOG_GRACE_SECS",
    "DASHBOARD_WATCHDOG_FAIL_STREAK",
    "DASHBOARD_WATCHDOG_MAX_RESTARTS",
    "DASHBOARD_WATCHDOG_RATE_WINDOW_SECS",
    "DASHBOARD_WATCHDOG_STATE",
    "DASHBOARD_WATCHDOG_QUEUE_DIR",
    "DASHBOARD_WATCHDOG_UV_BIN",
)


@pytest.fixture()
def mod(monkeypatch: pytest.MonkeyPatch, load_dashboard_watchdog: Callable[[], types.ModuleType]) -> types.ModuleType:
    """The watchdog loaded with every DASHBOARD_WATCHDOG_* knob at its default."""
    for knob in _KNOBS:
        monkeypatch.delenv(knob, raising=False)
    return load_dashboard_watchdog()


# ---------------------------------------------------------------------------
# Contract constants (plans/dashboard-availability-prd.md §Contract)
# ---------------------------------------------------------------------------


def test_probe_url_is_the_shallow_endpoint(load_dashboard_watchdog: Callable[[], types.ModuleType]):
    """The probe targets /api/health, the bare {'status': 'ok'} handler.

    dashboard/src/dashboard/app.py defines /api/health with no DB access,
    immediately above /healthz which performs three _DB_PROBE_TIMEOUT=5.0 DB
    probes.  Probing the deep endpoint is what made a merely-slow dashboard
    look dead during the 2026-07-30 restart storm.
    """
    mod = load_dashboard_watchdog()
    assert mod.PROBE_URL == "http://127.0.0.1:8080/api/health"


def test_fail_streak_is_three(load_dashboard_watchdog: Callable[[], types.ModuleType]):
    """FAIL_STREAK is the MANDATED constant name (the sidecar delivered_check
    greps ``scripts/`` for it), and 3 consecutive misses × the timer's 30s
    cadence sets the ~90s sustained-outage detection latency."""
    mod = load_dashboard_watchdog()
    assert mod.FAIL_STREAK == 3


def test_grace_secs_is_sixty(load_dashboard_watchdog: Callable[[], types.ModuleType]):
    mod = load_dashboard_watchdog()
    assert mod.GRACE_SECS == 60


def test_rate_ceiling_constants(load_dashboard_watchdog: Callable[[], types.ModuleType]):
    """At most MAX_RESTARTS restarts inside a rolling RATE_WINDOW_SECS."""
    mod = load_dashboard_watchdog()
    assert mod.MAX_RESTARTS == 3
    assert mod.RATE_WINDOW_SECS == 3600


def test_probe_timeout_is_five_seconds(load_dashboard_watchdog: Callable[[], types.ModuleType]):
    mod = load_dashboard_watchdog()
    assert mod.PROBE_TIMEOUT == 5


@pytest.mark.parametrize("raw", ["0", "-2", "three"])
def test_a_bad_count_knob_falls_back_to_its_default_and_main_journals_it(
    monkeypatch: pytest.MonkeyPatch, raw: str, load_dashboard_watchdog: Callable[[], types.ModuleType]
) -> None:
    for knob in _KNOBS:
        monkeypatch.delenv(knob, raising=False)
    counts = (
        "DASHBOARD_WATCHDOG_PROBE_TIMEOUT",
        "DASHBOARD_WATCHDOG_FAIL_STREAK",
        "DASHBOARD_WATCHDOG_MAX_RESTARTS",
        "DASHBOARD_WATCHDOG_RATE_WINDOW_SECS",
    )
    for knob in counts:
        monkeypatch.setenv(knob, raw)

    dash = Dashboard(load_dashboard_watchdog())
    dash.tick(UP)

    mod = dash.mod
    assert (mod.PROBE_TIMEOUT, mod.FAIL_STREAK, mod.MAX_RESTARTS, mod.RATE_WINDOW_SECS) == (5, 3, 3, 3600)
    warnings = [line for line in dash.host.lines if line.startswith("WARNING:")]
    assert len(warnings) == len(counts)
    for knob, warning in zip(counts, warnings, strict=True):
        assert f"{knob}={raw!r}" in warning and "using the default" in warning


@pytest.mark.parametrize(("raw", "grace"), [("0", 0), ("-1", 60), ("soon", 60)])
def test_a_zero_grace_is_honoured_and_a_negative_or_non_integer_one_falls_back(
    monkeypatch: pytest.MonkeyPatch, raw: str, grace: int, load_dashboard_watchdog: Callable[[], types.ModuleType]
) -> None:
    for knob in _KNOBS:
        monkeypatch.delenv(knob, raising=False)
    monkeypatch.setenv("DASHBOARD_WATCHDOG_GRACE_SECS", raw)

    mod = load_dashboard_watchdog()
    assert grace == mod.GRACE_SECS


def test_dashboard_unit_name(load_dashboard_watchdog: Callable[[], types.ModuleType]):
    mod = load_dashboard_watchdog()
    assert mod.DASHBOARD_UNIT == "dark-factory-dashboard.service"


def test_the_module_journal_is_the_shared_journal_log_tagged_dashboard_watchdog(monkeypatch, load_dashboard_watchdog: Callable[[], types.ModuleType]):
    mod = load_dashboard_watchdog()
    calls: list[tuple[list[str], object]] = []

    def fake_run(argv, *args, **kwargs):
        calls.append((list(argv), kwargs.get("input")))
        return subprocess.CompletedProcess(list(argv), 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    mod.log("hello")
    mod.log.warning("x")

    assert isinstance(mod.log, JournalLog)
    assert calls == [
        (["systemd-cat", "-t", "dashboard-watchdog"], "hello"),
        (["systemd-cat", "-t", "dashboard-watchdog"], "WARNING: x"),
    ]


# ---------------------------------------------------------------------------
# The dashboard row
# ---------------------------------------------------------------------------


def test_the_dashboard_tier_row(mod: types.ModuleType) -> None:
    expected = supervision.TierSpec(
        name="dashboard",
        units=supervision.StaticUnits((mod.DASHBOARD_UNIT,)),
        startup_grace_secs=mod.GRACE_SECS,
        state_file=SUPERVISION_STATE["dashboard"],
        lease_tier=None,
        liveness=supervision.LivenessPolicy(
            probe=supervision.HttpOk(mod.PROBE_URL, mod.PROBE_TIMEOUT),
            streak=supervision.Streak(mod.FAIL_STREAK, 0),
            revive=supervision.Revive(no_block=False, reset_socket=False),
            storm_escape=supervision.StormEscape(
                mod.MAX_RESTARTS,
                mod.RATE_WINDOW_SECS,
                True,
                "dashboard-watchdog-restart-ceiling",
                "harness-dashboard-watchdog",
            ),
        ),
        staleness=None,
    )

    assert expected == mod.DASHBOARD_TIER


# ---------------------------------------------------------------------------
# Tick harness: the row on a FakeHost, one 30 s timer tick per probe answer
# ---------------------------------------------------------------------------

UP, DOWN, SILENT = 200, 503, None
TICK_SECS = 30
OUTSIDE_GRACE_SECS = 10_000
NOW = 2_000_000_000.0


class Dashboard:
    """mod.main(host=...) over a FakeHost whose dashboard unit started long ago."""

    def __init__(self, mod: types.ModuleType, *, started_ago: float = OUTSIDE_GRACE_SECS) -> None:
        self.mod = mod
        self.unit = mod.DASHBOARD_UNIT
        self.host = FakeHost(now=NOW)
        self.host.start_unit(self.unit, ago_secs=started_ago)
        self.states: list[UnitState] = []

    @property
    def state(self) -> UnitState:
        return self.host.states.get("dashboard", TierState.empty()).units.get(self.unit, UnitState())

    def seed(self, state: UnitState) -> None:
        self.host.states["dashboard"] = TierState(units={self.unit: state})

    def tick(self, *answers: int | None) -> None:
        for answer in answers:
            self.host.statuses[self.mod.PROBE_URL] = answer
            assert self.mod.main(host=self.host) == 0
            self.states.append(self.state)
            self.host.advance(TICK_SECS)

    def fail_streak(self) -> None:
        self.tick(*[DOWN] * self.mod.FAIL_STREAK)

    @property
    def streaks(self) -> list[int]:
        return [state.streak for state in self.states]

    @property
    def revives(self) -> list[tuple[str, bool, bool]]:
        return self.host.systemd.revives

    @property
    def pages(self) -> list[supervision.Page]:
        return self.host.pages


@pytest.fixture()
def dash(mod: types.ModuleType) -> Dashboard:
    return Dashboard(mod)


def recent(dash: Dashboard, n: int, *, age_secs: float = 60) -> tuple[float, ...]:
    return (dash.host.now() - age_secs,) * n


# ---------------------------------------------------------------------------
# B1 — healthy steady state
# ---------------------------------------------------------------------------


def test_b1_healthy_steady_state_never_actuates_or_journals(dash: Dashboard) -> None:
    dash.tick(*[UP] * 30)

    assert dash.host.mutating_calls == 0
    assert dash.host.lines == []


@pytest.mark.parametrize("seeded", [False, True])
def test_b1_healthy_ticks_never_write_the_state_file(dash: Dashboard, seeded: bool) -> None:
    if seeded:
        dash.seed(UnitState(revive_epochs=recent(dash, 1)))

    dash.tick(*[UP] * 10)

    assert dash.host.called("write_state") == []


def test_b1_a_healthy_tick_clears_a_seeded_streak(dash: Dashboard) -> None:
    dash.seed(UnitState(streak=2, streak_updated=NOW - TICK_SECS))

    dash.tick(UP)

    assert dash.state.streak == 0
    assert dash.revives == []


# ---------------------------------------------------------------------------
# B2 — a single transient miss must not restart anything
# ---------------------------------------------------------------------------


def test_b2_a_single_miss_never_revives(dash: Dashboard) -> None:
    dash.tick(UP, UP, DOWN, UP, UP)

    assert dash.streaks == [0, 0, 1, 0, 0]
    assert dash.revives == []


def test_b2_two_misses_bank_two(dash: Dashboard) -> None:
    dash.tick(DOWN, SILENT)

    assert dash.streaks == [1, 2]
    assert dash.revives == []


def test_b2_alternating_failures_never_reach_two(dash: Dashboard) -> None:
    dash.tick(*[DOWN, UP] * 10)

    assert max(dash.streaks) == 1
    assert dash.revives == []


# ---------------------------------------------------------------------------
# B3 — a sustained outage revives exactly once per completed streak
# ---------------------------------------------------------------------------


def test_b3_the_third_miss_revives_once_and_records_its_epoch(dash: Dashboard) -> None:
    dash.tick(DOWN, DOWN)
    revived_at = dash.host.now()
    dash.tick(DOWN)

    assert dash.revives == [(dash.unit, False, False)]
    assert dash.state.revive_epochs == (revived_at,)


def test_b3_six_misses_revive_twice(dash: Dashboard) -> None:
    dash.tick(*[DOWN] * 6)

    assert len(dash.revives) == 2


def test_b3_the_streak_restarts_after_a_revive(dash: Dashboard) -> None:
    dash.tick(*[DOWN] * 4)

    assert dash.streaks == [1, 2, 0, 1]


def test_b3_the_revived_line_carries_the_revive_outcome(dash: Dashboard) -> None:
    dash.fail_streak()

    assert ReviveOutcome(dash.unit, (), ()).describe() in dash.host.lines[-1]
    assert "revived" in dash.host.lines[-1]


def test_b3_a_timed_out_restart_is_recorded_and_reads_unconfirmed(dash: Dashboard) -> None:
    dash.host.systemd.revive_result = lambda unit: ReviveOutcome(unit, (Phase.RESTART,), ())

    dash.fail_streak()

    assert len(dash.state.revive_epochs) == 1
    assert "unconfirmed" in dash.host.lines[-1]


# ---------------------------------------------------------------------------
# B5 — startup grace
# ---------------------------------------------------------------------------


def test_b5_a_freshly_started_unit_is_not_probed(mod: types.ModuleType) -> None:
    dash = Dashboard(mod, started_ago=10)

    dash.tick(DOWN)

    assert dash.host.called("http_status") == []
    assert dash.state.streak == 0
    assert any("in-grace" in line for line in dash.host.lines)


def test_b5_grace_clears_a_seeded_streak(mod: types.ModuleType) -> None:
    dash = Dashboard(mod, started_ago=10)
    dash.seed(UnitState(streak=2, streak_updated=NOW - TICK_SECS))

    dash.tick(DOWN)

    assert dash.state.streak == 0
    assert dash.revives == []


def test_b5_grace_is_a_window_not_a_permanent_suppression(mod: types.ModuleType) -> None:
    dash = Dashboard(mod, started_ago=mod.GRACE_SECS + 120)

    dash.fail_streak()

    assert len(dash.revives) == 1


def test_b5_an_unknown_instance_applies_no_grace(dash: Dashboard) -> None:
    dash.host.systemd.props[dash.unit] = {}

    dash.fail_streak()

    assert len(dash.revives) == 1


# ---------------------------------------------------------------------------
# B6 — slow-but-alive: the 2026-07-30 incident regression
# ---------------------------------------------------------------------------

DEEP_URL = "http://127.0.0.1:8080/healthz"


def test_b6_a_slow_deep_endpoint_never_revives_a_serving_dashboard(dash: Dashboard) -> None:
    dash.host.statuses[DEEP_URL] = 503

    dash.tick(*[UP] * 10)

    assert {args[0] for args in dash.host.called("http_status")} == {dash.mod.PROBE_URL}
    assert dash.host.mutating_calls == 0


# ---------------------------------------------------------------------------
# B4 — the restart ceiling and its storm escape episode
# ---------------------------------------------------------------------------


def test_b4_at_the_ceiling_it_pages_once_and_stops_reviving(dash: Dashboard) -> None:
    dash.seed(UnitState(revive_epochs=recent(dash, dash.mod.MAX_RESTARTS)))

    dash.fail_streak()
    assert dash.revives == []
    assert len(dash.pages) == 1
    assert dash.state.escape_open is True

    dash.tick(*[DOWN] * 10)
    assert dash.revives == []
    assert len(dash.pages) == 1


def test_b4_the_window_is_rolling(dash: Dashboard) -> None:
    dash.seed(UnitState(
        revive_epochs=recent(dash, dash.mod.MAX_RESTARTS, age_secs=dash.mod.RATE_WINDOW_SECS + 60)
    ))

    dash.fail_streak()

    assert len(dash.revives) == 1
    assert dash.pages == []


def test_b4_one_fewer_than_the_ceiling_still_revives_and_that_revive_escalates_next_time(
    dash: Dashboard,
) -> None:
    dash.seed(UnitState(revive_epochs=recent(dash, dash.mod.MAX_RESTARTS - 1)))

    dash.fail_streak()
    assert len(dash.revives) == 1
    assert dash.pages == []

    dash.fail_streak()
    assert len(dash.revives) == 1
    assert len(dash.pages) == 1


def test_b4_page_identity_is_the_dashboards(dash: Dashboard) -> None:
    dash.seed(UnitState(revive_epochs=recent(dash, dash.mod.MAX_RESTARTS)))

    dash.fail_streak()

    (page,) = dash.pages
    assert page.sentinel == dash.mod.ESCALATION_TASK_SENTINEL
    assert page.agent_role == dash.mod.ESCALATION_AGENT_ROLE
    assert (page.severity, page.category) == (supervision.PAGE_SEVERITY, supervision.PAGE_CATEGORY)
    assert "\n" not in page.summary and len(page.summary) <= 400
    assert dash.unit in page.summary
    assert f"revived {dash.mod.MAX_RESTARTS} times" in page.summary
    assert f"ceiling of {dash.mod.MAX_RESTARTS};" in page.summary
    assert dash.mod.PROBE_URL in page.detail


def open_seed(dash: Dashboard) -> None:
    dash.seed(UnitState(
        revive_epochs=recent(dash, dash.mod.MAX_RESTARTS),
        escape_open=True,
        last_page={dash.mod.ESCALATION_TASK_SENTINEL: dash.host.now() - 60},
    ))


def test_recovery_closes_the_episode_with_one_line(dash: Dashboard) -> None:
    open_seed(dash)

    dash.tick(UP)

    assert dash.state.escape_open is False
    (line,) = dash.host.lines
    assert "closed" in line


def test_tripped_and_still_failing_stays_quiet(dash: Dashboard) -> None:
    open_seed(dash)

    dash.tick(*[DOWN] * 10)

    assert dash.revives == []
    assert dash.pages == []


def test_tripped_failures_do_not_bank_a_streak(dash: Dashboard) -> None:
    open_seed(dash)

    dash.tick(*[DOWN] * 10)

    assert dash.streaks == [0] * 10


def test_recovery_keeps_the_rolling_revive_window(dash: Dashboard) -> None:
    open_seed(dash)
    epochs = dash.state.revive_epochs

    dash.tick(UP)
    assert dash.state.revive_epochs == epochs

    dash.fail_streak()
    assert dash.revives == []
    assert dash.state.escape_open is True


def storm(dash: Dashboard) -> None:
    """MAX_RESTARTS revives, then the completed streak that trips the ceiling."""
    for _ in range(dash.mod.MAX_RESTARTS + 1):
        dash.fail_streak()


def test_dedup_is_per_window_not_forever(dash: Dashboard) -> None:
    storm(dash)
    assert len(dash.pages) == 1

    dash.tick(UP)
    dash.host.advance(dash.mod.RATE_WINDOW_SECS)
    storm(dash)

    assert len(dash.pages) == 2
    assert len(dash.revives) == 2 * dash.mod.MAX_RESTARTS


def test_flapping_dashboard_files_one_page_per_rate_window(dash: Dashboard) -> None:
    storm(dash)
    assert len(dash.revives) == dash.mod.MAX_RESTARTS
    assert len(dash.pages) == 1

    for _ in range(5):
        dash.tick(UP, *[DOWN] * dash.mod.FAIL_STREAK)

    assert len(dash.pages) == 1
    assert len(dash.revives) == dash.mod.MAX_RESTARTS


def test_the_page_dedup_expires_with_the_rolling_window(dash: Dashboard) -> None:
    storm(dash)
    for _ in range(5):
        dash.tick(UP, *[DOWN] * dash.mod.FAIL_STREAK)
    dash.tick(UP)

    dash.host.advance(dash.mod.RATE_WINDOW_SECS + 600)
    storm(dash)

    assert len(dash.pages) == 2
    assert len(dash.revives) == 2 * dash.mod.MAX_RESTARTS


# ---------------------------------------------------------------------------
# I5 — the watchdog never turns its own tooling failure into a revive, and
# never fails the oneshot
# ---------------------------------------------------------------------------


def test_i5_a_raising_show_is_an_error_that_acts_on_nothing(dash: Dashboard) -> None:
    dash.host.raising["show"] = RuntimeError("systemctl show broke")

    dash.tick(*[DOWN] * 6)

    assert dash.host.mutating_calls == 0
    assert dash.host.called("http_status") == []
    assert dash.host.lines == [
        f"dashboard: {dash.unit} error at gate startup-grace: RuntimeError: systemctl show broke"
    ] * 6


def test_i5_an_unwritable_state_never_revives(dash: Dashboard) -> None:
    dash.host.write_fails = True

    dash.tick(*[DOWN] * 6)

    assert dash.revives == []


def test_i5_a_failed_page_still_stops_revives(dash: Dashboard) -> None:
    dash.host.page_fails = True
    dash.seed(UnitState(revive_epochs=recent(dash, dash.mod.MAX_RESTARTS)))

    dash.tick(*[DOWN] * 6)

    assert dash.revives == []
    assert len(dash.pages) == 1


def test_i5_main_exits_zero_on_a_normal_tick(dash: Dashboard) -> None:
    assert dash.mod.main(host=dash.host) == 0


def test_i5_main_exits_zero_when_the_host_read_and_log_both_raise(
    dash: Dashboard, monkeypatch: pytest.MonkeyPatch
) -> None:
    journal: list[tuple[list[str], object]] = []

    def fake_run(argv, *args, **kwargs):
        journal.append((list(argv), kwargs.get("input")))
        return subprocess.CompletedProcess(list(argv), 0, stdout="", stderr="")

    def broken_log(line: str) -> None:
        raise OSError("journal gone")

    monkeypatch.setattr(subprocess, "run", fake_run)
    dash.host.raising["read_state"] = RuntimeError("state unreadable")
    monkeypatch.setattr(dash.host, "log", broken_log)

    assert dash.mod.main(host=dash.host) == 0
    assert dash.revives == []
    ((argv, stdin),) = journal
    assert argv == ["systemd-cat", "-t", "dashboard-watchdog"]
    assert isinstance(stdin, str) and stdin.startswith("WARNING:") and "journal gone" in stdin


# ---------------------------------------------------------------------------
# Boundary rows 21 and 21b of
# plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md
# ---------------------------------------------------------------------------


def test_row_21_three_revives_then_one_page_and_no_revive_until_a_200(dash: Dashboard) -> None:
    for _ in range(3):
        dash.fail_streak()
    assert len(dash.revives) == 3

    dash.fail_streak()
    assert len(dash.pages) == 1
    assert len(dash.revives) == 3

    dash.host.advance(dash.mod.RATE_WINDOW_SECS + 60)
    dash.tick(*[DOWN] * 5)
    assert len(dash.revives) == 3

    dash.tick(UP)
    assert dash.state.escape_open is False


def test_row_21b_todays_open_episode_survives_the_deploy(
    dash: Dashboard, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / "state.json"
    path.write_text(
        json.dumps(
            {
                "streak": 2,
                "restarts": [NOW - 60] * 3,
                "ceiling_open": True,
                "last_escalation_epoch": NOW - 60,
            }
        )
    )
    lines: list[str] = []
    real_host = WatchdogHost(
        repo_dir=str(REPO_ROOT),
        log=recording_journal(lines),
        environ={"DASHBOARD_WATCHDOG_STATE": str(path)},
    )

    decoded = real_host.read_state(dash.mod.DASHBOARD_TIER)
    assert lines == []
    dash.host.states["dashboard"] = decoded

    dash.tick(*[DOWN] * 23)

    assert dash.revives == []
    assert dash.pages == []


# ---------------------------------------------------------------------------
# B6 — slow-but-alive (the 2026-07-30 incident regression) + unit-file contract
# ---------------------------------------------------------------------------

WATCHDOG_UNIT_PATH = REPO_ROOT / "dashboard" / "dark-factory-dashboard-watchdog.service"
WATCHDOG_TIMER_PATH = REPO_ROOT / "dashboard" / "dark-factory-dashboard-watchdog.timer"

#: The unit the watchdog supervises — the only other place in the repo that
#: names the port the probe URL has to reach.
DASHBOARD_SERVICE_PATH = REPO_ROOT / "dashboard" / "dark-factory-dashboard.service"

#: The orchestrator config — the only other place in the repo that names the
#: escalation queue directory the watchdog writes its born-at-L2 into.
#: ``dark-factory-orchestrator.yaml`` is the canonical required basename (the
#: dashboard's escalation-URL discovery keys on it); discovery reads no legacy
#: spelling (retired, task 7138), and none is a name to accept here.
ORCH_CONFIG_PATH = REPO_ROOT / "dark-factory-orchestrator.yaml"


def test_b6_unit_execstart_invokes_the_watchdog_script():
    """The supervision policy must live in a tested script, not in an sh -c.

    The retired ExecStart was a contract-in-prose (INV-1): probe target,
    timeout, and restart policy were all inside a shell string no test could
    reach, which is why a single-sample restarter shipped unnoticed.
    """
    unit = WATCHDOG_UNIT_PATH.read_text(encoding="utf-8")
    exec_lines = [ln for ln in unit.splitlines() if ln.startswith("ExecStart=")]

    assert len(exec_lines) == 1, f"expected exactly one ExecStart: {exec_lines}"
    assert "scripts/dashboard-watchdog.py" in exec_lines[0], exec_lines[0]


def test_b6_watchdog_script_is_executable():
    """ExecStart runs the script DIRECTLY, so it must stay mode 100755.

    Lose the +x — a chmod, a copy through a tool that drops modes, a patch
    applied with the wrong mode — and every tick dies with status 203/EXEC
    before it runs: no probe, no restart, no escalation, and the only signal
    is a red unit nobody is watching. Same untested-supervision-seam class
    (INV-1) as the inline shell this rewrite retired.
    """
    assert os.access(WATCHDOG_PATH, os.X_OK), (
        f"{WATCHDOG_PATH} is not executable; ExecStart= invokes it directly, "
        "so systemd would fail every tick with 203/EXEC"
    )


# A stand-in for systemctl and systemd-cat on PATH: it records each call, with
# systemd-cat's stdin, exits 0 and prints nothing, so the unit reads as enabled
# with no known instance (no startup grace).
_HOST_SHIM = """#!{python}
import json, os, sys
name = os.path.basename(sys.argv[0])
stdin = sys.stdin.read() if name == "systemd-cat" else None
with open(os.environ["DASHBOARD_WATCHDOG_TEST_CALLS"], "a", encoding="utf-8") as calls:
    calls.write(json.dumps({{"argv": [name, *sys.argv[1:]], "stdin": stdin}}) + "\\n")
"""


def _run_directly(tmp_path: pathlib.Path, **knobs: str) -> list[dict]:
    """Execute the script as ExecStart does, against a refused probe port; every recorded shim call."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("systemctl", "systemd-cat"):
        shim = bin_dir / name
        shim.write_text(_HOST_SHIM.format(python=sys.executable), encoding="utf-8")
        shim.chmod(0o755)
    calls_path = tmp_path / "calls.jsonl"
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("PYTHONPATH", "PYTHONSAFEPATH") and k not in _KNOBS
    }
    with socket.socket() as refused:
        refused.bind(("127.0.0.1", 0))
        env.update(
            PATH=f"{bin_dir}{os.pathsep}{env.get('PATH', '')}",
            DASHBOARD_WATCHDOG_TEST_CALLS=str(calls_path),
            DASHBOARD_WATCHDOG_PROBE_URL=f"http://127.0.0.1:{refused.getsockname()[1]}/api/health",
            DASHBOARD_WATCHDOG_PROBE_TIMEOUT="2",
            **knobs,
        )
        result = subprocess.run(
            [sys.executable, str(WATCHDOG_PATH)],
            env=env,
            cwd=tmp_path,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
        )
    assert result.returncode == 0, f"direct execution failed: {result.stderr}"
    return [json.loads(line) for line in calls_path.read_text(encoding="utf-8").splitlines()]


def test_b6_watchdog_runs_as_a_directly_executed_script(tmp_path: pathlib.Path) -> None:
    """ExecStart runs the file directly, so its flat sibling and ``shared`` imports must resolve from the script alone."""
    state_path = tmp_path / "state.json"

    calls = _run_directly(
        tmp_path,
        DASHBOARD_WATCHDOG_STATE=str(state_path),
        DASHBOARD_WATCHDOG_QUEUE_DIR=str(tmp_path / "escalations"),
        DASHBOARD_WATCHDOG_FAIL_STREAK="3",
    )

    journal = [call for call in calls if call["argv"][0] == "systemd-cat"]
    assert all(call["argv"] == ["systemd-cat", "-t", "dashboard-watchdog"] for call in journal), journal
    unit = "dark-factory-dashboard.service"
    assert any(
        "dashboard:" in call["stdin"] and unit in call["stdin"]
        and "streak-pending" in call["stdin"] and "1/3" in call["stdin"]
        for call in journal
    ), journal
    body = json.loads(state_path.read_text(encoding="utf-8"))
    assert body["schema"] == 1
    assert body["units"][unit]["streak"] == 1


def test_b4_ceiling_escalation_runs_uv_without_syncing_the_shared_venv(
    tmp_path: pathlib.Path,
) -> None:
    """The restart-ceiling page must not reinstall into the shared root .venv the dashboard runs from.

    Rationale: tests/scripts/test_uv_run_venv_isolation.py. A direct execution
    whose pre-engine state body already holds MAX_RESTARTS recent restarts, so
    its one failing check trips the ceiling and pages through the fake uv.
    """
    uv, record = write_fake_uv(tmp_path)
    queue_dir = tmp_path / "escalations"
    state_path = tmp_path / "state.json"
    now = time.time()
    state_path.write_text(
        json.dumps(
            {
                "streak": 0,
                "restarts": [now - 60] * 3,
                "ceiling_open": False,
                "last_escalation_epoch": 0,
            }
        )
    )

    calls = _run_directly(
        tmp_path,
        DASHBOARD_WATCHDOG_STATE=str(state_path),
        DASHBOARD_WATCHDOG_QUEUE_DIR=str(queue_dir),
        DASHBOARD_WATCHDOG_UV_BIN=str(uv),
        DASHBOARD_WATCHDOG_FAIL_STREAK="1",
    )

    (argv,) = recorded_argvs(record)
    assert argv[:2] == [str(uv), "run"]
    run_flags = argv[2:argv.index("escalation")]
    assert "--no-sync" in run_flags, f"argv={argv}"
    assert not {"--frozen", "--locked"} & set(run_flags), f"argv={argv}"
    assert argv_flag(argv, "--queue-dir") == str(queue_dir)
    assert argv_flag(argv, "--task") == "dashboard-watchdog-restart-ceiling"
    assert argv_flag(argv, "--severity") == "critical"
    assert argv_flag(argv, "--category") == "infra_issue"
    assert argv_flag(argv, "--agent-role") == "harness-dashboard-watchdog"
    summary = argv_flag(argv, "--summary")
    assert "\n" not in summary and len(summary) <= 400
    assert "dark-factory-dashboard.service" in summary
    assert "revived 3 times" in summary and "ceiling of 3;" in summary
    assert "/api/health" in argv_flag(argv, "--detail")
    systemctl_verbs = {call["argv"][2] for call in calls if call["argv"][0] == "systemctl"}
    assert not {"restart", "reset-failed"} & systemctl_verbs, calls
    body = json.loads(state_path.read_text(encoding="utf-8"))
    assert body["units"]["dark-factory-dashboard.service"]["escape_open"] is True


def test_b6_unit_bounds_the_whole_tick():
    """TimeoutStartSec must be finite, and above the tick's slowest child.

    systemd disables TimeoutStartSec for Type=oneshot by default, and the
    timer's OnUnitActiveSec measures from the unit's last activation, so a tick
    that never returns ENDS supervision. The bound also has to clear the host's
    `escalation submit` bound, or the kill would land on the one tick that pages.
    """
    unit = WATCHDOG_UNIT_PATH.read_text(encoding="utf-8")
    values = [
        ln.split("=", 1)[1].strip()
        for ln in unit.splitlines()
        if ln.startswith("TimeoutStartSec=")
    ]
    submit_bound = _watchdog_crash_loop.CRASH_LOOP_SUBMIT_TIMEOUT_SECS

    assert len(values) == 1, f"expected exactly one TimeoutStartSec=: {values}"
    assert values[0].isdigit(), (
        f"TimeoutStartSec={values[0]!r} is not a plain seconds count; "
        "'infinity' would leave the tick unbounded and a unit suffix is not "
        "parsed here — keep it a bare integer"
    )
    assert int(values[0]) > submit_bound, (
        f"TimeoutStartSec={values[0]} does not clear the host's {submit_bound}s "
        "`escalation submit` bound, so the whole-tick kill can land on the "
        "tick that pages"
    )


def _dashboard_execstart_argv() -> list[str]:
    """Return the dashboard unit's ExecStart argv, line continuations joined.

    That unit wraps its ExecStart over five physical lines with trailing
    backslashes, so a naive single-line read would never see ``--port`` and
    the pin below would pass vacuously.
    """
    lines = DASHBOARD_SERVICE_PATH.read_text(encoding="utf-8").splitlines()
    starts = [i for i, ln in enumerate(lines) if ln.startswith("ExecStart=")]

    assert len(starts) == 1, (
        f"expected exactly one ExecStart= in {DASHBOARD_SERVICE_PATH}: {starts}"
    )

    idx = starts[0]
    segments = [lines[idx][len("ExecStart=") :]]
    while segments[-1].rstrip().endswith("\\"):
        idx += 1
        assert idx < len(lines), (
            f"ExecStart continuation runs off the end of {DASHBOARD_SERVICE_PATH}"
        )
        segments.append(lines[idx])

    return " ".join(seg.rstrip().rstrip("\\").strip() for seg in segments).split()


def test_b6_probe_port_matches_the_dashboard_units_listen_port(load_dashboard_watchdog: Callable[[], types.ModuleType]):
    """PROBE_URL's port is pinned against the dashboard unit's ``--port``.

    Nothing else ties the two together — the port is named here and in that
    unit's ExecStart, nowhere else. Unpinned, moving the unit's --port makes
    the watchdog probe a dead port: every probe fails, it restarts a perfectly
    healthy dashboard MAX_RESTARTS times and then goes permanently quiet with
    a spurious born-at-L2 on file. That manufactures the exact incident class
    this rewrite exists to prevent, in a shape an operator reading the journal
    cannot tell apart from a real outage. Same pairing-pin idiom as
    test_b6_timer_cadence_is_thirty_seconds.
    """
    mod = load_dashboard_watchdog()
    probe_port = urllib.parse.urlsplit(mod.PROBE_URL).port

    assert probe_port is not None, (
        f"PROBE_URL {mod.PROBE_URL!r} names no port, so it cannot be pinned "
        f"against {DASHBOARD_SERVICE_PATH.name}'s --port"
    )

    unit_port = int(argv_flag(_dashboard_execstart_argv(), "--port"))

    assert probe_port == unit_port, (
        f"the watchdog probes port {probe_port} but "
        f"{DASHBOARD_SERVICE_PATH.name} serves on {unit_port}; the probe would "
        "fail forever against a healthy dashboard"
    )


#: ``project_root: "${PROJECT_ROOT:/home/leo/src/dark-factory}"`` — a hand COPY
#: of the interpolation grammar YamlSettingsSource._expand_env_vars compiles,
#: differing only in that the colon here is non-capturing, so the DEFAULT is
#: group 2 rather than the loader's group 3. A copy is not reuse: copying is
#: exactly the mechanism by which the two can come to disagree, so
#: test_env_default_grammar_matches_the_config_loader below checks them against
#: each other. (The real fix is one shared constant in
#: orchestrator/src/orchestrator/config.py, which is outside this change's
#: scope.)
_ENV_DEFAULT_RE = re.compile(r"\$\{([^:}]+)(?::([^}]*))?\}")


def _configured_escalation_queue_dir(cfg: object, config_path: pathlib.Path) -> pathlib.Path:
    """Resolve ``escalation.queue_dir`` against ``project_root`` from a parsed config.

    PURE by design: it takes an already-parsed mapping rather than a path to
    read, precisely so the error paths and the drift cases below can exercise it
    against a synthetic config without touching the real file — which is what
    gives the pin an honest failing state, since the shipped values agree today.
    ``cfg`` is expected to be the EFFECTIVE config (the project yaml merged over
    orchestrator's packaged defaults, as YamlSettingsSource.__call__ builds it);
    the pin below does that merge, and the table cases pass bare dicts because
    what they exercise is this function's own resolution, not the layering.

    Uses .get() chaining (no raw [] indexing) so a schema rename surfaces as an
    AssertionError naming the offending config file path, not a bare KeyError —
    the same shape as
    tests/scripts/systemd_unit_invariants.py::extract_escalation_port for the
    sibling ``escalation.port`` coupling.

    ``project_root``'s ``${VAR:default}`` form resolves to the LITERAL default,
    never through os.environ: the counterpart being pinned is the watchdog's
    hardcoded REPO_DIR, so an ambient-environment-dependent verdict would make
    the guard fire (or not) on facts about the shell rather than about the repo.
    """
    assert isinstance(cfg, dict), (
        f"{config_path}: config did not parse to a mapping (schema may have changed)"
    )

    escalation = cfg.get("escalation")
    assert isinstance(escalation, dict), (
        f"{config_path}: missing 'escalation' (schema may have changed)"
    )

    queue_dir = escalation.get("queue_dir")
    assert queue_dir is not None, (
        f"{config_path}: missing 'escalation.queue_dir' — the key has been "
        "renamed or removed, not merely tidied out of the project yaml, since "
        "callers pass the config already merged over orchestrator's packaged "
        "defaults (which ship a queue_dir of their own)"
    )

    project_root = cfg.get("project_root")
    assert project_root is not None, (
        f"{config_path}: missing 'project_root' (schema may have changed); "
        "escalation.queue_dir is relative and has nothing to resolve against"
    )

    match = _ENV_DEFAULT_RE.fullmatch(str(project_root))
    if match is not None:
        assert match.group(2), (
            f"{config_path}: project_root is {project_root!r}, a ${{VAR}} form with no "
            "literal default — there is no environment-independent value to pin against"
        )
        resolved_root = match.group(2)
    else:
        resolved_root = str(project_root)

    # pathlib's `/`, mirroring production's Path(config.project_root) /
    # config.escalation.queue_dir join in ``orchestrator.harness``. Never
    # os.path.join(root, *value.split("/")): that turns an absolute repoint like
    # "/srv/escalations" into "<root>/srv/escalations" and reports a false PASS
    # on exactly the drift this helper exists to catch.
    return pathlib.Path(resolved_root) / str(queue_dir)


def test_b6_escalation_queue_dir_matches_the_configured_escalation_queue_dir(monkeypatch, load_dashboard_watchdog: Callable[[], types.ModuleType]):
    """ESCALATION_QUEUE_DIR is pinned against the yaml's ``escalation.queue_dir``.

    Same pairing-pin idiom as
    test_b6_probe_port_matches_the_dashboard_units_listen_port above: nothing
    else ties the two together — the watchdog hardcodes the queue directory and
    the orchestrator config names it, and neither reads the other. Unpinned, a
    repoint of ``escalation.queue_dir`` (or of ``project_root``) leaves the
    watchdog writing its born-at-L2 ceiling records into a directory the
    escalation server and the dashboard no longer read: the ceiling trips, the
    watchdog correctly goes quiet, and the escalation nobody can see is the only
    thing that would have told an operator why — undetectable from the journal
    alone, which shows exactly the same "stopped restarting" line either way.

    The resolution mirrors production rather than re-deriving it: ``orchestrator
    .harness`` builds the real queue directory as
    ``Path(config.project_root) / config.escalation.queue_dir`` (against
    ``EscalationConfig.queue_dir``, a plain relative str), so joining the yaml's
    own ``project_root`` onto its own ``queue_dir`` asserts against the path the
    escalation server and the dashboard actually read, and closes BOTH drift
    axes in one assertion.
    """
    # ESCALATION_QUEUE_DIR is os.environ.get("DASHBOARD_WATCHDOG_QUEUE_DIR",
    # <default>) resolved at IMPORT time, and load_dashboard_watchdog() re-execs the
    # module on every call, so an ambient override would silently substitute a
    # different value into the comparison. The DEFAULT is what must be pinned:
    # dashboard/dark-factory-dashboard-watchdog.service declares no
    # ``Environment=`` at all, so the default is literally what runs in
    # production. (Hence also: never a fixture that sets that very variable to
    # a tmp dir, which would make this pin fail spuriously.)
    #
    # That premise is load-bearing enough to CHECK rather than assert in prose:
    # everything below compares two defaults, so adding an
    # ``Environment=DASHBOARD_WATCHDOG_QUEUE_DIR=...`` to the unit would leave
    # this pin green while production wrote its born-at-L2 records somewhere
    # else entirely — the exact failure this test exists to catch, arriving
    # through the one door a default-vs-yaml comparison leaves open.
    unit = WATCHDOG_UNIT_PATH.read_text(encoding="utf-8")
    assert "DASHBOARD_WATCHDOG_QUEUE_DIR" not in unit, (
        f"{WATCHDOG_UNIT_PATH.name} overrides DASHBOARD_WATCHDOG_QUEUE_DIR, so "
        "pinning the module default no longer pins production; pin the unit's "
        "own value against the config instead"
    )

    monkeypatch.delenv("DASHBOARD_WATCHDOG_QUEUE_DIR", raising=False)
    mod = load_dashboard_watchdog()

    # Resolve the EFFECTIVE config, not the project yaml alone: production layers
    # the project file over orchestrator's packaged defaults
    # (YamlSettingsSource.__call__ is _deep_merge(_load_defaults(), project_yaml),
    # reused here rather than re-derived), and defaults.yaml already ships
    # escalation.queue_dir. Reading the project yaml on its own would make
    # dropping that now-redundant key — a tidy-up that changes nothing about the
    # effective path — fail this pin with a schema-drift diagnostic that was
    # simply wrong. A guard that cries wolf is the kind that gets deleted. The
    # merge also widens the pin: a repoint of the PACKAGED default now fires it
    # too, which reading only the project yaml would have missed entirely.
    project_cfg = yaml.safe_load(ORCH_CONFIG_PATH.read_text(encoding="utf-8")) or {}
    cfg = _deep_merge(_load_defaults(), project_cfg)
    configured = _configured_escalation_queue_dir(cfg, ORCH_CONFIG_PATH)

    assert pathlib.Path(mod.ESCALATION_QUEUE_DIR) == configured, (
        f"the watchdog queues escalations in {mod.ESCALATION_QUEUE_DIR!r} but "
        f"{ORCH_CONFIG_PATH} resolves escalation.queue_dir to {str(configured)!r}; "
        "the watchdog's born-at-L2 ceiling records would land in a directory "
        "the escalation server and dashboard do not read, so the ceiling trips, "
        "the watchdog goes quiet, and the escalation is invisible — "
        "indistinguishable in the journal from a watchdog that simply stopped"
    )


def test_b6_escalation_queue_dir_pin_is_not_vacuous(monkeypatch, load_dashboard_watchdog: Callable[[], types.ModuleType]):
    """The pin above passes by construction today — prove it can still fail.

    A guard that cannot be shown to fire is worth no more than no guard at all,
    so both drift axes are exercised against a deliberately repointed config:
    moving ``escalation.queue_dir`` and moving ``project_root`` must each make
    the resolved path differ from the watchdog's constant.
    """
    monkeypatch.delenv("DASHBOARD_WATCHDOG_QUEUE_DIR", raising=False)
    mod = load_dashboard_watchdog()
    shipped = pathlib.Path(mod.ESCALATION_QUEUE_DIR)
    fake_path = pathlib.Path("/fake/dark-factory-orchestrator.yaml")

    # Axis 1 — escalation.queue_dir repointed.
    drifted_queue_dir = _configured_escalation_queue_dir(
        {
            "project_root": "/home/leo/src/dark-factory",
            "escalation": {"queue_dir": "data/escalations-moved"},
        },
        fake_path,
    )
    assert drifted_queue_dir != shipped, (
        "a repointed escalation.queue_dir resolved to the shipped "
        f"{shipped}, so the pin above could never fire on that drift"
    )

    # Axis 2 — project_root repointed, queue_dir untouched.
    drifted_project_root = _configured_escalation_queue_dir(
        {
            "project_root": "/srv/dark-factory",
            "escalation": {"queue_dir": "data/escalations"},
        },
        fake_path,
    )
    assert drifted_project_root != shipped, (
        "a repointed project_root resolved to the shipped "
        f"{shipped}, so the pin above would stay silently green while the "
        "escalation server read a different tree"
    )


#: Table sentinel: the helper must REJECT this config with an AssertionError
#: naming the config file, rather than raising a bare KeyError from a raw [].
_REJECTED = object()

_DF_ROOT = "/home/leo/src/dark-factory"


@pytest.mark.parametrize(
    ("cfg", "expected"),
    [
        # --- schema drift: rejected, and the diagnostic names the file ---
        (None, _REJECTED),
        ({"project_root": _DF_ROOT, "other_key": 5}, _REJECTED),
        ({"project_root": _DF_ROOT, "escalation": {"port": 8102}}, _REJECTED),
        ({"escalation": {"queue_dir": "data/escalations"}}, _REJECTED),
        # --- resolution semantics ---
        (
            {
                "project_root": "${PROJECT_ROOT:" + _DF_ROOT + "}",
                "escalation": {"queue_dir": "data/escalations"},
            },
            _DF_ROOT + "/data/escalations",
        ),
        (
            {"project_root": "/some/root", "escalation": {"queue_dir": "data/escalations"}},
            "/some/root/data/escalations",
        ),
        (
            {"project_root": "/some/root", "escalation": {"queue_dir": "/srv/escalations"}},
            "/srv/escalations",
        ),
    ],
    ids=[
        "not-a-mapping",
        "no-escalation-section",
        "no-queue_dir",
        "no-project_root",
        "env-form-takes-the-literal-default",
        "plain-project_root-verbatim",
        "absolute-queue_dir-wins",
    ],
)
def test_configured_escalation_queue_dir_resolution(cfg, expected, monkeypatch):
    """The helper's own contract: named-file rejection, and how it resolves.

    REJECTION. A schema rename (e.g. ``escalation`` -> ``escalation_mcp``) must
    surface as an AssertionError naming the offending config file, not a bare
    KeyError — mirroring test_extract_escalation_port_error_paths in
    tests/scripts/test_orchestrator_socket_units.py for the sibling
    ``escalation.port`` coupling. Asserted by matching only on
    re.escape(str(config_path)), so the prose is free to change.

    RESOLUTION. ``${VAR:default}`` takes the LITERAL default, never the
    environment: the watchdog's REPO_DIR is a hardcoded constant on purpose ("so
    a stray copy of this script cannot silently supervise a different tree"), so
    its correct counterpart is the yaml's hardcoded default, and resolving
    through os.environ would make the pin's verdict depend on whether
    PROJECT_ROOT happens to be exported in the verify lane, the merge worktree
    or a developer's shell. PROJECT_ROOT is therefore set to a wrong value for
    EVERY case here — no case may notice. An absolute ``queue_dir`` likewise
    wins over ``project_root``, exactly as production's pathlib join does;
    os.path.join(root, *value.split("/")) would instead report a false PASS on
    precisely the repoint the pin exists to catch.
    """
    monkeypatch.setenv("PROJECT_ROOT", "/some/other/root")
    config_path = pathlib.Path("/fake/dark-factory-orchestrator.yaml")

    if expected is _REJECTED:
        with pytest.raises(AssertionError, match=re.escape(str(config_path))):
            _configured_escalation_queue_dir(cfg, config_path)
        return

    assert _configured_escalation_queue_dir(cfg, config_path) == pathlib.Path(
        str(expected)
    )


def _loader_env_interpolation_pattern() -> str:
    """Return the ``${VAR:default}`` pattern literal the config loader compiles.

    Read out of ``YamlSettingsSource._expand_env_vars`` (cited by symbol, via
    inspect, so it survives that file moving) rather than copied — the copy is
    _ENV_DEFAULT_RE, and checking the copy against the original is the whole
    point of the guard below.
    """
    source = inspect.getsource(YamlSettingsSource._expand_env_vars)
    literals = re.findall(r"pattern = r'([^']*)'", source)

    assert len(literals) == 1, (
        "YamlSettingsSource._expand_env_vars no longer compiles exactly one "
        f"`pattern = r'...'` literal (found {literals!r}), so the grammar it "
        "uses can no longer be read out of it; re-check _ENV_DEFAULT_RE against "
        "that loader by hand and fix this reader"
    )
    return literals[0]


def test_env_default_grammar_matches_the_config_loader():
    """_ENV_DEFAULT_RE must agree with the loader about what ``${...}`` means.

    _ENV_DEFAULT_RE is a hand copy, and copying is exactly how the two can come
    to disagree. Move the loader to the shell-conventional ``${VAR:-default}``
    form and this file's regex silently stops matching: ``project_root``
    resolves to the raw ``${...}`` string and the queue-dir pin above fails with
    a baffling path mismatch instead of saying the grammar drifted.

    So check them against each other on both things the helper relies on —
    WHETHER a form matches at all, and WHAT it reads as the default — across the
    shapes ``project_root`` could plausibly take. The loader captures the
    ``:default`` span as well, so its default is its LAST group; a regrouping
    that breaks that assumption fails here too, which is the intended outcome.
    """
    loader = re.compile(_loader_env_interpolation_pattern())

    for value in (
        "${PROJECT_ROOT:/home/leo/src/dark-factory}",
        "${PROJECT_ROOT}",
        "${PROJECT_ROOT:}",
        "${PROJECT_ROOT:-/home/leo/src/dark-factory}",
        "/home/leo/src/dark-factory",
        "",
    ):
        theirs = loader.fullmatch(value)
        ours = _ENV_DEFAULT_RE.fullmatch(value)

        assert (theirs is None) == (ours is None), (
            f"{value!r}: the config loader "
            f"{'matches' if theirs else 'does not match'} it but _ENV_DEFAULT_RE "
            f"{'matches' if ours else 'does not match'} it — the ${{VAR:default}} "
            "grammar has drifted, so _configured_escalation_queue_dir would "
            "resolve project_root differently from the loader that actually "
            "reads it; re-copy the pattern from "
            "YamlSettingsSource._expand_env_vars"
        )

        if theirs is None or ours is None:
            continue

        assert theirs.groups()[-1] == ours.group(2), (
            f"{value!r}: the config loader reads the default as "
            f"{theirs.groups()[-1]!r} but _ENV_DEFAULT_RE reads "
            f"{ours.group(2)!r} — the copy has drifted from the original"
        )


def test_b6_unit_is_oneshot_and_journal_logged():
    """Type=oneshot is what makes each tick a fresh process (hence the
    persisted state), and journal routing is the only way an operator can see
    why the watchdog did or did not act."""
    unit = WATCHDOG_UNIT_PATH.read_text(encoding="utf-8")

    assert "Type=oneshot" in unit
    assert "StandardOutput=journal" in unit
    assert "StandardError=journal" in unit


def test_b6_timer_cadence_is_thirty_seconds(load_dashboard_watchdog: Callable[[], types.ModuleType]):
    """FAIL_STREAK × OnUnitActiveSec is the ~90s sustained-outage detection
    latency the unit-file comment documents. Changing the cadence silently
    changes that latency, so it is pinned here alongside FAIL_STREAK."""
    timer = WATCHDOG_TIMER_PATH.read_text(encoding="utf-8")
    mod = load_dashboard_watchdog()

    assert "OnUnitActiveSec=30" in timer
    assert mod.FAIL_STREAK * 30 == 90


def test_b6_timer_install_stanza_is_untouched():
    """This task is repo-side only: RE-ARMING the installed timer is task
    3289's job. Disarming it here — by dropping [Install] — would leave the
    dashboard unsupervised while looking like a fix."""
    timer = WATCHDOG_TIMER_PATH.read_text(encoding="utf-8")

    assert "[Install]" in timer
    assert "WantedBy=timers.target" in timer
