"""scripts/_watchdog_host.py's WatchdogHost, the real Host, through its public methods and real fixtures.

HTTP is exercised against a stdlib server on an ephemeral loopback port the
test owns, git against a temp repo, the lease against a real sweep lock, and
pages against tests/scripts/fake_uv.py's recording stand-in for uv.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import threading
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
from _supervision import (
    HttpOk,
    LivenessPolicy,
    Page,
    PortAndHttp,
    RemovalProbe,
    Revive,
    StaticUnits,
    StormEscape,
    Streak,
    TierSpec,
    TierState,
    UnitState,
)
from _systemd import RunResult, Systemd, default_runner
from _watchdog_crash_loop import UnitRestartHistory
from _watchdog_host import WatchdogHost
from _watchdog_state import stamp_clock
from _watched_module_removals import ModuleRemovals
from fake_uv import argv_flag, recorded_argvs, write_fake_uv
from shared.fleet_coordination import (
    FM_DEPLOY_CLOCK,
    HEARTBEAT_DIR,
    SUPERVISION_STATE,
    LeaseState,
    Tier,
)
from shared.testing_fleet_lease import hold_sweep_lock
from systemd_doubles import recording_journal

pytestmark = pytest.mark.whole_tree_guard

REPO_ROOT = Path(__file__).parents[2]
SPEC = TierSpec(
    name="fused-memory",
    units=StaticUnits(("fused-memory.service",)),
    startup_grace_secs=120,
    state_file=SUPERVISION_STATE["fused-memory"],
    lease_tier=Tier.FUSED_MEMORY,
    liveness=LivenessPolicy(
        probe=PortAndHttp("http://127.0.0.1:8002/alive", 15),
        streak=Streak(3, 300),
        revive=Revive(no_block=True, reset_socket=True),
    ),
    staleness=None,
)
DASHBOARD_UNIT = "dark-factory-dashboard.service"
DASHBOARD_SENTINEL = "dashboard-watchdog-restart-ceiling"
DASHBOARD_SPEC = TierSpec(
    name="dashboard",
    units=StaticUnits((DASHBOARD_UNIT,)),
    startup_grace_secs=60,
    state_file=SUPERVISION_STATE["dashboard"],
    lease_tier=None,
    liveness=LivenessPolicy(
        probe=HttpOk("http://127.0.0.1:8080/api/health", 5),
        streak=Streak(3, 0),
        revive=Revive(no_block=False, reset_socket=False),
        storm_escape=StormEscape(3, 3600, True, DASHBOARD_SENTINEL, "harness-dashboard-watchdog"),
    ),
    staleness=None,
)


def host_for(
    lines: list[str],
    *,
    environ: Mapping[str, str] | None = None,
    run=default_runner,
    repo_dir: Path = REPO_ROOT,
) -> WatchdogHost:
    return WatchdogHost(
        repo_dir=str(repo_dir),
        log=recording_journal(lines),
        run=run,
        environ=dict(os.environ) if environ is None else environ,
    )


@contextmanager
def loopback_server(status: int) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/alive"
    finally:
        server.shutdown()
        server.server_close()


@contextmanager
def silent_listener() -> Iterator[str]:
    """A loopback port whose kernel completes the handshake but which never accepts, so no answer comes."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        yield f"http://127.0.0.1:{listener.getsockname()[1]}/alive"


def closed_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.mark.medium
class TestHttpStatus:
    @pytest.mark.parametrize("status", [200, 503])
    def test_any_http_answer_is_its_status(self, status: int) -> None:
        lines: list[str] = []
        with loopback_server(status) as url:
            assert host_for(lines).http_status(url, 5) == status
        assert lines == []

    def test_a_closed_port_is_no_response_with_one_line_naming_the_url(self) -> None:
        lines: list[str] = []
        url = f"http://127.0.0.1:{closed_port()}/alive"

        assert host_for(lines).http_status(url, 2) is None
        (line,) = lines
        assert url in line

    @pytest.mark.timing(reason="the probe timeout is the behaviour under test")
    def test_an_answer_slower_than_the_timeout_is_no_response(self) -> None:
        lines: list[str] = []
        with silent_listener() as url:
            assert host_for(lines).http_status(url, 0.3) is None
        assert len(lines) == 1 and url in lines[0]


def answering_runner(result: RunResult, calls: list[Sequence[str]]):
    def run(argv: Sequence[str], timeout: float, *, stdin: str | None = None) -> RunResult:
        calls.append(list(argv))
        return result

    return run


SS_HEADER = "State  Recv-Q Send-Q Local Address:Port Peer Address:Port Process\n"


class TestPortListening:
    @pytest.mark.parametrize(
        ("stdout", "listening"),
        [
            (SS_HEADER + "LISTEN 0      4096   127.0.0.1:8002     0.0.0.0:*\n", True),
            (SS_HEADER + "tcp LISTEN 0 4096 127.0.0.1:8002 0.0.0.0:*\n", True),
            (SS_HEADER, False),
            (SS_HEADER + "LISTEN 0 4096 127.0.0.1:81020 0.0.0.0:*\n", False),
            (SS_HEADER + "LISTEN 0 4096 127.0.0.1:48102 0.0.0.0:*\n", False),
        ],
    )
    def test_only_a_listen_row_for_the_exact_port_counts(
        self, stdout: str, listening: bool
    ) -> None:
        lines: list[str] = []
        calls: list[Sequence[str]] = []
        result = RunResult(rc=0, stdout=stdout, stderr="", failure=None)

        assert host_for(lines, run=answering_runner(result, calls)).port_listening(8002) is listening
        assert calls == [["ss", "-ltn", "sport = :8002"]]
        assert lines == []

    @pytest.mark.parametrize(
        "result",
        [
            RunResult(rc=1, stdout="", stderr="bad filter", failure=None),
            RunResult(rc=None, stdout="", stderr="", failure="not-found"),
            RunResult(rc=None, stdout="", stderr="", failure="timeout"),
        ],
    )
    def test_a_probe_that_cannot_run_is_unknown_with_one_line(self, result: RunResult) -> None:
        lines: list[str] = []

        assert host_for(lines, run=answering_runner(result, [])).port_listening(8002) is None
        (line,) = lines
        assert line.startswith("WARNING:") and "8002" in line


@pytest.fixture
def state_environ(tmp_path: Path) -> dict[str, str]:
    return {"FM_WATCHDOG_STATE": str(tmp_path / "watchdog-fused-memory.json")}


class TestTierStateFile:
    def test_a_written_state_reads_back_equal(self, state_environ: dict[str, str]) -> None:
        lines: list[str] = []
        host = host_for(lines, environ=state_environ)
        state = TierState(
            units={
                "fused-memory.service": UnitState(
                    streak=2,
                    streak_instance=123_456_789,
                    streak_updated=1_900_000_000.5,
                    last_revive=1_899_000_000.0,
                    quiet_logged={"in-grace": 1_898_000_000.0},
                )
            },
            last_page={"fused-memory-lease-overrun": 1_897_000_000.0},
            quiet_logged={"min-interval": 1_896_000_000.0},
        )

        assert host.write_state(SPEC, state) is True
        assert host.read_state(SPEC) == state
        assert json.loads(Path(state_environ["FM_WATCHDOG_STATE"]).read_text())["schema"] == 1
        assert lines == []

    def test_a_crash_loop_history_reads_back_equal(self, state_environ: dict[str, str]) -> None:
        lines: list[str] = []
        host = host_for(lines, environ=state_environ)
        history = UnitRestartHistory(
            samples=((1_900_000_000, 3), (1_900_000_060, 4)),
            sampling_since=1_900_000_000,
            last_escalation_epoch=1_900_000_060,
            start_limit_paged=True,
        )
        state = TierState(units={"orchestrator-reify.service": UnitState(restart_history=history)})

        assert host.write_state(SPEC, state) is True
        assert host.read_state(SPEC) == state
        assert lines == []

    def test_the_storm_escape_fields_read_back_equal(self, state_environ: dict[str, str]) -> None:
        lines: list[str] = []
        host = host_for(lines, environ=state_environ)
        state = TierState(
            units={
                "fused-memory.service": UnitState(
                    revive_epochs=(1.0e9, 1.1e9), escape_open=True, last_page={"x": 1.2e9}
                )
            }
        )

        assert host.write_state(SPEC, state) is True
        assert host.read_state(SPEC) == state
        assert lines == []

    def test_a_unit_entry_without_storm_escape_keys_reads_the_defaults(
        self, state_environ: dict[str, str]
    ) -> None:
        Path(state_environ["FM_WATCHDOG_STATE"]).write_text(
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"streak": 1}}})
        )
        lines: list[str] = []

        entry = host_for(lines, environ=state_environ).read_state(SPEC).units["fused-memory.service"]

        assert (entry.revive_epochs, entry.escape_open, dict(entry.last_page)) == ((), False, {})
        assert lines == []

    def test_a_heartbeat_streak_reads_back_equal(self, state_environ: dict[str, str]) -> None:
        lines: list[str] = []
        host = host_for(lines, environ=state_environ)
        state = TierState(units={"fused-memory.service": UnitState(heartbeat_streak=2)})

        assert host.write_state(SPEC, state) is True
        assert host.read_state(SPEC) == state
        assert lines == []

    def test_a_unit_entry_without_a_heartbeat_streak_reads_zero(
        self, state_environ: dict[str, str]
    ) -> None:
        Path(state_environ["FM_WATCHDOG_STATE"]).write_text(
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"streak": 1}}})
        )
        lines: list[str] = []

        entry = host_for(lines, environ=state_environ).read_state(SPEC).units["fused-memory.service"]

        assert entry.heartbeat_streak == 0
        assert lines == []

    @pytest.mark.parametrize("value", ["two", -1, True])
    def test_a_malformed_heartbeat_streak_is_empty_state_with_one_warning_naming_it(
        self, state_environ: dict[str, str], value: object
    ) -> None:
        path = Path(state_environ["FM_WATCHDOG_STATE"])
        path.write_text(
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"heartbeat_streak": value}}})
        )
        lines: list[str] = []

        assert host_for(lines, environ=state_environ).read_state(SPEC) == TierState.empty()
        (line,) = lines
        assert line.startswith("WARNING:") and "fused-memory.service.heartbeat_streak" in line

    def test_a_unit_entry_without_history_keys_reads_an_empty_history(
        self, state_environ: dict[str, str]
    ) -> None:
        Path(state_environ["FM_WATCHDOG_STATE"]).write_text(
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"streak": 1}}})
        )
        lines: list[str] = []

        state = host_for(lines, environ=state_environ).read_state(SPEC)

        assert state.units["fused-memory.service"] == UnitState(streak=1)
        assert state.units["fused-memory.service"].restart_history == UnitRestartHistory()
        assert lines == []

    @pytest.mark.parametrize(
        "history",
        [
            {"samples": "3 restarts"},
            {"samples": [[1_900_000_000]]},
            {"samples": [[1_900_000_000, 3, 4]]},
            {"samples": [[1_900_000_000, -1]]},
            {"samples": [["1900000000", 3]]},
            {"sampling_since": -5},
            {"last_escalation_epoch": "yesterday"},
            {"start_limit_paged": "yes"},
            "not an object",
        ],
    )
    def test_a_malformed_crash_loop_history_is_empty_state_with_one_warning(
        self, state_environ: dict[str, str], history: object
    ) -> None:
        path = Path(state_environ["FM_WATCHDOG_STATE"])
        path.write_text(
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"restart_history": history}}})
        )
        lines: list[str] = []

        assert host_for(lines, environ=state_environ).read_state(SPEC) == TierState.empty()
        (line,) = lines
        assert line.startswith("WARNING:") and str(path) in line

    def test_a_missing_file_is_empty_state_silently(self, state_environ: dict[str, str]) -> None:
        lines: list[str] = []

        assert host_for(lines, environ=state_environ).read_state(SPEC) == TierState.empty()
        assert lines == []

    @pytest.mark.parametrize(
        "body",
        [
            "{not json",
            json.dumps({"schema": 99, "units": {}}),
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"streak": "three"}}}),
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"streak_updated": 10**400}}}),
            json.dumps({"schema": 1, "units": {}, "last_page": {"fused-memory-lease-overrun": 10**400}}),
            json.dumps([1, 2]),
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"revive_epochs": "three"}}}),
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"revive_epochs": [True]}}}),
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"escape_open": "yes"}}}),
            json.dumps({"schema": 1, "units": {"fused-memory.service": {"last_page": {"x": "soon"}}}}),
        ],
    )
    def test_a_corrupt_or_foreign_body_is_empty_state_with_one_warning(
        self, state_environ: dict[str, str], body: str
    ) -> None:
        path = Path(state_environ["FM_WATCHDOG_STATE"])
        path.write_text(body)
        lines: list[str] = []

        assert host_for(lines, environ=state_environ).read_state(SPEC) == TierState.empty()
        (line,) = lines
        assert line.startswith("WARNING:") and str(path) in line

    def test_an_unwritable_directory_is_a_failed_write(self, tmp_path: Path) -> None:
        blocker = tmp_path / "not-a-dir"
        blocker.write_text("")
        environ = {"FM_WATCHDOG_STATE": str(blocker / "state.json")}

        assert host_for([], environ=environ).write_state(SPEC, TierState.empty()) is False


@pytest.fixture
def dashboard_environ(tmp_path: Path) -> dict[str, str]:
    return {"DASHBOARD_WATCHDOG_STATE": str(tmp_path / "state.json")}


def write_body(environ: Mapping[str, str], body: object) -> Path:
    path = Path(environ["DASHBOARD_WATCHDOG_STATE"])
    path.write_text(json.dumps(body))
    return path


class TestPreEngineDashboardState:
    T1, T2, T3 = 1_900_000_000.0, 1_900_000_100.0, 1_900_000_200.0

    def test_todays_body_reads_as_its_episode_epochs_and_page_without_the_streak(
        self, dashboard_environ: dict[str, str]
    ) -> None:
        write_body(
            dashboard_environ,
            {
                "streak": 2,
                "restarts": [self.T1, self.T2, self.T3],
                "ceiling_open": True,
                "last_escalation_epoch": self.T3,
            },
        )
        lines: list[str] = []

        state = host_for(lines, environ=dashboard_environ).read_state(DASHBOARD_SPEC)

        assert state == TierState(
            units={
                DASHBOARD_UNIT: UnitState(
                    revive_epochs=(self.T1, self.T2, self.T3),
                    escape_open=True,
                    last_page={DASHBOARD_SENTINEL: self.T3},
                )
            }
        )
        assert lines == []

    def test_the_live_default_body_reads_as_empty_silently(
        self, dashboard_environ: dict[str, str]
    ) -> None:
        path = write_body(
            dashboard_environ,
            {"ceiling_open": False, "last_escalation_epoch": 0, "restarts": [], "streak": 0},
        )
        lines: list[str] = []

        assert host_for(lines, environ=dashboard_environ).read_state(DASHBOARD_SPEC) == TierState.empty()
        assert lines == []
        assert json.loads(path.read_text())["restarts"] == []

    def test_a_body_without_a_page_epoch_carries_no_page(
        self, dashboard_environ: dict[str, str]
    ) -> None:
        write_body(dashboard_environ, {"streak": 0, "restarts": [self.T1], "ceiling_open": False})
        lines: list[str] = []

        state = host_for(lines, environ=dashboard_environ).read_state(DASHBOARD_SPEC)

        assert state.units[DASHBOARD_UNIT] == UnitState(revive_epochs=(self.T1,))
        assert lines == []

    @pytest.mark.parametrize(
        "body",
        [
            {"restarts": "x"},
            {"restarts": [True]},
            {"ceiling_open": "yes"},
            {"restarts": [], "surprise": 1},
            {"last_escalation_epoch": -1},
        ],
    )
    def test_a_malformed_pre_engine_body_is_empty_with_one_warning(
        self, dashboard_environ: dict[str, str], body: dict[str, object]
    ) -> None:
        path = write_body(dashboard_environ, body)
        lines: list[str] = []

        assert host_for(lines, environ=dashboard_environ).read_state(DASHBOARD_SPEC) == TierState.empty()
        (line,) = lines
        assert line.startswith("WARNING:") and str(path) in line

    def test_todays_body_under_a_row_without_a_storm_escape_is_empty_with_one_warning(
        self, tmp_path: Path
    ) -> None:
        environ = {"FM_WATCHDOG_STATE": str(tmp_path / "fm.json")}
        path = Path(environ["FM_WATCHDOG_STATE"])
        path.write_text(
            json.dumps(
                {"streak": 1, "restarts": [self.T1], "ceiling_open": True, "last_escalation_epoch": 0}
            )
        )
        lines: list[str] = []

        assert host_for(lines, environ=environ).read_state(SPEC) == TierState.empty()
        (line,) = lines
        assert line.startswith("WARNING:") and str(path) in line


HEARTBEAT_UNIT = "orchestrator-dark-factory.service"


def fleet_environ(directory: Path) -> dict[str, str]:
    return {HEARTBEAT_DIR.env_var: str(directory)}


def write_heartbeat(directory: Path, body: str, unit: str = HEARTBEAT_UNIT) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{unit}.json").write_text(body)


class TestHeartbeatEpoch:
    def test_a_heartbeat_file_reads_its_ts_epoch(self, tmp_path: Path) -> None:
        fleet = tmp_path / "fleet"
        write_heartbeat(
            fleet,
            json.dumps({"unit": HEARTBEAT_UNIT, "ts_epoch": 1_900_000_000.5, "pid": 4242}),
        )
        lines: list[str] = []

        assert host_for(lines, environ=fleet_environ(fleet)).heartbeat_epoch(HEARTBEAT_UNIT) == (
            1_900_000_000.5
        )
        assert lines == []

    def test_the_directory_read_is_the_env_overrides(self, tmp_path: Path) -> None:
        chosen, other = tmp_path / "chosen", tmp_path / "other"
        chosen.mkdir()
        write_heartbeat(other, json.dumps({"ts_epoch": 1_900_000_000.0}))
        host = host_for([], environ=fleet_environ(chosen))

        assert host.heartbeat_epoch(HEARTBEAT_UNIT) is None
        write_heartbeat(chosen, json.dumps({"ts_epoch": 1_800_000_000.0}))
        assert host.heartbeat_epoch(HEARTBEAT_UNIT) == 1_800_000_000.0

    @pytest.mark.parametrize(
        "body",
        [
            None,
            "{not json",
            json.dumps([1, 2]),
            json.dumps({"unit": HEARTBEAT_UNIT}),
            json.dumps({"ts_epoch": "1900000000"}),
            json.dumps({"ts_epoch": True}),
            '{"ts_epoch": NaN}',
        ],
        ids=["missing", "invalid-json", "list", "no-ts-epoch", "string", "bool", "nan"],
    )
    def test_an_unusable_heartbeat_is_none_silently(self, tmp_path: Path, body: str | None) -> None:
        fleet = tmp_path / "fleet"
        fleet.mkdir()
        if body is not None:
            write_heartbeat(fleet, body)
        lines: list[str] = []

        assert host_for(lines, environ=fleet_environ(fleet)).heartbeat_epoch(HEARTBEAT_UNIT) is None
        assert lines == []


class TestReadClock:
    def test_a_stamped_clock_reads_its_ts(self, tmp_path: Path) -> None:
        path = tmp_path / "fm-deploy.json"
        assert stamp_clock(str(path), print)
        stamped = json.loads(path.read_text())["ts"]

        host = host_for([], environ={"FM_DEPLOY_CLOCK": str(path)})

        assert host.read_clock(FM_DEPLOY_CLOCK) == stamped

    def test_a_missing_clock_is_none(self, tmp_path: Path) -> None:
        host = host_for([], environ={"FM_DEPLOY_CLOCK": str(tmp_path / "absent.json")})

        assert host.read_clock(FM_DEPLOY_CLOCK) is None


class TestLeaseReading:
    def test_the_fm_lease_reads_held_while_its_sweep_lock_is_held(self, tmp_path: Path) -> None:
        environ = {"ORCH_FLEET_LEASE": str(tmp_path / "lease.json")}
        host = host_for([], environ=environ)

        with hold_sweep_lock(Tier.FUSED_MEMORY, environ):
            held = host.lease_reading(Tier.FUSED_MEMORY)
        after = host.lease_reading(Tier.FUSED_MEMORY)

        assert held.held is True
        assert after.held is False
        assert after.state is LeaseState.NONE


PAGE = Page(
    sentinel="fused-memory-lease-overrun",
    severity="critical",
    category="infra_issue",
    agent_role="orchestrator-watchdog",
    summary="the fused-memory sweep overran",
    detail="tier fused-memory, pid 1, units -, age 9000s",
)


@pytest.mark.medium
class TestFilePage:
    @pytest.fixture
    def queue_dir(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
        queue = tmp_path / "escalations"
        monkeypatch.setenv("ORCH_CRASH_LOOP_QUEUE_DIR", str(queue))
        return queue

    def test_a_page_runs_escalation_submit_with_every_field(
        self, tmp_path: Path, queue_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        uv, record = write_fake_uv(tmp_path)
        monkeypatch.setenv("ORCH_WATCHDOG_UV_BIN", str(uv))

        assert host_for([], repo_dir=tmp_path / "repo").file_page(PAGE) is True
        assert recorded_argvs(record) == [
            [
                str(uv), "run", "--no-sync", "--project", str(tmp_path / "repo" / "escalation"),
                "escalation", "submit", "--queue-dir", str(queue_dir),
                "--task", PAGE.sentinel, "--severity", PAGE.severity,
                "--category", PAGE.category, "--summary", PAGE.summary,
                "--detail", PAGE.detail, "--agent-role", PAGE.agent_role,
            ]
        ]

    def test_constructor_queue_dir_and_uv_bin_route_the_page(
        self, tmp_path: Path, queue_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env_uv, env_record = write_fake_uv(tmp_path)
        monkeypatch.setenv("ORCH_WATCHDOG_UV_BIN", str(env_uv))
        (tmp_path / "ctor").mkdir()
        uv, record = write_fake_uv(tmp_path / "ctor")
        queue = tmp_path / "dashboard-escalations"
        host = WatchdogHost(
            repo_dir=str(tmp_path / "repo"),
            log=recording_journal([]),
            environ={},
            queue_dir=str(queue),
            uv_bin=str(uv),
        )

        assert host.file_page(PAGE) is True
        (argv,) = recorded_argvs(record)
        assert argv[0] == str(uv)
        assert argv_flag(argv, "--queue-dir") == str(queue)
        assert recorded_argvs(env_record) == []

    def test_a_failed_submit_is_false_with_one_line(
        self, tmp_path: Path, queue_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        uv, _record = write_fake_uv(tmp_path, exit_code=3)
        monkeypatch.setenv("ORCH_WATCHDOG_UV_BIN", str(uv))
        lines: list[str] = []

        assert host_for(lines).file_page(PAGE) is False
        (line,) = lines
        assert PAGE.sentinel in line and "3" in line


def git(repo: Path, *args: str, when: int) -> None:
    stamp = f"@{when} +0000"
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
        "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid",
        "GIT_AUTHOR_DATE": stamp, "GIT_COMMITTER_DATE": stamp,
    }
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, env=env)


@pytest.mark.medium
class TestNewestCommitEpoch:
    def test_the_newest_commit_touching_the_paths_is_its_committer_epoch(
        self, tmp_path: Path
    ) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        git(repo, "init", "-q", when=0)
        for directory, when in (("watched", 1_700_000_000), ("other", 1_700_000_500)):
            (repo / directory).mkdir()
            (repo / directory / "x.py").write_text(directory)
            git(repo, "add", directory, when=when)
            git(repo, "commit", "-q", "-m", directory, when=when)
        host = host_for([], repo_dir=repo)

        assert host.newest_commit_epoch(("watched/",)) == 1_700_000_000
        assert host.newest_commit_epoch(("watched/", "other/")) == 1_700_000_500
        assert host.newest_commit_epoch(("absent/",)) is None

    @pytest.mark.parametrize(
        ("result", "warnings"),
        [
            (RunResult(rc=128, stdout="", stderr="fatal: not a git repository", failure=None), 1),
            (RunResult(rc=0, stdout="", stderr="", failure=None), 0),
            (RunResult(rc=0, stdout="not-an-epoch\n", stderr="", failure=None), 0),
            (RunResult(rc=None, stdout="", stderr="", failure="not-found"), 1),
            (RunResult(rc=None, stdout="", stderr="", failure="timeout"), 1),
        ],
        ids=["git-error", "no-commit", "unparseable", "git-missing", "git-timeout"],
    )
    def test_a_git_log_that_gives_no_epoch_is_none(self, result: RunResult, warnings: int) -> None:
        lines: list[str] = []
        host = host_for(lines, run=answering_runner(result, []))

        assert host.newest_commit_epoch(("watched/",)) is None
        assert len(lines) == warnings
        assert all(line.startswith("WARNING:") for line in lines)


REMOVED_AT = 1_700_001_000


def repo_changing(tmp_path: Path, *, remove: bool) -> Path:
    """A repo whose second commit, at REMOVED_AT, removes pkg/gone.py or only edits pkg/kept.py."""
    repo = tmp_path / "repo"
    (repo / "pkg").mkdir(parents=True)
    git(repo, "init", "-q", when=0)
    for name in ("gone.py", "kept.py"):
        (repo / "pkg" / name).write_text(name)
    git(repo, "add", "pkg", when=REMOVED_AT - 1000)
    git(repo, "commit", "-q", "-m", "initial", when=REMOVED_AT - 1000)
    if remove:
        git(repo, "rm", "-q", "pkg/gone.py", when=REMOVED_AT)
    else:
        (repo / "pkg" / "kept.py").write_text("edited")
        git(repo, "add", "pkg", when=REMOVED_AT)
    git(repo, "commit", "-q", "-m", "change", when=REMOVED_AT)
    return repo


@pytest.mark.medium
class TestRemovedModulesSince:
    def test_a_removed_watched_module_is_found_with_its_landing_time(
        self, tmp_path: Path
    ) -> None:
        lines: list[str] = []
        host = host_for(lines, repo_dir=repo_changing(tmp_path, remove=True))

        assert host.removed_modules_since(REMOVED_AT - 100, ("pkg/",)) == RemovalProbe(
            ModuleRemovals(("pkg/gone.py",), REMOVED_AT), ()
        )
        assert lines == []

    def test_nothing_removed_is_no_removals(self, tmp_path: Path) -> None:
        host = host_for([], repo_dir=repo_changing(tmp_path, remove=False))

        assert host.removed_modules_since(REMOVED_AT - 100, ("pkg/",)) == RemovalProbe(None, ())

    def test_a_failed_probe_returns_its_warnings_without_journaling_them(
        self, tmp_path: Path
    ) -> None:
        not_a_repo = tmp_path / "not-a-repo"
        not_a_repo.mkdir()
        lines: list[str] = []

        probe = host_for(lines, repo_dir=not_a_repo).removed_modules_since(REMOVED_AT, ("pkg/",))

        assert probe.removals is None and probe.warnings
        assert lines == []

    def test_the_probe_runs_git_through_the_injected_runner(self) -> None:
        calls: list[Sequence[str]] = []
        timed_out = RunResult(rc=None, stdout="", stderr="", failure="timeout")
        lines: list[str] = []
        host = host_for(lines, run=answering_runner(timed_out, calls))

        probe = host.removed_modules_since(REMOVED_AT, ("pkg/",))

        assert probe.removals is None and probe.warnings
        assert calls and all(list(argv[:3]) == ["git", "-C", str(REPO_ROOT)] for argv in calls)
        assert lines == []


def test_systemd_is_driven_by_the_injected_runner() -> None:
    calls: list[Sequence[str]] = []
    result = RunResult(rc=0, stdout="", stderr="", failure=None)
    host = host_for([], run=answering_runner(result, calls))

    assert isinstance(host.systemd, Systemd)
    assert host.systemd.is_enabled("fused-memory.service") is True
    assert calls == [["systemctl", "--user", "is-enabled", "--quiet", "fused-memory.service"]]
