"""Tests for scripts/_systemd.py, the watchdogs' one boundary with the systemd user manager.

Every ``Systemd`` and ``JournalLog`` test drives the class through an injected
runner that records its calls and answers canned ``RunResult`` values, so no
test here touches the host's systemd. Only the ``default_runner`` tests spawn a
real child, and only ``sh``/``cat``: that is why the file is medium.
"""
from __future__ import annotations

import dataclasses
import os
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field

import pytest
from _systemd import (
    IN_FLIGHT_ACTIVE_STATES,
    JournalLog,
    Phase,
    Registration,
    ReviveOutcome,
    RunResult,
    SocketUnit,
    Systemd,
    TransientOutcome,
    UnitShow,
    default_runner,
)

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

OK = RunResult(rc=0, stdout="", stderr="", failure=None)


Answer = RunResult | Callable[[list[str]], RunResult]


@dataclass
class FakeRunner:
    """A Runner that records every call and answers each one from *answer*.

    *answer* is either one RunResult for every call or a function of the argv;
    the default answers every call with a clean empty result.
    """

    answer: Answer = OK
    calls: list[tuple[list[str], float, str | None]] = field(default_factory=list)

    def __call__(
        self, argv: Sequence[str], timeout: float, *, stdin: str | None = None
    ) -> RunResult:
        self.calls.append((list(argv), timeout, stdin))
        if isinstance(self.answer, RunResult):
            return self.answer
        return self.answer(list(argv))

    @property
    def argvs(self) -> list[list[str]]:
        return [argv for argv, _, _ in self.calls]


def _systemd(runner: FakeRunner) -> tuple[Systemd, list[str]]:
    warnings: list[str] = []
    return Systemd(run=runner, warn=warnings.append), warnings


# --- default_runner ---------------------------------------------------------


def test_default_runner_captures_rc_stdout_and_stderr() -> None:
    result = default_runner(["sh", "-c", "printf out; printf err >&2; exit 3"], 5)
    assert result == RunResult(rc=3, stdout="out", stderr="err", failure=None)


def test_default_runner_sends_stdin_to_the_child() -> None:
    result = default_runner(["cat"], 5, stdin="hello journal")
    assert result.rc == 0
    assert result.stdout == "hello journal"


def test_default_runner_reports_a_missing_executable_as_not_found() -> None:
    result = default_runner(["/nonexistent/definitely-not-a-binary"], 5)
    assert result.rc is None
    assert result.failure == "not-found"


def test_default_runner_reports_a_timeout_without_waiting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _expire(argv: list[str], **kwargs: object) -> object:
        raise subprocess.TimeoutExpired(argv, 5)

    monkeypatch.setattr(subprocess, "run", _expire)
    result = default_runner(["systemctl", "--user", "show", "x"], 5)
    assert result.rc is None
    assert result.failure == "timeout"


@pytest.mark.parametrize(
    ("exc", "failure"),
    [
        (ValueError("boom"), "ValueError: boom"),
        (
            UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte"),
            "UnicodeDecodeError: 'utf-8' codec can't decode byte 0xff in position 0: "
            "invalid start byte",
        ),
        (PermissionError(13, "Permission denied"), "PermissionError: [Errno 13] Permission denied"),
    ],
)
def test_default_runner_names_any_other_exception_and_never_raises(
    monkeypatch: pytest.MonkeyPatch, exc: Exception, failure: str
) -> None:
    def _raise(argv: list[str], **kwargs: object) -> object:
        raise exc

    monkeypatch.setattr(subprocess, "run", _raise)
    result = default_runner(["systemctl"], 5)
    assert result.rc is None
    assert result.failure == failure


def test_default_runner_passes_the_timeout_and_stdin_to_subprocess_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[tuple[list[str], dict[str, object]]] = []

    def _record(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        seen.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(subprocess, "run", _record)
    default_runner(("systemd-cat", "-t", "t"), 7.5, stdin="line")
    assert seen == [
        (
            ["systemd-cat", "-t", "t"],
            {
                "input": "line",
                "capture_output": True,
                "text": True,
                "timeout": 7.5,
                "check": False,
            },
        )
    ]


# --- Systemd.show (boundary row 12) ------------------------------------------

_SHOW_STDOUT = (
    "ExecMainStartTimestamp=@1794000000\n"
    "ActiveEnterTimestamp=0\n"
    "InactiveExitTimestamp=@0\n"
    "ExecMainStartTimestampMonotonic=8854406510281\n"
    "NRestarts=7\n"
    "Result=success\n"
    "ActiveState=active\n"
    "StateChangeTimestamp=\n"
    "ConditionTimestamp=@yesterday\n"
    "NAccepted=many\n"
    "Description=  \n"
    "InactiveEnterTimestampMonotonic=0\n"
)

_SHOW_PROPS = (
    "ExecMainStartTimestamp",
    "ActiveEnterTimestamp",
    "InactiveExitTimestamp",
    "ExecMainStartTimestampMonotonic",
    "NRestarts",
    "Result",
    "ActiveState",
    "StateChangeTimestamp",
    "ConditionTimestamp",
    "NAccepted",
    "Description",
    "InactiveEnterTimestampMonotonic",
    "AssertTimestamp",
)


def _canned_show(stdout: str = _SHOW_STDOUT) -> tuple[UnitShow, FakeRunner, list[str]]:
    runner = FakeRunner(RunResult(rc=0, stdout=stdout, stderr="", failure=None))
    systemd, warnings = _systemd(runner)
    show = systemd.show("x.service", *_SHOW_PROPS)
    assert show is not None
    return show, runner, warnings


def test_show_issues_one_unix_timestamp_call_naming_each_prop() -> None:
    runner = FakeRunner(RunResult(rc=0, stdout="A=1\n", stderr="", failure=None))
    systemd, _ = _systemd(runner)
    systemd.show("x.service", "A", "B")
    assert runner.calls == [
        (
            ["systemctl", "--user", "show", "x.service", "--timestamp=unix", "-p", "A", "-p", "B"],
            5,
            None,
        )
    ]


def test_show_parses_epochs_and_refuses_the_never_happened_sentinels() -> None:
    show, _, _ = _canned_show()
    assert show.unit == "x.service"
    assert show.epoch("ExecMainStartTimestamp") == 1794000000
    assert show.epoch("ActiveEnterTimestamp") is None
    assert show.epoch("InactiveExitTimestamp") is None
    assert show.epoch("StateChangeTimestamp") is None
    assert show.epoch("ConditionTimestamp") is None
    assert show.epoch("AssertTimestamp") is None


def test_show_converts_monotonic_microseconds_to_seconds() -> None:
    show, _, _ = _canned_show()
    assert show.monotonic_secs("ExecMainStartTimestampMonotonic") == pytest.approx(
        8854406.510281
    )
    assert show.monotonic_secs("InactiveEnterTimestampMonotonic") is None
    assert show.monotonic_secs("Result") is None
    assert show.monotonic_secs("AssertTimestamp") is None


def test_show_reads_integers_and_text() -> None:
    show, _, _ = _canned_show()
    assert show.integer("NRestarts") == 7
    assert show.integer("NAccepted") is None
    assert show.integer("AssertTimestamp") is None
    assert show.text("Result") == "success"
    assert show.text("ActiveState") == "active"
    assert show.text("Description") is None
    assert show.text("StateChangeTimestamp") is None
    assert show.text("AssertTimestamp") is None


def test_show_keeps_every_value_of_a_repeated_key_and_scalars_refuse_it() -> None:
    show, _, _ = _canned_show(
        "Listen=127.0.0.1:8002 (Stream)\nListen=127.0.0.1:8103 (Stream)\nNRestarts=1\n"
    )
    assert show.values("Listen") == ("127.0.0.1:8002 (Stream)", "127.0.0.1:8103 (Stream)")
    assert show.values("AssertTimestamp") == ()
    assert show.text("Listen") is None
    assert show.integer("Listen") is None
    assert show.epoch("Listen") is None
    assert show.monotonic_secs("Listen") is None


def test_show_skips_lines_without_an_equals_sign() -> None:
    show, _, _ = _canned_show("garbage line\nResult=success\n\n")
    assert show.props == {"Result": ("success",)}


def test_a_healthy_show_logs_no_warning() -> None:
    _, _, warnings = _canned_show()
    assert warnings == []


def test_unit_show_is_frozen() -> None:
    show, _, _ = _canned_show()
    for frozen_field in dataclasses.fields(show):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(show, frozen_field.name, None)


def test_a_non_zero_show_returns_none_with_one_warning_naming_argv_rc_and_stderr() -> None:
    runner = FakeRunner(
        RunResult(rc=1, stdout="", stderr="Failed to connect to bus", failure=None)
    )
    systemd, warnings = _systemd(runner)
    assert systemd.show("x.service", "A") is None
    assert len(warnings) == 1
    assert "systemctl --user show x.service --timestamp=unix -p A" in warnings[0]
    assert "rc=1" in warnings[0]
    assert "Failed to connect to bus" in warnings[0]


def test_a_timed_out_show_returns_none_with_one_warning_naming_the_timeout() -> None:
    runner = FakeRunner(RunResult(rc=None, stdout="", stderr="", failure="timeout"))
    systemd, warnings = _systemd(runner)
    assert systemd.show("x.service", "A") is None
    assert len(warnings) == 1
    assert "timeout" in warnings[0]
    assert "<no stderr captured>" in warnings[0]


# --- Systemd.running_units ----------------------------------------------------


def test_running_units_lists_the_first_field_of_each_line() -> None:
    runner = FakeRunner(
        RunResult(
            rc=0,
            stdout=(
                "orchestrator-reify.service loaded active running Orchestrator reify\n"
                "\n"
                "orchestrator-dark-factory.service loaded active running Orchestrator\n"
            ),
            stderr="",
            failure=None,
        )
    )
    systemd, warnings = _systemd(runner)
    assert systemd.running_units("orchestrator-*.service") == (
        "orchestrator-reify.service",
        "orchestrator-dark-factory.service",
    )
    assert runner.calls == [
        (
            [
                "systemctl",
                "--user",
                "list-units",
                "orchestrator-*.service",
                "--state=running",
                "--no-legend",
                "--plain",
            ],
            5,
            None,
        )
    ]
    assert warnings == []


@pytest.mark.parametrize(
    "failed",
    [
        RunResult(rc=1, stdout="", stderr="Failed to connect to bus", failure=None),
        RunResult(rc=None, stdout="", stderr="", failure="timeout"),
        RunResult(rc=None, stdout="", stderr="", failure="not-found"),
    ],
    ids=["non-zero", "timeout", "not-found"],
)
def test_a_failed_running_units_call_lists_nothing_with_one_warning(failed: RunResult) -> None:
    systemd, warnings = _systemd(FakeRunner(failed))
    assert systemd.running_units("orchestrator-*.service") == ()
    assert len(warnings) == 1
    assert "list-units orchestrator-*.service" in warnings[0]


# --- Systemd.installed_sockets (boundary row 14) ------------------------------

_LIST_UNIT_FILES = (
    "orchestrator-reify.socket                    enabled enabled\n"
    "orchestrator-dark-factory.socket             enabled enabled\n"
    "orchestrator-know-live.socket                enabled enabled\n"
)


def _socket_host(listen: Mapping[str, str | None]) -> Callable[[list[str]], RunResult]:
    """Answer list-unit-files with three sockets, and each socket's show with its
    *listen* stdout; None makes that show fail.
    """

    def answer(argv: list[str]) -> RunResult:
        if argv[2] == "list-unit-files":
            return RunResult(rc=0, stdout=_LIST_UNIT_FILES, stderr="", failure=None)
        stdout = listen[argv[3]]
        if stdout is None:
            return RunResult(rc=1, stdout="", stderr="Unit not loaded", failure=None)
        return RunResult(rc=0, stdout=stdout, stderr="", failure=None)

    return answer


def test_installed_sockets_reads_each_sockets_listen_port() -> None:
    runner = FakeRunner(
        _socket_host(
            {
                "orchestrator-reify.socket": "Listen=127.0.0.1:8100 (Stream)\n",
                "orchestrator-dark-factory.socket": "Listen=127.0.0.1:8101 (Stream)\n",
                "orchestrator-know-live.socket": "Listen=[::]:8102 (Stream)\n",
            }
        )
    )
    systemd, warnings = _systemd(runner)
    assert systemd.installed_sockets("orchestrator-*.socket") == (
        SocketUnit("orchestrator-reify.socket", "orchestrator-reify.service", 8100),
        SocketUnit(
            "orchestrator-dark-factory.socket", "orchestrator-dark-factory.service", 8101
        ),
        SocketUnit("orchestrator-know-live.socket", "orchestrator-know-live.service", 8102),
    )
    assert runner.calls[0] == (
        ["systemctl", "--user", "list-unit-files", "orchestrator-*.socket", "--no-legend", "--plain"],
        5,
        None,
    )
    assert runner.argvs[1:] == [
        ["systemctl", "--user", "show", socket, "--timestamp=unix", "-p", "Listen"]
        for socket in (
            "orchestrator-reify.socket",
            "orchestrator-dark-factory.socket",
            "orchestrator-know-live.socket",
        )
    ]
    assert warnings == []


def test_installed_sockets_refuses_by_name_a_socket_without_exactly_one_numeric_port() -> None:
    systemd, warnings = _systemd(
        FakeRunner(
            _socket_host(
                {
                    "orchestrator-reify.socket": "Listen=127.0.0.1:8100 (Stream)\n",
                    "orchestrator-dark-factory.socket": (
                        "Listen=127.0.0.1:8002 (Stream)\nListen=127.0.0.1:8103 (Stream)\n"
                    ),
                    "orchestrator-know-live.socket": "Listen=/run/x.sock (Stream)\n",
                }
            )
        )
    )
    assert systemd.installed_sockets("orchestrator-*.socket") == (
        SocketUnit("orchestrator-reify.socket", "orchestrator-reify.service", 8100),
    )
    assert len(warnings) == 2
    assert "orchestrator-dark-factory.socket" in warnings[0]
    assert "orchestrator-know-live.socket" in warnings[1]


def test_installed_sockets_refuses_a_socket_with_no_listen_line() -> None:
    systemd, warnings = _systemd(
        FakeRunner(
            _socket_host(
                {
                    "orchestrator-reify.socket": "",
                    "orchestrator-dark-factory.socket": "Listen=127.0.0.1:8101 (Stream)\n",
                    "orchestrator-know-live.socket": "Listen=127.0.0.1:8102 (Stream)\n",
                }
            )
        )
    )
    assert [s.port for s in systemd.installed_sockets("orchestrator-*.socket")] == [8101, 8102]
    assert len(warnings) == 1
    assert "orchestrator-reify.socket" in warnings[0]


def test_a_socket_whose_show_fails_is_skipped_with_the_shows_one_warning() -> None:
    listen: dict[str, str | None] = {
        "orchestrator-reify.socket": None,
        "orchestrator-dark-factory.socket": "Listen=127.0.0.1:8101 (Stream)\n",
        "orchestrator-know-live.socket": "Listen=127.0.0.1:8102 (Stream)\n",
    }
    systemd, warnings = _systemd(FakeRunner(_socket_host(listen)))
    assert [s.socket for s in systemd.installed_sockets("orchestrator-*.socket")] == [
        "orchestrator-dark-factory.socket",
        "orchestrator-know-live.socket",
    ]
    assert len(warnings) == 1
    assert "orchestrator-reify.socket" in warnings[0]


def test_a_failed_list_unit_files_call_lists_no_sockets_with_one_warning() -> None:
    systemd, warnings = _systemd(
        FakeRunner(RunResult(rc=None, stdout="", stderr="", failure="timeout"))
    )
    assert systemd.installed_sockets("orchestrator-*.socket") == ()
    assert len(warnings) == 1
    assert "list-unit-files" in warnings[0]


# --- Systemd.is_enabled -------------------------------------------------------


def test_is_enabled_reads_the_exit_code_of_one_quiet_probe() -> None:
    runner = FakeRunner(OK)
    systemd, warnings = _systemd(runner)
    assert systemd.is_enabled("x.service") is True
    assert runner.calls == [(["systemctl", "--user", "is-enabled", "--quiet", "x.service"], 5, None)]
    assert warnings == []


def test_a_disabled_unit_is_not_enabled_and_is_not_a_failure() -> None:
    systemd, warnings = _systemd(FakeRunner(RunResult(rc=1, stdout="", stderr="", failure=None)))
    assert systemd.is_enabled("x.service") is False
    assert warnings == []


# Every way a probe can fail to run, stated once for is_enabled and is_in_flight.
# OSError's constructor maps an errno onto a builtin subclass (OSError(1, ...)
# builds a PermissionError), so each case carries an explicit id and every
# assertion is on behaviour, never on the exception's type name.
_PROBE_ERRORS = [
    pytest.param(
        FileNotFoundError(2, "No such file or directory", "systemctl"), id="missing-binary"
    ),
    pytest.param(subprocess.TimeoutExpired("systemctl", 5), id="timeout"),
    pytest.param(PermissionError(1, "Operation not permitted"), id="permission-denied"),
    pytest.param(OSError(12, "Cannot allocate memory"), id="oserror-enomem"),
    pytest.param(
        UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte"), id="decode-error"
    ),
]


def _raising_subprocess_run(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    def _raise(argv: list[str], **kwargs: object) -> object:
        raise error

    monkeypatch.setattr(subprocess, "run", _raise)


@pytest.mark.parametrize("probe_error", _PROBE_ERRORS)
def test_an_is_enabled_probe_that_cannot_run_skips_the_unit_with_one_warning(
    monkeypatch: pytest.MonkeyPatch, probe_error: BaseException
) -> None:
    _raising_subprocess_run(monkeypatch, probe_error)
    warnings: list[str] = []
    assert Systemd(warn=warnings.append).is_enabled("x.service") is False
    assert len(warnings) == 1
    assert "x.service" in warnings[0]


# --- Systemd.is_in_flight -----------------------------------------------------

# systemd's ActiveState vocabulary, split by whether it means "this unit has
# not finished yet". `is-active` exits 0 only for "active", so sweeping the rc
# independently of the state is what tells a stdout-reading probe from an
# rc-reading one.
_ACTIVE_STATE_VOCABULARY = [
    ("active", True),
    ("activating", True),
    ("reloading", True),
    ("inactive", False),
    ("deactivating", False),
    ("failed", False),
    ("unknown", False),
    ("", False),
]


@pytest.mark.parametrize(("state", "in_flight"), _ACTIVE_STATE_VOCABULARY)
@pytest.mark.parametrize("probe_rc", [0, 1, 3, 4])
def test_is_in_flight_branches_on_the_state_not_the_return_code(
    state: str, in_flight: bool, probe_rc: int
) -> None:
    runner = FakeRunner(RunResult(rc=probe_rc, stdout=f"{state}\n", stderr="", failure=None))
    systemd, warnings = _systemd(runner)
    assert systemd.is_in_flight("x.service") is in_flight
    assert runner.calls == [(["systemctl", "--user", "is-active", "x.service"], 5, None)]
    assert warnings == []


def test_the_in_flight_states_are_exactly_systemds_unfinished_ones() -> None:
    exercised = frozenset(state for state, in_flight in _ACTIVE_STATE_VOCABULARY if in_flight)
    assert exercised == IN_FLIGHT_ACTIVE_STATES


@pytest.mark.parametrize("probe_error", _PROBE_ERRORS)
def test_an_is_active_probe_that_cannot_run_is_not_in_flight_with_one_warning(
    monkeypatch: pytest.MonkeyPatch, probe_error: BaseException
) -> None:
    _raising_subprocess_run(monkeypatch, probe_error)
    warnings: list[str] = []
    assert Systemd(warn=warnings.append).is_in_flight("x.service") is False
    assert len(warnings) == 1
    assert "x.service" in warnings[0]


# --- Systemd.revive (boundary row 13) -----------------------------------------

TIMED_OUT = RunResult(rc=None, stdout="", stderr="", failure="timeout")
SOCKET_LOADED = RunResult(rc=0, stdout="LoadState=loaded\n", stderr="", failure=None)
# Measured on this host: `show <absent>.socket -p LoadState` exits 0 and says so.
SOCKET_NOT_FOUND = RunResult(rc=0, stdout="LoadState=not-found\n", stderr="", failure=None)
SOCKET_PROBE = ["systemctl", "--user", "show", "x.socket", "--timestamp=unix", "-p", "LoadState"]


def _phase_answers(
    reset_failed: RunResult = OK, restart: RunResult = OK, socket: RunResult = SOCKET_LOADED
) -> Callable[[list[str]], RunResult]:
    def answer(argv: list[str]) -> RunResult:
        return {"show": socket, "reset-failed": reset_failed, "restart": restart}[argv[2]]

    return answer


def test_revive_resets_unit_and_socket_then_queues_a_non_blocking_restart() -> None:
    runner = FakeRunner(_phase_answers())
    systemd, warnings = _systemd(runner)
    outcome = systemd.revive("x.service", no_block=True, reset_socket=True)
    assert runner.calls == [
        (SOCKET_PROBE, 5, None),
        (["systemctl", "--user", "reset-failed", "x.service", "x.socket"], 10, None),
        (["systemctl", "--user", "restart", "--no-block", "x.service"], 45, None),
    ]
    assert outcome == ReviveOutcome("x.service", timed_out=(), failed=())
    assert outcome.clean
    assert warnings == []


def test_revive_without_socket_or_no_block_issues_the_blocking_variant() -> None:
    runner = FakeRunner(_phase_answers())
    systemd, _ = _systemd(runner)
    systemd.revive("x.service", no_block=False, reset_socket=False)
    assert runner.calls == [
        (["systemctl", "--user", "reset-failed", "x.service"], 10, None),
        (["systemctl", "--user", "restart", "x.service"], 45, None),
    ]


def test_a_socket_systemd_does_not_report_loaded_is_left_out_of_a_clean_revive() -> None:
    """``reset-failed`` exits 1 for a socket that is not installed, so naming it would fail the phase."""
    runner = FakeRunner(_phase_answers(socket=SOCKET_NOT_FOUND))
    systemd, warnings = _systemd(runner)
    outcome = systemd.revive("x.service", no_block=True, reset_socket=True)
    assert runner.argvs == [
        SOCKET_PROBE,
        ["systemctl", "--user", "reset-failed", "x.service"],
        ["systemctl", "--user", "restart", "--no-block", "x.service"],
    ]
    assert outcome.clean
    assert outcome.describe() == "x.service restart issued"
    assert warnings == []


def test_a_socket_probe_that_cannot_run_warns_once_and_the_revive_still_runs() -> None:
    runner = FakeRunner(_phase_answers(socket=TIMED_OUT))
    systemd, warnings = _systemd(runner)
    outcome = systemd.revive("x.service", no_block=True, reset_socket=True)
    assert runner.argvs[1:] == [
        ["systemctl", "--user", "reset-failed", "x.service"],
        ["systemctl", "--user", "restart", "--no-block", "x.service"],
    ]
    assert outcome.clean
    assert len(warnings) == 1
    assert "show x.socket" in warnings[0]


@pytest.mark.parametrize("no_block", [True, False])
@pytest.mark.parametrize("reset_socket", [True, False])
def test_revive_never_stops_or_kills_the_unit(no_block: bool, reset_socket: bool) -> None:
    runner = FakeRunner(_phase_answers(reset_failed=TIMED_OUT, restart=TIMED_OUT))
    systemd, _ = _systemd(runner)
    systemd.revive("x.service", no_block=no_block, reset_socket=reset_socket)
    for argv in runner.argvs:
        assert "stop" not in argv
        assert not any("kill" in token for token in argv)


def test_a_timed_out_restart_phase_is_named_and_not_clean() -> None:
    systemd, warnings = _systemd(FakeRunner(_phase_answers(restart=TIMED_OUT)))
    outcome = systemd.revive("x.service", no_block=True, reset_socket=True)
    assert outcome == ReviveOutcome("x.service", timed_out=(Phase.RESTART,), failed=())
    assert not outcome.clean
    assert len(warnings) == 1
    assert "restart --no-block x.service" in warnings[0]


def test_a_timed_out_reset_failed_phase_still_runs_the_restart() -> None:
    runner = FakeRunner(_phase_answers(reset_failed=TIMED_OUT))
    systemd, warnings = _systemd(runner)
    outcome = systemd.revive("x.service", no_block=True, reset_socket=True)
    assert [argv[2] for argv in runner.argvs] == ["show", "reset-failed", "restart"]
    assert outcome.timed_out == (Phase.RESET_FAILED,)
    assert len(warnings) == 1


@pytest.mark.parametrize(
    "result",
    [
        RunResult(rc=1, stdout="", stderr="Access denied", failure=None),
        RunResult(rc=None, stdout="", stderr="", failure="not-found"),
    ],
    ids=["non-zero", "not-found"],
)
def test_a_phase_that_did_not_time_out_but_did_not_succeed_lands_in_failed(
    result: RunResult,
) -> None:
    systemd, warnings = _systemd(FakeRunner(_phase_answers(reset_failed=result)))
    outcome = systemd.revive("x.service", no_block=True, reset_socket=True)
    assert outcome == ReviveOutcome("x.service", timed_out=(), failed=(Phase.RESET_FAILED,))
    assert not outcome.clean
    assert len(warnings) == 1
    assert "reset-failed x.service x.socket" in warnings[0]


def test_each_unclean_phase_logs_its_own_warning() -> None:
    systemd, warnings = _systemd(
        FakeRunner(
            _phase_answers(
                reset_failed=RunResult(rc=1, stdout="", stderr="", failure=None),
                restart=TIMED_OUT,
            )
        )
    )
    outcome = systemd.revive("x.service", no_block=True, reset_socket=True)
    assert outcome == ReviveOutcome(
        "x.service", timed_out=(Phase.RESTART,), failed=(Phase.RESET_FAILED,)
    )
    assert len(warnings) == 2


def test_a_clean_revive_describes_itself_as_issued() -> None:
    assert ReviveOutcome("x.service", (), ()).describe() == "x.service restart issued"


def test_a_timed_out_revive_says_which_phases_and_that_the_state_is_unconfirmed() -> None:
    line = ReviveOutcome(
        "x.service", timed_out=(Phase.RESET_FAILED, Phase.RESTART), failed=()
    ).describe()
    assert line.startswith(
        "x.service restart issued, but systemctl phase(s) reset-failed, restart timed out"
    )
    assert "unit state unconfirmed" in line


def test_a_failed_revive_phase_is_named_in_the_same_qualified_line() -> None:
    line = ReviveOutcome("x.service", timed_out=(), failed=(Phase.RESET_FAILED,)).describe()
    assert line.startswith("x.service restart issued, but systemctl phase(s) ")
    assert "reset-failed failed" in line
    assert "unit state unconfirmed" in line
    both = ReviveOutcome(
        "x.service", timed_out=(Phase.RESTART,), failed=(Phase.RESET_FAILED,)
    ).describe()
    assert "restart timed out" in both
    assert "reset-failed failed" in both
    assert "unit state unconfirmed" in both


# --- Systemd.register_transient -----------------------------------------------
#
# Measured on this host: `systemd-run --user --collect --no-block --unit=X` exits
# 1 for a name collision, an unrecognised option and a missing executable alike,
# so the exit code cannot separate a benign collision from a failure. An
# `is-active` probe can: "active" during a live collision, "inactive" for a unit
# never registered or already collected.

_TRANSIENT_UNIT = "fm-staleness-redeploy.service"
_TRANSIENT_ARGV = ("/bin/bash", "-c", "restart && stamp")


def _registration_host(
    register: RunResult, probe: RunResult = OK
) -> Callable[[list[str]], RunResult]:
    def answer(argv: list[str]) -> RunResult:
        return register if argv[0] == "systemd-run" else probe

    return answer


def _probes(runner: FakeRunner) -> list[list[str]]:
    return [argv for argv in runner.argvs if argv[0] == "systemctl"]


def _register(runner: FakeRunner) -> tuple[TransientOutcome, list[str]]:
    systemd, warnings = _systemd(runner)
    outcome = systemd.register_transient(
        _TRANSIENT_UNIT, _TRANSIENT_ARGV, setenv={"FM_DEPLOY_CLOCK": "/clock.json"}
    )
    return outcome, warnings


def test_register_transient_issues_one_call_with_setenv_before_the_unit() -> None:
    runner = FakeRunner(OK)
    systemd, _ = _systemd(runner)
    systemd.register_transient(
        _TRANSIENT_UNIT, _TRANSIENT_ARGV, setenv={"A": "1", "B": "two words"}
    )
    assert runner.calls == [
        (
            [
                "systemd-run",
                "--user",
                "--collect",
                "--no-block",
                "--setenv=A=1",
                "--setenv=B=two words",
                f"--unit={_TRANSIENT_UNIT}",
                "/bin/bash",
                "-c",
                "restart && stamp",
            ],
            10,
            None,
        )
    ]


def test_register_transient_without_setenv_names_the_unit_then_the_command() -> None:
    runner = FakeRunner(OK)
    systemd, _ = _systemd(runner)
    systemd.register_transient("orch-fleet-staleness-redeploy.service", ("/r.sh", "--drain"))
    assert runner.argvs == [
        [
            "systemd-run",
            "--user",
            "--collect",
            "--no-block",
            "--unit=orch-fleet-staleness-redeploy.service",
            "/r.sh",
            "--drain",
        ]
    ]


def test_a_registered_unit_carries_systemd_runs_banner_and_probes_nothing() -> None:
    banner = f"Running as unit: {_TRANSIENT_UNIT}; invocation ID: abc"
    runner = FakeRunner(
        _registration_host(RunResult(rc=0, stdout="", stderr=f"{banner}\n", failure=None))
    )
    outcome, warnings = _register(runner)
    assert outcome == TransientOutcome(_TRANSIENT_UNIT, Registration.REGISTERED, banner)
    assert len(runner.calls) == 1
    assert warnings == []


def test_a_collision_with_an_in_flight_unit_is_already_running_and_not_a_failure() -> None:
    runner = FakeRunner(
        _registration_host(
            RunResult(rc=1, stdout="", stderr="Unit was already loaded", failure=None),
            probe=RunResult(rc=0, stdout="active\n", stderr="", failure=None),
        )
    )
    outcome, warnings = _register(runner)
    assert outcome.unit == _TRANSIENT_UNIT
    assert outcome.registration is Registration.ALREADY_RUNNING
    assert _probes(runner) == [["systemctl", "--user", "is-active", _TRANSIENT_UNIT]]
    assert warnings == []


@pytest.mark.parametrize("register_rc", [1, 203])
def test_a_failure_with_an_inactive_unit_carries_the_exit_code_and_the_reason(
    register_rc: int,
) -> None:
    reason = "Failed to find executable /nonexistent/binary: No such file or directory"
    runner = FakeRunner(
        _registration_host(
            RunResult(rc=register_rc, stdout="", stderr=reason, failure=None),
            probe=RunResult(rc=4, stdout="inactive\n", stderr="", failure=None),
        )
    )
    outcome, warnings = _register(runner)
    assert outcome.registration is Registration.FAILED
    assert str(register_rc) in outcome.detail
    assert reason in outcome.detail
    assert len(_probes(runner)) == 1
    assert len(warnings) == 1
    assert _TRANSIENT_UNIT in warnings[0]
    assert str(register_rc) in warnings[0]
    assert reason in warnings[0]


def test_a_failure_with_nothing_captured_says_the_capture_was_empty() -> None:
    runner = FakeRunner(
        _registration_host(
            RunResult(rc=203, stdout="", stderr="", failure=None),
            probe=RunResult(rc=4, stdout="inactive\n", stderr="", failure=None),
        )
    )
    outcome, warnings = _register(runner)
    assert outcome.registration is Registration.FAILED
    assert "203" in outcome.detail
    assert "<no stderr captured>" in outcome.detail
    assert len(warnings) == 1


def test_a_probe_that_cannot_run_fails_loud_with_systemd_runs_own_reason() -> None:
    reason = "Failed to start transient service unit: Bad message"
    probe_failure = "PermissionError: probe-could-not-answer-sentinel"
    runner = FakeRunner(
        _registration_host(
            RunResult(rc=203, stdout="", stderr=reason, failure=None),
            probe=RunResult(rc=None, stdout="", stderr="", failure=probe_failure),
        )
    )
    outcome, warnings = _register(runner)
    assert outcome.registration is Registration.FAILED
    assert "203" in outcome.detail
    assert reason in outcome.detail
    assert "sentinel" not in outcome.detail
    registration_warnings = [w for w in warnings if w.startswith("systemd-run")]
    probe_warnings = [w for w in warnings if "is-active" in w]
    assert len(registration_warnings) == 1
    assert reason in registration_warnings[0]
    assert "sentinel" not in registration_warnings[0]
    assert len(probe_warnings) == 1
    assert "sentinel" in probe_warnings[0]


@pytest.mark.parametrize("failure", ["timeout", "not-found"])
def test_a_registration_that_never_ran_fails_without_a_probe(failure: str) -> None:
    runner = FakeRunner(
        _registration_host(RunResult(rc=None, stdout="", stderr="", failure=failure))
    )
    outcome, warnings = _register(runner)
    assert outcome.registration is Registration.FAILED
    assert failure in outcome.detail
    assert _probes(runner) == []
    assert len(warnings) == 1


def test_classification_never_rewrites_what_was_registered() -> None:
    def registered_argv(register: RunResult, probe: RunResult) -> list[str]:
        runner = FakeRunner(_registration_host(register, probe))
        _register(runner)
        registrations = [argv for argv in runner.argvs if argv[0] == "systemd-run"]
        assert len(registrations) == 1
        return registrations[0]

    failed = RunResult(rc=1, stdout="", stderr="", failure=None)
    happy = registered_argv(OK, OK)
    collided = registered_argv(failed, RunResult(rc=0, stdout="active\n", stderr="", failure=None))
    lost = registered_argv(failed, RunResult(rc=4, stdout="inactive\n", stderr="", failure=None))
    assert collided == happy
    assert lost == happy


# --- JournalLog ---------------------------------------------------------------


def test_a_journal_line_is_one_bounded_systemd_cat_call_with_the_line_on_stdin() -> None:
    runner = FakeRunner(OK)
    JournalLog("t", run=runner)("hello")
    assert runner.calls == [(["systemd-cat", "-t", "t"], 5, "hello")]


def test_a_journal_warning_is_the_line_with_the_warning_prefix() -> None:
    runner = FakeRunner(OK)
    JournalLog("t", run=runner).warning("x")
    assert runner.calls == [(["systemd-cat", "-t", "t"], 5, "WARNING: x")]


@pytest.mark.parametrize(
    "failed",
    [
        RunResult(rc=None, stdout="", stderr="", failure="not-found"),
        RunResult(rc=None, stdout="", stderr="", failure="timeout"),
        RunResult(rc=1, stdout="", stderr="journal socket refused", failure=None),
    ],
    ids=["not-found", "timeout", "non-zero"],
)
def test_an_unusable_systemd_cat_falls_back_to_stderr_naming_the_failure(
    capsys: pytest.CaptureFixture[str], failed: RunResult
) -> None:
    JournalLog("t", run=FakeRunner(failed))("hello")
    err = capsys.readouterr().err
    assert err.startswith("t: hello [systemd-cat unusable: ")
    assert f"rc={failed.rc}" in err
    assert str(failed.failure) in err
    if failed.stderr:
        assert failed.stderr in err


def test_a_healthy_systemd_cat_writes_nothing_to_stderr(
    capsys: pytest.CaptureFixture[str],
) -> None:
    JournalLog("t", run=FakeRunner(OK))("hello")
    assert capsys.readouterr().err == ""


class _BrokenStderr:
    """A stderr that is BROKEN: a dead pipe, or a full/failing journal socket.

    Both surface as an OSError out of ``write``.
    """

    def write(self, _s: str) -> int:
        raise BrokenPipeError("stderr is gone too")

    def flush(self) -> None:
        raise BrokenPipeError("stderr is gone too")


def _closed_stderr():
    """A stderr that is CLOSED: a real stream, so ``print`` raises CPython's own
    ``ValueError: I/O operation on closed file`` rather than a double's copy.
    """
    with open(os.devnull, "w") as stream:
        pass
    return stream


@pytest.mark.parametrize("make_stderr", [_BrokenStderr, _closed_stderr], ids=["broken", "closed"])
def test_a_journal_line_never_raises_when_both_routes_are_gone(
    monkeypatch: pytest.MonkeyPatch, make_stderr: Callable[[], object]
) -> None:
    monkeypatch.setattr(sys, "stderr", make_stderr())
    journal = JournalLog("t", run=FakeRunner(RunResult(rc=None, stdout="", stderr="", failure="not-found")))
    journal("hello")
    journal.warning("hello")


def test_the_journal_uses_the_default_runner_when_none_is_injected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[tuple[list[str], object, object]] = []

    def _record(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        seen.append((argv, kwargs["input"], kwargs["timeout"]))
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(subprocess, "run", _record)
    JournalLog("orchestrator-watchdog")("hello")
    assert seen == [(["systemd-cat", "-t", "orchestrator-watchdog"], "hello", 5)]
