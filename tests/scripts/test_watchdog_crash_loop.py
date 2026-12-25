"""Tests for scripts/_watchdog_crash_loop.py, the pure crash-loop rule (task 8270).

The module is imported by name, so ``crash_loop`` is the sys.modules instance:
the same object scripts/_supervision.py's from-import binds. Status parsing,
growth, observation and alarm text need no I/O. The engine's crash-loop gate,
which samples, pages and persists through a Host, is pinned in
tests/scripts/test_supervision.py.
"""

import dataclasses
import importlib.util
import pathlib
import sys
import types

import _watchdog_crash_loop as crash_loop
import pytest
from _systemd import UnitShow

# Resolves because the root conftest.py appends the repo root to sys.path.
from df_pytest_isolation import synthetic_unit

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO_ROOT = pathlib.Path(__file__).parents[2]
CRASH_LOOP_PATH = REPO_ROOT / "scripts" / "_watchdog_crash_loop.py"

UNIT = synthetic_unit("dark-factory")
WINDOW = 1800
COUNT = 5
T = 1_800_000_000

AlarmKind = crash_loop.AlarmKind
UnitRestartHistory = crash_loop.UnitRestartHistory
UnitRestartStatus = crash_loop.UnitRestartStatus


@pytest.fixture(autouse=True)
def _no_path_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """An ambient override would change the queue or uv the path tests expect."""
    for name in (
        "ORCH_CRASH_LOOP_QUEUE_DIR",
        "ORCH_WATCHDOG_UV_BIN",
    ):
        monkeypatch.delenv(name, raising=False)


def _status(n: int | None, result: str | None = "success") -> UnitRestartStatus:
    return UnitRestartStatus(n_restarts=n, result=result)


def _observe(
    history: UnitRestartHistory, status: UnitRestartStatus, now: int
) -> crash_loop.Observation:
    return crash_loop.observe_unit(
        UNIT, history, status, now=now, alarm_count=COUNT, window_secs=WINDOW
    )


def _observe_and_land(
    history: UnitRestartHistory, status: UnitRestartStatus, now: int
) -> crash_loop.Observation:
    """Observe, then treat any page the observation decided on as filed successfully."""
    obs = _observe(history, status, now)
    if obs.alarm is None:
        return obs
    return dataclasses.replace(
        obs, history=crash_loop.mark_page_landed(obs.history, obs.alarm)
    )


# ---------------------------------------------------------------------------
# UnitRestartStatus
# ---------------------------------------------------------------------------


def _assign(obj: object, field: str, value: object) -> None:
    setattr(obj, field, value)


def test_unit_restart_status_is_frozen() -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        _assign(_status(3), "n_restarts", 4)


def _show(**props: str) -> UnitShow:
    return UnitShow(UNIT, types.MappingProxyType({prop: (value,) for prop, value in props.items()}))


def test_the_restart_status_props_are_nrestarts_and_result() -> None:
    assert crash_loop.RESTART_STATUS_PROPS == ("NRestarts", "Result")


def test_restart_status_reads_both_props() -> None:
    status = crash_loop.restart_status(_show(NRestarts="7", Result="start-limit-hit"))

    assert status == UnitRestartStatus(n_restarts=7, result="start-limit-hit")


@pytest.mark.parametrize(
    ("props", "expected"),
    [
        ({"Result": "success"}, UnitRestartStatus(n_restarts=None, result="success")),
        ({"NRestarts": "2"}, UnitRestartStatus(n_restarts=2, result=None)),
    ],
)
def test_a_missing_prop_reads_none_in_that_field(
    props: dict[str, str], expected: UnitRestartStatus
) -> None:
    assert crash_loop.restart_status(_show(**props)) == expected


def test_no_answer_is_the_unknown_status() -> None:
    assert crash_loop.restart_status(None) == crash_loop.UNKNOWN_RESTART_STATUS


@pytest.mark.parametrize(
    ("result", "hit"),
    [
        ("start-limit-hit", True),
        ("success", False),
        ("exit-code", False),
        (None, False),
    ],
)
def test_start_limit_hit_only_for_that_result(result: str | None, hit: bool) -> None:
    assert _status(3, result).start_limit_hit is hit


def test_render_is_one_whitespace_free_token() -> None:
    assert _status(3).render() == "3/success"
    unknown = crash_loop.UNKNOWN_RESTART_STATUS
    assert unknown.render() == "?/?"
    assert (unknown.n_restarts, unknown.result) == (None, None)
    for status in (_status(10, "start-limit-hit"), crash_loop.UNKNOWN_RESTART_STATUS):
        assert len(status.render().split()) == 1


# ---------------------------------------------------------------------------
# restart_growth: counter-reset aware
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("samples", "growth"),
    [
        ((), 0),
        (((T, 4),), 0),
        (((T, 0), (T + 60, 2), (T + 120, 5)), 5),
        (((T, 3), (T + 60, 3), (T + 120, 3)), 0),
    ],
)
def test_restart_growth_sums_increases(
    samples: tuple[tuple[int, int], ...], growth: int
) -> None:
    assert crash_loop.restart_growth(samples) == growth


def test_restart_growth_counts_through_a_counter_flush() -> None:
    """A decrease means a manual start reset NRestarts: the new value is all growth."""
    assert crash_loop.restart_growth(((T, 4), (T + 60, 0), (T + 120, 3))) == 3


# ---------------------------------------------------------------------------
# observe_unit: the restart-rate alarm
# ---------------------------------------------------------------------------


def test_growth_at_the_threshold_alarms_and_stamps_the_page_epoch() -> None:
    history = UnitRestartHistory(samples=((T - 600, 0),), sampling_since=T - 600)

    obs = _observe(history, _status(5), T)

    assert obs.alarm is not None
    assert obs.alarm.kind is AlarmKind.RESTART_RATE
    assert obs.alarm.unit == UNIT
    assert obs.alarm.restarts == 5
    assert obs.alarm.window_secs == WINDOW
    assert obs.held is None
    assert obs.history.last_escalation_epoch == T


def test_growth_below_the_threshold_is_quiet() -> None:
    history = UnitRestartHistory(samples=((T - 600, 0),), sampling_since=T - 600)

    obs = _observe(history, _status(4), T)

    assert obs.alarm is None
    assert obs.held is None
    assert obs.history.last_escalation_epoch is None


def test_samples_older_than_the_window_are_pruned() -> None:
    history = UnitRestartHistory(samples=((T - 1900, 0),), sampling_since=T - 1900)

    obs = _observe(history, _status(5), T)

    assert obs.alarm is None
    assert obs.history.samples == ((T, 5),)


def test_one_page_per_window_per_unit() -> None:
    history = UnitRestartHistory(samples=((T - 600, 0),), sampling_since=T - 600)
    first = _observe(history, _status(5), T)

    held = _observe(first.history, _status(6), T + 60)
    assert held.alarm is None
    assert held.held is not None
    assert held.held.kind is AlarmKind.RESTART_RATE
    assert held.history.last_escalation_epoch == T

    again = _observe(held.history, _status(11), T + WINDOW)
    assert again.alarm is not None
    assert again.alarm.kind is AlarmKind.RESTART_RATE
    assert again.history.last_escalation_epoch == T + WINDOW


# ---------------------------------------------------------------------------
# observe_unit: start-limit-hit pages once per episode
# ---------------------------------------------------------------------------


def test_start_limit_hit_page_stamps_the_epoch_but_leaves_the_episode_open() -> None:
    """The episode is closed by mark_page_landed after a submit succeeds, not on attempt."""
    obs = _observe(UnitRestartHistory(), _status(10, "start-limit-hit"), T)

    assert obs.alarm is not None
    assert obs.alarm.kind is AlarmKind.START_LIMIT_HIT
    assert obs.history.last_escalation_epoch == T
    assert obs.history.start_limit_paged is False


def test_start_limit_hit_pages_once_per_episode() -> None:
    first = _observe_and_land(UnitRestartHistory(), _status(2, "start-limit-hit"), T)
    assert first.alarm is not None
    assert first.alarm.kind is AlarmKind.START_LIMIT_HIT
    assert first.history.start_limit_paged is True

    still_stuck = _observe_and_land(
        first.history, _status(2, "start-limit-hit"), T + WINDOW + 60
    )
    assert still_stuck.alarm is None
    assert still_stuck.history.start_limit_paged is True

    recovered = _observe_and_land(
        still_stuck.history, _status(0, "success"), T + WINDOW + 120
    )
    assert recovered.alarm is None
    assert recovered.history.start_limit_paged is False

    relapse = _observe_and_land(
        recovered.history, _status(1, "start-limit-hit"), T + 2 * WINDOW + 60
    )
    assert relapse.alarm is not None
    assert relapse.alarm.kind is AlarmKind.START_LIMIT_HIT


def test_start_limit_hit_inside_a_rate_pages_window_is_held_then_pages() -> None:
    history = UnitRestartHistory(samples=((T - 600, 0),), sampling_since=T - 600)
    rate = _observe_and_land(history, _status(5), T)
    assert rate.alarm is not None and rate.alarm.kind is AlarmKind.RESTART_RATE

    held = _observe_and_land(rate.history, _status(5, "start-limit-hit"), T + 60)
    assert held.alarm is None
    assert held.held is not None
    assert held.held.kind is AlarmKind.START_LIMIT_HIT
    assert held.history.start_limit_paged is False

    paged = _observe_and_land(held.history, _status(5, "start-limit-hit"), T + WINDOW)
    assert paged.alarm is not None
    assert paged.alarm.kind is AlarmKind.START_LIMIT_HIT
    assert paged.history.start_limit_paged is True


def test_mark_page_landed_marks_only_a_start_limit_episode() -> None:
    history = UnitRestartHistory(
        samples=((T - 60, 2), (T, 10)), sampling_since=T - 600, last_escalation_epoch=T
    )
    before = dataclasses.replace(history)
    start_limit = crash_loop.CrashLoopAlarm(UNIT, AlarmKind.START_LIMIT_HIT, 8, WINDOW)
    rate = crash_loop.CrashLoopAlarm(UNIT, AlarmKind.RESTART_RATE, 8, WINDOW)

    landed = crash_loop.mark_page_landed(history, start_limit)
    assert landed == dataclasses.replace(history, start_limit_paged=True)

    assert crash_loop.mark_page_landed(history, rate) == history
    assert history == before


def test_unlanded_start_limit_page_retries_at_window_cadence() -> None:
    stuck = _status(10, "start-limit-hit")

    first = _observe(UnitRestartHistory(), stuck, T)
    assert first.alarm is not None
    assert first.alarm.kind is AlarmKind.START_LIMIT_HIT

    held = _observe(first.history, stuck, T + 60)
    assert held.alarm is None
    assert held.held is not None
    assert held.held.kind is AlarmKind.START_LIMIT_HIT

    retry = _observe(held.history, stuck, T + WINDOW)
    assert retry.alarm is not None
    assert retry.alarm.kind is AlarmKind.START_LIMIT_HIT
    assert retry.history.last_escalation_epoch == T + WINDOW


# ---------------------------------------------------------------------------
# observe_unit: unknown reads, sampling_since, immutability
# ---------------------------------------------------------------------------


def test_unknown_status_appends_nothing_and_keeps_the_episode_flag() -> None:
    history = UnitRestartHistory(
        samples=((T - 60, 2),), sampling_since=T - 60, start_limit_paged=True
    )

    obs = _observe(history, crash_loop.UNKNOWN_RESTART_STATUS, T)

    assert obs.alarm is None
    assert obs.held is None
    assert obs.history.samples == ((T - 60, 2),)
    assert obs.history.start_limit_paged is True


def test_sampling_since_is_set_once_and_survives_pruning() -> None:
    first = _observe(UnitRestartHistory(), _status(0), T)
    assert first.history.sampling_since == T

    later = _observe(first.history, _status(0), T + 7 * 86400)
    assert later.history.samples == ((T + 7 * 86400, 0),)
    assert later.history.sampling_since == T


def test_unknown_status_does_not_start_sampling() -> None:
    obs = _observe(UnitRestartHistory(), crash_loop.UNKNOWN_RESTART_STATUS, T)
    assert obs.history.sampling_since is None


def test_observe_unit_does_not_mutate_its_input() -> None:
    history = UnitRestartHistory(samples=((T - 600, 0),), sampling_since=T - 600)
    before = dataclasses.replace(history)

    _observe(history, _status(5, "start-limit-hit"), T)

    assert history == before
    with pytest.raises(dataclasses.FrozenInstanceError):
        _assign(history, "start_limit_paged", True)


# ---------------------------------------------------------------------------
# CrashLoopAlarm: the page's text
# ---------------------------------------------------------------------------


def test_rate_alarm_text_carries_the_count_and_the_recipe() -> None:
    alarm = crash_loop.CrashLoopAlarm(UNIT, AlarmKind.RESTART_RATE, 7, WINDOW)

    summary = alarm.summary()
    assert UNIT in summary
    assert f"7 restarts in {WINDOW}s" in summary
    text = summary + "\n" + alarm.detail()
    assert f"journalctl --user -u {UNIT}" in text
    assert "exit_reason" in text


def test_start_limit_alarm_text_says_start_limit_hit() -> None:
    alarm = crash_loop.CrashLoopAlarm(UNIT, AlarmKind.START_LIMIT_HIT, 0, WINDOW)

    summary = alarm.summary()
    assert UNIT in summary
    assert "start-limit-hit" in summary
    text = summary + "\n" + alarm.detail()
    assert f"journalctl --user -u {UNIT}" in text
    assert "exit_reason" in text
    assert f"systemctl --user reset-failed {UNIT}" in text


# ---------------------------------------------------------------------------
# Env knobs, read at import time: load a FRESH copy (the by-name import is
# cached in sys.modules, so setenv after it would never reach it). The copy is
# registered under its throwaway name while it executes, because dataclasses
# resolves a class's module through sys.modules.
# ---------------------------------------------------------------------------

_FRESH_COPY_NAME = "_watchdog_crash_loop_fresh_copy"


def _fresh_copy(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    spec = importlib.util.spec_from_file_location(_FRESH_COPY_NAME, CRASH_LOOP_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, _FRESH_COPY_NAME, module)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(None, 5), ("8", 8), ("five", 5), ("0", 1), ("-3", 1)],
)
def test_alarm_count_knob(
    monkeypatch: pytest.MonkeyPatch, raw: str | None, expected: int
) -> None:
    if raw is None:
        monkeypatch.delenv("ORCH_RESTART_RATE_ALARM_COUNT", raising=False)
    else:
        monkeypatch.setenv("ORCH_RESTART_RATE_ALARM_COUNT", raw)
    count = _fresh_copy(monkeypatch).RESTART_RATE_ALARM_COUNT
    assert count == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(None, 1800), ("600", 600), ("30m", 1800), ("0", 1), ("-60", 1)],
)
def test_alarm_window_knob(
    monkeypatch: pytest.MonkeyPatch, raw: str | None, expected: int
) -> None:
    if raw is None:
        monkeypatch.delenv("ORCH_RESTART_RATE_ALARM_WINDOW_SECS", raising=False)
    else:
        monkeypatch.setenv("ORCH_RESTART_RATE_ALARM_WINDOW_SECS", raw)
    window = _fresh_copy(monkeypatch).RESTART_RATE_ALARM_WINDOW_SECS
    assert window == expected


# ---------------------------------------------------------------------------
# Paths: resolved at CALL time, so a setenv after import still takes effect
# ---------------------------------------------------------------------------


def test_crash_loop_queue_dir_defaults_to_the_repos_escalation_queue(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    assert crash_loop.crash_loop_queue_dir(str(tmp_path)) == str(
        tmp_path / "data" / "escalations"
    )
    monkeypatch.setenv("ORCH_CRASH_LOOP_QUEUE_DIR", str(tmp_path / "q"))
    assert crash_loop.crash_loop_queue_dir(str(tmp_path)) == str(tmp_path / "q")


def test_watchdog_uv_bin_is_absolute_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """The watchdog unit sets no PATH, so a bare 'uv' would not resolve."""
    assert crash_loop.watchdog_uv_bin() == "/home/leo/.local/bin/uv"
    monkeypatch.setenv("ORCH_WATCHDOG_UV_BIN", "/opt/uv")
    assert crash_loop.watchdog_uv_bin() == "/opt/uv"
