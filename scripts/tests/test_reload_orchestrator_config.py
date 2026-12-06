"""Tests for scripts/reload_orchestrator_config.py, driven in-process through
its `main(argv)` against a real loopback stateful escalation MCP fake whose
ephemeral port the test's own config names as `escalation.port`."""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from config_reload_script_fakes import (
    TOOL_RAISED,
    ClosedPort,
    FakeEscalationMcp,
    last_verdict,
    reload_report,
)
from reload_orchestrator_config import main

pytestmark = pytest.mark.medium

NOTE_CAP = 400
SCHEDULE_MODE = "merge_test_schedule.mode"


def _write_config(tmp_path, port, body):
    """An orchestrator config at tmp_path naming *port* as its escalation port."""
    config = tmp_path / "dark-factory-orchestrator.yaml"
    config.write_text(yaml.safe_dump({"escalation": {"port": port}, **body}))
    return config


def _run(capsys, config, *expects):
    """(exit code, stdout lines, last-line verdict) of one in-process run."""
    argv = ["--config", str(config)]
    for expect in expects:
        argv += ["--expect", expect]
    rc = main(argv)
    out = capsys.readouterr().out
    return rc, out.splitlines(), last_verdict(SimpleNamespace(returncode=rc, stdout=out))


def _schedule_config(tmp_path, port):
    return _write_config(tmp_path, port, {"merge_test_schedule": {"mode": "log"}})


def test_a_key_the_reload_applied_passes(tmp_path, capsys):
    with FakeEscalationMcp() as server:
        config = _schedule_config(tmp_path, server.port)
        server.report = reload_report(
            config_path=str(config),
            applied={SCHEDULE_MODE: {"old": "off", "new": "log"}},
        )
        rc, lines, verdict = _run(capsys, config, f"{SCHEDULE_MODE}=log")

    assert rc == 0, lines
    assert verdict == {"verdict": "pass", "checked": {SCHEDULE_MODE: "applied"}, "failures": []}
    assert server.called_tools() == ["reload_config"]
    assert len(lines[-1]) <= NOTE_CAP
    assert any(SCHEDULE_MODE in line and "applied" in line for line in lines[:-1]), lines


@pytest.mark.parametrize(
    "applied",
    [{}, {"merge_known_red.mode": {"old": "off", "new": "log"}}],
    ids=["nothing_applied", "another_key_applied"],
)
def test_a_key_already_live_passes(tmp_path, capsys, applied):
    with FakeEscalationMcp() as server:
        config = _schedule_config(tmp_path, server.port)
        server.report = reload_report(config_path=str(config), applied=applied)
        rc, lines, verdict = _run(capsys, config, f"{SCHEDULE_MODE}=log")

    assert rc == 0, lines
    assert verdict["checked"] == {SCHEDULE_MODE: "already_live"}


def test_a_second_run_after_a_pass_passes_again_and_changes_nothing(tmp_path, capsys):
    config = tmp_path / "dark-factory-orchestrator.yaml"
    calls = []

    def reload_config(_arguments):
        calls.append(None)
        applied = {SCHEDULE_MODE: {"old": "off", "new": "log"}} if len(calls) == 1 else {}
        return reload_report(config_path=str(config), applied=applied)

    with FakeEscalationMcp(tool_handlers={"reload_config": reload_config}) as server:
        _schedule_config(tmp_path, server.port)
        before = config.read_bytes()
        first = _run(capsys, config, f"{SCHEDULE_MODE}=log")
        second = _run(capsys, config, f"{SCHEDULE_MODE}=log")

    assert (first[0], second[0]) == (0, 0), (first[1], second[1])
    assert first[2]["checked"] == {SCHEDULE_MODE: "applied"}
    assert second[2]["checked"] == {SCHEDULE_MODE: "already_live"}
    assert config.read_bytes() == before
    assert server.called_tools() == ["reload_config", "reload_config"]


@pytest.mark.parametrize(
    ("body", "expect"),
    [
        ({"merge_deep": {"chain_cap": 6}}, "merge_deep.chain_cap=6"),
        # A bare `on` is the string, never YAML 1.1's True.
        ({"merge_known_red": {"mode": "on"}}, "merge_known_red.mode=on"),
    ],
    ids=["int", "bare_on_is_a_string"],
)
def test_an_expected_value_is_typed(tmp_path, capsys, body, expect):
    with FakeEscalationMcp() as server:
        config = _write_config(tmp_path, server.port, body)
        server.report = reload_report(config_path=str(config))
        rc, lines, verdict = _run(capsys, config, expect)

    assert rc == 0, lines
    assert verdict["verdict"] == "pass"


@pytest.mark.parametrize(
    "expect", ["merge_test_schedule.mode", "=log", "a..b=1", ".a=1", "a.=1"],
)
def test_a_malformed_expect_is_a_usage_error(tmp_path, capsys, expect):
    with FakeEscalationMcp() as server:
        config = _schedule_config(tmp_path, server.port)
        with pytest.raises(SystemExit) as exited:
            main(["--config", str(config), "--expect", expect])

    assert exited.value.code == 2
    assert expect in capsys.readouterr().err
    assert server.received == []


def test_no_expect_at_all_is_a_usage_error(tmp_path):
    with FakeEscalationMcp() as server:
        config = _schedule_config(tmp_path, server.port)
        with pytest.raises(SystemExit) as exited:
            main(["--config", str(config)])

    assert exited.value.code == 2
    assert server.received == []


# ---------------------------------------------------------------------------
# Step 1 refusals: read-only, nothing reloaded
# ---------------------------------------------------------------------------

def _refused(capsys, tmp_path, body, *expects):
    """(exit code, stdout lines, verdict, config) of a run that must not reach
    the escalation MCP its config names."""
    with FakeEscalationMcp() as server:
        config = _write_config(tmp_path, server.port, body)
        rc, lines, verdict = _run(capsys, config, *expects)

    assert server.received == [], server.received
    return rc, lines, verdict, config


@pytest.mark.parametrize(
    ("body", "on_disk"),
    [({"merge_test_schedule": {"mode": "off"}}, "'off'"), ({}, "absent")],
    ids=["differs", "absent"],
)
def test_a_value_on_disk_that_differs_has_not_landed(tmp_path, capsys, body, on_disk):
    rc, lines, verdict, config = _refused(capsys, tmp_path, body, f"{SCHEDULE_MODE}=log")

    assert rc == 1, lines
    assert verdict["checked"] == {SCHEDULE_MODE: "not_landed"}
    assert verdict["failures"] == [SCHEDULE_MODE]
    assert any(
        str(config) in line and on_disk in line and "'log'" in line for line in lines[:-1]
    ), lines


def test_one_unlanded_key_stops_the_reload_for_all(tmp_path, capsys):
    body = {"merge_test_schedule": {"mode": "log"}, "merge_known_red": {"mode": "off"}}
    rc, lines, verdict, _ = _refused(
        capsys, tmp_path, body, f"{SCHEDULE_MODE}=log", "merge_known_red.mode=log",
    )

    assert rc == 1, lines
    assert verdict["checked"] == {SCHEDULE_MODE: "landed", "merge_known_red.mode": "not_landed"}
    assert verdict["failures"] == ["merge_known_red.mode"]


@pytest.mark.parametrize(
    "text", [None, "escalation: [unclosed\n", "- 1\n- 2\n"],
    ids=["missing_file", "invalid_yaml", "top_level_list"],
)
def test_an_unreadable_config_is_config_unreadable(tmp_path, capsys, text):
    config = tmp_path / "dark-factory-orchestrator.yaml"
    if text is not None:
        config.write_text(text)
    rc, lines, verdict = _run(capsys, config, f"{SCHEDULE_MODE}=log", "merge_known_red.mode=on")

    assert rc == 1, lines
    assert verdict["checked"] == {
        SCHEDULE_MODE: "config_unreadable", "merge_known_red.mode": "config_unreadable",
    }


@pytest.mark.parametrize(
    "escalation",
    [None, {"queue_dir": "data/escalations"}, {"port": "eighty"}, {"port": True},
     {"port": 0}, {"port": 70000}],
    ids=["no_section", "port_absent", "port_a_string", "port_a_bool", "port_0", "port_70000"],
)
def test_a_config_without_an_escalation_port_is_no_escalation_port(tmp_path, capsys, escalation):
    body = {"merge_test_schedule": {"mode": "log"}}
    if escalation is not None:
        body["escalation"] = escalation
    config = tmp_path / "dark-factory-orchestrator.yaml"
    config.write_text(yaml.safe_dump(body))
    rc, lines, verdict = _run(capsys, config, f"{SCHEDULE_MODE}=log")

    assert rc == 1, lines
    assert verdict["checked"] == {SCHEDULE_MODE: "no_escalation_port"}
    assert any("escalation.port" in line and str(config) in line for line in lines[:-1]), lines


def test_the_default_config_is_the_repository_roots(capsys):
    # The x_ namespace is never an orchestrator key, so it is never on disk and
    # the run refuses before it could reach the live orchestrator.
    key = "x_reload_orchestrator_config_probe.absent"
    rc = main(["--expect", f"{key}=1"])
    out = capsys.readouterr().out
    verdict = last_verdict(SimpleNamespace(returncode=rc, stdout=out))

    root_config = Path(__file__).resolve().parent.parents[1] / "dark-factory-orchestrator.yaml"
    assert rc == 1, out
    assert verdict["checked"] == {key: "not_landed"}
    assert str(root_config) in out


def test_the_last_line_stays_within_the_note_cap(tmp_path, capsys):
    keys = [f"x_section_{i:02d}.{'k' * 45}_{i:02d}" for i in range(12)]
    rc, lines, verdict, _ = _refused(capsys, tmp_path, {}, *(f"{k}=1" for k in keys))

    assert rc == 1, lines
    assert len(lines[-1]) <= NOTE_CAP, lines[-1]
    assert verdict["verdict"] == "fail"
    assert verdict["omitted"] > 0
    assert set(verdict["checked"]) | set(verdict["failures"]) <= set(keys)


# ---------------------------------------------------------------------------
# Step 3: each key's disposition in a committed reload of this config
# ---------------------------------------------------------------------------

KNOWN_RED_MODE = "merge_known_red.mode"
OFF_TO_LOG = {"old": "off", "new": "log"}


def _reported(capsys, tmp_path, body, expect, **report_fields):
    """(exit code, stdout lines, verdict) of a run whose reload of its own
    config reports *report_fields*."""
    with FakeEscalationMcp() as server:
        config = _write_config(tmp_path, server.port, body)
        server.report = reload_report(config_path=str(config), **report_fields)
        return _run(capsys, config, expect)


def test_a_restart_required_key_fails(tmp_path, capsys):
    rc, lines, verdict = _reported(
        capsys, tmp_path, {"merge_known_red": {"mode": "log"}}, f"{KNOWN_RED_MODE}=log",
        restart_required={KNOWN_RED_MODE: OFF_TO_LOG},
    )

    assert rc == 1, lines
    assert verdict["checked"] == {KNOWN_RED_MODE: "restart_required"}
    assert verdict["failures"] == [KNOWN_RED_MODE]
    assert any(
        KNOWN_RED_MODE in line and "restart_required" in line and "next restart" in line
        for line in lines[:-1]
    ), lines


@pytest.mark.parametrize(
    ("report_fields", "disposition"),
    [
        ({"unknown_config_keys": [{"path": "merge_test_schedule", "shadow_hint": None}]},
         "unknown_key"),
        ({"unknown_config_keys": [{"path": SCHEDULE_MODE, "shadow_hint": None}]}, "unknown_key"),
        ({"ignored_config_keys": [{"path": SCHEDULE_MODE, "reason": "allowlist", "note": None}]},
         "ignored_key"),
    ],
    ids=["unknown_section", "unknown_leaf", "ignored_leaf"],
)
def test_an_unknown_or_ignored_key_fails(tmp_path, capsys, report_fields, disposition):
    rc, lines, verdict = _reported(
        capsys, tmp_path, {"merge_test_schedule": {"mode": "log"}}, f"{SCHEDULE_MODE}=log",
        **report_fields,
    )

    assert rc == 1, lines
    assert verdict["checked"] == {SCHEDULE_MODE: disposition}
    assert verdict["failures"] == [SCHEDULE_MODE]


@pytest.mark.parametrize(
    ("field", "disposition", "exit_code"),
    [("applied", "applied", 0), ("restart_required", "restart_required", 1)],
)
def test_a_key_under_a_whole_leaf_takes_that_leafs_disposition(
    tmp_path, capsys, field, disposition, exit_code,
):
    key = "verify_env.PYTEST_XDIST_AUTO_NUM_WORKERS"
    leaf = {"old": {"PYTEST_XDIST_AUTO_NUM_WORKERS": "16"}, "new": {"PYTEST_XDIST_AUTO_NUM_WORKERS": "8"}}
    rc, lines, verdict = _reported(
        capsys, tmp_path, {"verify_env": {"PYTEST_XDIST_AUTO_NUM_WORKERS": "8"}}, f'{key}="8"',
        **{field: {"verify_env": leaf}},
    )

    assert rc == exit_code, lines
    assert verdict["checked"] == {key: disposition}


def test_a_section_expectation_takes_its_leaves_disposition(tmp_path, capsys):
    rc, lines, verdict = _reported(
        capsys, tmp_path, {"merge_known_red": {"mode": "log"}}, 'merge_known_red={"mode":"log"}',
        restart_required={KNOWN_RED_MODE: OFF_TO_LOG},
    )

    assert rc == 1, lines
    assert verdict["checked"] == {"merge_known_red": "restart_required"}


def test_an_unrelated_disposition_does_not_touch_the_key(tmp_path, capsys):
    """Reported paths that merely share a string prefix with the key do not
    overlap it: the match is segment-wise."""
    rc, lines, verdict = _reported(
        capsys, tmp_path, {"merge_test_schedule": {"mode": "log"}}, f"{SCHEDULE_MODE}=log",
        restart_required={"merge_known_red.mode_x": OFF_TO_LOG},
        applied={"merge_test_schedule.modes": OFF_TO_LOG},
    )

    assert rc == 0, lines
    assert verdict["checked"] == {SCHEDULE_MODE: "already_live"}


# ---------------------------------------------------------------------------
# Step 2 refusals: a reload that did not confirm a re-read of this config
# ---------------------------------------------------------------------------

ELSEWHERE = "/elsewhere/dark-factory-orchestrator.yaml"
BOTH_LANDED = {"merge_test_schedule": {"mode": "log"}, "merge_known_red": {"mode": "on"}}
BOTH_EXPECTED = (f"{SCHEDULE_MODE}=log", f"{KNOWN_RED_MODE}=on")


@pytest.mark.parametrize(
    ("endpoint", "failure", "prose"),
    [
        (lambda config: FakeEscalationMcp(
            reload_report(reloaded=False, error=None, config_path=config)),
         "reload_not_committed", "reload did not commit"),
        (lambda config: FakeEscalationMcp(
            reload_report(reloaded=False, error="load_config: boom", config_path=config)),
         "reload_error", "load_config: boom"),
        (lambda config: FakeEscalationMcp(reload_report(config_path=ELSEWHERE)),
         "different_config_file", ELSEWHERE),
        (lambda config: FakeEscalationMcp(reload_report(config_path=config), **TOOL_RAISED),
         "reload_raised", "reload_config ran and failed"),
        (lambda config: ClosedPort(), "no_reload_report", "never reached the tool"),
    ],
    ids=["not_committed", "error", "different_file", "tool_raised", "closed_port"],
)
def test_a_reload_not_confirmed_fails_every_key(tmp_path, capsys, endpoint, failure, prose):
    config = tmp_path / "dark-factory-orchestrator.yaml"
    with endpoint(str(config)) as server:
        _write_config(tmp_path, server.port, BOTH_LANDED)
        rc, lines, verdict = _run(capsys, config, *BOTH_EXPECTED)

    assert rc == 1, lines
    assert verdict["checked"] == {SCHEDULE_MODE: failure, KNOWN_RED_MODE: failure}
    assert verdict["failures"] == [SCHEDULE_MODE, KNOWN_RED_MODE]
    assert len(lines[-1]) <= NOTE_CAP
    assert any(prose in line for line in lines[:-1]), lines


def test_a_reload_that_never_ran_names_the_keys_left_for_the_next_restart(tmp_path, capsys):
    config = tmp_path / "dark-factory-orchestrator.yaml"
    with ClosedPort() as closed:
        _write_config(tmp_path, closed.port, BOTH_LANDED)
        _, lines, _ = _run(capsys, config, *BOTH_EXPECTED)

    refusal = next(line for line in lines if "never reached the tool" in line)
    assert SCHEDULE_MODE in refusal and KNOWN_RED_MODE in refusal, refusal
