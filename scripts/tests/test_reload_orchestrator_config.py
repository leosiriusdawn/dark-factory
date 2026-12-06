"""Tests for scripts/reload_orchestrator_config.py, driven in-process through
its `main(argv)` against a real loopback stateful escalation MCP fake whose
ephemeral port the test's own config names as `escalation.port`."""
from __future__ import annotations

from types import SimpleNamespace

import pytest
import yaml
from config_reload_script_fakes import FakeEscalationMcp, last_verdict, reload_report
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
