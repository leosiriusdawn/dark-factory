"""Tests for scripts/reload_orchestrator_config.py, driven in-process through
its `main(argv)` against a real loopback stateful escalation MCP fake whose
ephemeral port the test's own config names as `escalation.port`."""
from __future__ import annotations

import shlex
import socket
from pathlib import Path
from types import SimpleNamespace

import pytest
import reload_orchestrator_config
import yaml
from config_reload_script_fakes import (
    TOOL_RAISED,
    ClosedPort,
    FakeEscalationMcp,
    last_verdict,
    reload_report,
)
from orchestrator.config import EscalationConfig
from orchestrator.predicate_output import PREDICATE_NOTE_MAX_PAYLOAD_CHARS
from reload_orchestrator_config import DEFAULT_CONFIG, NOTE_CAP, main

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

ROOT_CONFIG = Path(__file__).resolve().parents[2] / "dark-factory-orchestrator.yaml"
SCHEDULE_MODE = "merge_test_schedule.mode"
OFF_TO_LOG = {"old": "off", "new": "log"}


def _live_orchestrator_ports():
    """Ports a live orchestrator on this host may listen on: the repository's
    own escalation.port, and the code default an absent one would fall to."""
    root = yaml.safe_load(ROOT_CONFIG.read_text())
    return {(root.get("escalation") or {}).get("port"), EscalationConfig.model_fields["port"].default}


@pytest.fixture(autouse=True)
def _never_the_live_orchestrator(monkeypatch):
    """Fail any test that reaches for a live orchestrator before a byte is
    sent, whatever step order a future change gives the script."""
    live = _live_orchestrator_ports()
    connect = socket.socket.connect

    def refuse_live(sock, address):
        if isinstance(address, tuple) and address[1] in live:
            raise AssertionError(f"a test reached for a live orchestrator at {address}")
        return connect(sock, address)

    monkeypatch.setattr(socket.socket, "connect", refuse_live)


def test_the_note_cap_is_the_predicate_note_cap():
    assert NOTE_CAP == PREDICATE_NOTE_MAX_PAYLOAD_CHARS


def _write_config(tmp_path, port, body):
    """An orchestrator config at tmp_path naming *port* as its escalation port."""
    config = tmp_path / "dark-factory-orchestrator.yaml"
    config.write_text(yaml.safe_dump({"escalation": {"port": port}, **body}))
    return config


def _run_args(capsys, config, *args):
    """(exit code, stdout lines, last-line verdict) of one in-process run
    given *args* after `--config`."""
    rc = main(["--config", str(config), *args])
    out = capsys.readouterr().out
    return rc, out.splitlines(), last_verdict(SimpleNamespace(returncode=rc, stdout=out))


def _run(capsys, config, *expects):
    """(exit code, stdout lines, last-line verdict) of one in-process run."""
    return _run_args(capsys, config, *(arg for expect in expects for arg in ("--expect", expect)))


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
    ("on_disk", "expected", "disposition"),
    [
        (6, "6", "already_live"),
        (6.0, "6", "already_live"),
        # A bare `on` is the string, never YAML 1.1's True.
        ("on", "on", "already_live"),
        (True, "1", "not_landed"),
        (False, "0", "not_landed"),
        (1, "true", "not_landed"),
        ("6", "6", "not_landed"),
        ({"cap": True}, '{"cap":1}', "not_landed"),
    ],
    ids=["int", "int_matches_float", "bare_on_is_a_string", "one_is_not_true",
         "zero_is_not_false", "true_is_not_one", "int_is_not_a_string", "nested_one_is_not_true"],
)
def test_an_expected_value_is_typed(tmp_path, capsys, on_disk, expected, disposition):
    key = "merge_deep.chain_cap"
    with FakeEscalationMcp() as server:
        config = _write_config(tmp_path, server.port, {"merge_deep": {"chain_cap": on_disk}})
        server.report = reload_report(config_path=str(config))
        _, lines, verdict = _run(capsys, config, f"{key}={expected}")

    assert verdict["checked"] == {key: disposition}, lines


@pytest.mark.parametrize(
    "expect",
    ["merge_test_schedule.mode", "=log", "a..b=1", ".a=1", "a.=1",
     "a[name=x.b=1", "a[=x].b=1", "a[name].b=1", "a[name=].b=1", "[name=x].b=1",
     "a[x=1][y=2].b=1", "a]b=1"],
)
def test_a_malformed_expect_is_a_usage_error(tmp_path, capsys, expect):
    with FakeEscalationMcp() as server:
        config = _schedule_config(tmp_path, server.port)
        with pytest.raises(SystemExit) as exited:
            main(["--config", str(config), "--expect", expect])

    assert exited.value.code == 2
    assert expect in capsys.readouterr().err
    assert server.received == []


@pytest.mark.parametrize("second", ["log", '"off"'], ids=["same_value", "another_value"])
def test_a_key_expected_twice_is_a_usage_error(tmp_path, capsys, second):
    with FakeEscalationMcp() as server:
        config = _schedule_config(tmp_path, server.port)
        with pytest.raises(SystemExit) as exited:
            main(["--config", str(config), "--expect", f"{SCHEDULE_MODE}=log",
                  "--expect", f"{SCHEDULE_MODE}={second}"])

    assert exited.value.code == 2
    assert SCHEDULE_MODE in capsys.readouterr().err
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
    assert lines[0].startswith(f"SKIP  {SCHEDULE_MODE}  landed"), lines
    assert lines[1].startswith("FAIL  merge_known_red.mode  not_landed"), lines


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


def test_the_default_config_is_the_repository_roots():
    assert DEFAULT_CONFIG == ROOT_CONFIG


def test_without_config_the_run_reloads_the_default_config(tmp_path, capsys, monkeypatch):
    with FakeEscalationMcp() as server:
        config = _schedule_config(tmp_path, server.port)
        server.report = reload_report(config_path=str(config))
        monkeypatch.setattr(reload_orchestrator_config, "DEFAULT_CONFIG", config)
        rc = main(["--expect", f"{SCHEDULE_MODE}=log"])

    assert rc == 0, capsys.readouterr().out
    assert server.called_tools() == ["reload_config"]


def test_the_last_line_stays_within_the_note_cap(tmp_path, capsys):
    keys = [f"x_section_{i:02d}.{'k' * 45}_{i:02d}" for i in range(12)]
    rc, lines, verdict, _ = _refused(capsys, tmp_path, {}, *(f"{k}=1" for k in keys))

    assert rc == 1, lines
    assert len(lines[-1]) <= NOTE_CAP, lines[-1]
    assert verdict["verdict"] == "fail"
    assert verdict["omitted"] > 0
    assert set(verdict["checked"]) | set(verdict["failures"]) <= set(keys)


def test_the_note_cap_drops_passing_keys_before_failing_ones(tmp_path, capsys):
    passing = [f"section_{i:02d}.{'p' * 24}" for i in range(6)]
    failing = [f"section_{i:02d}.{'f' * 24}" for i in range(6, 9)]
    keys = passing + failing
    body = {}
    for key in keys:
        section, leaf = key.split(".")
        body[section] = {leaf: "log"}
    with FakeEscalationMcp() as server:
        config = _write_config(tmp_path, server.port, body)
        server.report = reload_report(
            config_path=str(config), restart_required={key: OFF_TO_LOG for key in failing})
        rc, lines, verdict = _run(capsys, config, *(f"{key}=log" for key in keys))

    assert rc == 1, lines
    assert len(lines[-1]) <= NOTE_CAP, lines[-1]
    assert verdict["failures"] == failing
    assert {k: v for k, v in verdict["checked"].items() if k in failing} == dict.fromkeys(
        failing, "restart_required")
    assert verdict["omitted"] > 0
    assert len(verdict["checked"]) + verdict["omitted"] == len(keys)


# ---------------------------------------------------------------------------
# Step 3: each key's disposition in a committed reload of this config
# ---------------------------------------------------------------------------

KNOWN_RED_MODE = "merge_known_red.mode"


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


SHADOWED = "git.merge_test_schedule.mode"


@pytest.mark.parametrize(
    ("report_fields", "disposition", "prose"),
    [
        ({"unknown_config_keys": [{"path": "merge_test_schedule", "shadow_hint": None}]},
         "unknown_key", "deploy the code first"),
        ({"unknown_config_keys": [{"path": SCHEDULE_MODE, "shadow_hint": None}]},
         "unknown_key", "deploy the code first"),
        ({"unknown_config_keys": [{"path": SCHEDULE_MODE, "shadow_hint": SHADOWED}]},
         "unknown_key", f"(did you mean {SHADOWED}?)"),
        ({"ignored_config_keys": [{"path": SCHEDULE_MODE, "reason": "allowlist", "note": None}]},
         "ignored_key", "allowlist"),
    ],
    ids=["unknown_section", "unknown_leaf", "misplaced_leaf", "ignored_leaf"],
)
def test_an_unknown_or_ignored_key_fails(tmp_path, capsys, report_fields, disposition, prose):
    rc, lines, verdict = _reported(
        capsys, tmp_path, {"merge_test_schedule": {"mode": "log"}}, f"{SCHEDULE_MODE}=log",
        **report_fields,
    )

    assert rc == 1, lines
    assert verdict["checked"] == {SCHEDULE_MODE: disposition}
    assert verdict["failures"] == [SCHEDULE_MODE]
    explained = next(line for line in lines if line.startswith(f"FAIL  {SCHEDULE_MODE}"))
    assert prose in explained, explained


def test_a_misplaced_key_is_not_sent_to_deploy_code(tmp_path, capsys):
    _, lines, _ = _reported(
        capsys, tmp_path, {"merge_test_schedule": {"mode": "log"}}, f"{SCHEDULE_MODE}=log",
        unknown_config_keys=[{"path": SCHEDULE_MODE, "shadow_hint": SHADOWED}],
    )

    assert not any("deploy the code first" in line for line in lines), lines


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


KNOWN_RED_OTHER = "merge_known_red.other"


@pytest.mark.parametrize(
    ("report_fields", "disposition"),
    [
        ({"restart_required": {KNOWN_RED_OTHER: OFF_TO_LOG}}, "restart_required"),
        ({"unknown_config_keys": [{"path": KNOWN_RED_OTHER, "shadow_hint": None}]}, "unknown_key"),
        ({"ignored_config_keys": [{"path": KNOWN_RED_OTHER, "reason": "allowlist", "note": None}]},
         "ignored_key"),
    ],
    ids=["restart_required", "unknown", "ignored"],
)
def test_a_failing_disposition_is_never_masked_by_an_applied_one(
    tmp_path, capsys, report_fields, disposition,
):
    rc, lines, verdict = _reported(
        capsys, tmp_path, {"merge_known_red": {"mode": "log"}}, 'merge_known_red={"mode":"log"}',
        applied={KNOWN_RED_MODE: OFF_TO_LOG}, **report_fields,
    )

    assert rc == 1, lines
    assert verdict["checked"] == {"merge_known_red": disposition}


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


# ---------------------------------------------------------------------------
# Key-match selectors: one entry of a list, such as one offline-lane command
# ---------------------------------------------------------------------------

LANE_COMMANDS = "git.offline_lane_commands"
AUDIT_COMMAND = (
    'DF_VERIFY_CACHE=off PROJECT_ROOT="$PWD" uv run --project orchestrator orchestrator '
    "verify-cache audit-run --observe-every-hours 24 --config dark-factory-orchestrator.yaml"
)
AUDIT_KEY = f"{LANE_COMMANDS}[name=verify-cache-audit].command"
AUDIT_EXPECTED = f"{AUDIT_KEY}={AUDIT_COMMAND}"
LANES_CHANGED = {LANE_COMMANDS: {"old": [], "new": []}}


def _lane(name, command="true"):
    return {"name": name, "command": command}


def _lanes(*entries):
    return {"git": {"offline_lane_commands": list(entries)}}


AUDIT_AMONG_OTHERS = _lanes(
    _lane("verify-cache-report"), _lane("verify-cache-audit", AUDIT_COMMAND), _lane("other"))


@pytest.mark.parametrize(
    ("report_fields", "disposition"),
    [({"applied": LANES_CHANGED}, "applied"), ({}, "already_live")],
    ids=["applied", "already_live"],
)
def test_a_selected_entry_that_landed_passes(tmp_path, capsys, report_fields, disposition):
    rc, lines, verdict = _reported(
        capsys, tmp_path, AUDIT_AMONG_OTHERS, AUDIT_EXPECTED, **report_fields)

    assert rc == 0, lines
    assert verdict == {"verdict": "pass", "checked": {AUDIT_KEY: disposition}, "failures": []}


def test_a_selected_entry_that_differs_has_not_landed(tmp_path, capsys):
    stale = AUDIT_COMMAND.replace(" --observe-every-hours 24", "")
    rc, lines, verdict, _ = _refused(
        capsys, tmp_path, _lanes(_lane("verify-cache-audit", stale)), AUDIT_EXPECTED)

    assert rc == 1, lines
    assert verdict["checked"] == {AUDIT_KEY: "not_landed"}
    assert verdict["failures"] == [AUDIT_KEY]


@pytest.mark.parametrize(
    "body",
    [
        _lanes(_lane("verify-cache-report"), _lane("other")),
        {"git": {"offline_lane_commands": {"verify-cache-audit": _lane("verify-cache-audit", AUDIT_COMMAND)}}},
        {"git": {"offline_lane_commands": "verify-cache-audit"}},
        _lanes("verify-cache-audit"),
        _lanes({"command": AUDIT_COMMAND}),
    ],
    ids=["no_entry_of_that_name", "a_mapping_not_a_list", "a_scalar_not_a_list",
         "an_element_not_a_mapping", "an_element_without_the_field"],
)
def test_no_entry_to_select_has_not_landed(tmp_path, capsys, body):
    rc, lines, verdict, _ = _refused(capsys, tmp_path, body, AUDIT_EXPECTED)

    assert rc == 1, lines
    assert verdict["checked"] == {AUDIT_KEY: "not_landed"}
    assert any("absent" in line for line in lines[:-1]), lines


def test_two_entries_matching_a_selector_are_refused(tmp_path, capsys):
    body = _lanes(_lane("verify-cache-audit", AUDIT_COMMAND), _lane("verify-cache-audit", AUDIT_COMMAND))
    rc, lines, verdict, _ = _refused(capsys, tmp_path, body, AUDIT_EXPECTED)

    assert rc == 1, lines
    assert verdict["checked"] == {AUDIT_KEY: "ambiguous_entry"}
    assert verdict["failures"] == [AUDIT_KEY]
    explained = next(line for line in lines if line.startswith(f"FAIL  {AUDIT_KEY}"))
    assert LANE_COMMANDS in explained and "name=verify-cache-audit" in explained, explained
    assert " 2 " in explained, explained


def test_an_ambiguous_nested_list_is_named_with_the_selector_that_reached_it(tmp_path, capsys):
    key = "a.b[n=x].l[m=1].v"
    body = {"a": {"b": [
        {"n": "y", "l": [{"m": "1", "v": 1}]},
        {"n": "x", "l": [{"m": "1", "v": 1}, {"m": "1", "v": 1}]},
    ]}}
    rc, lines, verdict, _ = _refused(capsys, tmp_path, body, f"{key}=1")

    assert rc == 1, lines
    assert verdict["checked"] == {key: "ambiguous_entry"}
    explained = next(line for line in lines if line.startswith(f"FAIL  {key}"))
    assert "a.b[n=x].l holds 2 entries with m=1" in explained, explained


def test_a_selector_value_is_a_literal_string(tmp_path, capsys):
    key = f"{LANE_COMMANDS}[name=20].command"
    rc, lines, verdict, _ = _refused(capsys, tmp_path, _lanes({"name": 20, "command": "x"}), f"{key}=x")

    assert rc == 1, lines
    assert verdict["checked"] == {key: "not_landed"}


def test_a_selector_value_may_hold_a_dot(tmp_path, capsys):
    key = f"{LANE_COMMANDS}[name=a.b].command"
    rc, lines, verdict = _reported(
        capsys, tmp_path, _lanes(_lane("a"), _lane("a.b", "x")), f"{key}=x")

    assert rc == 0, lines
    assert verdict["checked"] == {key: "already_live"}


@pytest.mark.parametrize(
    ("report_fields", "disposition", "exit_code"),
    [
        ({"restart_required": LANES_CHANGED}, "restart_required", 1),
        ({"unknown_config_keys": [{"path": LANE_COMMANDS, "shadow_hint": None}]}, "unknown_key", 1),
        ({"applied": {f"{LANE_COMMANDS}_x": OFF_TO_LOG}}, "already_live", 0),
    ],
    ids=["restart_required", "unknown", "string_prefix_only"],
)
def test_a_selected_entry_takes_its_lists_disposition(
    tmp_path, capsys, report_fields, disposition, exit_code,
):
    rc, lines, verdict = _reported(
        capsys, tmp_path, AUDIT_AMONG_OTHERS, AUDIT_EXPECTED, **report_fields)

    assert rc == exit_code, lines
    assert verdict["checked"] == {AUDIT_KEY: disposition}


def test_one_selector_path_expected_twice_is_a_usage_error(tmp_path, capsys):
    with FakeEscalationMcp() as server:
        config = _write_config(tmp_path, server.port, AUDIT_AMONG_OTHERS)
        with pytest.raises(SystemExit) as exited:
            main(["--config", str(config), "--expect", AUDIT_EXPECTED, "--expect", f"{AUDIT_KEY}=x"])

    assert exited.value.code == 2
    assert AUDIT_KEY in capsys.readouterr().err
    assert server.received == []


def test_two_selectors_on_one_list_are_two_keys(tmp_path, capsys):
    a_key, b_key = (f"{LANE_COMMANDS}[name={name}].command" for name in ("a", "b"))
    with FakeEscalationMcp() as server:
        config = _write_config(tmp_path, server.port, _lanes(_lane("a", "x"), _lane("b", "y")))
        server.report = reload_report(config_path=str(config), applied=LANES_CHANGED)
        rc, lines, verdict = _run(capsys, config, f"{a_key}=x", f"{b_key}=y")

    assert rc == 0, lines
    assert verdict["checked"] == {a_key: "applied", b_key: "applied"}


OBSERVE_COMMAND = (
    'DF_VERIFY_CACHE=off PROJECT_ROOT="$PWD" uv run --project orchestrator orchestrator '
    "verify-cache observe-run --every-hours 24 --config dark-factory-orchestrator.yaml"
)
OBSERVE_KEY = f"{LANE_COMMANDS}[name=verify-cache-observe].command"
OBSERVE_EXPECTED = f"{OBSERVE_KEY}={OBSERVE_COMMAND}"


# The deterministic tasks' subcheck text, verbatim: each runs through the gate
# runner, which shlex-splits it with no shell.
RHO_O_SUBCHECK = """.venv/bin/python scripts/reload_orchestrator_config.py --expect 'git.offline_lane_commands[name=verify-cache-observe].command=DF_VERIFY_CACHE=off PROJECT_ROOT="$PWD" uv run --project orchestrator orchestrator verify-cache observe-run --every-hours 24 --config dark-factory-orchestrator.yaml'"""
RHO_R_SUBCHECK = """.venv/bin/python scripts/reload_orchestrator_config.py --expect 'git.offline_lane_commands[name=verify-cache-report].name=verify-cache-report'"""
RHO_C_SUBCHECK = """.venv/bin/python scripts/reload_orchestrator_config.py --expect 'git.offline_lane_commands[name=verify-cache-env-census].name=verify-cache-env-census'"""


def _script_args(subcheck):
    """The subcheck's argv after the interpreter and the script."""
    return shlex.split(subcheck)[2:]


def test_the_observation_subcheck_passes_its_value_as_one_literal_argument():
    args = _script_args(RHO_O_SUBCHECK)

    assert args[0] == "--expect"
    assert len(args) == 2
    assert '"$PWD"' in args[1]
    assert args[1] == OBSERVE_EXPECTED


def test_the_observation_subcheck_expects_the_committed_entry_s_command():
    lanes = yaml.safe_load(ROOT_CONFIG.read_text())["git"]["offline_lane_commands"]
    [command] = [lane["command"] for lane in lanes if lane["name"] == "verify-cache-observe"]

    assert command == OBSERVE_COMMAND


@pytest.mark.parametrize(
    ("subcheck", "key"),
    [
        (RHO_O_SUBCHECK, OBSERVE_KEY),
        (RHO_R_SUBCHECK, f"{LANE_COMMANDS}[name=verify-cache-report].name"),
        (RHO_C_SUBCHECK, f"{LANE_COMMANDS}[name=verify-cache-env-census].name"),
    ],
    ids=["rho_O_13329", "rho_R_13337", "rho_C_13321"],
)
def test_a_deterministic_tasks_subcheck_passes_once_its_entry_landed(tmp_path, capsys, subcheck, key):
    body = _lanes(
        _lane("verify-cache-observe", OBSERVE_COMMAND), _lane("verify-cache-report"),
        _lane("verify-cache-env-census"))
    with FakeEscalationMcp() as server:
        config = _write_config(tmp_path, server.port, body)
        server.report = reload_report(config_path=str(config), applied=LANES_CHANGED)
        rc, lines, verdict = _run_args(capsys, config, *_script_args(subcheck))

    assert rc == 0, lines
    assert verdict["checked"] == {key: "applied"}


# ---------------------------------------------------------------------------
# --expect-absent: a key, or a list entry, that must be gone
# ---------------------------------------------------------------------------

CENSUS_ENTRY = f"{LANE_COMMANDS}[name=verify-cache-env-census]"
WITH_CENSUS = _lanes(_lane("verify-cache-audit", AUDIT_COMMAND), _lane("verify-cache-env-census"))
WITHOUT_CENSUS = _lanes(_lane("verify-cache-audit", AUDIT_COMMAND), _lane("verify-cache-report"))


def _args_run(capsys, tmp_path, body, *args, **report_fields):
    """(exit code, stdout lines, verdict, server) of a run given raw *args*
    whose reload of its own config, if reached, reports *report_fields*."""
    with FakeEscalationMcp() as server:
        config = _write_config(tmp_path, server.port, body)
        server.report = reload_report(config_path=str(config), **report_fields)
        rc, lines, verdict = _run_args(capsys, config, *args)
    return rc, lines, verdict, server


def test_an_entry_still_on_disk_has_not_landed_its_removal(tmp_path, capsys):
    rc, lines, verdict, server = _args_run(
        capsys, tmp_path, WITH_CENSUS, "--expect-absent", CENSUS_ENTRY)

    assert rc == 1, lines
    assert verdict["checked"] == {CENSUS_ENTRY: "not_landed"}
    assert server.received == []
    explained = next(line for line in lines if line.startswith(f"FAIL  {CENSUS_ENTRY}"))
    assert "verify-cache-env-census" in explained.split(" is ", 1)[1], explained
    assert "expected absent" in explained, explained


@pytest.mark.parametrize(
    ("report_fields", "disposition", "exit_code"),
    [
        ({"applied": LANES_CHANGED}, "applied", 0),
        ({}, "already_live", 0),
        ({"restart_required": LANES_CHANGED}, "restart_required", 1),
    ],
    ids=["applied", "already_live", "restart_required"],
)
def test_an_absent_entry_takes_its_lists_disposition(
    tmp_path, capsys, report_fields, disposition, exit_code,
):
    rc, lines, verdict, _ = _args_run(
        capsys, tmp_path, WITHOUT_CENSUS, "--expect-absent", CENSUS_ENTRY, **report_fields)

    assert rc == exit_code, lines
    assert verdict["checked"] == {CENSUS_ENTRY: disposition}


@pytest.mark.parametrize(
    ("section", "disposition", "exit_code"),
    [({"other": "on"}, "already_live", 0), ({"mode": "on", "other": "on"}, "not_landed", 1)],
    ids=["absent", "present"],
)
def test_a_plain_key_may_be_expected_absent(tmp_path, capsys, section, disposition, exit_code):
    rc, lines, verdict, _ = _args_run(
        capsys, tmp_path, {"merge_known_red": section}, "--expect-absent", KNOWN_RED_MODE)

    assert rc == exit_code, lines
    assert verdict["checked"] == {KNOWN_RED_MODE: disposition}


def test_an_absent_expectation_matching_two_entries_is_refused(tmp_path, capsys):
    body = _lanes(_lane("verify-cache-env-census"), _lane("verify-cache-env-census"))
    rc, lines, verdict, server = _args_run(capsys, tmp_path, body, "--expect-absent", CENSUS_ENTRY)

    assert rc == 1, lines
    assert verdict["checked"] == {CENSUS_ENTRY: "ambiguous_entry"}
    assert server.received == []


def test_expect_and_expect_absent_report_in_command_line_order(tmp_path, capsys):
    body = {**WITHOUT_CENSUS, "merge_test_schedule": {"mode": "log"}, "merge_known_red": {"mode": "on"}}
    rc, lines, verdict, _ = _args_run(
        capsys, tmp_path, body,
        "--expect", f"{KNOWN_RED_MODE}=on", "--expect-absent", CENSUS_ENTRY,
        "--expect", f"{SCHEDULE_MODE}=log",
    )

    assert rc == 0, lines
    assert list(verdict["checked"]) == [KNOWN_RED_MODE, CENSUS_ENTRY, SCHEDULE_MODE]


@pytest.mark.parametrize(
    ("args", "named"),
    [
        (("--expect-absent", "a.b=1"), "'a.b=1'"),
        (("--expect-absent", "a..b"), "'a..b'"),
        (("--expect", "a.b=1", "--expect-absent", "a.b"), "a.b more than once"),
    ],
    ids=["a_value_given", "an_empty_segment", "expected_and_absent"],
)
def test_a_malformed_or_contradictory_expect_absent_is_a_usage_error(tmp_path, capsys, args, named):
    with FakeEscalationMcp() as server:
        config = _schedule_config(tmp_path, server.port)
        with pytest.raises(SystemExit) as exited:
            main(["--config", str(config), *args])

    assert exited.value.code == 2
    assert named in capsys.readouterr().err
    assert server.received == []


def test_a_reload_that_never_ran_names_an_absent_key_as_absent(tmp_path, capsys):
    config = tmp_path / "dark-factory-orchestrator.yaml"
    with ClosedPort() as closed:
        _write_config(tmp_path, closed.port, WITHOUT_CENSUS)
        _, lines, _ = _run_args(capsys, config, "--expect-absent", CENSUS_ENTRY)

    refusal = next(line for line in lines if "never reached the tool" in line)
    assert CENSUS_ENTRY in refusal and "absent" in refusal, refusal
    assert "<object object" not in "\n".join(lines), lines


RHO_X_SUBCHECK = """.venv/bin/python scripts/reload_orchestrator_config.py --expect-absent 'git.offline_lane_commands[name=verify-cache-env-census]'"""


@pytest.mark.parametrize(
    ("body", "disposition", "exit_code"),
    [(WITHOUT_CENSUS, "applied", 0), (WITH_CENSUS, "not_landed", 1)],
    ids=["census_removed", "census_still_there"],
)
def test_the_census_removal_subcheck_passes_once_the_entry_is_gone(
    tmp_path, capsys, body, disposition, exit_code,
):
    rc, lines, verdict, _ = _args_run(
        capsys, tmp_path, body, *_script_args(RHO_X_SUBCHECK), applied=LANES_CHANGED)

    assert rc == exit_code, lines
    assert verdict["checked"] == {CENSUS_ENTRY: disposition}
