"""Every orchestrator's escalation port is held by a systemd socket unit.

`orchestrator-<project>.socket` keeps the escalation MCP port bound while the
service restarts, so Claude Code's HTTP MCP client (which gives up for good
after ~15s of refused connections) survives the restart. Every committed
orchestrator service has one, listening on exactly one loopback port, and
that port is the escalation.port of the yaml the service's --config names.
The watchdog's fleet liveness row probes each installed unit on its socket's
port, so these committed templates are where that port is pinned.
"""

from __future__ import annotations

import pathlib
import re

import pytest
from systemd_unit_invariants import (
    ALL_ORCHESTRATOR_SERVICE_FILES,
    REPO_ROOT,
    config_arg_from_exec_start,
    extract_escalation_port,
    logical_exec_start,
    parse_sections,
)

pytestmark = [pytest.mark.whole_tree_guard]

SCRIPTS = REPO_ROOT / "scripts"
HOOK = "ExecStopPost=-/home/leo/src/dark-factory/scripts/stop-socket-unless-restarting.sh %n"
DARK_FACTORY_CHECKOUT = "/home/leo/src/dark-factory/"
LISTEN_RE = re.compile(r"ListenStream=127\.0\.0\.1:(\d+)")


def _directives(path: pathlib.Path, section: str) -> list[str]:
    lines = parse_sections(path.read_text(encoding="utf-8"))[section]
    return [line.strip() for line in lines if line.strip() and not line.lstrip().startswith("#")]


SERVICES = sorted(
    p.name for p in ALL_ORCHESTRATOR_SERVICE_FILES if p.name != "orchestrator-watchdog.service"
)
SOCKET_TEMPLATES = sorted(SCRIPTS.glob("orchestrator-*.socket.template"))


def _socket_template(unit: str) -> pathlib.Path:
    return SCRIPTS / (unit.removesuffix(".service") + ".socket.template")


def _listen_port(template: pathlib.Path) -> int:
    (directive,) = _directives(template, "Socket")
    match = LISTEN_RE.fullmatch(directive)
    assert match is not None, f"{template.name}: [Socket] is {directive!r}, not one loopback ListenStream"
    return int(match.group(1))


def test_every_orchestrator_service_and_only_those_have_a_socket_unit() -> None:
    sockets = {p.name for p in SOCKET_TEMPLATES}
    assert sockets == {_socket_template(unit).name for unit in SERVICES}


@pytest.mark.parametrize("template", SOCKET_TEMPLATES, ids=[p.name for p in SOCKET_TEMPLATES])
def test_the_socket_listens_on_exactly_one_loopback_port(template: pathlib.Path) -> None:
    directives = _directives(template, "Socket")
    assert len(directives) == 1 and LISTEN_RE.fullmatch(directives[0]), directives


def test_no_two_sockets_share_a_port() -> None:
    ports = {template.name: _listen_port(template) for template in SOCKET_TEMPLATES}
    assert len(set(ports.values())) == len(ports), ports


@pytest.mark.parametrize("unit", SERVICES)
def test_socket_port_matches_configured_escalation_port(unit: str) -> None:
    """The socket's port is escalation.port in the yaml the unit's --config names.

    A --config under the dark-factory checkout is read from this tree, so a
    worktree checks its own yaml rather than main's. Another project's yaml
    exists only on its host, so its absence skips with the path named.
    """
    yaml = pytest.importorskip("yaml")
    command = logical_exec_start((SCRIPTS / unit).read_text(encoding="utf-8"), unit)
    config_arg = config_arg_from_exec_start(command, unit)
    assert config_arg is not None, f"{unit} names no --config, so its port has no source"
    if config_arg.startswith(DARK_FACTORY_CHECKOUT):
        config_path = REPO_ROOT / config_arg.removeprefix(DARK_FACTORY_CHECKOUT)
    else:
        config_path = pathlib.Path(config_arg)
    if not config_path.is_file():
        pytest.skip(f"{unit}'s --config {config_path} does not exist on this host")

    port = extract_escalation_port(yaml.safe_load(config_path.read_text()), config_path)

    assert _listen_port(_socket_template(unit)) == port, (
        f"{_socket_template(unit).name} does not listen on {config_path}'s escalation.port ({port})"
    )


def test_extract_escalation_port_error_paths() -> None:
    """A schema without escalation.port fails naming the config file, never as a bare KeyError."""
    config_path = pathlib.Path("/fake/orchestrator/config.yaml")
    path_pattern = re.escape(str(config_path))

    with pytest.raises(AssertionError, match=path_pattern):
        extract_escalation_port({"other_key": 5}, config_path)
    with pytest.raises(AssertionError, match=path_pattern):
        extract_escalation_port({"escalation": {"queue_dir": "data/escalations"}}, config_path)
    with pytest.raises(AssertionError, match=path_pattern):
        extract_escalation_port(None, config_path)


@pytest.mark.parametrize("unit", SERVICES)
def test_the_service_is_wired_to_its_socket(unit: str) -> None:
    service = SCRIPTS / unit
    socket_name = unit.removesuffix(".service") + ".socket"
    unit_section = _directives(service, "Unit")
    after = [d.split("=", 1)[1].split() for d in unit_section if d.startswith("After=")]
    assert any(socket_name in names for names in after)
    assert f"Wants={socket_name}" in unit_section
    assert [d for d in _directives(service, "Service") if d.startswith("ExecStopPost=")] == [HOOK]
    assert f"Also={socket_name}" in _directives(service, "Install")
