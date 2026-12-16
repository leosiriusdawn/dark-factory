"""Tests for scripts/lib/known_project_roots.sh::import_known_project_roots.

The lib is SOURCED, never executed, so every row drives it the way a caller
does: a throwaway probe script sources it under `set -euo pipefail`, calls
import_known_project_roots, then prints DASHBOARD_KNOWN_PROJECT_ROOTS (or
`<unset>`). The probe's own rc is 0 in every row: the function never trips
its caller's `set -e`.

The fake `systemctl` is scripts/tests/conftest.py::fake_recorder. Its
Environment lines mirror the measured shape pinned in
tests/scripts/test_find_escalation_port.py: one `Environment=` prefix, the
roots assignment in the middle, and a double-quoted token holding spaces
after it.
"""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO_ROOT = Path(__file__).resolve().parents[2]
LIB = REPO_ROOT / "scripts" / "lib" / "known_project_roots.sh"

VAR = "DASHBOARD_KNOWN_PROJECT_ROOTS"
UNIT = "fused-memory.service"
UNSET = "<unset>"

# Resolved in the PARENT, so the probe runs under the same bash whatever PATH
# the child is handed.
BASH = shutil.which("bash") or "/bin/bash"

PROBE_NAME = "probe-caller.sh"
_PROBE_SRC = (
    "set -euo pipefail\n"
    'source "$KNOWN_ROOTS_LIB"\n'
    "import_known_project_roots\n"
    f"printf '%s' \"${{{VAR}-{UNSET}}}\"\n"
)

_UNIT_ROOTS = "/srv/a,/srv/b"


def _environment_line(roots_token: str | None) -> str:
    """One `systemctl show -p Environment` line, with *roots_token* mid-line.

    *roots_token* is the whole token as systemd prints it, quotes included;
    None leaves the variable out of the unit.
    """
    tokens = [
        "Environment=CONFIG_PATH=/opt/fake/fused-memory/config/config.yaml",
        "PROJECT_ROOT=/opt/fake/dark-factory",
        "MEM0_TELEMETRY=false",
    ]
    if roots_token is not None:
        tokens.append(roots_token)
    tokens.append('"FUSED_MEMORY_PREDONE_HOOK_X=/opt/x --task {id}"')
    return " ".join(tokens) + "\n"


def _run_probe(
    tmp_path: Path,
    fake_recorder,
    *,
    stdout: str,
    show_exit_code: int = 0,
    inherited: str | None = None,
):
    """Run the probe against a fake systemctl answering `show` with *stdout*.

    Returns the completed probe and the recorder. *inherited* seeds the
    variable in the probe's environment; None scrubs it.
    """
    recorder = fake_recorder(
        "systemctl",
        bin_dir=tmp_path / "systemctl-bin",
        exit_code=1,
        replies={"show": {"stdout": stdout, "exit_code": show_exit_code}},
    )
    probe = tmp_path / PROBE_NAME
    probe.write_text(_PROBE_SRC)

    env = dict(os.environ)
    env["KNOWN_ROOTS_LIB"] = str(LIB)
    env["PATH"] = f"{recorder.bin_dir}{os.pathsep}{env.get('PATH', '')}"
    if inherited is None:
        env.pop(VAR, None)
    else:
        env[VAR] = inherited

    result = subprocess.run(
        [BASH, str(probe)],
        env=env, capture_output=True, text=True, timeout=30, cwd=tmp_path,
    )
    return result, recorder


def _diag(result: subprocess.CompletedProcess[str]) -> str:
    return f"rc={result.returncode} stdout={result.stdout!r} stderr={result.stderr!r}"


def _assert_warns_naming_var_and_unit(result: subprocess.CompletedProcess[str]) -> None:
    assert "WARNING" in result.stderr, _diag(result)
    assert VAR in result.stderr, _diag(result)
    assert UNIT in result.stderr, _diag(result)


def test_imports_the_units_roots_from_one_show_call(tmp_path, fake_recorder):
    result, recorder = _run_probe(
        tmp_path, fake_recorder,
        stdout=_environment_line(f"{VAR}={_UNIT_ROOTS}"),
    )

    assert result.returncode == 0, _diag(result)
    assert recorder.calls() == [["--user", "show", UNIT, "-p", "Environment"]]
    assert result.stdout == _UNIT_ROOTS, _diag(result)
    assert "WARNING" not in result.stderr, _diag(result)


def test_reads_a_quoted_assignment_whole(tmp_path, fake_recorder):
    """systemd double-quotes an assignment whose value holds whitespace; the
    value must not be truncated at the space."""
    quoted_roots = "/srv/with space,/srv/b"

    result, _recorder = _run_probe(
        tmp_path, fake_recorder,
        stdout=_environment_line(f'"{VAR}={quoted_roots}"'),
    )

    assert result.returncode == 0, _diag(result)
    assert result.stdout == quoted_roots, _diag(result)
    assert "WARNING" not in result.stderr, _diag(result)


def test_units_value_replaces_a_differing_inherited_value(tmp_path, fake_recorder):
    result, _recorder = _run_probe(
        tmp_path, fake_recorder,
        stdout=_environment_line(f"{VAR}={_UNIT_ROOTS}"),
        inherited="/srv/stale",
    )

    assert result.returncode == 0, _diag(result)
    assert result.stdout == _UNIT_ROOTS, _diag(result)
    _assert_warns_naming_var_and_unit(result)


def test_an_inherited_value_equal_to_the_units_is_kept_quietly(tmp_path, fake_recorder):
    result, _recorder = _run_probe(
        tmp_path, fake_recorder,
        stdout=_environment_line(f"{VAR}={_UNIT_ROOTS}"),
        inherited=_UNIT_ROOTS,
    )

    assert result.returncode == 0, _diag(result)
    assert result.stdout == _UNIT_ROOTS, _diag(result)
    assert "WARNING" not in result.stderr, _diag(result)


def test_a_unit_without_the_variable_leaves_it_unset_and_warns(tmp_path, fake_recorder):
    result, _recorder = _run_probe(tmp_path, fake_recorder, stdout="Environment=\n")

    assert result.returncode == 0, _diag(result)
    assert result.stdout == UNSET, _diag(result)
    _assert_warns_naming_var_and_unit(result)


def test_a_unit_without_the_variable_keeps_the_inherited_value_and_warns(
    tmp_path, fake_recorder,
):
    result, _recorder = _run_probe(
        tmp_path, fake_recorder, stdout="Environment=\n", inherited="/srv/inherited",
    )

    assert result.returncode == 0, _diag(result)
    assert result.stdout == "/srv/inherited", _diag(result)
    _assert_warns_naming_var_and_unit(result)


@pytest.mark.parametrize("inherited", [None, "/srv/inherited"])
def test_a_failing_systemctl_keeps_the_inherited_value_and_warns(
    tmp_path, fake_recorder, inherited,
):
    result, _recorder = _run_probe(
        tmp_path, fake_recorder,
        stdout=_environment_line(f"{VAR}={_UNIT_ROOTS}"),
        show_exit_code=1,
        inherited=inherited,
    )

    assert result.returncode == 0, _diag(result)
    assert result.stdout == (UNSET if inherited is None else inherited), _diag(result)
    _assert_warns_naming_var_and_unit(result)


@pytest.mark.parametrize("inherited", [None, "/srv/inherited"])
def test_a_quoted_value_with_a_backslash_escape_is_refused(
    tmp_path, fake_recorder, inherited,
):
    """A systemd escape sequence is never decoded, so the value is refused
    rather than exported mis-decoded."""
    result, _recorder = _run_probe(
        tmp_path, fake_recorder,
        stdout=_environment_line(f'"{VAR}=/srv/with\\"quote,/srv/b"'),
        inherited=inherited,
    )

    assert result.returncode == 0, _diag(result)
    assert result.stdout == (UNSET if inherited is None else inherited), _diag(result)
    _assert_warns_naming_var_and_unit(result)
