"""Behavioral contract: CLAUDE.md's model-shape and data-shape recipes work.

Task 14067. Confusion-codebook entry ``entry-cand-20261110-4``: ad-hoc probes
guessed the shape of a structured value and died on it, with an
``AttributeError`` for a ``DeliveredCheck`` field that does not exist, a
``KeyError`` for a key that a ``LIKE`` matched deeper in the JSON, and
``json.loads`` on a value that was already a dict.

Prose only reaches agents who read it, so this guard EXECUTES the command each
marked bullet hands out, as ``test_tasks_db_schema_convention.py`` does for its
recipes. It asserts nothing about the surrounding wording. The model recipe
runs warm only, because it needs a workspace interpreter by design. The data
recipe runs warm and cold (see ``recipe_interpreters``), because it promises
the standard library is enough.

PLACEMENT IS LOAD-BEARING. ``tests/scripts/`` carries its own module config, so
this guard runs under FULL_SUITE and merge-role ``merge_verify_breadth: full``.
"""
from __future__ import annotations

import importlib
import json
import os
import pathlib
import shlex
import subprocess
import sys

import pytest
import recipe_interpreters
import verify_command_invariants as vci

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO_ROOT = pathlib.Path(__file__).parents[2]

CLAUDE_MD_PATH = REPO_ROOT / "CLAUDE.md"

MODEL_MARKER = "model-shape-lookup"
MODEL_LABEL = "Model shape"

DATA_MARKER = "data-shape-lookup"
DATA_LABEL = "Data shape"

_TOOL_RELATIVE_PATH = "scripts/describe_shape.py"
_DATA_OPERAND_PLACEHOLDER = "<file>"

_PYTHON_ARGV0 = ("python", "python3")

_RUN_TIMEOUT_SECS = 60

_TASK = "14067"

# The shapes of sightings 2 and 3: a key present on some records only, and a
# nested object that json.loads already delivers as a dict.
_FIXTURE_RECORDS = (
    {"type": "api-request-blob", "message": {"role": "user"}},
    {"type": "assistant"},
)


def _documented_command(marker, label):
    return vci.marked_bullet_command(
        CLAUDE_MD_PATH.read_text(encoding="utf-8"),
        slug=marker,
        bullet_label=label,
        source="CLAUDE.md",
        task=_TASK,
    )


def _recipe_stdout(argv, *, cwd, env, marker):
    """Stdout of the *marker* recipe run as *argv* in *cwd* with *env*; it must exit 0."""
    try:
        completed = subprocess.run(
            argv,
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            timeout=_RUN_TIMEOUT_SECS,
            check=False,
        )
    except subprocess.TimeoutExpired:
        pytest.fail(
            f"the {marker!r} command documented in CLAUDE.md did not finish within "
            f"{_RUN_TIMEOUT_SECS}s (task {_TASK}); argv: {argv!r}"
        )

    assert completed.returncode == 0, (
        f"the {marker!r} command documented in CLAUDE.md exited "
        f"{completed.returncode} (task {_TASK}): agents are being handed a recipe "
        f"that does not work.\n"
        f" argv: {argv!r}\n cwd: {cwd}\n"
        f" stdout: {completed.stdout.strip()!r}\n"
        f" stderr: {completed.stderr.strip()!r}"
    )
    return completed.stdout


def test_documented_model_shape_lookup_reports_the_documented_models_fields(tmp_path):
    """The model recipe must list every field its own documented target declares."""
    command = _documented_command(MODEL_MARKER, MODEL_LABEL)
    argv = shlex.split(command)
    assert (
        len(argv) == 4
        and argv[0] in _PYTHON_ARGV0
        and argv[1:3] == [_TOOL_RELATIVE_PATH, "model"]
        and ":" in argv[3]
    ), (
        f"the command inside the {MODEL_MARKER!r} marker in CLAUDE.md is not a bare "
        f"run of the shape tool (task {_TASK}): {command!r} tokenises to {argv!r}, "
        f"expected exactly [python|python3, {_TOOL_RELATIVE_PATH!r}, 'model', "
        f"<module>:<Name>]. A hand-written `python -c` probe in its place is the "
        f"confusion this closes."
    )
    target = argv[3]

    out = _recipe_stdout(
        [sys.executable, str(REPO_ROOT / argv[1]), "model", target],
        cwd=tmp_path,
        env=dict(os.environ),
        marker=MODEL_MARKER,
    )

    lines = out.splitlines()
    assert lines and target in lines[0], (
        f"the {MODEL_MARKER!r} command's first line does not name {target!r} "
        f"(task {_TASK}): {out!r}"
    )
    module_name, _, qualname = target.partition(":")
    model = importlib.import_module(module_name)
    for part in qualname.split("."):
        model = getattr(model, part)
    missing = [
        name
        for name in model.model_fields
        if not any(line.startswith(name) for line in lines[1:])
    ]
    assert not missing, (
        f"the {MODEL_MARKER!r} command did not list {missing!r}, fields "
        f"{target} declares (task {_TASK}). Full output: {out!r}"
    )


@pytest.mark.parametrize(
    "resolve_interpreter",
    (recipe_interpreters.warm_interpreter, recipe_interpreters.cold_interpreter),
    ids=("warm", "cold"),
)
def test_documented_data_shape_lookup_reports_presence_and_value_types(
    resolve_interpreter, tmp_path
):
    """The data recipe must report a key's presence and its delivered type."""
    command = _documented_command(DATA_MARKER, DATA_LABEL)
    argv = shlex.split(command)
    assert (
        len(argv) == 4
        and argv[0] in _PYTHON_ARGV0
        and argv[1:] == [_TOOL_RELATIVE_PATH, "data", _DATA_OPERAND_PLACEHOLDER]
    ), (
        f"the command inside the {DATA_MARKER!r} marker in CLAUDE.md is not a bare "
        f"run of the shape tool (task {_TASK}): {command!r} tokenises to {argv!r}, "
        f"expected exactly [python|python3, {_TOOL_RELATIVE_PATH!r}, 'data', "
        f"{_DATA_OPERAND_PLACEHOLDER!r}]. A hand-written `python -c` probe in its "
        f"place is the confusion this closes."
    )
    fixture = tmp_path / "records.jsonl"
    fixture.write_text(
        "".join(json.dumps(record) + "\n" for record in _FIXTURE_RECORDS), encoding="utf-8"
    )
    interpreter, env = resolve_interpreter(argv[0], dict(os.environ), tmp_path)

    out = _recipe_stdout(
        [interpreter, str(REPO_ROOT / argv[1]), "data", str(fixture)],
        cwd=tmp_path,
        env=env,
        marker=DATA_MARKER,
    )

    message_lines = [
        line for line in out.splitlines() if line.split()[:1] == [".message"]
    ]
    assert message_lines, f"no .message line in the {DATA_MARKER!r} output: {out!r}"
    assert "dict" in message_lines[0] and "1/2" in message_lines[0], (
        f"the {DATA_MARKER!r} command's .message line does not report the dict "
        f"type and 1/2 presence of the fixture it was handed (task {_TASK}): {out!r}"
    )
