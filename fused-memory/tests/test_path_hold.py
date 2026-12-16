"""The path hold: a project holds a filing behind its path holder when it names a listed path (task 11766).

Config ``holders.path_holds.<project_id>`` names the holder, a tracked TOML file whose ``files``
array lists repo-relative paths (a trailing slash names a directory), and a release key that
exempts a filing. See docs/task-authoring.md §3.4.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from fused_memory.config.holders import PathHoldConfig
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.middleware.path_hold import (
    PathHoldUnavailableError,
    held_paths,
    matches_held_path,
)

pytestmark = pytest.mark.medium

_HOLD_FILE = 'docs/hold.toml'


@pytest.mark.parametrize(('files', 'held'), [
    (['src/engine.py'], ['src/engine.py']),
    (['src/engine/core.py'], ['src/engine/']),
    (['README.md', 'src/engine.py'], ['src/engine.py']),
], ids=['exact-file', 'under-directory', 'any-one-of-several'])
def test_a_listed_path_holds(files: list[str], held: list[str]) -> None:
    assert matches_held_path(files, held)


@pytest.mark.parametrize(('files', 'held'), [
    (['src/engine_v2/core.py'], ['src/engine/']),
    (['src/engine.py.bak'], ['src/engine.py']),
    (['src/engine'], ['src/engine/']),
    ([], ['src/engine/']),
], ids=['directory-name-prefix-sibling', 'file-name-prefix-sibling', 'directory-name-without-slash', 'no-files'])
def test_a_name_prefix_never_holds(files: list[str], held: list[str]) -> None:
    assert not matches_held_path(files, held)


def _write_hold_file(root: Path, text: str) -> None:
    path = root / _HOLD_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def test_the_list_is_the_toml_files_array(tmp_path: Path) -> None:
    _write_hold_file(tmp_path, (
        'holder = 7\n'
        "files = ['src/engine/', 'src/engine.py']\n"
        "registration_only = ['src/lib.rs']\n"
    ))

    assert held_paths(str(tmp_path), _HOLD_FILE) == ('src/engine/', 'src/engine.py')


@pytest.mark.parametrize('text', [
    None,
    'files = [',
    'holder = 7\n',
    "files = ['src/engine.py', 3]\n",
    "files = ['src/engine.py', '']\n",
], ids=['missing', 'invalid-toml', 'files-absent', 'non-string-entry', 'empty-string-entry'])
def test_an_unreadable_list_is_refused(tmp_path: Path, text: str | None) -> None:
    if text is not None:
        _write_hold_file(tmp_path, text)

    with pytest.raises(PathHoldUnavailableError) as caught:
        held_paths(str(tmp_path), _HOLD_FILE)

    assert _HOLD_FILE in str(caught.value)


def test_the_unavailable_error_says_nothing_was_created() -> None:
    error = PathHoldUnavailableError(project_id='proj', paths_file=_HOLD_FILE, reason='it is missing')

    wire = error.to_error_dict()

    assert {key: wire[key] for key in ('error', 'error_type', 'project_id', 'paths_file', 'reason')} == {
        'error': 'path_hold_unavailable',
        'error_type': 'PathHoldUnavailableError',
        'project_id': 'proj',
        'paths_file': _HOLD_FILE,
        'reason': 'it is missing',
    }
    assert 'docs/task-authoring.md §3.4' in wire['hint']
    assert 'created no task' in str(error)


def test_a_path_hold_rule_validates() -> None:
    rule = PathHoldConfig(holder=7, paths_file=_HOLD_FILE, release_key='old_core_release')

    assert (rule.holder, rule.paths_file, rule.release_key) == (7, _HOLD_FILE, 'old_core_release')


@pytest.mark.parametrize('overrides', [
    {'holder': 0},
    {'paths_file': '/etc/hold.toml'},
    {'paths_file': 'docs/../hold.toml'},
    {'release_key': 'bad key!'},
], ids=['holder-zero', 'absolute-paths-file', 'dot-dot-paths-file', 'malformed-release-key'])
def test_a_malformed_path_hold_rule_is_refused(overrides: dict[str, object]) -> None:
    fields: dict[str, object] = {
        'holder': 7, 'paths_file': _HOLD_FILE, 'release_key': 'old_core_release', **overrides,
    }

    with pytest.raises(ValidationError):
        PathHoldConfig.model_validate(fields)


_RULE = {'holder': 7, 'paths_file': _HOLD_FILE, 'release_key': 'old_core_release'}


def test_path_holds_are_keyed_by_canonical_project_id() -> None:
    config = FusedMemoryConfig.model_validate({'holders': {'path_holds': {'my-proj': _RULE}}})

    assert list(config.holders.path_holds) == ['my_proj']
    assert config.holders.path_holds['my_proj'] == PathHoldConfig(**_RULE)


def test_a_path_shaped_project_key_is_refused() -> None:
    with pytest.raises(ValidationError) as caught:
        FusedMemoryConfig.model_validate({'holders': {'path_holds': {'a/b': _RULE}}})

    assert 'a/b' in str(caught.value)


def test_no_path_hold_is_configured_by_default() -> None:
    assert FusedMemoryConfig().holders.path_holds == {}
