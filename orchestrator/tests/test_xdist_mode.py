"""``xdist_mode.resolve_xdist_mode``: the xdist mode pytest runs one command in (task 4609).

Driven only through its signature, over real ``pyproject.toml`` text written
to a ``tmp_path`` tree. pytest merges three sources in this order, the last
worker count winning: the governing config's ``addopts`` (or an ``-o addopts=``
override), then ``PYTEST_ADDOPTS``, then argv.
"""

from __future__ import annotations

import shlex
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path

import pytest
from _serial_recovery_helpers import pyproject_with_addopts

from orchestrator.pytest_temp_root import KEEP_EVERY_SESSION_ADDOPTS
from orchestrator.verify_cmd import parse_config_command, serial_pytest
from orchestrator.verify_worker_pin import pin_ini_literal_worker_count
from orchestrator.xdist_mode import XdistMode, XdistResolution, resolve_xdist_mode

Reader = Callable[[str], str | None]

_SERIAL_ADDOPTS = ('-m', 'not large')
_LITERAL_ADDOPTS = ('-n', '8', '--dist', 'loadgroup', '-m', 'not large')
_AUTO_ADDOPTS = ('-n', 'auto', '--dist', 'loadgroup')

_SHARED = 'uv run --directory shared pytest tests/'

_SERIAL = XdistResolution(XdistMode.SERIAL, None)


def _tree(root: Path, files: Mapping[str, str]) -> Reader:
    """Write *files* under *root*, and return a reader of root-relative paths."""
    for rel, text in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def read(rel: str) -> str | None:
        path = root / rel
        return path.read_text() if path.is_file() else None

    return read


def _member(root: Path, addopts: Sequence[str]) -> Reader:
    """A tree whose ``shared`` member's pyproject carries *addopts*."""
    return _tree(root, {'shared/pyproject.toml': pyproject_with_addopts(addopts)})


def _resolve(command: str, reader: Reader, env: Mapping[str, str] | None = None) -> XdistResolution | None:
    return resolve_xdist_mode(parse_config_command(command), reader, env or {})


class TestTheGoverningAddopts:
    def test_a_serial_member_runs_serial(self, tmp_path):
        assert _resolve(_SHARED, _member(tmp_path, _SERIAL_ADDOPTS)) == _SERIAL

    def test_the_admission_cap_distributes_a_serial_member(self, tmp_path):
        result = _resolve(f'{_SHARED} -n 8', _member(tmp_path, _SERIAL_ADDOPTS))

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '8')

    def test_an_ini_literal_worker_count_distributes_with_no_flag_on_argv(self, tmp_path):
        result = _resolve(_SHARED, _member(tmp_path, _LITERAL_ADDOPTS))

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '8')

    def test_an_ini_auto_worker_count_distributes(self, tmp_path):
        result = _resolve(_SHARED, _member(tmp_path, _AUTO_ADDOPTS))

        assert result == XdistResolution(XdistMode.DISTRIBUTED, 'auto')

    def test_a_config_without_addopts_runs_serial(self, tmp_path):
        reader = _tree(tmp_path, {
            'shared/pyproject.toml': '[tool.pytest.ini_options]\ntestpaths = ["tests"]\n',
        })

        assert _resolve(_SHARED, reader) == _SERIAL

    def test_a_list_valued_addopts_is_read(self, tmp_path):
        reader = _tree(tmp_path, {
            'shared/pyproject.toml': '[tool.pytest.ini_options]\naddopts = ["-n", "4"]\n',
        })

        assert _resolve(_SHARED, reader) == XdistResolution(XdistMode.DISTRIBUTED, '4')


class TestArgvBeatsTheIni:
    def test_the_merge_roles_ini_literal_pin_applies(self, tmp_path):
        reader = _member(tmp_path, _LITERAL_ADDOPTS)
        pinned = pin_ini_literal_worker_count(_SHARED, '16', reader)
        assert pinned != _SHARED, 'the pin should have rewritten the command'

        assert _resolve(pinned, reader) == XdistResolution(XdistMode.DISTRIBUTED, '16')

    def test_argv_zero_workers_over_an_ini_literal_runs_serial(self, tmp_path):
        result = _resolve(f'{_SHARED} -n 0', _member(tmp_path, _LITERAL_ADDOPTS))

        assert result == XdistResolution(XdistMode.SERIAL, '0')

    @pytest.mark.parametrize('spelling', ['-n 2', '-n2', '-n=2', '--numprocesses 2', '--numprocesses=2'])
    def test_every_argv_spelling_of_the_worker_count_is_read(self, tmp_path, spelling):
        result = _resolve(f'{_SHARED} {spelling}', _member(tmp_path, _SERIAL_ADDOPTS))

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '2')


class TestPytestAddopts:
    def test_the_env_distributes_a_serial_member(self, tmp_path):
        result = _resolve(_SHARED, _member(tmp_path, _SERIAL_ADDOPTS), {'PYTEST_ADDOPTS': '-n 4'})

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '4')

    def test_the_env_beats_the_ini(self, tmp_path):
        result = _resolve(_SHARED, _member(tmp_path, _LITERAL_ADDOPTS), {'PYTEST_ADDOPTS': '-n 4'})

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '4')

    def test_argv_beats_the_env(self, tmp_path):
        result = _resolve(f'{_SHARED} -n 2', _member(tmp_path, _SERIAL_ADDOPTS), {'PYTEST_ADDOPTS': '-n 4'})

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '2')

    @pytest.mark.parametrize('addopts', [_SERIAL_ADDOPTS, _LITERAL_ADDOPTS])
    def test_verifys_own_retention_addopts_change_nothing(self, tmp_path, addopts):
        reader = _member(tmp_path, addopts)
        retention = {'PYTEST_ADDOPTS': shlex.join(KEEP_EVERY_SESSION_ADDOPTS)}

        assert _resolve(_SHARED, reader, retention) == _resolve(_SHARED, reader)
        assert _resolve(_SHARED, reader, retention) is not None

    def test_the_commands_own_env_beats_the_spawn_env(self, tmp_path):
        reader = _member(tmp_path, _SERIAL_ADDOPTS)
        cmd = replace(parse_config_command(_SHARED), env={'PYTEST_ADDOPTS': '-n 3'})

        result = resolve_xdist_mode(cmd, reader, {'PYTEST_ADDOPTS': '-n 4'})

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '3')

    def test_an_addopts_override_in_the_env_replaces_the_ini_addopts(self, tmp_path):
        reader = _member(tmp_path, _SERIAL_ADDOPTS)

        result = _resolve(_SHARED, reader, {'PYTEST_ADDOPTS': "-o 'addopts=-n 3'"})

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '3')

    def test_an_argv_addopts_override_beats_one_in_the_env(self, tmp_path):
        reader = _member(tmp_path, _SERIAL_ADDOPTS)

        result = _resolve(f"{_SHARED} -o 'addopts='", reader, {'PYTEST_ADDOPTS': "-o 'addopts=-n 3'"})

        assert result == _SERIAL


class TestTheXdistPluginDisabled:
    def test_the_serial_recovery_form_runs_serial(self, tmp_path):
        reader = _member(tmp_path, _LITERAL_ADDOPTS)
        recovery = serial_pytest(parse_config_command(_SHARED), _LITERAL_ADDOPTS)

        assert resolve_xdist_mode(recovery, reader, {}) == _SERIAL

    @pytest.mark.parametrize('spelling', ['-p no:xdist', '-pno:xdist'])
    def test_disabling_it_on_argv_with_no_xdist_option_runs_serial(self, tmp_path, spelling):
        assert _resolve(f'{_SHARED} {spelling}', _member(tmp_path, _SERIAL_ADDOPTS)) == _SERIAL

    def test_no_xdist_in_the_ini_addopts_with_no_xdist_option_runs_serial(self, tmp_path):
        assert _resolve(_SHARED, _member(tmp_path, ('-p', 'no:xdist', '-m', 'x'))) == _SERIAL

    @pytest.mark.parametrize(('addopts', 'command', 'env'), [
        (('-p', 'no:xdist', '-n', '8'), _SHARED, {}),
        (_LITERAL_ADDOPTS, _SHARED, {'PYTEST_ADDOPTS': '-p no:xdist'}),
        (_LITERAL_ADDOPTS, f'{_SHARED} -p no:xdist', {}),
        (_LITERAL_ADDOPTS, f'{_SHARED} -pno:xdist', {}),
    ], ids=['in-the-ini', 'in-pytest-addopts', 'on-argv', 'on-argv-attached'])
    def test_disabling_it_beside_a_worker_count_is_refused(self, tmp_path, addopts, command, env):
        """pytest exits 4, "unrecognized arguments: -n --dist" (measured, pytest 9.0.3, xdist 3.8.0).

        With the plugin unregistered nothing owns ``-n``, so the run is a usage
        error, not a serial run. In every source the spelling is recognised:
        were it not, the ini's ``-n 8`` would resolve to distributed.
        """
        assert _resolve(command, _member(tmp_path, addopts), env) is None


class TestAnArgvAddoptsOverride:
    @pytest.mark.parametrize('spelling', [
        "-o 'addopts=-m x'",
        "--override-ini 'addopts=-m x'",
        "'-oaddopts=-m x'",
        "'--override-ini=addopts=-m x'",
    ])
    def test_it_replaces_the_ini_addopts(self, tmp_path, spelling):
        result = _resolve(f'{_SHARED} {spelling}', _member(tmp_path, _LITERAL_ADDOPTS))

        assert result == _SERIAL

    def test_its_own_worker_count_is_read(self, tmp_path):
        result = _resolve(f"{_SHARED} -o 'addopts=-n 4'", _member(tmp_path, _SERIAL_ADDOPTS))

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '4')

    def test_the_last_override_wins(self, tmp_path):
        command = f"{_SHARED} -o 'addopts=-n 4' -o 'addopts=-m x'"

        assert _resolve(command, _member(tmp_path, _SERIAL_ADDOPTS)) == _SERIAL

    def test_it_resolves_with_no_config_to_read(self, tmp_path):
        assert _resolve(f"{_SHARED} -o 'addopts=-n 4'", _tree(tmp_path, {})) == XdistResolution(
            XdistMode.DISTRIBUTED, '4',
        )

    def test_an_unrelated_override_does_not_replace_the_ini_addopts(self, tmp_path):
        result = _resolve(f'{_SHARED} -o timeout=5', _member(tmp_path, _LITERAL_ADDOPTS))

        assert result == XdistResolution(XdistMode.DISTRIBUTED, '8')


class TestItRefusesToGuess:
    def test_a_non_pytest_command(self, tmp_path):
        assert _resolve('npm test', _member(tmp_path, _SERIAL_ADDOPTS)) is None

    def test_a_raw_and_chain(self, tmp_path):
        reader = _member(tmp_path, _SERIAL_ADDOPTS)

        assert _resolve('cd shared && pytest tests/ && cd other && pytest', reader) is None

    def test_no_config_inside_the_reader_root(self, tmp_path):
        assert _resolve(_SHARED, _tree(tmp_path, {})) is None

    def test_a_governing_pytest_ini(self, tmp_path):
        reader = _tree(tmp_path, {
            'shared/pytest.ini': '[pytest]\naddopts = -m "not large"\n',
            'shared/pyproject.toml': pyproject_with_addopts(_SERIAL_ADDOPTS),
        })

        assert _resolve(_SHARED, reader) is None

    def test_a_toml_mode_pytest_table(self, tmp_path):
        reader = _tree(tmp_path, {'shared/pyproject.toml': '[tool.pytest]\naddopts = ["-n", "8"]\n'})

        assert _resolve(_SHARED, reader) is None

    def test_pytest_addopts_with_unbalanced_quotes(self, tmp_path):
        reader = _member(tmp_path, _SERIAL_ADDOPTS)

        assert _resolve(_SHARED, reader, {'PYTEST_ADDOPTS': "-m 'not large"}) is None

    @pytest.mark.parametrize('flags', [
        "--tx '2*popen' --dist load",
        "--tx '2*popen' -d",
        "--tx '2*popen'",
        '--dist load',
        '--dist=load',
        '-d',
    ])
    def test_a_distribution_option_with_no_worker_count(self, tmp_path, flags):
        """Without ``-n``, ``--tx`` and ``--dist`` decide by an xdist-version rule.

        Measured on xdist 3.8.0: ``--tx 2*popen --dist load`` distributes over
        two workers, and ``--dist load`` alone runs serial. Older releases
        refused ``--dist`` without ``--tx`` as a usage error.
        """
        assert _resolve(f'{_SHARED} {flags}', _member(tmp_path, _SERIAL_ADDOPTS)) is None

    def test_a_worker_count_settles_a_distribution_option(self, tmp_path):
        result = _resolve(f"{_SHARED} --tx '2*popen' --dist load -n 0", _member(tmp_path, _SERIAL_ADDOPTS))

        assert result == XdistResolution(XdistMode.SERIAL, '0')

    @pytest.mark.parametrize('flags', ['-n', '--numprocesses', '--numprocesses=', '-n 2 --dist'])
    def test_an_xdist_option_missing_its_value(self, tmp_path, flags):
        """pytest exits 4: "argument -n/--numprocesses: expected one argument" (measured)."""
        assert _resolve(f'{_SHARED} {flags}', _member(tmp_path, _SERIAL_ADDOPTS)) is None
