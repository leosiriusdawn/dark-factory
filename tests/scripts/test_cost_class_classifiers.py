"""The cost-class vocabulary and its pure classifiers, in ``df_pytest_cost_class``.

Every case here passes literal argv, addresses and paths: nothing spawns,
sleeps, connects or walks. The definition of each class lives in
``docs/test-cost-classes.md``.
"""

from __future__ import annotations

import asyncio
import os
import socket
from collections.abc import Callable, Mapping
from pathlib import Path

import pytest
from shared.testing_virtual_clock import run_on_virtual_clock

from df_pytest_cost_class import (
    COST_CLASS_MARKERS,
    DEFAULT_MODE,
    IMPLIED_COST_CLASSES,
    MODE_ENV,
    VERIFY_ROLE_ENV,
    CostClass,
    Listener,
    Mode,
    classify_connect,
    classify_sleep,
    classify_spawn,
    classify_walk,
    declared_cost_class,
    gate_refusal_message,
    listener_on,
    loop_clock_is_virtual,
    resolve_mode,
)

pytestmark = [pytest.mark.whole_tree_guard]


class TestCostClassVocabulary:
    def test_classes_are_totally_ordered_small_to_host(self) -> None:
        assert CostClass.SMALL < CostClass.MEDIUM < CostClass.LARGE < CostClass.HOST
        assert sorted(CostClass) == [CostClass.SMALL, CostClass.MEDIUM, CostClass.LARGE, CostClass.HOST]

    def test_small_is_the_absence_of_a_marker(self) -> None:
        assert CostClass.SMALL.marker is None
        assert [c.marker for c in CostClass if c is not CostClass.SMALL] == ['medium', 'large', 'host']

    def test_marker_table_maps_each_marker_to_its_class(self) -> None:
        assert dict(COST_CLASS_MARKERS) == {
            'medium': CostClass.MEDIUM, 'large': CostClass.LARGE, 'host': CostClass.HOST,
        }


class TestDeclaredCostClass:
    def test_no_cost_mark_is_small(self) -> None:
        assert declared_cost_class([]) is CostClass.SMALL
        assert declared_cost_class(['parametrize', 'timeout']) is CostClass.SMALL

    def test_the_max_of_several_marks_wins(self) -> None:
        assert declared_cost_class(['medium', 'large']) is CostClass.LARGE
        assert declared_cost_class(['host', 'medium']) is CostClass.HOST

    def test_off_gate_buckets_imply_their_class(self) -> None:
        assert dict(IMPLIED_COST_CLASSES) == {
            'integration': CostClass.HOST, 'smoke': CostClass.HOST, 'warm_lane_bash': CostClass.LARGE,
        }
        assert declared_cost_class(['integration']) is CostClass.HOST
        assert declared_cost_class(['warm_lane_bash', 'medium']) is CostClass.LARGE

    @pytest.mark.parametrize('name', ['slow', 'reads_git_history', 'timing'])
    def test_other_buckets_imply_nothing(self, name: str) -> None:
        assert declared_cost_class([name]) is CostClass.SMALL


_OFF_GATE_ENTRY = 'cost-class-off-gate-<leg>'
_NODEID = 'tests/test_x.py::test_y'


class TestGateRefusalMessage:
    @pytest.mark.defect('followup:8398:cost-class-tidyups-message-probes-docs')
    @pytest.mark.parametrize('bucket', sorted(IMPLIED_COST_CLASSES))
    def test_a_bucket_mark_alone_names_its_own_selection(self, bucket: str) -> None:
        message = gate_refusal_message(_NODEID, [bucket], 'merge')
        assert f'-m {bucket}' in message
        assert 'cost-class-off-gate' not in message

    @pytest.mark.parametrize('mark', ['large', 'host'])
    def test_a_cost_mark_names_the_cost_class_entry(self, mark: str) -> None:
        assert _OFF_GATE_ENTRY in gate_refusal_message(_NODEID, [mark], 'merge')

    @pytest.mark.defect('followup:8398:cost-class-tidyups-message-probes-docs')
    def test_a_cost_mark_and_a_bucket_name_both_lanes(self) -> None:
        message = gate_refusal_message(_NODEID, ['large', 'warm_lane_bash'], 'task')
        assert _OFF_GATE_ENTRY in message
        assert '-m warm_lane_bash' in message

    @pytest.mark.defect('followup:8398:cost-class-tidyups-message-probes-docs')
    def test_a_medium_mark_adds_no_off_gate_lane(self) -> None:
        message = gate_refusal_message(_NODEID, ['medium', 'integration'], 'merge')
        assert f'{_NODEID} is host' in message
        assert '-m integration' in message
        assert 'cost-class-off-gate' not in message

    @pytest.mark.parametrize(('marks', 'label'), [(['large'], 'large'), (['host'], 'host'), (['smoke'], 'host')])
    @pytest.mark.parametrize('role', ['task', 'merge'])
    def test_the_message_names_class_role_and_docs(self, marks: list[str], label: str, role: str) -> None:
        message = gate_refusal_message(_NODEID, marks, role)
        assert f'{_NODEID} is {label}' in message
        assert f'{VERIFY_ROLE_ENV}={role}' in message
        assert 'docs/test-cost-classes.md' in message

    def test_marker_names_may_be_a_one_shot_iterable(self) -> None:
        message = gate_refusal_message(_NODEID, iter(['host', 'integration']), 'merge')
        assert f'{_NODEID} is host' in message
        assert _OFF_GATE_ENTRY in message
        assert '-m integration' in message

    @pytest.mark.parametrize('marks', [[], ['medium'], ['slow', 'timing']])
    def test_marks_that_select_no_off_gate_lane_are_refused(self, marks: list[str]) -> None:
        with pytest.raises(ValueError, match='no off-gate lane') as refused:
            gate_refusal_message(_NODEID, marks, 'merge')
        assert _NODEID in str(refused.value)
        assert repr(sorted(marks)) in str(refused.value)


@pytest.fixture
def roots(tmp_path: Path) -> dict[str, Path]:
    named = {name: tmp_path / name for name in ('repo', 'temp', 'host_bin', 'elsewhere')}
    for path in named.values():
        path.mkdir()
    return named


def _executable(directory: Path, name: str) -> Path:
    path = directory / name
    path.write_text('#!/bin/sh\nexit 0\n')
    path.chmod(0o755)
    return path


def _spawn(
    argv: list[str], roots: dict[str, Path], path_env: str | None = None, cwd: Path | None = None,
    variables: Mapping[str, str] | None = None,
) -> CostClass:
    searched = str(roots['elsewhere']) if path_env is None else path_env
    return classify_spawn(
        argv, environ={**(variables or {}), 'PATH': searched}, repo_root=roots['repo'], temp_root=roots['temp'],
        cwd=None if cwd is None else str(cwd),
    )


_TOOLCHAIN_NAMES = [
    'uv', 'uvx', 'pyright', 'basedpyright', 'npx', 'npm', 'node', 'bwrap',
    'cargo', 'docker', 'podman', 'playwright', 'chromium', 'pytest',
]


class TestClassifySpawn:
    @pytest.mark.parametrize('name', _TOOLCHAIN_NAMES)
    def test_toolchain_executables_are_large_by_basename(self, name: str, roots: dict[str, Path]) -> None:
        assert _spawn([name, 'run', 'x'], roots) is CostClass.LARGE
        real = _executable(roots['elsewhere'], name)
        assert _spawn([str(real)], roots) is CostClass.LARGE

    @pytest.mark.parametrize('name', _TOOLCHAIN_NAMES)
    @pytest.mark.defect('review:8398:bf9dd809f526')
    def test_a_toolchain_path_naming_no_file_is_medium(self, name: str, roots: dict[str, Path]) -> None:
        assert _spawn([str(roots['elsewhere'] / 'hermetic-uv' / name), 'run'], roots) is CostClass.MEDIUM

    @pytest.mark.defect('review:8398:bf9dd809f526')
    def test_the_absent_hermetic_uv_is_medium_bare_and_in_a_script(self, roots: dict[str, Path]) -> None:
        assert _spawn(['/nonexistent/hermetic-uv/uv', 'run'], roots) is CostClass.MEDIUM
        argv = ['bash', '-c', '/nonexistent/hermetic-uv/uv run --project orchestrator x']
        assert _spawn(argv, roots) is CostClass.MEDIUM

    @pytest.mark.defect('review:8398:bf9dd809f526')
    def test_a_toolchain_path_naming_a_non_executable_file_is_medium(self, roots: dict[str, Path]) -> None:
        unrunnable = roots['elsewhere'] / 'uv'
        unrunnable.write_text('#!/bin/sh\nexit 0\n')
        assert _spawn([str(unrunnable), 'run'], roots) is CostClass.MEDIUM

    @pytest.mark.defect('review:8398:bf9dd809f526')
    def test_python_dash_m_through_a_missing_interpreter_is_medium(self, roots: dict[str, Path]) -> None:
        missing = roots['repo'] / '.venv' / 'bin' / 'python3.13'
        assert _spawn([str(missing), '-m', 'pytest', 'tests/'], roots) is CostClass.MEDIUM

    @pytest.mark.defect('review:8398:bf9dd809f526')
    def test_an_unresolved_toolchain_searched_only_under_temp_is_medium(self, roots: dict[str, Path]) -> None:
        searched = [roots['temp'] / 'bin', roots['temp'] / 'tools']
        for directory in searched:
            directory.mkdir()
        path_env = ':'.join(str(directory) for directory in searched)
        assert _spawn(['uv', 'run'], roots, path_env=path_env) is CostClass.MEDIUM
        assert _spawn(['uv', 'run'], roots, path_env=str(searched[0])) is CostClass.MEDIUM
        assert _spawn(['sh', '-c', 'uv run x'], roots, path_env=path_env) is CostClass.MEDIUM

    def test_an_unresolved_toolchain_is_large_while_its_path_reaches_outside_temp(
        self, roots: dict[str, Path],
    ) -> None:
        assert _spawn(['uv', 'run'], roots, path_env=f'{roots["temp"]}/bin:{roots["elsewhere"]}') is CostClass.LARGE
        assert _spawn(['uv', 'run'], roots, path_env=str(roots['elsewhere'])) is CostClass.LARGE

    @pytest.mark.parametrize('name', ['uv', 'pytest', 'cargo'])
    def test_a_toolchain_name_resolving_to_a_fake_under_temp_is_medium(
        self, name: str, roots: dict[str, Path],
    ) -> None:
        fake = _executable(roots['temp'], name)
        _executable(roots['host_bin'], name)
        path_env = f'{roots["temp"]}:{roots["host_bin"]}'
        assert _spawn([name, 'run'], roots, path_env=path_env) is CostClass.MEDIUM
        assert _spawn([str(fake), 'run'], roots) is CostClass.MEDIUM
        assert _spawn(['bash', '-c', f'{name} run x'], roots, path_env=path_env) is CostClass.MEDIUM

    @pytest.mark.parametrize('where', ['host_bin', 'repo'])
    def test_a_toolchain_name_resolving_outside_temp_is_large(self, where: str, roots: dict[str, Path]) -> None:
        real = _executable(roots[where], 'uv')
        assert _spawn(['uv', 'run'], roots, path_env=str(roots[where])) is CostClass.LARGE
        assert _spawn([str(real), 'run'], roots) is CostClass.LARGE

    @pytest.mark.parametrize('module', ['pytest', 'pyright'])
    def test_python_dash_m_of_a_toolchain_module_is_large(self, module: str, roots: dict[str, Path]) -> None:
        venv_bin = roots['repo'] / '.venv' / 'bin'
        venv_bin.mkdir(parents=True)
        interpreter = _executable(venv_bin, 'python3.13')
        assert _spawn([str(interpreter), '-m', module, 'tests/'], roots) is CostClass.LARGE
        assert _spawn(['python', '-X', 'dev', '-m', module], roots) is CostClass.LARGE

    def test_python_running_another_module_is_medium(self, roots: dict[str, Path]) -> None:
        assert _spawn(['python', '-m', 'json.tool'], roots) is CostClass.MEDIUM
        assert _spawn(['python', '-c', 'print(1)'], roots) is CostClass.MEDIUM

    @pytest.mark.parametrize('name', ['systemctl', 'journalctl', 'loginctl', 'crontab', 'systemd-run', 'busctl'])
    def test_a_host_executable_resolving_outside_temp_and_repo_is_host(
        self, name: str, roots: dict[str, Path],
    ) -> None:
        _executable(roots['host_bin'], name)
        assert _spawn([name, '--user'], roots, path_env=str(roots['host_bin'])) is CostClass.HOST

    def test_a_host_executable_given_by_absolute_path_is_host(self, roots: dict[str, Path]) -> None:
        real = _executable(roots['host_bin'], 'systemctl')
        assert _spawn([str(real), 'status'], roots) is CostClass.HOST

    @pytest.mark.defect('review:8398:23c57d1cdc78')
    def test_a_tests_own_fake_filesystem_probes_do_not_steer_resolution(
        self, roots: dict[str, Path], monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _executable(roots['host_bin'], 'systemctl')
        monkeypatch.setattr(os, 'access', lambda *_args, **_kwargs: False)
        monkeypatch.setattr(os.path, 'exists', lambda *_args, **_kwargs: False)
        monkeypatch.setattr(os.path, 'isdir', lambda *_args, **_kwargs: False)
        assert _spawn(['systemctl', 'status'], roots, path_env=str(roots['host_bin'])) is CostClass.HOST

    @pytest.mark.parametrize('where', ['temp', 'repo'])
    def test_the_same_name_resolving_to_a_fake_is_medium(self, where: str, roots: dict[str, Path]) -> None:
        fake_bin = roots[where] / 'bin'
        fake_bin.mkdir()
        _executable(fake_bin, 'systemctl')
        path_env = f'{fake_bin}:{roots["host_bin"]}'
        _executable(roots['host_bin'], 'systemctl')
        assert _spawn(['systemctl', 'status'], roots, path_env=path_env) is CostClass.MEDIUM

    def test_a_host_name_that_resolves_nowhere_is_medium(self, roots: dict[str, Path]) -> None:
        assert _spawn(['journalctl'], roots, path_env=str(roots['elsewhere'])) is CostClass.MEDIUM

    @pytest.mark.parametrize('argv', [
        ['git', 'status'], ['bash', 'x.sh'], ['/repo/scripts/first_party.py', '--flag'],
        ['/usr/bin/python3', '-c', 'pass'], ['true'],
    ])
    def test_any_other_spawn_is_medium(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.MEDIUM


    @pytest.mark.parametrize('argv', [
        ['/bin/sh', '-c', 'pytest -p no:xdist -q tests/'],
        ['bash', '-c', 'cd orchestrator && uv run pytest'],
        ['sh', '-c', 'FOO=1 exec npx pyright'],
        ['sh', '-c', 'echo ok; python -m pytest'],
    ])
    def test_a_shell_script_running_a_toolchain_is_large(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.LARGE

    def test_a_shell_script_running_a_host_executable_is_host(self, roots: dict[str, Path]) -> None:
        _executable(roots['host_bin'], 'systemctl')
        argv = ['/bin/sh', '-c', 'systemctl --user status x | cat']
        assert _spawn(argv, roots, path_env=str(roots['host_bin'])) is CostClass.HOST

    @pytest.mark.parametrize('argv', [
        ['bash', '-lc', 'uv run pytest'],
        ['sh', '-ec', 'npx pyright'],
        ['bash', '-o', 'pipefail', '-c', 'uv run x | cat'],
        ['bash', '-eo', 'pipefail', '-c', 'uv run x'],
        ['bash', '--norc', '--rcfile', 'rc', '-c', 'uv run x'],
        ['sh', '-e', '-c', 'pytest'],
        ['sh', '-c', '--', 'pytest'],
    ])
    def test_a_shell_script_after_leading_options_is_still_read(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.LARGE

    @pytest.mark.parametrize('argv', [
        ['bash', '-e', 'uv'],
        ['bash', '-o', 'pipefail', 'pytest'],
        ['bash', '--rcfile', 'uv', 'x.sh'],
    ])
    def test_a_shell_running_a_script_file_reads_no_script(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.MEDIUM

    @pytest.mark.parametrize('argv', [
        ['/usr/bin/bash', '-n', '-c', 'cd a && uv run pytest tests/ -n 4'],
        ['bash', '-nc', 'pytest -k "a && b" tests/'],
        ['sh', '-cn', 'npx pyright'],
        ['bash', '-o', 'noexec', '-c', 'uv run x'],
        ['bash', '-n', '-c', '--', 'pytest'],
    ])
    def test_a_shell_that_only_parses_its_script_runs_none_of_it(
        self, argv: list[str], roots: dict[str, Path],
    ) -> None:
        assert _spawn(argv, roots) is CostClass.MEDIUM

    @pytest.mark.parametrize('argv', [
        ['bash', '-n', '+n', '-c', 'uv run x'],
        ['bash', '-o', 'noexec', '+o', 'noexec', '-c', 'uv run x'],
        ['bash', '-O', 'noexec', '-c', 'uv run x'],
    ])
    def test_a_shell_whose_noexec_is_cleared_runs_its_script(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.LARGE

    def test_a_relative_program_path_resolves_against_the_spawn_cwd(self, roots: dict[str, Path]) -> None:
        bin_dir = roots['repo'] / 'node_modules' / '.bin'
        bin_dir.mkdir(parents=True)
        _executable(bin_dir, 'pyright')
        argv = ['./node_modules/.bin/pyright', '--outputjson']
        assert _spawn(argv, roots, cwd=roots['repo']) is CostClass.LARGE
        assert _spawn(argv, roots, cwd=roots['elsewhere']) is CostClass.MEDIUM
        assert _spawn(['sh', '-c', './node_modules/.bin/pyright'], roots, cwd=roots['repo']) is CostClass.LARGE

    @pytest.mark.parametrize('argv', [
        ['/bin/sh', '-c', 'echo hi && git status'],
        ['sh', '-c', "echo 'unterminated"],
        ['sh', '-c'],
    ])
    def test_any_other_shell_script_is_medium(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.MEDIUM

    @pytest.mark.parametrize('argv', [
        ['bash', '-c', 'set -e\nuv run pytest'],
        ['sh', '-c', 'set -e # strict\nuv run x'],
        ['sh', '-c', 'if true; then uv run x; fi'],
        ['sh', '-c', 'while true; do uv run x; done'],
        ['sh', '-c', '(uv run x)'],
        ['sh', '-c', '{ uv run x; }'],
        ['sh', '-c', '! uv run x'],
        ['sh', '-c', 'x=$(uv run y)'],
    ])
    @pytest.mark.defect('followup:8398:classifier-accuracy-loopback-wrappers-sleep')
    def test_a_toolchain_behind_shell_syntax_is_large(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.LARGE

    @pytest.mark.parametrize('argv', [
        ['sh', '-c', 'git commit -m "feat\n\nuv run pytest"'],
        ['sh', '-c', "echo 'a\nuv run'"],
    ])
    @pytest.mark.defect('followup:8398:classifier-accuracy-loopback-wrappers-sleep')
    def test_a_newline_inside_quotes_separates_nothing(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.MEDIUM


@pytest.mark.defect('followup:8398:classifier-accuracy-loopback-wrappers-sleep')
class TestExecWrappers:
    @pytest.mark.parametrize('argv', [
        ['timeout', '60', 'uv', 'run', 'x'],
        ['timeout', '-s', 'KILL', '60', 'uv', 'run'],
        ['timeout', '--kill-after=5', '60', 'pytest'],
        ['nice', '-n', '19', 'ionice', '-c3', 'uv', 'run', 'x'],
        ['nice', '-n', '19', 'ionice', '-c3', 'sh', '-c', 'pytest -q tests'],
        ['nice', '-19', 'uv'],
        ['ionice', '-c', '2', '-n', '7', 'uv'],
        ['setsid', '-w', 'uv', 'run'],
        ['stdbuf', '-oL', 'uv', 'run'],
        ['env', '-i', 'FOO=1', 'uv', 'run'],
        ['/usr/bin/env', '--', 'uv', 'run'],
        ['timeout', '5', 'bash', '-c', 'uv run x'],
    ])
    def test_a_wrapped_toolchain_is_large(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.LARGE

    @pytest.mark.parametrize('argv', [
        ['sh', '-c', 'timeout 60 uv run x'],
        ['sh', '-c', 'nice -n 19 ionice -c3 pytest'],
        ['sh', '-c', 'FOO=1 exec npx pyright'],
        ['bash', '-c', "bash -c 'uv run x'"],
    ])
    def test_a_wrapped_toolchain_in_a_script_is_large(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.LARGE

    @pytest.mark.parametrize('argv', [
        ['nice', '-n', '19'],
        ['env'],
        ['timeout', '60'],
        ['sh', '-c', 'command -v uv'],
        ['nice', '-n', '19', 'ionice', '-c3', 'git', 'status'],
    ])
    def test_a_wrapper_running_no_toolchain_is_medium(self, argv: list[str], roots: dict[str, Path]) -> None:
        assert _spawn(argv, roots) is CostClass.MEDIUM

    def test_a_wrapped_fake_under_temp_is_medium(self, roots: dict[str, Path]) -> None:
        _executable(roots['temp'], 'uv')
        assert _spawn(['timeout', '5', 'uv', 'run'], roots, path_env=str(roots['temp'])) is CostClass.MEDIUM


@pytest.mark.defect('followup:8398:classifier-accuracy-loopback-wrappers-sleep')
class TestPathAssignments:
    @pytest.fixture
    def temp_home(self, roots: dict[str, Path]) -> Path:
        home = roots['temp'] / 'home'
        fake_bin = home / '.local' / 'bin'
        fake_bin.mkdir(parents=True)
        _executable(fake_bin, 'uv')
        return home

    @pytest.mark.parametrize('script', [
        'PATH="$HOME/.local/bin:$PATH" uv run x',
        'PATH="${HOME}/.local/bin:$PATH" uv run x',
        'export PATH="$HOME/.local/bin:$PATH"; uv run x',
        'PATH=$HOME/.local/bin:$PATH\nuv run x',
        'PATH="$HOME/.local/bin:$PATH" env GATE_ROOT=/g bash -c \'uv sync --frozen\'',
    ])
    def test_a_script_putting_a_fake_first_on_path_is_medium(
        self, script: str, roots: dict[str, Path], temp_home: Path,
    ) -> None:
        assert _spawn(['bash', '-c', script], roots, variables={'HOME': str(temp_home)}) is CostClass.MEDIUM

    def test_env_putting_a_fake_first_on_path_is_medium(self, roots: dict[str, Path], temp_home: Path) -> None:
        argv = ['env', f'PATH={temp_home / ".local" / "bin"}', 'uv', 'run']
        assert _spawn(argv, roots) is CostClass.MEDIUM

    def test_a_path_assignment_naming_a_real_toolchain_is_large(self, roots: dict[str, Path]) -> None:
        _executable(roots['temp'], 'uv')
        _executable(roots['host_bin'], 'uv')
        argv = ['sh', '-c', f'PATH={roots["host_bin"]} uv run x']
        assert _spawn(argv, roots, path_env=str(roots['temp'])) is CostClass.LARGE

    def test_a_prefix_assignment_applies_to_its_own_command_only(
        self, roots: dict[str, Path], temp_home: Path,
    ) -> None:
        argv = ['sh', '-c', f'PATH={temp_home / ".local" / "bin"} true; uv run x']
        assert _spawn(argv, roots) is CostClass.LARGE


def _asking(asked: list[int], answer: Listener) -> Callable[[int], Listener]:
    def listener(port: int) -> Listener:
        asked.append(port)
        return answer
    return listener


_LOOPBACK_ADDRESSES = [
    (socket.AF_INET, ('127.0.0.1', 8002)),
    (socket.AF_INET, ('127.3.4.5', 80)),
    (socket.AF_INET, ('localhost', 80)),
    (socket.AF_INET6, ('::1', 80, 0, 0)),
    (socket.AF_INET6, ('::ffff:127.0.0.1', 80, 0, 0)),
]


class TestClassifyConnect:
    def test_a_unix_socket_is_medium_and_looks_up_no_listener(self) -> None:
        asked: list[int] = []
        listener = _asking(asked, Listener.STRANGER)
        assert classify_connect(socket.AF_UNIX, '/run/user/1000/bus', listener=listener) is CostClass.MEDIUM
        assert classify_connect(socket.AF_UNIX, b'\0abstract', listener=listener) is CostClass.MEDIUM
        assert asked == []

    @pytest.mark.parametrize(('family', 'address'), _LOOPBACK_ADDRESSES)
    @pytest.mark.parametrize('held', [Listener.NONE, Listener.OWN])
    def test_loopback_nothing_or_this_process_tree_serves_is_medium(
        self, family: socket.AddressFamily, address: tuple[object, ...], held: Listener,
    ) -> None:
        assert classify_connect(family, address, listener=_asking([], held)) is CostClass.MEDIUM

    @pytest.mark.parametrize(('family', 'address'), _LOOPBACK_ADDRESSES)
    @pytest.mark.defect('followup:8398:classifier-accuracy-loopback-wrappers-sleep')
    def test_loopback_a_stranger_serves_is_large(
        self, family: socket.AddressFamily, address: tuple[object, ...],
    ) -> None:
        assert classify_connect(family, address, listener=_asking([], Listener.STRANGER)) is CostClass.LARGE

    @pytest.mark.defect('followup:8398:classifier-accuracy-loopback-wrappers-sleep')
    def test_the_listener_lookup_gets_the_connects_port(self) -> None:
        asked: list[int] = []
        classify_connect(socket.AF_INET, ('127.0.0.1', 6333), listener=_asking(asked, Listener.NONE))
        classify_connect(socket.AF_INET6, ('::1', 6380, 0, 0), listener=_asking(asked, Listener.NONE))
        assert asked == [6333, 6380]

    @pytest.mark.parametrize(('family', 'address'), [
        (socket.AF_INET, ('10.0.0.5', 6379)),
        (socket.AF_INET, ('api.openai.com', 443)),
        (socket.AF_INET6, ('2001:db8::1', 443, 0, 0)),
    ])
    def test_any_other_address_is_host_and_looks_up_no_listener(
        self, family: socket.AddressFamily, address: tuple[object, ...],
    ) -> None:
        asked: list[int] = []
        assert classify_connect(family, address, listener=_asking(asked, Listener.STRANGER)) is CostClass.HOST
        assert asked == []


_TCP_HEADER = (
    '  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n'
)
_LISTEN = '0A'
_ESTABLISHED = '01'
_LOOPBACK_V4_HEX = '0100007F'
_LOOPBACK_V6_HEX = '00000000000000000000000001000000'


def _tcp_row(local_ip_hex: str, port: int, state: str, inode: int) -> str:
    return (
        f'   0: {local_ip_hex}:{port:04X} 00000000:0000 {state} 00000000:00000000 00:00000000 00000000'
        f'  1000        0 {inode} 1 0000000000000000 100 0 0 10 0\n'
    )


class _FakeProc:
    """A /proc tree under a temp dir: the TCP tables, and processes with their fds and children."""

    def __init__(self, root: Path) -> None:
        self.root = root
        (root / 'net').mkdir(parents=True)

    def table(self, name: str, *rows: str) -> None:
        (self.root / 'net' / name).write_text(_TCP_HEADER + ''.join(rows))

    def process(self, pid: int, *, sockets: tuple[int, ...] = (), children: dict[int, tuple[int, ...]] | None = None) -> None:
        fd_dir = self.root / str(pid) / 'fd'
        fd_dir.mkdir(parents=True)
        (fd_dir / '0').symlink_to('/dev/null')
        (fd_dir / '1').symlink_to('pipe:[4242]')
        for number, inode in enumerate(sockets, start=3):
            (fd_dir / str(number)).symlink_to(f'socket:[{inode}]')
        for tid, pids in (children or {pid: ()}).items():
            task = self.root / str(pid) / 'task' / str(tid)
            task.mkdir(parents=True)
            (task / 'children').write_text(''.join(f'{child} ' for child in pids))


@pytest.mark.defect('followup:8398:classifier-accuracy-loopback-wrappers-sleep')
class TestListenerOn:
    PORT = 6333

    @pytest.fixture
    def proc(self, tmp_path: Path) -> _FakeProc:
        fake = _FakeProc(tmp_path / 'proc')
        fake.table('tcp6')
        return fake

    def _listener(self, proc: _FakeProc, pid: int = 100) -> Listener:
        return listener_on(self.PORT, proc=proc.root, pid=pid)

    def test_no_row_on_the_port_is_none(self, proc: _FakeProc) -> None:
        proc.table('tcp', _tcp_row(_LOOPBACK_V4_HEX, self.PORT + 1, _LISTEN, 555))
        proc.process(100, sockets=(555,))
        assert self._listener(proc) is Listener.NONE

    def test_a_row_on_the_port_that_is_not_listening_is_none(self, proc: _FakeProc) -> None:
        proc.table('tcp', _tcp_row(_LOOPBACK_V4_HEX, self.PORT, _ESTABLISHED, 555))
        proc.process(100)
        assert self._listener(proc) is Listener.NONE

    def test_a_listener_this_process_holds_is_own(self, proc: _FakeProc) -> None:
        proc.table('tcp', _tcp_row(_LOOPBACK_V4_HEX, self.PORT, _LISTEN, 555))
        proc.process(100, sockets=(554, 555))
        assert self._listener(proc) is Listener.OWN

    def test_a_listener_a_grandchild_holds_is_own(self, proc: _FakeProc) -> None:
        proc.table('tcp', _tcp_row(_LOOPBACK_V4_HEX, self.PORT, _LISTEN, 777))
        proc.process(100, children={100: (), 101: (200,)})
        proc.process(200, children={200: (300,)})
        proc.process(300, sockets=(777,))
        assert self._listener(proc) is Listener.OWN

    def test_a_listener_in_the_tcp6_table_only_is_read(self, proc: _FakeProc) -> None:
        proc.table('tcp')
        proc.table('tcp6', _tcp_row(_LOOPBACK_V6_HEX, self.PORT, _LISTEN, 888))
        proc.process(100, sockets=(888,))
        assert self._listener(proc) is Listener.OWN
        proc.table('tcp6', _tcp_row(_LOOPBACK_V6_HEX, self.PORT, _LISTEN, 889))
        assert self._listener(proc) is Listener.STRANGER

    def test_a_listener_no_process_in_the_tree_holds_is_a_stranger(self, proc: _FakeProc) -> None:
        proc.table('tcp', _tcp_row(_LOOPBACK_V4_HEX, self.PORT, _LISTEN, 999))
        proc.process(100, sockets=(555,), children={100: (200,)})
        proc.process(200, sockets=(556,))
        proc.process(900, sockets=(999,))
        assert self._listener(proc) is Listener.STRANGER

    def test_a_child_that_vanished_is_skipped(self, proc: _FakeProc) -> None:
        proc.table('tcp', _tcp_row(_LOOPBACK_V4_HEX, self.PORT, _LISTEN, 555))
        proc.process(100, sockets=(555,), children={100: (200,)})
        assert self._listener(proc) is Listener.OWN

    def test_missing_tables_are_none(self, tmp_path: Path) -> None:
        empty = tmp_path / 'proc'
        empty.mkdir()
        assert listener_on(self.PORT, proc=empty, pid=100) is Listener.NONE


async def _running_loop() -> asyncio.AbstractEventLoop:
    return asyncio.get_running_loop()


@pytest.mark.defect('followup:8398:classifier-accuracy-loopback-wrappers-sleep')
class TestLoopClockIsVirtual:
    def test_the_virtual_clock_loop_declares_it(self) -> None:
        assert loop_clock_is_virtual(run_on_virtual_clock(_running_loop())) is True

    def test_a_real_loop_does_not(self) -> None:
        loop = asyncio.new_event_loop()
        try:
            assert loop_clock_is_virtual(loop) is False
        finally:
            loop.close()


class TestClassifySleep:
    @pytest.mark.parametrize('seconds', [0, 0.001, 0.049])
    def test_a_short_sleep_costs_nothing(self, seconds: float) -> None:
        assert classify_sleep(seconds) is None

    @pytest.mark.parametrize('seconds', [0.05, 0.06, 2])
    def test_a_sleep_at_the_threshold_or_above_is_medium(self, seconds: float) -> None:
        assert classify_sleep(seconds) is CostClass.MEDIUM


class TestClassifyWalk:
    def _walk(self, root: str | bytes | Path, roots: dict[str, Path], *prefixes: Path, cwd: Path | None = None) -> CostClass | None:
        return classify_walk(
            root, repo_root=roots['repo'], temp_root=roots['temp'], prefixes=prefixes,
            cwd=cwd or roots['elsewhere'],
        )

    def test_a_walk_under_the_temp_root_costs_nothing(self, roots: dict[str, Path]) -> None:
        assert self._walk(roots['temp'] / 'pytest-of-x' / 'case', roots) is None

    def test_a_walk_under_an_interpreter_prefix_costs_nothing(self, roots: dict[str, Path]) -> None:
        venv = roots['repo'] / '.venv'
        assert self._walk(venv / 'lib' / 'python3.13' / 'site-packages', roots, venv) is None

    def test_a_walk_under_the_repo_root_is_medium(self, roots: dict[str, Path]) -> None:
        assert self._walk(roots['repo'] / 'orchestrator' / 'src', roots) is CostClass.MEDIUM
        assert self._walk(roots['repo'], roots) is CostClass.MEDIUM

    def test_a_walk_anywhere_else_is_host(self, roots: dict[str, Path]) -> None:
        assert self._walk('/etc', roots) is CostClass.HOST
        assert self._walk(roots['elsewhere'] / '.config', roots) is CostClass.HOST
        assert self._walk(roots['repo'].parent, roots) is CostClass.HOST

    def test_a_relative_root_resolves_against_the_given_cwd(self, roots: dict[str, Path]) -> None:
        assert self._walk('orchestrator', roots, cwd=roots['repo']) is CostClass.MEDIUM
        assert self._walk('.', roots, cwd=roots['temp']) is None
        assert self._walk(b'sub', roots, cwd=roots['elsewhere']) is CostClass.HOST


class TestResolveMode:
    @pytest.mark.parametrize(('value', 'mode'), [('off', Mode.OFF), ('warn', Mode.WARN), ('raise', Mode.RAISE)])
    def test_each_allowed_value_names_its_mode(self, value: str, mode: Mode) -> None:
        assert resolve_mode({MODE_ENV: value}) is mode

    def test_unset_falls_back_to_the_default(self) -> None:
        assert resolve_mode({}) is DEFAULT_MODE

    @pytest.mark.parametrize('value', ['', 'RAISE', 'strict', '1'])
    def test_any_other_value_is_a_usage_error(self, value: str) -> None:
        with pytest.raises(pytest.UsageError) as raised:
            resolve_mode({MODE_ENV: value})
        message = str(raised.value)
        assert MODE_ENV in message
        assert all(allowed in message for allowed in ('off', 'warn', 'raise'))
