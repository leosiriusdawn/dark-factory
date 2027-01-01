"""What a test may rely on of the process it runs in: its working directory, and, behind
DF_TEST_EMPTY_HOME, its home directory and git configuration
(plans/verify-result-cache-prd-a7-per-test.md A7.7); and the variables a test root pins
before its third-party imports.
"""
from __future__ import annotations

import contextlib
import dataclasses
import functools
import os
import shutil
import subprocess
import tempfile
import types
from collections.abc import Callable, Generator, Iterator, Mapping
from pathlib import Path

import pytest

TEMP_WORKDIR_ENV = 'DF_TEST_TEMP_WORKDIR'
EMPTY_HOME_ENV = 'DF_TEST_EMPTY_HOME'
PLUGIN_NAME = 'df-test-environment'
EMPTY_HOME_PLUGIN_NAME = 'df-test-empty-home'
_SWITCH_VALUES = ('0', '1')
#: What a test root whose tests reach graphiti_core or mem0 puts in os.environ before importing either.
HERMETIC_IMPORT_ENVIRON: Mapping[str, str] = types.MappingProxyType({
    'PYTHON_DOTENV_DISABLED': '1',
    'MEM0_TELEMETRY': 'false',
})
#: Each uv location a masked test must keep, and the uv subcommand that prints it.
_UV_ASKED_DIRS = (
    ('UV_PYTHON_INSTALL_DIR', ('python', 'dir')),
    ('UV_CACHE_DIR', ('cache', 'dir')),
)
_UV_CONFIG_FILE = 'UV_CONFIG_FILE'
_RUSTUP_HOME = 'RUSTUP_HOME'
_UV_ANSWER_TIMEOUT_SECONDS = 60
_GIT_CONFIG_NAMES = ('GIT_CONFIG_GLOBAL', 'GIT_CONFIG_SYSTEM')
#: pytest's tmpdir plugin keeps the session factory here; its tmp_path_factory fixture and xdist read it too.
_TMP_PATH_FACTORY_ATTR = '_tmp_path_factory'


def arm_test_environment(config: pytest.Config) -> None:
    """From every test root's ``pytest_configure``: run each test in its own fresh working
    directory when DF_TEST_TEMP_WORKDIR=1, and give the whole session an empty home and a
    masked git configuration when DF_TEST_EMPTY_HOME=1. Each switch left at 0 registers nothing."""
    if temp_workdir_requested(os.environ):
        _register_once(config, PLUGIN_NAME, lambda: _TempWorkdirs(config))
    if empty_home_requested(os.environ):
        _register_once(config, EMPTY_HOME_PLUGIN_NAME, lambda: _EmptyHome.arm(config))


def masked_git_config(config: pytest.Config) -> Mapping[str, str]:
    """The session's masked GIT_CONFIG_GLOBAL and GIT_CONFIG_SYSTEM, or nothing when
    DF_TEST_EMPTY_HOME is off."""
    plugin = config.pluginmanager.get_plugin(EMPTY_HOME_PLUGIN_NAME)
    return plugin.mask.git_environ() if isinstance(plugin, _EmptyHome) else {}


def _register_once(config: pytest.Config, name: str, make: Callable[[], object]) -> None:
    if not config.pluginmanager.has_plugin(name):
        config.pluginmanager.register(make(), name)


def temp_workdir_requested(environ: Mapping[str, str]) -> bool:
    return _switch(environ, TEMP_WORKDIR_ENV)


def empty_home_requested(environ: Mapping[str, str]) -> bool:
    return _switch(environ, EMPTY_HOME_ENV)


def toolchain_dirs(environ: Mapping[str, str]) -> dict[str, str]:
    """uv's managed interpreters, cache and user config, and rustup's home, as the unmasked
    *environ* resolves them, under the names each tool reads, so ``uv run`` and ``cargo``
    inside a masked test still find them (A7.7)."""
    names = (*(name for name, _ in _UV_ASKED_DIRS), _UV_CONFIG_FILE)
    found = {name: environ[name] for name in names if name in environ}
    found.update(_asked_uv_dirs(environ, [entry for entry in _UV_ASKED_DIRS if entry[0] not in found]))
    if _UV_CONFIG_FILE not in found:
        config_file = _uv_user_config_file(environ)
        if config_file is not None:
            found[_UV_CONFIG_FILE] = str(config_file)
    rustup_home = _rustup_home(environ)
    if rustup_home is not None:
        found[_RUSTUP_HOME] = str(rustup_home)
    return found


def _asked_uv_dirs(environ: Mapping[str, str], missing: list[tuple[str, tuple[str, ...]]]) -> dict[str, str]:
    if not missing:
        return {}
    uv = environ.get('UV') or shutil.which('uv', path=environ.get('PATH', os.defpath))
    if uv is None:
        return {}
    return {name: _ask_uv(uv, args, name, environ) for name, args in missing}


def _ask_uv(uv: str, args: tuple[str, ...], name: str, environ: Mapping[str, str]) -> str:
    command = [uv, *args]
    refusal = f'{EMPTY_HOME_ENV}=1 could not read {name}: {" ".join(command)!r}'
    try:
        answer = subprocess.run(
            command, env=dict(environ), capture_output=True, text=True, check=False,
            timeout=_UV_ANSWER_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired) as failure:
        raise pytest.UsageError(f'{refusal} could not run: {failure}') from failure
    value = answer.stdout.strip()
    if answer.returncode != 0 or not value:
        raise pytest.UsageError(f'{refusal} exited {answer.returncode} with stderr {answer.stderr.strip()!r}')
    return value


def _uv_user_config_file(environ: Mapping[str, str]) -> Path | None:
    """uv's user config file, its config home found as the XDG base-directory spec says: an
    empty or relative XDG_CONFIG_HOME counts as unset."""
    xdg_config_home, home = _absolute_dir(environ, 'XDG_CONFIG_HOME'), _absolute_dir(environ, 'HOME')
    config_home = xdg_config_home or (home / '.config' if home else None)
    if config_home is None:
        return None
    config_file = config_home / 'uv' / 'uv.toml'
    return config_file if config_file.is_file() else None


def _rustup_home(environ: Mapping[str, str]) -> Path | None:
    """rustup's home as rustup finds it: a non-empty RUSTUP_HOME, else an existing .rustup
    under an absolute HOME."""
    if environ.get(_RUSTUP_HOME):
        return Path(environ[_RUSTUP_HOME])
    home = _absolute_dir(environ, 'HOME')
    rustup_home = home / '.rustup' if home else None
    return rustup_home if rustup_home is not None and rustup_home.is_dir() else None


def _absolute_dir(environ: Mapping[str, str], name: str) -> Path | None:
    path = Path(environ.get(name, ''))
    return path if path.is_absolute() else None


@contextlib.contextmanager
def temp_workdir(parent: Path) -> Iterator[Path]:
    """Run the body in a fresh empty directory under *parent*, then return to the previous one."""
    workdir = Path(tempfile.mkdtemp(dir=parent))
    with contextlib.chdir(workdir):
        yield workdir


class _TempWorkdirs:
    """Encloses each test's whole protocol, every fixture setup and teardown included, in a
    fresh directory under one session parent made at the first test."""

    def __init__(self, config: pytest.Config) -> None:
        self._config = config

    @functools.cached_property
    def _parent(self) -> Path:
        return _session_tmp_path_factory(self._config).mktemp('workdir')

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_protocol(self, item: pytest.Item, nextitem: pytest.Item | None) -> Generator[None, object, object]:
        with temp_workdir(self._parent):
            return (yield)


@dataclasses.dataclass(frozen=True)
class HomeMask:
    """An empty home, an empty XDG config home and an empty git config file under one root,
    plus the uv and rustup locations the unmasked environment had."""

    root: Path
    home: Path
    config_home: Path
    git_config: Path
    toolchain: Mapping[str, str]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'toolchain', types.MappingProxyType(dict(self.toolchain)))

    @classmethod
    def create(cls, environ: Mapping[str, str]) -> HomeMask:
        """A fresh mask over *environ*, keeping the uv and rustup locations it resolves."""
        toolchain = toolchain_dirs(environ)
        root = Path(tempfile.mkdtemp(prefix='df-test-home-'))
        mask = cls(root, root / 'home', root / 'config', root / 'gitconfig', toolchain)
        mask.home.mkdir()
        mask.config_home.mkdir()
        mask.git_config.touch()
        return mask

    def environ(self) -> dict[str, str]:
        return {
            'HOME': str(self.home),
            'XDG_CONFIG_HOME': str(self.config_home),
            **self.git_environ(),
            **self.toolchain,
        }

    def git_environ(self) -> dict[str, str]:
        return dict.fromkeys(_GIT_CONFIG_NAMES, str(self.git_config))


class _EmptyHome:
    """Holds the session's mask over os.environ, and puts every prior value back at session cleanup."""

    def __init__(self, mask: HomeMask, prior: Mapping[str, str | None]) -> None:
        self.mask = mask
        self._prior = prior

    @classmethod
    def arm(cls, config: pytest.Config) -> _EmptyHome:
        mask = HomeMask.create(os.environ)
        masked = mask.environ()
        plugin = cls(mask, {name: os.environ.get(name) for name in masked})
        os.environ.update(masked)
        config.add_cleanup(plugin.restore)
        return plugin

    def restore(self) -> None:
        for name, value in self._prior.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        shutil.rmtree(self.mask.root, ignore_errors=True)


def _session_tmp_path_factory(config: pytest.Config) -> pytest.TempPathFactory:
    factory = getattr(config, _TMP_PATH_FACTORY_ATTR, None)
    if not isinstance(factory, pytest.TempPathFactory):
        raise pytest.UsageError(
            f"{TEMP_WORKDIR_ENV}=1 needs the session tmp_path_factory of pytest's tmpdir plugin, which this session lacks"
        )
    return factory


def _switch(environ: Mapping[str, str], name: str) -> bool:
    value = environ.get(name, '0')
    if value not in _SWITCH_VALUES:
        raise pytest.UsageError(f'{name} must be 0 or 1, got {value!r}')
    return value == '1'
