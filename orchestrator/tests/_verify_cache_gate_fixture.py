"""The workspace the verify-result cache's integration gate verifies, and the drivers
that run the real verify-cache entry points against it."""

from __future__ import annotations

import resource
from dataclasses import dataclass
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, build_repo
from _verify_cache_fixtures import (
    MARKERS_ENV,
    ON_MODES,
    clear_markers,
    commit_edit,
    entries_for,
    gate_code,
    head_of,
    merge_pool,
    module_units,
    pin_interpreter,
    ran_legs,
    use_real_legs,
)
from _verify_cache_plugin_fixture import plugin_seed_files

from orchestrator.config import ModuleConfig, OrchestratorConfig, VerifyCacheConfig, load_config
from orchestrator.event_store import EventStore, EventType
from orchestrator.verify import VerifyResult
from orchestrator.verify_cache.registry import Entry, Registry, registry_db_path
from orchestrator.verify_evidence import Leg
from orchestrator.verify_runner import build_merge_verify_spec

#: The workspace members, whose units the cache keys and records.
KEYED_MODULES = ('alpha', 'beta')
#: The repo-wide guard module: no workspace member, and ``verify_cache: never``.
NEVER_MODULE = 'guards'
KEYED_UNITS = frozenset(unit_id for module in KEYED_MODULES for unit_id in module_units(module))
#: The interpreter every checkout that keys the workspace runs under.
INTERPRETER = '3.13.9.final.0'
ROOT_CONFIG = 'dark-factory-orchestrator.yaml'

_LEGS = frozenset(leg.value for leg in Leg)
_GREEN = 'green\n'


def uv_lock(revision: int = 1) -> str:
    """The workspace's uv.lock; *revision* changes its blob without moving a locked tool."""
    return (
        f'version = 1\nrevision = {revision}\nrequires-python = ">=3.12"\n\n'
        '[[package]]\nname = "pyright"\nversion = "1.1.400"\n\n'
        '[[package]]\nname = "ruff"\nversion = "0.11.0"\n'
    )


def package_lock(pyright: str = '1.1.400') -> str:
    """The workspace's package-lock.json, locking pyright at *pyright*."""
    return (
        '{"name": "gate", "lockfileVersion": 3, "packages": {"": {"name": "gate"}, '
        f'"node_modules/pyright": {{"version": "{pyright}"}}}}}}\n'
    )


def _module_config(prefix: str, *, never: bool = False) -> str:
    marker = f'"${MARKERS_ENV}"'
    return (
        f'test_command: pytest {prefix}/tests -q\n'
        f"lint_command: 'echo {prefix}:lint >> {marker}'\n"
        f"type_check_command: 'echo {prefix}:type >> {marker}'\n"
        + ('verify_cache: never\n' if never else '')
    )


def _leg_conftest(prefix: str) -> str:
    """A conftest leaving ``<prefix>:test`` in the markers file once, when any test of the module runs."""
    return (
        'import os\n\nimport pytest\n\n\n'
        "@pytest.fixture(scope='session', autouse=True)\n"
        'def _leg_ran():\n'
        f"    with open(os.environ['{MARKERS_ENV}'], 'a') as markers:\n"
        f"        markers.write('{prefix}:test\\n')\n"
    )


def _test_prelude(prefix: str) -> str:
    """A test module's head: the repo root, and ``_ran(name)`` leaving ``<prefix>:<name>`` in the markers file."""
    return (
        'import os\nimport sys\nfrom pathlib import Path\n\nimport pytest\n\n'
        'ROOT = Path(__file__).resolve().parents[2]\n\n\n'
        f"def _ran(name):\n    with open(os.environ['{MARKERS_ENV}'], 'a') as markers:\n"
        f"        markers.write(f'{prefix}:{{name}}\\n')\n\n\n"
    )


def _alpha_tests(control: Path) -> str:
    """alpha's tests: t1 runs a.f, t2 runs b.g, t3 reads plans/x.yaml, flag reads
    plans/alpha_flag.txt, and the repo_state control reads *control*, outside the repo."""
    return (
        _test_prelude('alpha')
        + "sys.path.insert(0, str(ROOT / 'alpha' / 'src'))\n\n"
        'import alpha.a  # noqa: E402\nimport alpha.b  # noqa: E402\nimport alpha.c  # noqa: E402\n\n'
        f'CONTROL = Path({str(control)!r})\n\n\n'
        "def test_t1():\n    _ran('t1')\n    assert alpha.a.f() == 1\n\n\n"
        "def test_t2():\n    _ran('t2')\n    assert alpha.b.g() == 2\n\n\n"
        "def test_t3():\n    _ran('t3')\n    assert (ROOT / 'plans' / 'x.yaml').read_text()\n\n\n"
        f"def test_flag():\n    _ran('flag')\n    assert (ROOT / 'plans' / 'alpha_flag.txt').read_text() == {_GREEN!r}\n\n\n"
        '@pytest.mark.repo_state\n'
        f"def test_control():\n    _ran('control')\n    assert CONTROL.read_text() == {_GREEN!r}\n"
    )


_BETA_TESTS = (
    _test_prelude('beta')
    + "def test_marker():\n    _ran('marker')\n\n\n"
    f"def test_flag():\n    _ran('flag')\n    assert (ROOT / 'plans' / 'beta_flag.txt').read_text() == {_GREEN!r}\n"
)

_GUARD_TESTS = (
    _test_prelude(NEVER_MODULE)
    + "def test_every_plan_is_text():\n    _ran('sweep')\n"
    "    for path in sorted((ROOT / 'plans').iterdir()):\n        path.read_text(encoding='utf-8')\n"
)

_ROOT_FILES = {
    '.gitignore': ''.join(f'{name}/\n' for name in (
        '.task', '.pytest_cache', '__pycache__', '.venv', 'data', '.worktrees',
        '.df-verify-cache-audit', '.df-verify-cache-record',
    )),
    'pyproject.toml': '[tool.uv.workspace]\nmembers = ["alpha", "beta"]\n',
    'uv.lock': uv_lock(),
    'package-lock.json': package_lock(),
    ROOT_CONFIG: (
        'project_root: "${PROJECT_ROOT:.}"\n'
        'merge_verify_workspace: true\nmerge_verify_breadth: full\nverify_cold_preprovision_command: ""\n'
        'test_command: pytest\nlint_command: ruff check\ntype_check_command: pyright\n'
    ),
    'plans/x.yaml': 'x: 1\n',
    'plans/alpha_flag.txt': _GREEN,
    'plans/beta_flag.txt': _GREEN,
}

_MODULE_FILES = {
    'alpha/pyproject.toml': '[project]\nname = "alpha"\nversion = "0"\n',
    'alpha/orchestrator.yaml': _module_config('alpha'),
    'alpha/src/alpha/__init__.py': 'A = 1\n',
    'alpha/src/alpha/a.py': 'def f():\n    return 1\n',
    'alpha/src/alpha/b.py': 'def g():\n    return 2\n',
    'alpha/src/alpha/c.py': 'def h():\n    return 3\n',
    'alpha/tests/conftest.py': _leg_conftest('alpha'),
    'beta/pyproject.toml': '[project]\nname = "beta"\nversion = "0"\ndependencies = ["alpha>=0"]\n',
    'beta/orchestrator.yaml': _module_config('beta'),
    'beta/src/beta/__init__.py': 'B = 1\n',
    'beta/tests/conftest.py': _leg_conftest('beta'),
    'beta/tests/test_beta.py': _BETA_TESTS,
    f'{NEVER_MODULE}/orchestrator.yaml': _module_config(NEVER_MODULE, never=True),
    f'{NEVER_MODULE}/tests/conftest.py': _leg_conftest(NEVER_MODULE),
    f'{NEVER_MODULE}/tests/test_guards.py': _GUARD_TESTS,
}


def gate_seed(control: Path) -> RepoSeed:
    """The gate workspace, its repo_state test reading the control file *control*."""
    files = {
        **plugin_seed_files(), **_ROOT_FILES, **_MODULE_FILES,
        'alpha/tests/test_alpha.py': _alpha_tests(control),
    }
    return RepoSeed(files=tuple(files.items()), message='verify cache integration gate workspace')


def children_cpu_seconds() -> float:
    """The CPU time this process's reaped children (and theirs) have spent, user plus system."""
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


@dataclass(frozen=True)
class GateWorkspace:
    """A built gate workspace: its repo and registry, and drivers running real verifies against them."""

    repo: Path
    markers: Path
    control: Path
    loaded: OrchestratorConfig
    registry: Registry
    store: EventStore
    code: str

    @classmethod
    async def build(cls, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> GateWorkspace:
        repo, control, markers = tmp_path / 'repo', tmp_path / 'control.txt', tmp_path / 'markers.txt'
        control.write_text(_GREEN)
        build_repo(repo, gate_seed(control))
        pin_interpreter(repo, INTERPRETER)
        use_real_legs(tmp_path, monkeypatch, markers)
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(repo))
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(repo / ROOT_CONFIG))
        loaded = load_config(repo / ROOT_CONFIG)
        assert set(loaded.module_configs_or_empty) == {*KEYED_MODULES, NEVER_MODULE}, loaded.module_configs_or_empty
        return cls(
            repo, markers, control, loaded, Registry(registry_db_path(repo)),
            EventStore(tmp_path / 'runs.db', run_id='r'), await gate_code(),
        )

    @property
    def modules(self) -> list[ModuleConfig]:
        return list(self.loaded.module_configs_or_empty.values())

    def config(self, modes: VerifyCacheConfig = ON_MODES) -> OrchestratorConfig:
        return self.loaded.model_copy(update={'verify_cache': modes})

    async def merge(self, modes: VerifyCacheConfig = ON_MODES) -> VerifyResult:
        """A merge gate at HEAD through a local pool deciding against, and recording into, the registry."""
        clear_markers(self.markers)
        config = self.config(modes)
        pool = merge_pool(self.repo, config, self.modules, self.registry, self.store, code=self.code)
        return await pool.dispatch(head_of(self.repo), build_merge_verify_spec(config, self.modules, None))

    async def merge_on_own_time(self, modes: VerifyCacheConfig = ON_MODES) -> tuple[VerifyResult, float]:
        """:meth:`merge`, and the CPU seconds its legs spent."""
        before = children_cpu_seconds()
        result = await self.merge(modes)
        return result, children_cpu_seconds() - before

    async def recorded_gate(self, modes: VerifyCacheConfig = ON_MODES) -> VerifyResult:
        """A green merge gate at HEAD that recorded every keyed unit's green."""
        result = await self.merge(modes)
        assert result.passed, result.summary
        assert set(await self.entries(result)) == KEYED_UNITS
        return result

    def commit(self, path: str, text: str) -> None:
        commit_edit(self.repo, path, text)

    def repin(self, version_info: str) -> None:
        """Run the checkout under interpreter *version_info*, its tree unchanged."""
        pin_interpreter(self.repo, version_info)

    def bump_pyright(self, version: str) -> None:
        self.commit('package-lock.json', package_lock(version))

    def touch_uv_lock(self) -> None:
        """Commit a uv.lock whose blob moves while every locked tool stays put."""
        self.commit('uv.lock', uv_lock(revision=2))

    def ran_legs(self, module: str) -> set[str]:
        """Which legs of *module* ran since the last verify started."""
        return {leg for marker in ran_legs(self.markers) for prefix, _, leg in [marker.partition(':')]
                if prefix == module and leg in _LEGS}

    def events(self) -> list[dict]:
        return self.store.fetch_events_by_type(EventType.merge_verify)

    async def entries(self, result: VerifyResult) -> dict[str, Entry]:
        return await entries_for(self.registry, result)
