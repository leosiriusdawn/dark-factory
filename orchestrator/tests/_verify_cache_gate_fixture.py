"""The workspace the verify-result cache's integration gate verifies, and the drivers
that run the real verify-cache entry points against it."""

from __future__ import annotations

import contextlib
import io
import os
import resource
import shlex
import sqlite3
import sys
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import RepoSeed, build_repo
from _lane_episode_fakes import Clock, FakeLedgerClient
from _offline_lane_drive import await_lane_passes
from _verify_cache_fixtures import (
    MARKERS_ENV,
    ON_MODES,
    clear_markers,
    commit_edit,
    entries_for,
    gate_code,
    head_of,
    merge_gate,
    merge_pool,
    module_units,
    pin_interpreter,
    ran_legs,
    record_outcome,
    record_run,
    task_verify,
    units_by_id,
    use_real_legs,
    workspace_git,
)
from _verify_cache_plugin_fixture import plugin_seed_files
from _verify_cache_remote_host import RemoteHost
from df_verify_cache_plugin import ENFORCE_ENV
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.config import (
    FusedMemoryConfig,
    GitConfig,
    LaneCommand,
    ModuleConfig,
    OrchestratorConfig,
    VerifyCacheConfig,
    load_config,
)
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.offline_lane import OfflineLaneWorker
from orchestrator.offline_lane_pass import lane_pass_outcome_hooks
from orchestrator.verify import VerifyResult
from orchestrator.verify_cache.audit_hook import AUDIT_ESCALATION_SENTINEL
from orchestrator.verify_cache.audit_run import AUDIT_COMMAND
from orchestrator.verify_cache.record_run import run_record
from orchestrator.verify_cache.recorder import RecordOutcome
from orchestrator.verify_cache.registry import Entry, PolicyState, Registry, registry_db_path
from orchestrator.verify_cache.replay import CacheAccess
from orchestrator.verify_evidence import Leg, module_leg_name
from orchestrator.verify_runner import VerifyRunnerPool, build_merge_verify_spec

#: The workspace members, whose units the cache keys and records.
KEYED_MODULES = ('alpha', 'beta')
#: The repo-wide guard module: no workspace member, and ``verify_cache: never``.
NEVER_MODULE = 'guards'
KEYED_UNITS = frozenset(unit_id for module in KEYED_MODULES for unit_id in module_units(module))
#: The interpreter every checkout that keys the workspace runs under.
INTERPRETER = '3.13.9.final.0'
ROOT_CONFIG = 'dark-factory-orchestrator.yaml'

_LEGS = frozenset(leg.value for leg in Leg)
#: The markers file, as a leg command names it.
_MARKERS = f'"${MARKERS_ENV}"'
_GREEN = 'green\n'
#: The busy timeout row 10's registry handle sets. It does not bound the handle's first statement:
#: verify_cache/registry.py::_open issues ``PRAGMA journal_mode=WAL`` before ``busy_timeout``, so
#: ``sqlite3.connect``'s default 5 s timeout governs that wait, and row 10 sits through it.
_LOCKED_BUSY_TIMEOUT_MS = 50
#: A remote host whose own config leaves the cache off: it acts only under the view it is shipped.
_HOST_OFF = VerifyCacheConfig()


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


def _module_config(prefix: str, *, never: bool = False, leg_checker: str = '') -> str:
    """*prefix*'s module config: each lint and type leg leaves its marker, then runs *leg_checker*
    with the leg's name when one is given."""
    lint, type_check = (
        f'echo {prefix}:{leg} >> {_MARKERS}' + (f' && {leg_checker} {leg}' if leg_checker else '')
        for leg in (Leg.LINT, Leg.TYPE)
    )
    return (
        f'test_command: pytest {prefix}/tests -q\n'
        f"lint_command: '{lint}'\n"
        f"type_check_command: '{type_check}'\n"
        + ('verify_cache: never\n' if never else '')
    )


def _leg_flag_path(leg: str) -> str:
    """alpha's *leg* flag: a file outside alpha's subtree and the root blobs that alpha's leg
    reads through its checker, so its module key never names it."""
    return f'plans/alpha_{leg}_flag.txt'


#: alpha's leg checker, under alpha/: green only while the flag of the leg named by its argument reads ``green``.
_ALPHA_LEG_CHECKER = 'alpha/leg_flag.sh'
_ALPHA_LEG_CHECKER_SCRIPT = f'test "$(cat {_leg_flag_path("$1")})" = green\n'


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
        'import os\nimport subprocess\nimport sys\nfrom pathlib import Path\n\nimport pytest\n\n'
        'ROOT = Path(__file__).resolve().parents[2]\n\n\n'
        f"def _ran(name):\n    with open(os.environ['{MARKERS_ENV}'], 'a') as markers:\n"
        f"        markers.write(f'{prefix}:{{name}}\\n')\n\n\n"
    )


_ALPHA_T1 = "def test_t1():\n    _ran('t1')\n    assert alpha.a.f() == 1\n"
_ALPHA_T1_CALLS_C = _ALPHA_T1 + '    assert alpha.c.h() == 3\n'
#: A test reading repository state it cannot key: it spawns git in the repo, with no repo_state mark.
_ALPHA_T4 = (
    "def test_t4():\n    _ran('t4')\n"
    "    subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=ROOT, check=True, capture_output=True)\n"
)
_ALPHA_T5 = "def test_t5():\n    _ran('t5')\n"


def _alpha_tests(control: Path, *, t1: str = _ALPHA_T1, extra: tuple[str, ...] = ()) -> str:
    """alpha's tests: *t1* (by default it runs a.f), t2 runs b.g, t3 reads plans/x.yaml, flag
    reads plans/alpha_flag.txt, the repo_state control reads *control*, outside the repo; then *extra*."""
    tests = (
        t1,
        "def test_t2():\n    _ran('t2')\n    assert alpha.b.g() == 2\n",
        "def test_t3():\n    _ran('t3')\n    assert (ROOT / 'plans' / 'x.yaml').read_text()\n",
        f"def test_flag():\n    _ran('flag')\n    assert (ROOT / 'plans' / 'alpha_flag.txt').read_text() == {_GREEN!r}\n",
        f"@pytest.mark.repo_state\ndef test_control():\n    _ran('control')\n    assert CONTROL.read_text() == {_GREEN!r}\n",
        *extra,
    )
    return (
        _test_prelude('alpha')
        + "sys.path.insert(0, str(ROOT / 'alpha' / 'src'))\n\n"
        'import alpha.a  # noqa: E402\nimport alpha.b  # noqa: E402\nimport alpha.c  # noqa: E402\n\n'
        f'CONTROL = Path({str(control)!r})\n\n\n'
        + '\n\n'.join(tests)
    )


#: An alpha test red on its first run in the checkout and green on its isolated re-run:
#: the mark it leaves beside itself is untracked, so no key sees it.
_FLAKY_TEST = (
    'from pathlib import Path\n\n'
    "_MARK = Path(__file__).with_name('.flaky.ran')\n\n\n"
    'def test_flaky():\n    first = not _MARK.exists()\n    _MARK.touch()\n'
    "    assert not first, 'red on its first run, green on its isolated re-run'\n"
)

#: Once junitxml has written its report, drop the first testcase from it: the session exits 0
#: with one test fewer in its junit than pytest collected.
_TRUNCATING_HOOK = (
    '\n\ndef pytest_unconfigure(config):\n'
    '    import xml.etree.ElementTree as ElementTree\n\n'
    "    xmlpath = getattr(config.option, 'xmlpath', None)\n"
    '    if not xmlpath or not os.path.exists(xmlpath):\n        return\n'
    '    report = ElementTree.parse(xmlpath)\n'
    "    for suite in report.iter('testsuite'):\n"
    "        case = suite.find('testcase')\n"
    '        if case is not None:\n            suite.remove(case)\n            break\n'
    '    report.write(xmlpath)\n'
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
        f"test_command: pytest\nlint_command: 'echo root:lint >> {_MARKERS}'\n"
        f"type_check_command: 'echo root:type >> {_MARKERS}'\n"
    ),
    'plans/x.yaml': 'x: 1\n',
    'plans/alpha_flag.txt': _GREEN,
    'plans/beta_flag.txt': _GREEN,
    **{_leg_flag_path(leg): _GREEN for leg in (Leg.LINT, Leg.TYPE)},
}

_MODULE_FILES = {
    'alpha/pyproject.toml': '[project]\nname = "alpha"\nversion = "0"\n',
    'alpha/orchestrator.yaml': _module_config('alpha', leg_checker=f'sh {_ALPHA_LEG_CHECKER}'),
    _ALPHA_LEG_CHECKER: _ALPHA_LEG_CHECKER_SCRIPT,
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


def replayed_tests(result: VerifyResult, module: str) -> dict[str, int]:
    """The evidence each replayed test of *module* cites in *result*, by test name; empty with no tally."""
    tally = units_by_id(result)[module_leg_name(module, Leg.TEST)].tests
    return {} if tally is None else {hit.nodeid.rpartition('::test_')[2]: hit.evidence_event_id for hit in tally.hits}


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
        pool = merge_pool(self.repo, self.config(modes), self.modules, self.registry, self.store, code=self.code)
        return await self.dispatch(pool, modes)

    async def land(self, modes: VerifyCacheConfig = ON_MODES) -> tuple[VerifyResult, str]:
        """Land HEAD: a merge gate through the pool, which records what that landing consumed; its result and sha."""
        sha = head_of(self.repo)
        return await self.merge(modes), sha

    async def dispatch(self, pool: VerifyRunnerPool, modes: VerifyCacheConfig = ON_MODES) -> VerifyResult:
        """A merge gate at HEAD through *pool*."""
        clear_markers(self.markers)
        spec = build_merge_verify_spec(self.config(modes), self.modules, None)
        return await pool.dispatch(head_of(self.repo), spec)

    def add_remote_host(self, *, interpreter: str = INTERPRETER, modes: VerifyCacheConfig = _HOST_OFF) -> RemoteHost:
        """Create host R: a second checkout of the repo, outside it, running under *interpreter* and
        verifying under the loaded config with its own host *modes*. A workspace has room for one."""
        checkout = self.repo.parent / 'remote'
        workspace_git(self.repo, 'worktree', 'add', '-q', '--detach', str(checkout))
        pin_interpreter(checkout, interpreter)
        return RemoteHost(checkout, modes, self.loaded.model_copy(update={'project_root': checkout}))

    def remote_pool(self, host: RemoteHost, modes: VerifyCacheConfig) -> VerifyRunnerPool:
        """A pool of *host* alone, shipping it views of the registry and recording into it under the dispatcher's *modes*."""
        return host.pool(self.repo, self.registry, self.store, modes, task_id='5658')

    async def merge_unrecorded(self, access: CacheAccess, modes: VerifyCacheConfig = ON_MODES) -> VerifyResult:
        """A merge gate at HEAD deciding through *access*, with no pool to consume or record."""
        clear_markers(self.markers)
        return await merge_gate(self.repo, self.config(modes), self.modules, access)

    def access(self) -> CacheAccess:
        """How a local verify reaches the registry, under the gate's code identity."""
        return CacheAccess(self.registry, self.code)

    async def record_outcome(self, result: VerifyResult) -> RecordOutcome:
        """Record *result*'s admitted greens through the real recorder, keeping what it said."""
        return await record_outcome(self.registry, result, sha=head_of(self.repo))

    async def record_tests(self) -> None:
        """Record every recordable module's tests at HEAD, as the lane's record-run command does."""
        report = io.StringIO()
        with contextlib.redirect_stdout(report):
            rc = await run_record(self.repo, self.config(), self.repo.parent / 'record-logs', self.registry)
        assert rc == 0, report.getvalue()

    def ran_tests(self, module: str) -> set[str]:
        """Which of *module*'s tests ran since the last verify started, by name (``t1``, ``flag``...)."""
        return {name for marker in ran_legs(self.markers) for prefix, _, name in [marker.partition(':')]
                if prefix == module and name not in _LEGS}

    def enforcing(self) -> OrchestratorConfig:
        """The loaded config, its legs failing a test that reads repository state without the repo_state mark."""
        return self.config().model_copy(update={'verify_env': {ENFORCE_ENV: '1'}})

    def add_unmarked_git_test(self) -> None:
        self._commit_alpha_tests(extra=(_ALPHA_T4,))

    def add_new_test(self) -> None:
        self._commit_alpha_tests(extra=(_ALPHA_T5,))

    def edit_t1_to_call_c(self) -> None:
        self._commit_alpha_tests(t1=_ALPHA_T1_CALLS_C)

    def _commit_alpha_tests(self, *, t1: str = _ALPHA_T1, extra: tuple[str, ...] = ()) -> None:
        self.commit('alpha/tests/test_alpha.py', _alpha_tests(self.control, t1=t1, extra=extra))

    def arm_flaky(self) -> None:
        self.commit('alpha/tests/test_flaky.py', _FLAKY_TEST)

    def arm_truncation(self) -> None:
        self.commit('alpha/tests/conftest.py', _leg_conftest('alpha') + _TRUNCATING_HOOK)

    async def task(self, task_files: list[str], config: OrchestratorConfig | None = None) -> VerifyResult:
        """A task verify of *task_files* at HEAD under *config* (the loaded one, cache on), as the
        workflow runs one, deciding against the registry."""
        clear_markers(self.markers)
        (self.repo / '.task').mkdir(exist_ok=True)
        return await task_verify(self.repo, config or self.config(), self.modules, self.access(), task_files)

    async def record(self, result: VerifyResult) -> dict[str, Entry]:
        """Record a green task verify's admitted greens, as the workflow does."""
        return await record_run(self.registry, result)

    @contextmanager
    def locked_registry(self) -> Iterator[CacheAccess]:
        """A cache access whose every registry read meets the registry file held locked by another connection."""
        with closing(sqlite3.connect(self.registry.path, isolation_level=None)) as holder:
            holder.execute('PRAGMA locking_mode=EXCLUSIVE')
            holder.execute('BEGIN EXCLUSIVE')
            yield CacheAccess(Registry(self.registry.path, busy_timeout_ms=_LOCKED_BUSY_TIMEOUT_MS), self.code)

    async def disable(self, until: datetime, reason: str) -> None:
        """Trip the kill switch until *until*, through the registry's own writer."""
        now = datetime.now(UTC)
        await self.registry.write_policy_state(PolicyState(
            disabled_until=until, reason=reason, streak=2, leaks=('leak-1', 'leak-2'), updated_at=now,
        ))

    def flag(self, module: str, value: str) -> None:
        """Commit *module*'s data flag, which its flag test requires to read ``green``."""
        self.flags(**{module: value})

    def leg_flag(self, leg: Leg, value: str) -> None:
        """Commit alpha's *leg* flag, which alpha's *leg* leg requires to read ``green``."""
        self.commit(_leg_flag_path(leg), f'{value}\n')

    def flags(self, **values: str) -> None:
        """Commit each named module's data flag, all in one commit."""
        paths = [f'plans/{module}_flag.txt' for module in values]
        for path, value in zip(paths, values.values(), strict=True):
            (self.repo / path).write_text(f'{value}\n')
        workspace_git(self.repo, 'add', *paths)
        workspace_git(self.repo, 'commit', '-q', '-m', f'flags {values}')

    async def merge_on_own_time(self, modes: VerifyCacheConfig = ON_MODES) -> tuple[VerifyResult, float]:
        """:meth:`merge`, and the CPU seconds its legs spent."""
        before = children_cpu_seconds()
        result = await self.merge(modes)
        return result, children_cpu_seconds() - before

    async def recorded_gate(self, modes: VerifyCacheConfig = ON_MODES) -> VerifyResult:
        """A green merge gate at HEAD that recorded every keyed unit's green."""
        result = await self.merge(modes)
        assert result.passed, result.summary
        assert set(await self.entries(result)) >= KEYED_UNITS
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


#: The project a lane pass files its flake-ledger rows under.
_LANE_PROJECT_ID = 'verify_cache_gate'
#: Above every audit row's timeout, so only the merge-landed trigger arms a pass.
_LANE_POLL_OUT_OF_REACH_SECS = 3600.0


def audit_lane_command() -> LaneCommand:
    """Production's verify-cache-audit command, under this interpreter and without the test
    process's own ORCH_* settings, which would otherwise outrank the audited tree's config."""
    unset = ' '.join(f'-u {name}' for name in sorted(os.environ) if name.startswith('ORCH_'))
    return LaneCommand(
        name=AUDIT_COMMAND, cwd='.', fix_task_priority='high', confirm_appends_ids=True,
        command=(
            f'env {unset} DF_VERIFY_CACHE=off PROJECT_ROOT="$PWD" {shlex.quote(sys.executable)} '
            f'-m orchestrator.cli verify-cache audit-run --config {ROOT_CONFIG}'
        ),
    )


@dataclass(frozen=True)
class GateLane:
    """The offline lane auditing the gate workspace's main: a real worker running the audit
    command, its red passes handed to the production pass-outcome hooks."""

    repo: Path
    worker: OfflineLaneWorker
    client: FakeLedgerClient
    queue: EscalationQueue
    clock: Clock

    @classmethod
    def build(cls, gate: GateWorkspace) -> GateLane:
        scratch = gate.repo.parent
        config = OrchestratorConfig(
            project_root=gate.repo,
            git=GitConfig(
                main_branch='main', worktree_dir='.worktrees', push_after_advance=False,
                offline_lane_legacy_numeric_enabled=False, offline_lane_commands=[audit_lane_command()],
                offline_lane_poll_interval_secs=_LANE_POLL_OUT_OF_REACH_SECS,
            ),
            fused_memory=FusedMemoryConfig(project_id=_LANE_PROJECT_ID),
        )
        client, queue, clock = FakeLedgerClient([]), EscalationQueue(scratch / 'escalations'), Clock()
        worker = OfflineLaneWorker(
            GitOps(config.git, gate.repo), config, lock_path=scratch / 'offline_lane.lock',
            task_client=client, escalation_queue=queue,
            pass_outcome_hooks=lane_pass_outcome_hooks(config, queue), now=clock,
        )
        return cls(gate.repo, worker, client, queue, clock)

    async def audit_pass(self, *, minutes: float = 30) -> None:
        """One full lane pass at main's head, *minutes* after the last, as a landing triggers it."""
        self.clock.advance(minutes=minutes)
        head = head_of(self.repo)
        await self.worker.on_post_merge('5658', head, head)
        await await_lane_passes(self.worker, 1)

    @property
    def filed(self) -> list[dict[str, Any]]:
        """The arguments of every fix task the lane filed."""
        return self.client.submitted

    def blockers(self) -> list[Escalation]:
        """The pending kill-switch blockers the audit filed."""
        return self.queue.get_by_task(AUDIT_ESCALATION_SENTINEL, status='pending', level=2)
