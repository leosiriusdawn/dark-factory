"""`orchestrator verify-cache observe-run`: the observed pass, one a day, with an unobserved re-run of what
failed under observation (plans/verify-result-cache-prd-a7-per-test.md leaf O6b, task 13323).

The command is driven through its public coroutine with fakes at every process boundary and an
injected clock. Fixtures are module-local: a test file never imports from another test file.
"""

from __future__ import annotations

import asyncio
import json
import os
import shlex
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import click
import df_verify_cache_plugin as plugin
import pytest
import yaml
from _git_checkouts import main_checkout_with_lane
from _shipped_config import REPO_ROOT, shipped_config
from click.testing import CliRunner

from orchestrator.cli import main, verify_cache_observe_run_cmd
from orchestrator.config import LaneCommand, ModuleConfig, OrchestratorConfig, load_config
from orchestrator.offline_lane_records import EndedBy
from orchestrator.predicate_output import PREDICATE_NOTE_MAX_PAYLOAD_CHARS
from orchestrator.verify import FailureKind, PytestFailure, parse_pytest_failures
from orchestrator.verify_cache import observed_pass
from orchestrator.verify_cache.audit_run import ModuleRun
from orchestrator.verify_cache.modes import VERIFY_CACHE_ENV, CacheMode
from orchestrator.verify_cache.observation_store import (
    OBSERVED_PASS_PREFIX,
    CpuTimes,
    ModuleNotRun,
    ModulePass,
    NotRunReason,
    ObservationStore,
    Observed,
    PassObservation,
    PassRecord,
    PassRun,
    SecondRun,
    Shim,
    ShimBuilt,
    ShimNotBuilt,
    StoreMissing,
    TestRef,
    Unusable,
    Usable,
    observation_dir,
    store_of,
    usability,
)
from orchestrator.verify_cache.observed_pass import (
    EXIT_COULD_NOT_RUN,
    ObservedPassInputs,
    ObservedPassSeams,
    RerunResult,
    observe_run,
)

_START = datetime(2026, 12, 11, 4, 0, tzinfo=UTC)
_EVERY_HOURS = 24.0
_MODULES = ('alpha', 'beta', 'tests/scripts')
_HEAD = 'e' * 40
_LANE_BOUND_SECS = 28800.0
_MODULE_LIMIT_SECS = 600.0


_PLACEHOLDER_COMMAND = 'false  # placeholder: the fake leg runner never runs it'


def _config(
    root: Path,
    *,
    lane_bound: float = _LANE_BOUND_SECS,
    module_limits: dict[str, float] | None = None,
    test_command: str = _PLACEHOLDER_COMMAND,
) -> OrchestratorConfig:
    """A project at *root* with placeholder modules alpha, beta and tests/scripts, loaded from its own yaml."""
    root.mkdir(parents=True, exist_ok=True)
    config_path = root / 'dark-factory-orchestrator.yaml'
    config_path.write_text(yaml.safe_dump({
        'project_root': str(root),
        'verify_command_timeout_secs': _MODULE_LIMIT_SECS,
        'verify_env': {'OBSERVED_SHARED': 'top'},
        'git': {'offline_lane_run_timeout_secs': lane_bound},
    }))
    for prefix in _MODULES:
        directory = root / prefix
        directory.mkdir(parents=True, exist_ok=True)
        declared: dict[str, object] = {'test_command': test_command}
        if module_limits and prefix in module_limits:
            declared['verify_command_timeout_secs'] = module_limits[prefix]
        (directory / 'orchestrator.yaml').write_text(yaml.safe_dump(declared))
    return load_config(config_path)


class _Clock:
    """The command's clock, moved only by the test and by the fakes."""

    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


@dataclass(frozen=True)
class _Leg:
    """How one scripted observed leg goes."""

    rc: int = 0
    ended: EndedBy = EndedBy.EXIT
    failures: tuple[str, ...] = ()
    observe: bool = True
    seconds: float = 60.0


@dataclass(frozen=True)
class _LegCall:
    module: str
    env: dict[str, str]
    timeout: float
    log_dir: Path


@dataclass
class _Legs:
    """The fake observed-leg runner: records each call, advances the clock, leaves an observation file when scripted to.

    A module's ``queued`` legs are used first, one per call, then its ``script`` leg.
    """

    clock: _Clock
    script: dict[str, _Leg] = field(default_factory=dict)
    queued: dict[str, list[_Leg]] = field(default_factory=dict)
    calls: list[_LegCall] = field(default_factory=list)
    on_call: Callable[[_LegCall], None] | None = None

    async def __call__(self, mc: ModuleConfig, env: dict[str, str], timeout: float, log_dir: Path) -> ModuleRun:
        call = _LegCall(mc.prefix, dict(env), timeout, log_dir)
        self.calls.append(call)
        queue = self.queued.get(mc.prefix)
        leg = queue.pop(0) if queue else self.script.get(mc.prefix, _Leg())
        self.clock.advance(leg.seconds)
        observe_dir = Path(env[observed_pass.OBSERVE_DIR_ENV])
        if leg.observe:
            (observe_dir / 'observations-gw0.jsonl').write_text('{}\n')
        if self.on_call is not None:
            self.on_call(call)
        failures = tuple(PytestFailure(test, FailureKind.FAILED, 'AssertionError') for test in leg.failures)
        return ModuleRun(
            mc.prefix, leg.rc, leg.ended, failures, log_dir / f'{mc.prefix.replace("/", "--")}.log',
            cpu=CpuTimes(1.0, 0.5),
        )

    @property
    def modules(self) -> list[str]:
        return [call.module for call in self.calls]


@dataclass
class _Provision:
    clock: _Clock
    result: bool = True
    seconds: float = 120.0
    calls: int = 0

    async def __call__(self) -> bool:
        self.calls += 1
        self.clock.advance(self.seconds)
        return self.result


@dataclass
class _Shim:
    result: Callable[[Path], Shim] = lambda directory: ShimBuilt(directory / 'shim.so')
    calls: list[Path] = field(default_factory=list)

    def __call__(self, directory: Path) -> Shim:
        self.calls.append(directory)
        return self.result(directory)


@dataclass(frozen=True)
class _RerunCall:
    refs: tuple[TestRef, ...]
    limit: float
    log_dir: Path


@dataclass
class _Rerun:
    """The fake unobserved re-run: records each call and returns what the test scripted."""

    respond: Callable[[Sequence[TestRef]], RerunResult] = lambda refs: RerunResult((), ())
    calls: list[_RerunCall] = field(default_factory=list)

    async def __call__(self, refs: Sequence[TestRef], limit: float, log_dir: Path) -> RerunResult:
        self.calls.append(_RerunCall(tuple(refs), limit, log_dir))
        return self.respond(refs)


class _Harness:
    """One project, its store and the fakes, kept across calls so a test can run several passes.

    conftest's autouse ``_isolate_orch_config`` pins ``ORCH_PROJECT_ROOT`` to ``tmp_path``, so the tree IS ``tmp_path``.
    """

    def __init__(self, tmp_path: Path, config: OrchestratorConfig | None = None) -> None:
        self.tree = tmp_path
        self.config = config if config is not None else _config(self.tree)
        self.store: ObservationStore | StoreMissing = ObservationStore(tmp_path / 'store')
        self.clock = _Clock(_START)
        self.legs = _Legs(self.clock)
        self.provision = _Provision(self.clock)
        self.shim = _Shim()
        self.rerun = _Rerun()

    @property
    def root(self) -> Path:
        assert isinstance(self.store, ObservationStore)
        return self.store.root

    def run(self) -> int:
        inputs = ObservedPassInputs(self.tree, self.config, self.store, _EVERY_HOURS)
        seams = ObservedPassSeams(
            clock=self.clock, head=lambda: _HEAD, provision=self.provision, build_shim=self.shim,
            run_leg=self.legs, rerun=self.rerun,
        )
        return asyncio.run(observe_run(inputs, seams))

    def records(self) -> tuple[PassRecord, ...]:
        assert isinstance(self.store, ObservationStore)
        return self.store.records()

    def pass_dirs(self) -> list[Path]:
        if not self.root.is_dir():
            return []
        return sorted(path for path in self.root.iterdir() if path.name.startswith(OBSERVED_PASS_PREFIX))

    @property
    def first_calls(self) -> list[_LegCall]:
        """The leg calls of each pass's first run, told from a weekly second run's by where they observe."""
        firsts = {observation_dir(pass_dir, PassRun.FIRST, module) for pass_dir in self.pass_dirs() for module in _MODULES}
        return [call for call in self.legs.calls if Path(call.env[observed_pass.OBSERVE_DIR_ENV]) in firsts]

    @property
    def first_modules(self) -> list[str]:
        return [call.module for call in self.first_calls]


@pytest.fixture
def harness(tmp_path: Path) -> _Harness:
    return _Harness(tmp_path)


def _out(capsys: pytest.CaptureFixture[str]) -> str:
    """The command's stdout, checked to name no failure the lane's parser could read."""
    out = capsys.readouterr().out
    assert parse_pytest_failures(out) == ()
    for line in out.splitlines():
        assert line.startswith('# ')
    return out


class TestAFirstPass:
    def test_an_empty_store_runs_every_module_once_and_writes_a_usable_observed_record(
        self, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        assert harness.run() == 0
        assert harness.first_modules == list(_MODULES)
        [record] = harness.records()
        assert record.observed is Observed.YES
        assert record.head == _HEAD
        assert record.started_at == _START
        assert [module.module for module in record.modules] == list(_MODULES)
        assert isinstance(usability(record), Usable)
        out = _out(capsys)
        [pass_dir] = harness.pass_dirs()
        assert str(pass_dir) in out
        for module in _MODULES:
            assert module in out
        assert 'not run: none' in out
        assert 'failed only under observation: 0' in out


class TestDue:
    def test_a_usable_pass_inside_the_interval_makes_the_next_call_say_when_it_is_due_and_do_nothing(
        self, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        assert harness.run() == 0
        capsys.readouterr()
        dirs = list(harness.root.iterdir())
        harness.clock.now = _START + timedelta(hours=23)

        assert harness.run() == 0

        out = _out(capsys)
        [line] = out.splitlines()
        assert 'not due' in line
        assert (_START + timedelta(hours=_EVERY_HOURS)).isoformat() in line
        assert harness.provision.calls == 1
        assert len(harness.shim.calls) == 1
        assert len(harness.first_calls) == len(_MODULES)
        assert list(harness.root.iterdir()) == dirs

    def test_a_pass_whose_modules_mostly_time_out_is_unusable_and_the_next_call_runs_again(
        self, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        timed_out = _Leg(rc=-9, ended=EndedBy.TIMEOUT, observe=False)
        harness.legs.script = {'alpha': timed_out, 'beta': timed_out}

        assert harness.run() != 0

        [record] = harness.records()
        verdict = usability(record)
        assert isinstance(verdict, Unusable)
        out = _out(capsys)
        assert 'alpha' in out
        assert 'timeout' in out
        harness.legs.script = {}
        harness.clock.now = _START + timedelta(hours=1)
        assert harness.run() == 0
        assert len(harness.records()) == 2


class TestRetryBound:
    def test_a_killed_pass_leaves_a_marker_and_the_next_call_runs(self, harness: _Harness) -> None:
        assert isinstance(harness.store, ObservationStore)
        harness.store.start_observed_pass(_START - timedelta(hours=2))
        assert harness.run() == 0
        assert harness.first_modules == list(_MODULES)

    def test_two_starts_inside_the_interval_without_a_usable_pass_reach_the_bound(
        self, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        assert isinstance(harness.store, ObservationStore)
        older = _START - timedelta(hours=5)
        harness.store.start_observed_pass(older)
        harness.store.start_observed_pass(_START - timedelta(hours=1))

        assert harness.run() == EXIT_COULD_NOT_RUN

        out = _out(capsys)
        assert 'bound' in out
        assert (older + timedelta(hours=_EVERY_HOURS)).isoformat() in out
        assert harness.provision.calls == 0
        assert harness.legs.calls == []

        harness.clock.now = older + timedelta(hours=_EVERY_HOURS, seconds=1)
        assert harness.run() == 0
        assert harness.first_modules == list(_MODULES)


def _no_leg_ran(harness: _Harness) -> None:
    assert harness.legs.calls == []


class TestCouldNotRun:
    def test_a_config_declaring_no_test_command_is_refused_before_provisioning(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        config_path = tmp_path / 'dark-factory-orchestrator.yaml'
        config_path.write_text(yaml.safe_dump({'project_root': str(tmp_path)}))
        harness = _Harness(tmp_path, load_config(config_path))
        assert harness.run() == EXIT_COULD_NOT_RUN
        assert 'declares a test command' in _out(capsys)
        assert harness.provision.calls == 0
        assert harness.pass_dirs() == []
        _no_leg_ran(harness)

    def test_a_missing_store(self, harness: _Harness, capsys: pytest.CaptureFixture[str]) -> None:
        harness.store = StoreMissing('no main checkout for /lane')
        assert harness.run() == EXIT_COULD_NOT_RUN
        assert 'no main checkout for /lane' in _out(capsys)
        assert harness.provision.calls == 0
        _no_leg_ran(harness)

    def test_a_malformed_pass_record(self, harness: _Harness, capsys: pytest.CaptureFixture[str]) -> None:
        assert isinstance(harness.store, ObservationStore)
        run_dir = harness.store.new_run_directory(_START - timedelta(days=1))
        bad = run_dir / 'pass.json'
        bad.write_text('{"format": 2}')
        assert harness.run() == EXIT_COULD_NOT_RUN
        assert str(bad) in _out(capsys)
        assert harness.provision.calls == 0
        _no_leg_ran(harness)

    def test_a_failed_provision_leaves_no_started_pass(self, harness: _Harness, capsys: pytest.CaptureFixture[str]) -> None:
        harness.provision.result = False
        assert harness.run() == EXIT_COULD_NOT_RUN
        _out(capsys)
        assert harness.pass_dirs() == []
        _no_leg_ran(harness)

    def test_a_store_root_that_is_a_file_is_found_before_any_leg(
        self, tmp_path: Path, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        blocked = tmp_path / 'blocked'
        blocked.write_text('a file where the store root should be\n')
        harness.store = ObservationStore(blocked)
        assert harness.run() == EXIT_COULD_NOT_RUN
        assert str(blocked) in _out(capsys)
        _no_leg_ran(harness)

    @pytest.mark.skipif(os.geteuid() == 0, reason='root writes into a read-only directory')
    def test_a_record_that_cannot_be_written_names_the_store(
        self, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        def lock_the_pass_directory(call: _LegCall) -> None:
            if call.module == _MODULES[-1]:
                [pass_dir] = harness.pass_dirs()
                pass_dir.chmod(0o555)

        harness.legs.on_call = lock_the_pass_directory
        try:
            assert harness.run() == EXIT_COULD_NOT_RUN
        finally:
            for pass_dir in harness.pass_dirs():
                pass_dir.chmod(0o755)
        assert str(harness.root) in _out(capsys)
        assert harness.records() == ()


class TestContract:
    @pytest.mark.parametrize('name', ['OBSERVE_ENV', 'OBSERVE_DIR_ENV', 'TRACER_SHIM_ENV'])
    def test_the_command_and_the_plugin_agree(self, name: str) -> None:
        assert getattr(observed_pass, name) == getattr(plugin, name)


class TestObservedEnvironment:
    def test_each_leg_observes_into_its_own_existing_directory_inside_the_pass_with_the_shim_and_the_cache_off(
        self, harness: _Harness,
    ) -> None:
        seen: dict[str, bool] = {}
        harness.legs.on_call = lambda call: seen.update(
            {call.module: Path(call.env[observed_pass.OBSERVE_DIR_ENV]).is_dir()},
        )
        assert harness.run() == 0
        [pass_dir] = harness.pass_dirs()
        [built] = harness.shim.calls
        observe_dirs = []
        for call in harness.legs.calls:
            observe_dir = Path(call.env[observed_pass.OBSERVE_DIR_ENV])
            observe_dirs.append(observe_dir)
            assert call.env[observed_pass.OBSERVE_ENV] == '1'
            assert observe_dir.is_absolute()
            assert observe_dir.is_relative_to(pass_dir)
            assert call.env[observed_pass.TRACER_SHIM_ENV] == str(built / 'shim.so')
            assert call.env[VERIFY_CACHE_ENV] == CacheMode.OFF.value
            assert call.env['OBSERVED_SHARED'] == 'top'
        assert len(set(observe_dirs)) == len(harness.legs.calls)
        assert seen == dict.fromkeys(_MODULES, True)

    def test_without_a_shim_every_module_is_still_observed_and_the_summary_says_children_went_untraced(
        self, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        not_built = ShimNotBuilt('no C compiler on PATH (cc, gcc, clang)')
        harness.shim.result = lambda directory: not_built
        assert harness.run() == 0
        assert harness.first_modules == list(_MODULES)
        for call in harness.legs.calls:
            assert observed_pass.TRACER_SHIM_ENV not in call.env
            assert call.env[observed_pass.OBSERVE_ENV] == '1'
        [record] = harness.records()
        assert record.observation is not None
        assert record.observation.shim == not_built
        assert isinstance(usability(record), Usable)
        out = _out(capsys)
        assert 'children not traced' in out
        assert 'no C compiler' in out


class TestObserverStart:
    def test_a_first_completed_module_with_no_observations_stops_the_pass(
        self, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        harness.legs.script = {'alpha': _Leg(observe=False)}
        assert harness.run() == EXIT_COULD_NOT_RUN
        assert harness.legs.modules == ['alpha']
        [record] = harness.records()
        assert record.observation is not None
        assert record.observation.not_run == (
            ModuleNotRun('beta', NotRunReason.STOPPED), ModuleNotRun('tests/scripts', NotRunReason.STOPPED),
        )
        assert isinstance(usability(record), Unusable)
        out = _out(capsys)
        assert 'the observer did not start in alpha' in out
        assert str(harness.legs.calls[0].log_dir) in out

    def test_a_module_whose_session_did_not_complete_does_not_stop_the_pass(self, harness: _Harness) -> None:
        harness.legs.script = {'alpha': _Leg(rc=-9, ended=EndedBy.TIMEOUT, observe=False)}
        assert harness.run() == 0
        assert harness.first_modules == list(_MODULES)

    def test_the_stop_applies_at_the_first_module_that_completed(self, harness: _Harness) -> None:
        harness.legs.script = {
            'alpha': _Leg(rc=-9, ended=EndedBy.TIMEOUT, observe=False),
            'beta': _Leg(observe=False),
        }
        assert harness.run() == EXIT_COULD_NOT_RUN
        assert harness.legs.modules == ['alpha', 'beta']
        [record] = harness.records()
        assert record.observation is not None
        assert record.observation.not_run == (ModuleNotRun('tests/scripts', NotRunReason.STOPPED),)

    def test_a_module_that_did_not_complete_but_left_observations_proves_the_observer_started(
        self, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        harness.legs.script = {'alpha': _Leg(rc=-9, ended=EndedBy.TIMEOUT), 'beta': _Leg(observe=False)}
        harness.run()
        assert harness.first_modules == list(_MODULES)
        [record] = harness.records()
        assert record.observation is not None
        assert record.observation.not_run == ()
        assert 'the observer did not start' not in _out(capsys)


class TestBudget:
    def test_each_leg_gets_its_observed_limit(self, tmp_path: Path) -> None:
        harness = _Harness(tmp_path, _config(tmp_path, module_limits={'alpha': 100.0}))
        assert harness.run() == 0
        limits = {call.module: call.timeout for call in harness.legs.calls}
        assert observed_pass.OBSERVED_LIMIT_FACTOR == 1.5
        assert limits == {'alpha': 150.0, 'beta': 1.5 * _MODULE_LIMIT_SECS, 'tests/scripts': 1.5 * _MODULE_LIMIT_SECS}

    def test_a_module_whose_limit_no_longer_fits_is_not_run_and_later_ones_that_fit_still_run(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        limits = {'alpha': 100.0, 'beta': 2000.0, 'tests/scripts': 100.0}
        provision_and_alpha = 120.0 + 60.0
        left_for_beta = 1000.0
        bound = observed_pass.PASS_MARGIN_SECS + provision_and_alpha + left_for_beta
        harness = _Harness(tmp_path, _config(tmp_path, lane_bound=bound, module_limits=limits))

        assert harness.run() == 0

        assert harness.first_modules == ['alpha', 'tests/scripts']
        [record] = harness.records()
        assert record.observation is not None
        assert record.observation.not_run == (ModuleNotRun('beta', NotRunReason.BUDGET),)
        assert 'beta (budget)' in _out(capsys)

    def test_the_next_pass_runs_what_the_last_left_not_run_or_not_completed_first(self, tmp_path: Path) -> None:
        limits = {'alpha': 100.0, 'beta': 2000.0, 'tests/scripts': 100.0}
        bound = observed_pass.PASS_MARGIN_SECS + 120.0 + 60.0 + 1000.0
        harness = _Harness(tmp_path, _config(tmp_path, lane_bound=bound, module_limits=limits))
        harness.legs.script = {'tests/scripts': _Leg(rc=-9, ended=EndedBy.TIMEOUT, observe=False)}
        assert harness.run() == EXIT_COULD_NOT_RUN
        assert harness.first_modules == ['alpha', 'tests/scripts']

        harness.config = _config(tmp_path, module_limits=limits)
        harness.legs.script = {}
        harness.legs.calls.clear()
        harness.clock.now = _START + timedelta(hours=1)
        assert harness.run() == 0
        assert harness.first_modules == ['beta', 'tests/scripts', 'alpha']


_ONE = TestRef('alpha', 'tests/test_a.py::test_one')


def _rerun_run(module: str, *, failing: Sequence[str] = (), ended: EndedBy = EndedBy.EXIT) -> ModuleRun:
    rc = -9 if ended is not EndedBy.EXIT else (1 if failing else 0)
    failures = tuple(PytestFailure(test, FailureKind.FAILED, 'AssertionError') for test in failing)
    return ModuleRun(module, rc, ended, failures, Path('/rerun') / f'{module}.log', cpu=CpuTimes(0.1, 0.0))


def _fails_again(refs: Sequence[TestRef]) -> RerunResult:
    return RerunResult(tuple(_rerun_run(ref.module, failing=[ref.test]) for ref in refs), ())


def _passes(refs: Sequence[TestRef]) -> RerunResult:
    return RerunResult(tuple(_rerun_run(ref.module) for ref in refs), ())


def _flags(record: PassRecord) -> dict[str, frozenset[TestRef]]:
    assert record.observation is not None
    return {
        name: getattr(record.observation, name)
        for name in ('failed_only_observed', 'failed_unobserved_too', 'rerun_without_verdict', 'no_longer_observed')
    }


def _only(**flags: frozenset[TestRef]) -> dict[str, frozenset[TestRef]]:
    names = ('failed_only_observed', 'failed_unobserved_too', 'rerun_without_verdict', 'no_longer_observed')
    return {name: flags.get(name, frozenset()) for name in names}


class TestRerun:
    def test_a_test_that_fails_unobserved_too_is_flagged_so(
        self, harness: _Harness, capsys: pytest.CaptureFixture[str],
    ) -> None:
        harness.legs.script = {'alpha': _Leg(rc=1, failures=(_ONE.test,))}
        harness.rerun.respond = _fails_again

        assert harness.run() == 0

        [call] = harness.rerun.calls
        assert call.refs == (_ONE,)
        assert 0 < call.limit <= _MODULE_LIMIT_SECS
        assert call.log_dir not in {leg.log_dir for leg in harness.legs.calls}
        [record] = harness.records()
        assert _flags(record) == _only(failed_unobserved_too=frozenset({_ONE}))
        out = _out(capsys)
        assert 'test_one' not in out
        assert 'failed unobserved too: 1' in out

    def test_a_test_that_passes_unobserved_is_flagged_as_failing_only_under_observation(self, harness: _Harness) -> None:
        harness.legs.script = {'alpha': _Leg(rc=1, failures=(_ONE.test,))}
        harness.rerun.respond = _passes
        assert harness.run() == 0
        [record] = harness.records()
        assert _flags(record) == _only(failed_only_observed=frozenset({_ONE}))

    def test_three_passes_in_a_row_take_the_test_out_of_the_observed_legs(
        self, harness: _Harness, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv('PYTEST_ADDOPTS', '-p no:cacheprovider')
        harness.legs.script = {'alpha': _Leg(rc=1, failures=(_ONE.test,))}
        harness.rerun.respond = _passes
        for day in range(3):
            harness.clock.now = _START + timedelta(hours=_EVERY_HOURS * day)
            assert harness.run() == 0
            assert _flags(harness.records()[-1])['failed_only_observed'] == {_ONE}
        assert len(harness.rerun.calls) == 3

        for day in (3, 4):
            harness.legs.script = {}
            harness.legs.calls.clear()
            harness.clock.now = _START + timedelta(hours=_EVERY_HOURS * day)
            assert harness.run() == 0
            alpha = next(call for call in harness.legs.calls if call.module == 'alpha')
            options = shlex.split(alpha.env['PYTEST_ADDOPTS'])
            assert options == ['-p', 'no:cacheprovider', f'--deselect={_ONE.test}']
            beta = next(call for call in harness.legs.calls if call.module == 'beta')
            assert '--deselect' not in beta.env.get('PYTEST_ADDOPTS', '')
            assert _flags(harness.records()[-1]) == _only(no_longer_observed=frozenset({_ONE}))
        assert len(harness.rerun.calls) == 3

    @pytest.mark.parametrize(
        'respond',
        [
            lambda refs: RerunResult(tuple(_rerun_run(ref.module, ended=EndedBy.TIMEOUT) for ref in refs), ()),
            lambda refs: RerunResult((), tuple(refs)),
            lambda refs: RerunResult((), ()),
        ],
        ids=['session-did-not-complete', 'unrunnable', 'no-session'],
    )
    def test_a_rerun_without_a_verdict_flags_the_test_so(
        self, harness: _Harness, respond: Callable[[Sequence[TestRef]], RerunResult],
    ) -> None:
        harness.legs.script = {'alpha': _Leg(rc=1, failures=(_ONE.test,))}
        harness.rerun.respond = respond
        assert harness.run() == 0
        [record] = harness.records()
        assert _flags(record) == _only(rerun_without_verdict=frozenset({_ONE}))

    def test_a_session_that_did_not_complete_is_never_rerun_whole(self, harness: _Harness) -> None:
        named = TestRef('beta', 'tests/test_b.py::test_two')
        harness.legs.script = {'beta': _Leg(rc=-9, ended=EndedBy.TIMEOUT, failures=(named.test,))}
        harness.rerun.respond = _fails_again
        assert harness.run() == 0
        assert harness.legs.modules.count('beta') == 1
        [record] = harness.records()
        assert ModulePass('beta', CpuTimes(1.0, 0.5), EndedBy.TIMEOUT, False) in record.modules
        assert [call.refs for call in harness.rerun.calls] == [(named,)]

    def test_a_pass_with_no_observed_failure_reruns_nothing(self, harness: _Harness) -> None:
        assert harness.run() == 0
        assert harness.rerun.calls == []

    @staticmethod
    def _legs_end_leaving(harness: _Harness, seconds_left: float) -> None:
        """alpha fails one test, then tests/scripts runs until *seconds_left* remain before the exit allowance."""
        before_last = harness.provision.seconds + 2 * _Leg().seconds
        exit_deadline = _LANE_BOUND_SECS - observed_pass.EXIT_ALLOWANCE_SECS
        harness.legs.script = {
            'alpha': _Leg(rc=1, failures=(_ONE.test,)),
            'tests/scripts': _Leg(seconds=exit_deadline - seconds_left - before_last),
        }

    def test_a_rerun_is_limited_to_what_is_left_before_the_exit_allowance_when_that_is_below_its_module_s_limit(
        self, harness: _Harness,
    ) -> None:
        self._legs_end_leaving(harness, 200.0)
        harness.rerun.respond = _passes
        assert harness.run() == 0
        [call] = harness.rerun.calls
        assert call.limit == 200.0

    def test_with_no_time_left_nothing_is_rerun_and_each_failure_is_flagged_without_a_verdict(
        self, harness: _Harness,
    ) -> None:
        self._legs_end_leaving(harness, -10.0)
        assert harness.run() == 0
        assert harness.rerun.calls == []
        [record] = harness.records()
        assert _flags(record) == _only(rerun_without_verdict=frozenset({_ONE}))



def _flagging(day: int, *refs: TestRef) -> PassRecord:
    record = _observed_record(_START + timedelta(days=day), (), frozenset())
    assert record.observation is not None
    return replace(record, observation=replace(record.observation, failed_only_observed=frozenset(refs)))


def _history(*flags: bool | None) -> tuple[PassRecord, ...]:
    """One record a day: flagging _ONE (True), not flagging it (False), or unobserved (None)."""
    return tuple(_pass_of(day, flagged) for day, flagged in enumerate(flags))


def _pass_of(day: int, flagged: bool | None) -> PassRecord:
    if flagged is None:
        return PassRecord(_HEAD, Observed.NO, _START + timedelta(days=day), (_completed('alpha'),))
    return _flagging(day, *((_ONE,) if flagged else ()))


class TestOnlyObservedStreak:
    def test_the_streak_counts_the_newest_consecutive_flagging_passes_only(self) -> None:
        assert observed_pass.only_observed_streak(_history(True, False, True, True), _ONE) == 2

    def test_the_streak_is_zero_when_the_newest_pass_did_not_flag_it(self) -> None:
        assert observed_pass.only_observed_streak(_history(True, True, False), _ONE) == 0

    def test_an_empty_history_has_no_streak(self) -> None:
        assert observed_pass.only_observed_streak((), _ONE) == 0

    def test_an_unobserved_pass_breaks_the_streak(self) -> None:
        assert observed_pass.only_observed_streak(_history(True, True, True, None, True), _ONE) == 1

    @pytest.mark.parametrize(
        ('flags', 'filed'),
        [
            ((True, True, True), True),
            ((False, True, True, True), True),
            ((True, True), False),
            ((True, True, True, False), False),
            ((True, False, True, True), False),
            ((True, True, True, None), False),
            ((True, True, None, True, True), False),
            ((True, None, True, True, True), True),
        ],
        ids=[
            'three', 'three-after-a-miss', 'two', 'broken-by-the-newest', 'broken-in-the-window',
            'unobserved-newest', 'unobserved-in-the-window', 'three-after-an-unobserved',
        ],
    )
    def test_no_longer_observed_files_exactly_the_streaks_that_reached_the_threshold(
        self, flags: tuple[bool | None, ...], filed: bool,
    ) -> None:
        assert (_ONE in observed_pass.no_longer_observed(_history(*flags))) is filed


_TIMED_OUT = _Leg(rc=-9, ended=EndedBy.TIMEOUT, observe=False)


class TestSecondRun:
    def test_a_week_without_one_runs_the_completed_modules_again_at_the_same_head_without_reruns(
        self, harness: _Harness,
    ) -> None:
        harness.legs.script = {'alpha': _Leg(rc=1, failures=(_ONE.test,)), 'beta': _TIMED_OUT}
        harness.legs.queued = {'tests/scripts': [_Leg(), _TIMED_OUT]}
        harness.rerun.respond = _passes

        assert harness.run() == 0

        assert harness.legs.modules == ['alpha', 'beta', 'tests/scripts', 'alpha', 'tests/scripts']
        assert [call.refs for call in harness.rerun.calls] == [(_ONE,)]
        [pass_dir] = harness.pass_dirs()
        first_calls, second_calls = harness.legs.calls[:3], harness.legs.calls[3:]
        for call in second_calls:
            second_dir = Path(call.env[observed_pass.OBSERVE_DIR_ENV])
            assert second_dir == observation_dir(pass_dir, PassRun.SECOND, call.module)
            assert second_dir != observation_dir(pass_dir, PassRun.FIRST, call.module)
        assert {call.log_dir for call in second_calls}.isdisjoint({call.log_dir for call in first_calls})
        [record] = harness.records()
        assert record.observation is not None
        second = record.observation.second
        assert second is not None
        assert [(module.module, module.completed) for module in second.modules] == [('alpha', True), ('tests/scripts', False)]
        assert second.left_observations == {'alpha'}
        assert second.not_run == ()
        assert isinstance(usability(record), Usable)

    def test_a_pass_inside_the_week_after_a_second_run_runs_none(self, harness: _Harness) -> None:
        assert harness.run() == 0
        assert len(harness.legs.calls) == 2 * len(_MODULES)
        harness.legs.calls.clear()
        harness.clock.now = _START + timedelta(days=6)
        assert harness.run() == 0
        assert harness.legs.modules == list(_MODULES)
        newest = harness.records()[-1]
        assert newest.observation is not None
        assert newest.observation.second is None

    def test_the_week_after_a_second_run_brings_the_next(self, harness: _Harness) -> None:
        assert harness.run() == 0
        harness.legs.calls.clear()
        harness.clock.now = _START + timedelta(days=7)
        assert harness.run() == 0
        assert len(harness.legs.calls) == 2 * len(_MODULES)

    def test_a_second_run_leg_whose_limit_no_longer_fits_is_not_run(self, tmp_path: Path) -> None:
        limits = {'alpha': 100.0, 'beta': 100.0, 'tests/scripts': 2000.0}
        provision_alpha_beta = 120.0 + 60.0 + 60.0
        bound = observed_pass.PASS_MARGIN_SECS + provision_alpha_beta + 3000.0 + 100.0
        harness = _Harness(tmp_path, _config(tmp_path, lane_bound=bound, module_limits=limits))

        assert harness.run() == 0

        assert harness.legs.modules == ['alpha', 'beta', 'tests/scripts', 'alpha', 'beta']
        [record] = harness.records()
        assert record.observation is not None
        assert record.observation.not_run == ()
        assert record.observation.second is not None
        assert record.observation.second.not_run == (ModuleNotRun('tests/scripts', NotRunReason.BUDGET),)

    def test_a_second_run_whose_every_leg_missed_the_budget_does_not_hold_off_the_next_day_s(
        self, tmp_path: Path,
    ) -> None:
        limits: dict[str, float] = dict.fromkeys(_MODULES, 100.0)
        provision_and_first_run = 120.0 + 3 * 60.0
        bound = observed_pass.PASS_MARGIN_SECS + provision_and_first_run + 100.0
        harness = _Harness(tmp_path, _config(tmp_path, lane_bound=bound, module_limits=limits))
        assert harness.run() == 0
        assert harness.legs.modules == list(_MODULES)
        [record] = harness.records()
        assert record.observation is not None
        assert record.observation.second == SecondRun(
            (), tuple(ModuleNotRun(module, NotRunReason.BUDGET) for module in _MODULES), frozenset(),
        )

        harness.config = _config(tmp_path, module_limits=limits)
        harness.legs.calls.clear()
        harness.clock.now = _START + timedelta(days=1)
        assert harness.run() == 0
        assert len(harness.legs.calls) == 2 * len(_MODULES)

    def test_a_second_run_on_an_unusable_pass_does_not_hold_off_the_next_one(self, harness: _Harness) -> None:
        harness.legs.script = {'alpha': _TIMED_OUT, 'beta': _TIMED_OUT}
        assert harness.run() == EXIT_COULD_NOT_RUN
        assert harness.legs.modules == [*_MODULES, 'tests/scripts']
        harness.legs.script = {}
        harness.legs.calls.clear()
        harness.clock.now = _START + timedelta(hours=1)
        assert harness.run() == 0
        assert len(harness.legs.calls) == 2 * len(_MODULES)


class TestRerunSelection:
    def test_a_ref_is_narrowed_to_its_test_and_bounded_by_the_limit_and_a_missing_file_is_unrunnable(
        self, tmp_path: Path,
    ) -> None:
        config = _config(tmp_path, test_command='uv run pytest -q')
        (tmp_path / 'alpha' / 'tests').mkdir(parents=True)
        (tmp_path / 'alpha' / 'tests' / 'test_a.py').write_text('def test_one():\n    pass\n')
        missing = TestRef('beta', 'tests/test_gone.py::test_x')

        chosen = observed_pass.rerun_selection(tmp_path, config, [_ONE, missing], 42.0)

        [alpha] = chosen.selection.modules
        assert alpha.prefix == 'alpha'
        assert alpha.verify_command_timeout_secs == 42.0
        assert alpha.test_command is not None
        assert 'test_a.py::test_one' in alpha.test_command
        assert chosen.unrunnable == (missing,)


def _check(store: ObservationStore | StoreMissing, capsys: pytest.CaptureFixture[str]) -> tuple[int, list[str], dict]:
    """run_check's exit, its human lines, and its last line as JSON, checked to fit the predicate's note."""
    code = observed_pass.run_check(store)
    lines = capsys.readouterr().out.splitlines()
    assert lines
    last = lines[-1]
    assert len(last) <= PREDICATE_NOTE_MAX_PAYLOAD_CHARS
    return code, lines[:-1], json.loads(last)


def _observed_record(started_at: datetime, modules: Sequence[ModulePass], left: frozenset[str]) -> PassRecord:
    observation = PassObservation(
        shim=ShimNotBuilt('no compiler'), not_run=(), left_observations=left, failed_only_observed=frozenset(),
        failed_unobserved_too=frozenset(), rerun_without_verdict=frozenset(), no_longer_observed=frozenset(),
        second=None,
    )
    return PassRecord(_HEAD, Observed.YES, started_at, tuple(modules), observation)


def _completed(name: str) -> ModulePass:
    return ModulePass(name, CpuTimes(1.0, 0.0), EndedBy.EXIT, True)


def _write(store: ObservationStore, record: PassRecord) -> None:
    store.write_record(store.new_run_directory(record.started_at), record)


class TestCheck:
    def test_no_observed_record_is_not_yet(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        store = ObservationStore(tmp_path / 'store')
        assert _check(store, capsys)[0] == os.EX_TEMPFAIL
        unobserved = PassRecord(_HEAD, Observed.NO, _START, (_completed('alpha'),))
        _write(store, unobserved)
        code, _, finding = _check(store, capsys)
        assert code == os.EX_TEMPFAIL
        assert finding['verdict'] == 'not yet'

    def test_a_usable_newest_observed_record_passes(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        store = ObservationStore(tmp_path / 'store')
        _write(store, _observed_record(_START, [_completed('alpha'), _completed('beta')], frozenset({'alpha', 'beta'})))
        code, _, finding = _check(store, capsys)
        assert code == 0
        assert finding['verdict'] == 'pass'
        assert finding['head'] == _HEAD

    def test_an_unusable_newest_record_fails_though_an_older_one_was_usable(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        store = ObservationStore(tmp_path / 'store')
        _write(store, _observed_record(_START, [_completed('alpha')], frozenset({'alpha'})))
        later = _START + timedelta(days=1)
        _write(store, _observed_record(later, [_completed('alpha'), _completed('beta')], frozenset()))
        code, lines, finding = _check(store, capsys)
        assert code == 1
        assert finding['verdict'] == 'fail'
        assert finding['started_at'] == later.isoformat()
        assert any('alpha' in line for line in lines)
        assert any('beta' in line for line in lines)

    def test_forty_missing_modules_are_clipped_to_the_note_with_a_count_of_the_rest(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        store = ObservationStore(tmp_path / 'store')
        modules = [_completed(f'module-with-a-long-prefix-{index:02}') for index in range(40)]
        _write(store, _observed_record(_START, modules, frozenset()))
        code, lines, finding = _check(store, capsys)
        assert code == 1
        assert len(lines) >= 40
        assert finding['missing']
        assert len(finding['missing']) + finding['more'] == 40

    def test_a_malformed_record_is_an_error(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        store = ObservationStore(tmp_path / 'store')
        (store.new_run_directory(_START) / 'pass.json').write_text('{}')
        code, _, finding = _check(store, capsys)
        assert code == 1
        assert finding['verdict'] == 'error'

    def test_a_missing_store_is_an_error(self, capsys: pytest.CaptureFixture[str]) -> None:
        code, lines, finding = _check(StoreMissing('no main checkout for /x'), capsys)
        assert code == 1
        assert finding['verdict'] == 'error'
        assert any('no main checkout for /x' in line for line in lines)


@pytest.mark.medium
class TestBuildShim:
    def test_a_tree_without_the_build_script_builds_no_shim_and_names_it(self, tmp_path: Path) -> None:
        built = observed_pass.build_shim_in(tmp_path, tmp_path / 'shim')
        assert isinstance(built, ShimNotBuilt)
        assert 'df_child_trace.py' in built.reason

    def test_with_no_c_compiler_on_path_no_shim_is_built_and_the_compiler_is_named(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        empty = tmp_path / 'empty-bin'
        empty.mkdir()
        monkeypatch.setenv('PATH', str(empty))
        built = observed_pass.build_shim_in(REPO_ROOT, tmp_path / 'shim')
        assert isinstance(built, ShimNotBuilt)
        assert 'C compiler' in built.reason


@pytest.mark.medium
class TestCli:
    def test_the_check_takes_no_option_and_reads_the_store_of_the_cwd_s_main_checkout(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        checkout, _ = main_checkout_with_lane(tmp_path)
        monkeypatch.chdir(checkout)
        result = CliRunner().invoke(main, ['verify-cache', 'observed-pass-check'])
        assert result.exit_code == os.EX_TEMPFAIL, result.output
        assert json.loads(result.output.splitlines()[-1])['verdict'] == 'not yet'

    def test_observe_run_requires_every_hours(self, tmp_path: Path) -> None:
        config_path = tmp_path / 'dark-factory-orchestrator.yaml'
        config_path.write_text(yaml.safe_dump({'project_root': str(tmp_path)}))
        result = CliRunner().invoke(main, ['verify-cache', 'observe-run', '--config', str(config_path)])
        assert result.exit_code == 2
        assert '--every-hours' in result.output

    def test_observe_run_inside_the_interval_of_a_usable_pass_only_says_so(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _, lane = main_checkout_with_lane(tmp_path)
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(lane))
        config_path = lane / 'dark-factory-orchestrator.yaml'
        config_path.write_text(yaml.safe_dump({'project_root': str(lane)}))
        store = store_of(lane)
        assert isinstance(store, ObservationStore)
        an_hour_ago = datetime.now(UTC) - timedelta(hours=1)
        _write(store, _observed_record(an_hour_ago, [_completed('alpha')], frozenset({'alpha'})))
        before = sorted(store.root.iterdir())

        result = CliRunner().invoke(
            main, ['verify-cache', 'observe-run', '--every-hours', '24', '--config', str(config_path)],
        )

        assert result.exit_code == 0, result.output
        [line] = [line for line in result.output.splitlines() if line.startswith('# ')]
        assert 'not due' in line
        assert sorted(store.root.iterdir()) == before


OBSERVE_LANE_COMMAND = (
    'DF_VERIFY_CACHE=off PROJECT_ROOT="$PWD" uv run --project orchestrator orchestrator '
    'verify-cache observe-run --every-hours 24 --config dark-factory-orchestrator.yaml'
)

_UV_LAUNCHER = ('uv', 'run', '--project', 'orchestrator', 'orchestrator')


def _committed_observe_entries(monkeypatch: pytest.MonkeyPatch) -> list[LaneCommand]:
    config = shipped_config(monkeypatch)
    return [
        entry for entry in config.git.offline_lane_commands
        if entry.name == 'verify-cache-observe' and entry.enabled
    ]


def _program_argv(lane_command: str) -> list[str]:
    """What *lane_command* hands the `orchestrator` program, after its env assignments and the uv launcher."""
    argv = shlex.split(lane_command)
    launcher_at = argv.index('uv')
    launcher_end = launcher_at + len(_UV_LAUNCHER)
    assert tuple(argv[launcher_at:launcher_end]) == _UV_LAUNCHER, argv
    return argv[launcher_end:]


def _parsed_without_running(argv: list[str]) -> click.Context:
    """The context of the command *argv* names under `orchestrator`, its options parsed and checked; nothing runs."""
    command: click.Command = main
    name, parent, rest = 'orchestrator', None, argv
    while isinstance(command, click.Group):
        context = click.Context(command, info_name=name, parent=parent)
        resolved_name, resolved, rest = command.resolve_command(context, rest)
        assert resolved_name is not None and resolved is not None, argv
        name, command, parent = resolved_name, resolved, context
    return command.make_context(name, rest, parent=parent)


@pytest.mark.medium
class TestCommittedLaneEntry:
    def test_one_enabled_entry_runs_the_observed_pass_once_a_day_with_no_confirm_or_probe(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        entries = _committed_observe_entries(monkeypatch)

        assert len(entries) == 1, entries
        [entry] = entries
        assert entry.command == OBSERVE_LANE_COMMAND
        assert entry.cwd == '.'
        assert entry.confirm_appends_ids is False
        assert entry.outage_probe is None

    def test_the_committed_line_parses_as_observe_run_from_the_entry_s_cwd_without_running_it(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        [entry] = _committed_observe_entries(monkeypatch)
        monkeypatch.chdir(REPO_ROOT / entry.cwd)

        parsed = _parsed_without_running(_program_argv(entry.command))

        assert parsed.command is verify_cache_observe_run_cmd
        assert parsed.params['every_hours'] == 24
