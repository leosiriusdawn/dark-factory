"""verify.py's wiring of the test-unit cache into a local verify (A8 D1, A8.4 Which process does
this): run_scoped_verification hands each test and lint command a session of its own, joins every
session onto the result, runs a verify its sessions leave without a verdict once more with none
(R1, R2), and marks a leg that replayed as resting on replays (R7).

The project's three commands are one stdlib script. Each call notes the environment it saw and the
session.json it was handed, then does what the scene says for that call: journal records, a
report, an exit code, or a timeout the verify reads as its own.
"""
from __future__ import annotations

import contextlib
import errno
import json
import shlex
import shutil
import sys
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _real_project_slice import RealProjectSlice
from _real_project_slice import real_project_slice as real_project_slice
from _real_project_slice import real_user_scopes as real_user_scopes
from _verify_cache_test_units import NOW, run, rust_unit
from _verify_cache_units_sessions import (
    CLIENT,
    DEPLOYED,
    class_record,
    ended,
    entered,
    first_use,
    report,
    unit_report,
    units_access,
)

from orchestrator import verify
from orchestrator.config import ModuleConfig, OrchestratorConfig, VerifyCacheConfig
from orchestrator.verify import VerifyResult, run_scoped_verification
from orchestrator.verify_cache.attested_counts import TEST_COUNTS_ENV
from orchestrator.verify_cache.modes import CacheMode, TestUnitSwitch
from orchestrator.verify_cache.recorder import VerifyEvidenceRef, record_greens
from orchestrator.verify_cache.replay import CacheAccess
from orchestrator.verify_cache.units import dispatch, journal
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.dispatch import TestUnitsAccess
from orchestrator.verify_cache.units.verify_record import (
    NoVerdict,
    OffReason,
    SessionUse,
    TestUnitsRecord,
)
from orchestrator.verify_evidence import Leg, module_leg_name

pytestmark = pytest.mark.medium

RUST_AUTO = VerifyCacheConfig(units_rust=TestUnitSwitch.AUTO)
_VARIABLES = (docs.CLIENT_VARIABLE, docs.SESSION_VARIABLE, docs.ON_VARIABLE)
#: The module argument of the global commands, which belong to no module.
_GLOBAL = 'global'
#: A line a command prints for the verify to read it as timed out, as if the dispatcher had stopped it.
_TIMED_OUT = 'df-units-local-dispatch: timed out'
_TIMED_OUT_RC = 124
_UNIT = rust_unit('beam::cantilever')
_SEED = RepoSeed(
    files=(('.gitignore', '.task/\n.pytest_cache/\n__pycache__/\n.ruff_cache/\ndata/\n'), ('README.md', 'units\n')),
    message='test-unit local dispatch fixture',
)

_LEG_SCRIPT = f'''\
import json, os, sys
from pathlib import Path

module, leg, scene = sys.argv[1], sys.argv[2], Path(sys.argv[3])
key = module + "." + leg
calls = scene / "calls"
index = len(list(calls.glob(key + ".*.json")))
reactions = json.loads((scene / "reactions.json").read_text()).get(key) or [{{}}]
reaction = reactions[min(index, len(reactions) - 1)]
named = os.environ.get({docs.SESSION_VARIABLE!r})
session = None if named is None else Path(named)
(calls / (key + "." + str(index) + ".json")).write_text(json.dumps({{
    "environ": dict(os.environ),
    "session": None if session is None else (session / {journal.SESSION_FILE!r}).read_text(),
}}))
if session is not None:
    if "journal" in reaction:
        (session / {journal.JOURNAL!r}).write_text(reaction["journal"])
    if "report" in reaction:
        (session / {journal.REPORT!r}).write_text(reaction["report"])
print(reaction.get("says", ""))
if reaction.get("timed_out"):
    print({_TIMED_OUT!r})
sys.exit(reaction.get("rc", 0))
'''


@dataclass(frozen=True)
class Reaction:
    """What one call of a command does: journal *records* and write *report* into the session it is
    handed, if any; print what it *says*; exit *rc*; or be stopped as timed out."""

    rc: int = 0
    records: tuple[journal.Record, ...] = ()
    report: docs.SessionReport | None = None
    timed_out: bool = False
    says: str = ''


@dataclass(frozen=True)
class Call:
    """What one call of a command saw: its environment, and the session.json it was handed."""

    environ: dict[str, str]
    session: docs.Session | None

    @property
    def seen(self) -> dict[str, str | None]:
        """The three variables that hand a session."""
        return {name: self.environ.get(name) for name in _VARIABLES}

    @property
    def handed(self) -> bool:
        return any(value is not None for value in self.seen.values())


class Scene:
    """The project's commands, what each call of them does, and what each saw."""

    def __init__(self, root: Path) -> None:
        self.root = root
        (root / 'calls').mkdir(parents=True)
        self._script = root / 'leg.py'
        self._script.write_text(_LEG_SCRIPT)
        self._reactions: dict[str, list[dict[str, object]]] = {}
        self._write_reactions()

    def command(self, module: str, leg: Leg) -> str:
        return shlex.join([sys.executable, str(self._script), module, leg.value, str(self.root)])

    def react(self, module: str, leg: Leg, *reactions: Reaction) -> None:
        """The calls of *module*'s *leg* do *reactions* in turn, the last one repeated."""
        key = f'{module}.{leg.value}'
        self._reactions[key] = [self._wire(key, number, reaction) for number, reaction in enumerate(reactions)]
        self._write_reactions()

    def calls(self, module: str, leg: Leg) -> list[Call]:
        key = f'{module}.{leg.value}'
        found = sorted(self.root.glob(f'calls/{key}.*.json'), key=lambda path: int(path.suffixes[-2][1:]))
        calls = []
        for path in found:
            raw = json.loads(path.read_text())
            session = None if raw['session'] is None else docs.load_session(raw['session'])
            calls.append(Call(raw['environ'], session))
        return calls

    def _wire(self, key: str, number: int, reaction: Reaction) -> dict[str, object]:
        wire: dict[str, object] = {'rc': reaction.rc, 'timed_out': reaction.timed_out, 'says': reaction.says}
        if reaction.records:
            scratch = self.root / 'scratch' / f'{key}.{number}'
            shutil.rmtree(scratch, ignore_errors=True)
            scratch.mkdir(parents=True)
            for record in reaction.records:
                journal.append(scratch, record)
            wire['journal'] = (scratch / journal.JOURNAL).read_text()
        if reaction.report is not None:
            wire['report'] = docs.dump_report(reaction.report)
        return wire

    def _write_reactions(self) -> None:
        (self.root / 'reactions.json').write_text(json.dumps(self._reactions))


@pytest.fixture(autouse=True)
def _timed_out_when_marked(monkeypatch: pytest.MonkeyPatch) -> None:
    """A command printing the timed-out line ends as the dispatcher's timeout ends one, with no wall-clock wait."""
    real = verify._run_cmd

    async def run_cmd(cmd, cwd, timeout, *args, **kwargs):
        rc, out, timed_out = await real(cmd, cwd, timeout, *args, **kwargs)
        return (_TIMED_OUT_RC, out, True) if _TIMED_OUT in out else (rc, out, timed_out)

    monkeypatch.setattr(verify, '_run_cmd', run_cmd)


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo', _SEED)


@pytest.fixture
def scene(tmp_path: Path) -> Scene:
    return Scene(tmp_path / 'scene')


@pytest.fixture
def units(tmp_path: Path) -> TestUnitsAccess:
    return units_access(tmp_path / 'dispatcher')


@pytest.fixture
def access(units: TestUnitsAccess) -> CacheAccess:
    """The dispatcher's access as on_dispatcher builds it: the units over the same registry A7 reads."""
    return CacheAccess(registry=units.registry, orchestrator_code='c' * 40, units=units)


def _config(
    repo: Path, scene: Scene, modes: VerifyCacheConfig = RUST_AUTO, *,
    project_root: Path | None = None, in_scope: bool = False,
) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=project_root or repo, verify_cold_preprovision_command='', verify_cache=modes,
        verify_use_cgroup_scope=in_scope,
        test_command=scene.command(_GLOBAL, Leg.TEST), lint_command=scene.command(_GLOBAL, Leg.LINT),
        type_check_command=scene.command(_GLOBAL, Leg.TYPE),
    )


async def _verify(
    repo: Path, scene: Scene, access: CacheAccess | None, modes: VerifyCacheConfig = RUST_AUTO, *,
    max_retries: int = 0, retry: bool = False, task_id: str | None = None, attempt_id: int | None = None,
    project_root: Path | None = None, in_scope: bool = False,
) -> VerifyResult:
    """A task verify of the global commands, as a train member runs one; *in_scope* launches each
    command in a cgroup scope of *project_root*'s slice."""
    return await run_scoped_verification(
        repo, _config(repo, scene, modes, project_root=project_root, in_scope=in_scope), [],
        role='task', force_workspace=True, verify_cache=access, max_retries=max_retries, retry=retry,
        task_id=task_id, attempt_id=attempt_id,
    )


def _record(result: VerifyResult) -> TestUnitsRecord:
    assert result.test_units is not None, 'the verify carries no test-unit record'
    return result.test_units


def _sessions(result: VerifyResult) -> dict[tuple[str | None, Leg], SessionUse]:
    return {(session.module, session.leg): session.use for session in _record(result).sessions}


def _replaying(cites: docs.Citation, test_unit: str = _UNIT) -> docs.TestUnitReport:
    return unit_report(test_unit, decision=docs.TestUnitDecision.REPLAY, cites=cites)


class TestEachTestAndLintCommandIsHandedASessionOfItsOwn:
    @pytest.mark.asyncio
    async def test_the_test_and_lint_legs_get_their_own_session_and_the_type_leg_none(self, repo, scene, access):
        result = await _verify(repo, scene, access)

        [test], [lint], [typed] = (scene.calls(_GLOBAL, leg) for leg in (Leg.TEST, Leg.LINT, Leg.TYPE))
        assert result.passed, result.summary
        assert test.seen[docs.CLIENT_VARIABLE] == lint.seen[docs.CLIENT_VARIABLE] == str(CLIENT)
        assert test.seen[docs.SESSION_VARIABLE] != lint.seen[docs.SESSION_VARIABLE]
        assert test.seen[docs.ON_VARIABLE] == lint.seen[docs.ON_VARIABLE] == ''
        assert test.session is not None and test.session.classes == {docs.TestUnitClass.RUST: docs.ClassState.LOG}
        assert not typed.handed

    @pytest.mark.asyncio
    async def test_the_result_joins_the_sessions_of_both_legs(self, repo, scene, access):
        result = await _verify(repo, scene, access)

        assert _sessions(result) == {(None, Leg.TEST): SessionUse.UNUSED, (None, Leg.LINT): SessionUse.UNUSED}
        assert _record(result).deployed_sha == DEPLOYED.sha
        assert (_record(result).no_verdict, _record(result).second_run) == (None, False)

    @pytest.mark.asyncio
    async def test_the_result_joins_the_sessions_of_every_module(self, repo, scene, access):
        modules = [
            ModuleConfig(
                prefix=prefix, test_command=scene.command(prefix, Leg.TEST),
                lint_command=scene.command(prefix, Leg.LINT), type_check_command=scene.command(prefix, Leg.TYPE),
            )
            for prefix in ('alpha', 'beta')
        ]
        config = OrchestratorConfig(
            project_root=repo, verify_cold_preprovision_command='', verify_cache=RUST_AUTO,
            merge_verify_breadth='full',
        )

        result = await run_scoped_verification(
            repo, config, modules, role='merge', is_merge_verify=True, force_workspace=True, verify_cache=access,
            max_retries=0,
        )

        assert result.passed, result.summary
        assert _sessions(result) == {
            (prefix, leg): SessionUse.UNUSED for prefix in ('alpha', 'beta') for leg in (Leg.TEST, Leg.LINT)
        }
        handed = [scene.calls(prefix, leg)[0] for prefix in ('alpha', 'beta') for leg in (Leg.TEST, Leg.LINT)]
        assert len({call.seen[docs.SESSION_VARIABLE] for call in handed}) == 4
        assert all(call.session is not None and call.session.role == 'merge' for call in handed)


@pytest.mark.defect('review:15449:4ea90840feb0')
class TestASessionNamesEveryVariableItsLegCommandIsGivenAfresh:
    """A unit starts without its session's dispatcher_variables. One missing from them would make the
    unit's command differ from its recording at every verify, so nothing would ever replay."""

    @staticmethod
    async def _verified_twice(repo: Path, scene: Scene, access: CacheAccess, **launch: Any) -> None:
        """Two attempts of one task's verify of the same tree, as production runs them."""
        (repo / '.task').mkdir()
        modes = VerifyCacheConfig(task_mode=CacheMode.LOG, units_rust=TestUnitSwitch.AUTO)
        for attempt in (1, 2):
            result = await _verify(repo, scene, access, modes, task_id='15449', attempt_id=attempt, **launch)
            assert result.passed, result.summary

    @staticmethod
    def _given_afresh(scene: Scene, leg: Leg) -> set[str]:
        """The variables *leg*'s two calls saw differ, less those that hand a session, once checked
        to be among its second session's dispatcher_variables."""
        first, second = scene.calls(_GLOBAL, leg)
        afresh = {
            name for name in first.environ.keys() | second.environ.keys()
            if first.environ.get(name) != second.environ.get(name)
            and not name.startswith(docs.SESSION_VARIABLE_PREFIX)
        }
        assert second.session is not None
        assert afresh <= second.session.dispatcher_variables
        return afresh

    @pytest.mark.asyncio
    async def test_a_plainly_launched_command(self, repo, scene, access):
        await self._verified_twice(repo, scene, access)

        self._given_afresh(scene, Leg.LINT)
        assert TEST_COUNTS_ENV in self._given_afresh(scene, Leg.TEST)

    @pytest.mark.host
    @pytest.mark.usefixtures('real_user_scopes')
    @pytest.mark.asyncio
    async def test_a_command_launched_in_a_cgroup_scope(
        self, repo, scene, access, real_project_slice: RealProjectSlice,
    ):
        await self._verified_twice(
            repo, scene, access, project_root=real_project_slice.project_root, in_scope=True,
        )

        for leg in (Leg.TEST, Leg.LINT):
            assert 'INVOCATION_ID' in self._given_afresh(scene, leg)


class TestAVerifyHandedNoSession:
    @pytest.mark.asyncio
    async def test_every_switch_off_the_default_hands_nothing_and_records_why(self, repo, scene, access):
        result = await _verify(repo, scene, access, VerifyCacheConfig())

        record = _record(result)
        assert {(session.use, session.reason) for session in record.sessions} == {
            (SessionUse.OFF, OffReason.NO_CLASS_ALLOWED),
        }
        assert len(record.sessions) == 2
        assert record.deployed_sha == DEPLOYED.sha
        assert not any(call.handed for leg in Leg for call in scene.calls(_GLOBAL, leg))

    @pytest.mark.asyncio
    async def test_the_dispatcher_env_forcing_the_cache_off_hands_nothing(self, repo, scene, access, monkeypatch):
        monkeypatch.setenv('DF_VERIFY_CACHE', 'off')

        result = await _verify(repo, scene, access)

        assert {session.reason for session in _record(result).sessions} == {OffReason.FORCED_OFF}
        assert not any(call.handed for leg in Leg for call in scene.calls(_GLOBAL, leg))

    @pytest.mark.asyncio
    async def test_a_verify_with_no_access_records_every_session_off_for_no_access(self, repo, scene):
        result = await _verify(repo, scene, None)

        record = _record(result)
        assert {(session.use, session.reason) for session in record.sessions} == {(SessionUse.OFF, OffReason.NO_ACCESS)}
        assert record.deployed_sha is None
        assert not any(call.handed for leg in Leg for call in scene.calls(_GLOBAL, leg))


    @pytest.mark.defect('review:15449:0634531dfef9')
    @pytest.mark.asyncio
    async def test_a_session_that_cannot_be_written_leaves_the_verify_running_without_it(
        self, repo, scene, access, monkeypatch,
    ):
        def full_disk(*_args: object, **_kwargs: object) -> None:
            raise OSError(errno.ENOSPC, 'No space left on device')

        monkeypatch.setattr(dispatch, 'atomic_write_text', full_disk)

        result = await _verify(repo, scene, access)

        assert result.passed, result.summary
        assert {(session.leg, session.use, session.reason) for session in _record(result).sessions} == {
            (leg, SessionUse.OFF, OffReason.NOT_PREPARED) for leg in (Leg.TEST, Leg.LINT)
        }
        assert not any(call.handed for leg in Leg for call in scene.calls(_GLOBAL, leg))


@pytest.mark.defect('review:15449:7a27562a407a')
class TestStopAtIsNoEarlierThanTheDispatchersOwnKill:
    _TIMEOUT = 7200.0

    async def _test_leg_session(
        self, repo: Path, scene: Scene, access: CacheAccess, **config: object,
    ) -> docs.Session:
        await run_scoped_verification(
            repo, _config(repo, scene).model_copy(update={'verify_command_timeout_secs': self._TIMEOUT, **config}), [],
            role='task', force_workspace=True, verify_cache=access, max_retries=0,
        )
        [test] = scene.calls(_GLOBAL, Leg.TEST)
        assert test.session is not None
        return test.session

    @pytest.mark.real_verify_admission
    @pytest.mark.asyncio
    async def test_the_wait_for_an_admission_slot_does_not_count(self, repo, scene, units, tmp_path, monkeypatch):
        now = NOW

        @contextlib.contextmanager
        def granted_three_hours_later(*_args: object, **_kwargs: object) -> Iterator[bool]:
            nonlocal now
            now = NOW + timedelta(hours=3)
            yield True

        monkeypatch.setattr(verify, 'acquire_task_slot', granted_three_hours_later)
        waited = replace(units, clock=lambda: now)
        access = CacheAccess(registry=units.registry, orchestrator_code='c' * 40, units=waited)

        session = await self._test_leg_session(
            repo, scene, access, verify_admission_enabled=True, verify_admission_slots_dir=str(tmp_path / 'slots'),
        )

        assert now > NOW, 'the test leg took no admission slot'
        assert session.stop_at >= now + timedelta(seconds=self._TIMEOUT)

    @pytest.mark.asyncio
    async def test_capped_stopped_time_is_allowed_for(self, repo, scene, access):
        session = await self._test_leg_session(
            repo, scene, access, verify_clock_stop_enabled=True, verify_clock_stop_max_total_secs=3600.0,
        )

        assert session.stop_at >= NOW + timedelta(seconds=self._TIMEOUT + 3600.0)

    @pytest.mark.asyncio
    async def test_uncapped_stopped_time_leaves_no_time_the_command_is_stopped_by(self, repo, scene, access):
        session = await self._test_leg_session(
            repo, scene, access, verify_clock_stop_enabled=True, verify_clock_stop_max_total_secs=0.0,
        )

        assert session.stop_at >= NOW + timedelta(days=365)


class TestARetrySession:
    @pytest.mark.asyncio
    async def test_a_retry_verify_hands_every_leg_a_retry_session(self, repo, scene, access):
        await _verify(repo, scene, access, retry=True)

        sessions = [call.session for leg in (Leg.TEST, Leg.LINT) for call in scene.calls(_GLOBAL, leg)]
        assert sessions and all(session is not None and session.retry for session in sessions)

    @pytest.mark.asyncio
    async def test_a_first_leg_command_of_a_verify_not_retried_is_no_retry(self, repo, scene, access):
        await _verify(repo, scene, access)

        [test] = scene.calls(_GLOBAL, Leg.TEST)
        assert test.session is not None and not test.session.retry

    @pytest.mark.asyncio
    async def test_the_second_command_of_a_leg_after_a_timeout_is_a_retry(self, repo, scene, access):
        scene.react(_GLOBAL, Leg.TEST, Reaction(timed_out=True), Reaction())

        result = await _verify(repo, scene, access, max_retries=1)

        assert result.passed, result.summary
        retries = [call.session.retry for call in scene.calls(_GLOBAL, Leg.TEST) if call.session is not None]
        assert retries == [False, True]


class TestAVerifyItsSessionsLeaveWithoutAVerdictRunsOnceMore:
    @pytest.mark.asyncio
    async def test_a_pass_whose_on_class_session_went_unreported_runs_again_with_no_session(
        self, repo, scene, units, access,
    ):
        await units.store.write_class_record(class_record(docs.TestUnitClass.RUST, docs.ClassState.ON))
        scene.react(_GLOBAL, Leg.TEST, Reaction(records=(first_use(),), report=report(complete=False)), Reaction())

        result = await _verify(repo, scene, access)

        first, second = scene.calls(_GLOBAL, Leg.TEST)
        assert first.seen[docs.ON_VARIABLE] == 'rust'
        assert not second.handed
        assert result.passed, result.summary
        record = _record(result)
        assert (record.no_verdict, record.second_run) == (NoVerdict.UNREPORTED, True)
        assert _sessions(result)[(None, Leg.TEST)] is SessionUse.UNREPORTED

    @pytest.mark.asyncio
    async def test_a_pass_after_a_timed_out_attempt_does_not_run_again(self, repo, scene, units, access):
        await units.store.write_class_record(class_record(docs.TestUnitClass.RUST, docs.ClassState.ON))
        scene.react(
            _GLOBAL, Leg.TEST, Reaction(records=(first_use(), entered()), timed_out=True),
            Reaction(records=(first_use(),), report=report()),
        )

        result = await _verify(repo, scene, access, max_retries=1)

        assert result.passed, result.summary
        assert [call.handed for call in scene.calls(_GLOBAL, Leg.TEST)] == [True, True]
        record = _record(result)
        assert (record.no_verdict, record.second_run) == (None, False)
        assert [(session.use, session.superseded) for session in record.sessions if session.leg is Leg.TEST] == [
            (SessionUse.UNREPORTED, True), (SessionUse.REPORTED, False),
        ]

    @pytest.mark.asyncio
    async def test_a_pass_whose_retry_session_went_unreported_runs_again(self, repo, scene, units, access):
        await units.store.write_class_record(class_record(docs.TestUnitClass.RUST, docs.ClassState.ON))
        scene.react(_GLOBAL, Leg.TEST, Reaction(timed_out=True), Reaction(records=(first_use(),)), Reaction())

        result = await _verify(repo, scene, access, max_retries=1)

        assert result.passed, result.summary
        assert [call.handed for call in scene.calls(_GLOBAL, Leg.TEST)] == [True, True, False]
        assert (_record(result).no_verdict, _record(result).second_run) == (NoVerdict.UNREPORTED, True)

    @pytest.mark.asyncio
    async def test_a_gap_in_a_leg_the_env_recovery_carried_over_runs_the_pass_again(self, repo, scene, units, access):
        await units.store.write_class_record(class_record(docs.TestUnitClass.RUST, docs.ClassState.ON))
        scene.react(_GLOBAL, Leg.TEST, Reaction(rc=1, says='=== INTERRUPTED (worktree removed) ==='), Reaction())
        scene.react(_GLOBAL, Leg.LINT, Reaction(records=(first_use(),)), Reaction())

        result = await _verify(repo, scene, access)

        assert result.passed, result.summary
        assert [call.handed for call in scene.calls(_GLOBAL, Leg.TEST)] == [True, True, False]
        assert [call.handed for call in scene.calls(_GLOBAL, Leg.LINT)] == [True, False]
        record = _record(result)
        assert (record.no_verdict, record.second_run) == (NoVerdict.UNREPORTED, True)
        assert [(session.leg, session.superseded) for session in record.sessions] == [
            (Leg.TEST, True), (Leg.LINT, False), (Leg.TEST, False),
        ]

    @pytest.mark.asyncio
    async def test_a_red_second_run_stays_red_and_runs_no_third_time(self, repo, scene, units, access):
        await units.store.write_class_record(class_record(docs.TestUnitClass.RUST, docs.ClassState.ON))
        scene.react(
            _GLOBAL, Leg.TEST, Reaction(records=(first_use(),), report=report(complete=False)), Reaction(rc=1),
        )

        result = await _verify(repo, scene, access)

        assert len(scene.calls(_GLOBAL, Leg.TEST)) == 2
        assert not result.passed
        assert _record(result).second_run

    @pytest.mark.asyncio
    async def test_a_red_leaving_a_unit_unended_with_none_failed_runs_again(self, repo, scene, access):
        scene.react(_GLOBAL, Leg.TEST, Reaction(rc=1, records=(first_use(), entered())))

        result = await _verify(repo, scene, access)

        assert len(scene.calls(_GLOBAL, Leg.TEST)) == 2
        assert not scene.calls(_GLOBAL, Leg.TEST)[1].handed
        assert (_record(result).no_verdict, _record(result).second_run) == (NoVerdict.UNENDED, True)

    @pytest.mark.asyncio
    async def test_a_red_whose_leg_the_dispatcher_timed_out_does_not_run_again(self, repo, scene, access):
        scene.react(_GLOBAL, Leg.TEST, Reaction(records=(first_use(), entered()), timed_out=True))

        result = await _verify(repo, scene, access)

        assert len(scene.calls(_GLOBAL, Leg.TEST)) == 1
        assert result.timed_out
        assert (_record(result).no_verdict, _record(result).second_run) == (None, False)

    @pytest.mark.asyncio
    async def test_a_pass_replaying_a_citation_the_store_does_not_back_runs_again(self, repo, scene, access):
        scene.react(
            _GLOBAL, Leg.TEST, Reaction(records=(first_use(),), report=report(units=(_replaying(docs.Citation(1, 7)),))),
        )

        result = await _verify(repo, scene, access)

        assert len(scene.calls(_GLOBAL, Leg.TEST)) == 2
        record = _record(result)
        assert (record.no_verdict, record.second_run) == (NoVerdict.UNBACKED, True)
        assert record.unbacked == (docs.Citation(1, 7),)


class TestALegResultSaysWhetherItRestsOnReplays:
    @pytest.mark.asyncio
    async def test_a_replayed_leg_rests_on_replays_and_a_would_replay_leg_does_not(
        self, repo, scene, units, access,
    ):
        [recording] = await units.store.record_runs([run(_UNIT)], host='ws-1', evidence_event_id=7, run_id='r0')
        would = unit_report(_UNIT, decision=docs.TestUnitDecision.WOULD_REPLAY, cites=recording.citation)
        scene.react(_GLOBAL, Leg.TEST, Reaction(records=(first_use(),), report=report(units=(_replaying(recording.citation),))))
        scene.react(_GLOBAL, Leg.LINT, Reaction(records=(first_use(),), report=report(units=(would,))))

        result = await _verify(repo, scene, access, VerifyCacheConfig(task_mode=CacheMode.LOG, units_rust=TestUnitSwitch.AUTO))

        assert result.passed, result.summary
        assert (_record(result).no_verdict, _record(result).second_run) == (None, False)
        assert result.cache_record is not None
        legs = {leg_run.unit_id: leg_run.leg for leg_run in result.cache_record.legs}
        assert legs[module_leg_name(None, Leg.TEST)].rests_on_test_unit_replays
        assert not legs[module_leg_name(None, Leg.LINT)].rests_on_test_unit_replays

    @pytest.mark.defect('review:15449:001eebaff99d')
    @pytest.mark.asyncio
    async def test_no_green_is_recorded_for_a_passing_leg_whose_on_class_report_was_lost_beside_a_red_module(
        self, repo, scene, units, access,
    ):
        await units.store.write_class_record(class_record(docs.TestUnitClass.RUST, docs.ClassState.ON))
        scene.react('alpha', Leg.TEST, Reaction(rc=1, records=(first_use(), entered(), ended(exit_code=1)), report=report()))
        scene.react('beta', Leg.LINT, Reaction(records=(first_use(),), report=report(complete=False)))
        modules = [
            ModuleConfig(
                prefix=prefix, test_command=scene.command(prefix, Leg.TEST),
                lint_command=scene.command(prefix, Leg.LINT), type_check_command=scene.command(prefix, Leg.TYPE),
            )
            for prefix in ('alpha', 'beta')
        ]
        config = OrchestratorConfig(
            project_root=repo, verify_cold_preprovision_command='', merge_verify_breadth='full',
            verify_cache=VerifyCacheConfig(merge_mode=CacheMode.LOG, units_rust=TestUnitSwitch.AUTO),
        )

        result = await run_scoped_verification(
            repo, config, modules, role='merge', is_merge_verify=True, force_workspace=True, verify_cache=access,
            max_retries=0,
        )

        assert not result.passed
        assert (_record(result).no_verdict, _record(result).second_run) == (None, False)
        assert _sessions(result)['beta', Leg.LINT] is SessionUse.UNREPORTED
        assert result.cache_record is not None
        outcome = await record_greens(
            access.registry, result.cache_record, flake_suppressed=False,
            evidence=VerifyEvidenceRef(event_id=1, run_id='r0', sha='merge-sha', passed=False),
        )
        greens = {entry.unit_id for entry in outcome.recorded}
        assert module_leg_name('alpha', Leg.LINT) in greens, outcome.reason
        assert module_leg_name('beta', Leg.LINT) not in greens
