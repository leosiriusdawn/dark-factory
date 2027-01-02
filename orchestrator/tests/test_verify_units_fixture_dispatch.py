"""The test-unit cache end to end in a local verify (A8 D1, the user-observable signal): the dispatcher
builds the real client from this checkout, hands the fixture project's verify a session through
run_scoped_verification, counts the session on the workflow_verify row, and admits its recordings
citing that row. A second verify of the unchanged tree would replay every unit it recorded, and compares
every program it built with its recording; with the class on, a third leaves every program out, its row
names them (A8 G, the user-observable signal), and its leg rests on the replays, so no module or tree
green follows (A8.8 row 30). Each verify is a new attempt of one task, as the
task workflow runs them, and gives its leg command fresh PYTEST_DEBUG_TEMPROOT,
REIFY_VERIFY_EVENT_LOG and DF_VERIFY_TEST_COUNTS values, so these pass only while no unit's command
or launch compares them.

A test whose input the tracer cannot see is run again when it fails, called a missed input on the
verify's row, evicted and pinned, and `verify-cache units status` shows the pin (A8 E1, the
user-observable signal). One task is filed for it, into dark-factory, and the pin holds it (A8 E2, the
user-observable signal).

A program whose content changes by something its inputs do not name is a wrong build: pinned, and filed
with the project (A8 G).

The first verify also runs the host's canary. A merge verify that meets the last conditions turns the
class on, and Leo gets one record of it (A8 E3, the user-observable signal). `units status` prints what the
class cost and saved, as those verifies' rows have it (A8 H1, the user-observable signal).
"""
from __future__ import annotations

import asyncio
import dataclasses
import shutil
import subprocess
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Literal

import pytest
import yaml
from _fake_task_server import FakeTaskServer
from _git_fixtures import RepoSeed, build_repo
from _verify_cache_units_fixture_project import (
    BEGIN_ANSWERED,
    FIXTURE,
    FIXTURE_TESTS,
    VERIFY_TIMEOUT_SECONDS,
)
from _verify_cache_units_sessions import DEPLOYED, class_record
from click.testing import CliRunner
from escalation.categories import EscalationCategory
from escalation.queue import EscalationQueue
from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV

from orchestrator.cli import main
from orchestrator.config import OrchestratorConfig, VerifyCacheConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.verify import VerifyResult, run_scoped_verification
from orchestrator.verify_cache.modes import CacheMode, TestUnitSwitch
from orchestrator.verify_cache.recorder import VerifyEvidenceRef, record_greens
from orchestrator.verify_cache.replay import CacheAccess
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import state
from orchestrator.verify_cache.units.dispatch import TestUnitsAccess
from orchestrator.verify_evidence import (
    Leg,
    VerifySite,
    module_leg_name,
    workflow_verify_event_data,
)

_RUN_ID = 'fixture-dispatch'
_RUST_UNITS = tuple(docs.rust_unit_id(program, test) for program, tests in FIXTURE_TESTS.items() for test in tests)
#: Rust allowed, and A7's cache joined in log, so the verify carries the cache record R7 marks.
_RUST_AUTO = VerifyCacheConfig(task_mode=CacheMode.LOG, units_rust=TestUnitSwitch.AUTO)


class _Dispatcher:
    """A dispatcher of its own under *base*, verifying a committed copy of the fixture project at
    *role*, by default as a task worktree is verified, and recording each verdict on a workflow_verify
    row. *added* are files committed beside the fixture's own, by path; its divergences are filed with
    the task server at *task_server_url*, if it has one, and its notices with its own *escalations*."""

    def __init__(
        self, base: Path, added: Mapping[str, str] = MappingProxyType({}), task_server_url: str | None = None,
        role: Literal['merge', 'task'] = 'task',
    ) -> None:
        self._role: Literal['merge', 'task'] = role
        self.escalations = EscalationQueue(base / 'escalations')
        self.checkout = base / 'fixture'
        shutil.copytree(FIXTURE, self.checkout, ignore=shutil.ignore_patterns('target'))
        ignored = (FIXTURE / '.gitignore').read_text() + '.task/\n'
        build_repo(self.checkout, RepoSeed(
            files=(('.gitignore', ignored), *added.items()), message='the test-unit cache fixture'))
        self.tip = subprocess.run(
            ['git', 'rev-parse', 'HEAD'], cwd=self.checkout, capture_output=True, text=True, check=True,
        ).stdout.strip()
        (self.checkout / '.task').mkdir()
        self._attempts = 0
        temp = base / 'tmp'
        temp.mkdir()
        self.verify_env = {'TMPDIR': str(temp), 'CARGO_TARGET_DIR': str(base / 'target')}
        self.project_root = base / 'dispatcher'
        self.project_root.mkdir()
        self.access = CacheAccess.on_dispatcher(
            self.project_root, deployed=DEPLOYED, persistent_lane=lambda _worktree: False,
            task_server_url=task_server_url, escalation_queue=lambda: self.escalations)
        self.events = EventStore(base / 'runs.db', run_id=_RUN_ID)

    @property
    def units(self) -> TestUnitsAccess:
        assert self.access.units is not None, 'on_dispatcher built no units access'
        return self.access.units

    async def verify(self) -> VerifyResult:
        self._attempts += 1
        config = OrchestratorConfig(
            project_root=self.checkout, verify_cold_preprovision_command='', verify_cache=_RUST_AUTO,
            test_command='python3 verify.py', lint_command='', type_check_command='',
            verify_env=self.verify_env, verify_command_timeout_secs=VERIFY_TIMEOUT_SECONDS,
            verify_cold_command_timeout_secs=VERIFY_TIMEOUT_SECONDS,
        )
        return await run_scoped_verification(
            self.checkout, config, [], role=self._role, is_merge_verify=self._role == 'merge', force_workspace=True, verify_cache=self.access, max_retries=0,
            task_id='15449', attempt_id=self._attempts,
        )

    async def recorded(self, result: VerifyResult) -> tuple[int, dict]:
        """*result*'s workflow_verify row, emitted as the task workflow emits it, and its reports
        admitted citing it; the row's id and its ``test_unit`` field."""
        event_id = self.events.emit(
            EventType.workflow_verify, task_id='15449',
            data=workflow_verify_event_data(
                result.passed, tip_sha=self.tip, base_sha=None, branch='main', result=result,
                site=VerifySite.IMPLEMENT, runner='local',
            ),
        )
        assert event_id is not None, 'the event store emitted no workflow_verify row'
        assert result.test_units is not None, 'the verify carries no test-unit record'
        await self.units.admit(result.test_units, evidence_event_id=event_id, run_id=_RUN_ID)
        if self.units.filing is not None:
            await self.units.filing.settled()
        (row,) = [row for row in self.events.fetch_events_by_type(EventType.workflow_verify) if row['id'] == event_id]
        return event_id, row['data']['test_unit']


def _begin_answer(result: VerifyResult) -> docs.BuildAnswer:
    """The one answer of begin the fixture's verify wrote in *result*'s test output."""
    (answer,) = [line.removeprefix(BEGIN_ANSWERED) for line in result.test_output.splitlines()
                 if line.startswith(BEGIN_ANSWERED)]
    return docs.load_build_answer(answer)


@pytest.mark.defect('review:15449:4ea90840feb0')
@pytest.mark.host
@pytest.mark.asyncio
async def test_a_local_verify_records_the_fixture_then_would_replay_it_then_replays_it_and_records_no_green(
    tmp_path: Path,
) -> None:
    dispatcher = _Dispatcher(tmp_path)

    first = await dispatcher.verify()
    assert first.passed, first.summary
    first_id, fields = await dispatcher.recorded(first)
    tested = [session for session in fields['sessions'] if session['leg'] == Leg.TEST.value]
    assert tested == [
        {'module': None, 'leg': Leg.TEST.value, 'ending': 'reported', 'reason': None, 'faults': [], 'superseded': False},
    ], fields
    assert fields['ran_because'] == {docs.DecisionReason.NO_RECORDING.value: len(_RUST_UNITS)}, fields
    stored = await dispatcher.units.store.recordings(_RUST_UNITS)
    assert sorted(stored) == sorted(_RUST_UNITS), stored
    assert {recording.evidence_event_id for recordings in stored.values() for recording in recordings} == {first_id}

    second = await dispatcher.verify()
    assert second.passed, second.summary
    _, fields = await dispatcher.recorded(second)
    assert fields['would_replay'] == len(_RUST_UNITS), fields
    assert fields['would_replay'] + sum(fields['ran_because'].values()) == len(_RUST_UNITS), fields
    assert fields['deployed_sha'] == DEPLOYED.sha
    assert (fields['contents_checked'], fields['programs_left_out']) == (len(FIXTURE_TESTS), []), fields

    await dispatcher.units.store.write_class_record(class_record(docs.TestUnitClass.RUST, docs.ClassState.ON))
    third = await dispatcher.verify()
    assert third.passed, third.summary
    third_id, fields = await dispatcher.recorded(third)
    assert fields['replayed'] == len(_RUST_UNITS), fields
    assert sorted(entry.program for entry in _begin_answer(third).left_out) == sorted(FIXTURE_TESTS)
    assert fields['programs_left_out'] == sorted(FIXTURE_TESTS), fields
    assert (fields['programs_built'], fields['contents_checked']) == (0, 0), fields
    assert fields['no_verdict'] is None, fields
    assert third.cache_record is not None, 'the verify did not join the A7 cache'
    legs = {leg_run.unit_id: leg_run.leg for leg_run in third.cache_record.legs}
    assert legs[module_leg_name(None, Leg.TEST)].rests_on_test_unit_replays
    assert dispatcher.access.registry is not None
    greens = await record_greens(
        dispatcher.access.registry, third.cache_record, flake_suppressed=False,
        evidence=VerifyEvidenceRef(third_id, _RUN_ID, dispatcher.tip, third.passed),
    )
    assert (greens.recorded, greens.tree.admitted) == ((), False), greens


@pytest.mark.defect('review:15449:b2675054aa4b')
@pytest.mark.host
@pytest.mark.asyncio
async def test_a_policy_the_loader_refuses_is_named_on_the_event_of_a_verify_that_still_passes(tmp_path: Path) -> None:
    dispatcher = _Dispatcher(tmp_path)
    with open(dispatcher.checkout / 'policy.toml', 'a') as policy:
        policy.write('\n[nonsense]\nx = 1\n')

    result = await dispatcher.verify()

    assert result.passed, result.summary
    _, fields = await dispatcher.recorded(result)
    [tested] = [session for session in fields['sessions'] if session['leg'] == Leg.TEST.value]
    assert tested['ending'] == 'unused', fields
    assert any('is refused' in fault and 'nonsense' in fault for fault in tested['faults']), fields


_SIZED_DATA = 'crates/core/data/sized.txt'
_SIZED_UNIT = docs.rust_unit_id('fixture-core::sized@debug', 'has_five_bytes')
#: A test that asks how long a tracked file is and never reads it: a recording keeps the type and mode
#: of a path a test only asked about, not its length, so it still holds after an edit.
_SIZED = MappingProxyType({
    _SIZED_DATA: 'five\n',
    'crates/core/tests/sized.rs': """#[test]
fn has_five_bytes() {
    assert_eq!(std::fs::metadata("data/sized.txt").unwrap().len(), 5);
}
""",
})


async def _units(dispatcher: _Dispatcher, *words: str) -> list[str]:
    """What `verify-cache units` *words* prints for the dispatcher's project, exiting 0. The runner puts
    back both variables, the second of which loading a config sets: were either to stay, the units of the
    next verify would start in another environment than their recordings."""
    config = dispatcher.project_root / 'dark-factory-orchestrator.yaml'
    config.write_text(yaml.dump({
        'project_root': str(dispatcher.project_root), 'verify_cache': {'units_rust': TestUnitSwitch.AUTO.value}}))
    runner = CliRunner(env={'ORCH_PROJECT_ROOT': str(dispatcher.project_root), 'ORCH_CONFIG_PATH': None})
    shown = await asyncio.to_thread(runner.invoke, main, ['verify-cache', 'units', *words, '--config', str(config)])
    assert shown.exit_code == 0, shown.output
    return [line.strip() for line in shown.output.splitlines()]


@pytest.mark.host
@pytest.mark.asyncio
async def test_a_missed_input_is_counted_on_the_row_evicted_pinned_filed_once_shown_and_run_from_then_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, str(tmp_path / 'dark-factory'))
    tasks = FakeTaskServer()
    with tasks.serve() as server:
        await _a_missed_input_is_filed_once(_Dispatcher(tmp_path, _SIZED, server.url), tasks)


async def _a_missed_input_is_filed_once(dispatcher: _Dispatcher, tasks: FakeTaskServer) -> None:
    first = await dispatcher.verify()
    assert first.passed, first.summary
    _, fields = await dispatcher.recorded(first)
    assert list(await dispatcher.units.store.recordings([_SIZED_UNIT])) == [_SIZED_UNIT], fields
    (dispatcher.checkout / _SIZED_DATA).write_text('no longer five\n')

    second = await dispatcher.verify()
    assert not second.passed, second.summary
    _, fields = await dispatcher.recorded(second)
    assert fields['divergences'] == {docs.DivergenceKind.MISSED_INPUT.value: 1}, fields
    assert fields['would_replay'] == len(_RUST_UNITS) + 1, fields
    assert await dispatcher.units.store.recordings([_SIZED_UNIT]) == {}

    [task] = tasks.created_tasks()
    assert task['metadata']['filed_from_project'] == 'dispatcher', task
    assert _SIZED_UNIT in task['description'] and 'failed, failed' in task['description'], task
    shown = await _units(dispatcher, 'status')
    pinned = f'pin test_unit {_SIZED_UNIT}: missed_input, task dark_factory#{task["id"]}'
    assert any(line.startswith(pinned) for line in shown), shown

    third = await dispatcher.verify()
    _, fields = await dispatcher.recorded(third)
    assert fields['ran_because'] == {docs.DecisionReason.PINNED.value: 1}, fields
    assert fields['divergences'] == {}, fields
    assert len(tasks.created_tasks()) == 1


_STAMPED_PROGRAM = 'fixture-core::stamped@debug'
_STAMP = 'DF_FIXTURE_STAMP'
#: A test program that holds the value a variable had when it was built, which its inputs do not name.
_STAMPED = MappingProxyType({
    'crates/core/tests/stamped.rs': f"""#[test]
fn says_its_stamp() {{
    println!("{{:?}}", option_env!("{_STAMP}"));
}}
""",
})


@pytest.mark.host
@pytest.mark.asyncio
async def test_a_wrong_build_is_counted_on_the_row_pinned_filed_once_with_the_project_and_checked_from_then_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, str(tmp_path / 'dark-factory'))
    tasks = FakeTaskServer()
    with tasks.serve() as server:
        await _a_wrong_build_is_filed_once(_Dispatcher(tmp_path, _STAMPED, server.url), tasks)


async def _a_wrong_build_is_filed_once(dispatcher: _Dispatcher, tasks: FakeTaskServer) -> None:
    first = await dispatcher.verify()
    assert first.passed, first.summary
    _, fields = await dispatcher.recorded(first)
    assert (fields['builds'], fields['contents_checked']) == (len(FIXTURE_TESTS) + 1, 0), fields
    dispatcher.verify_env[_STAMP] = 'another build'

    second = await dispatcher.verify()
    assert second.passed, second.summary
    _, fields = await dispatcher.recorded(second)
    assert fields['divergences'] == {docs.DivergenceKind.WRONG_BUILD.value: 1}, fields
    assert (fields['contents_checked'], fields['no_verdict']) == (len(FIXTURE_TESTS) + 1, None), fields

    [task] = tasks.created_tasks()
    assert _STAMPED_PROGRAM in task['description'] and 'came out as' in task['description'], task
    shown = await _units(dispatcher, 'status')
    pinned = f'pin program {_STAMPED_PROGRAM}: wrong_build, task dispatcher#{task["id"]}'
    assert any(line.startswith(pinned) for line in shown), shown

    third = await dispatcher.verify()
    assert third.passed, third.summary
    _, fields = await dispatcher.recorded(third)
    assert (fields['divergences'], fields['contents_checked']) == ({}, len(FIXTURE_TESTS) + 1), fields
    assert fields['ran_because'] == {docs.DecisionReason.PINNED.value: 1}, fields
    [pin] = await dispatcher.units.store.pins()
    assert pin.history.held_at is not None, pin
    assert len(tasks.created_tasks()) == 1


@pytest.mark.host
@pytest.mark.asyncio
async def test_a_merge_verify_that_meets_the_last_conditions_turns_rust_on_and_leo_gets_one_record(tmp_path: Path) -> None:
    dispatcher = _Dispatcher(tmp_path, role='merge')
    store = dispatcher.units.store

    first = await dispatcher.verify()
    assert first.passed, first.summary
    _, fields = await dispatcher.recorded(first)
    assert fields['recordings'] == len(_RUST_UNITS), fields
    cost, saving = fields['tracer_cpu_seconds'], fields['saved_cpu_seconds']
    [host] = await store.host_records()
    assert host.canary_passed_at is not None and host.canary_failing_since is None, (host, fields)
    almost = (await store.class_records())[docs.TestUnitClass.RUST]
    await store.write_class_record(dataclasses.replace(
        almost, period_start=datetime.now(UTC) - timedelta(hours=25), merge_verifies=9, checks=999))

    second = await dispatcher.verify()
    assert second.passed, second.summary
    second_id, fields = await dispatcher.recorded(second)
    assert fields['would_replay'] == len(_RUST_UNITS), fields
    shown = await _units(dispatcher, 'status')
    [rust] = [line for line in shown if line.startswith('rust: ')]
    assert rust.startswith('rust: on since '), shown
    for condition in state.Condition:
        assert any(line.startswith(f'{condition}: met, ') for line in shown), (condition, shown)
    cost, saving = cost + fields['tracer_cpu_seconds'], saving + fields['saved_cpu_seconds']
    assert cost > 0 and saving > 0, fields
    economics = f'economics: not enough days, cost {cost:.1f} s and saving {saving:.1f} s of CPU on '
    assert any(line.startswith(economics) for line in shown), (economics, shown)
    [told] = dispatcher.escalations.get_pending()
    assert (told.level, told.category) == (2, EscalationCategory.TEST_UNIT_CACHE_STATE), told
    assert 'rust is on' in told.summary and '10 merge verifies' in told.detail, told
    assert any(str(second_id) in line for line in await _units(dispatcher, 'check', 'live'))

    third = await dispatcher.verify()
    assert third.passed, third.summary
    _, fields = await dispatcher.recorded(third)
    assert (fields['replayed'], fields['no_verdict']) == (len(_RUST_UNITS), None), fields
    assert (await store.class_records())[docs.TestUnitClass.RUST].state is docs.ClassState.ON
    assert [record.id for record in dispatcher.escalations.get_pending()] == [told.id]
