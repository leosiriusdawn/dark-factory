"""One task per divergence, in the project its kind belongs to (units/filing.py;
plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 On every divergence, step 3, and Storms): passes
over a real registry and a fake task server that keeps one store per project."""
from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from _fake_task_server import FakeTaskServer
from _verify_cache_test_units import NOW, OBSERVATIONS, PROGRAM, rust_unit
from _verify_cache_units_sessions import INFRA, RUST, divergence
from shared.finding_key import finding_key
from shared.project_id import project_id_for_root
from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV, CheckoutRootError
from shared.testing_sockets import refused_port

from orchestrator.verify_cache.task_server import SERVER_DEADLINE_SECS
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import parts, pins
from orchestrator.verify_cache.units.evidence import EvidenceFiles
from orchestrator.verify_cache.units.filing import (
    SITES_LISTED,
    DivergenceFiling,
    dark_factory_root_for,
)
from orchestrator.verify_cache.units.store import TestUnitStore

pytestmark = [pytest.mark.medium, pytest.mark.asyncio, pytest.mark.usefixtures('loop_clock_held')]

K = docs.DivergenceKind
_UNIT = rust_unit('beam::cantilever')
_SIBLING = rust_unit('beam::plate')
_ELSEWHERE = rust_unit('tests::adds', 'reify-core@debug')
_SCRIPT = 'scripts/check.sh'
_FAILED = docs.LaterRunOutcome.FAILED
_UNDECIDED = {'status': 'pending', 'reason': 'wait_timeout'}
#: The finding key of the summary of NOW's Rust divergences that dark-factory's side has over its tasks.
_SUMMARY_KEY = finding_key(
    'repo', f'slug:test-units-reify-rust-{NOW.date().isoformat()}', 'kind:test-unit-cache-storm')
HOUR, DAY = timedelta(hours=1), timedelta(days=1)


class _Dispatcher:
    """Reify's dispatcher, as the filing sees it: its registry, its evidence, and an instant, *now*."""

    def __init__(self, base: Path, url: str) -> None:
        self.now = NOW
        self.project_root = base / 'reify'
        self.dark_factory: Path | None = base / 'dark-factory'
        self.store = TestUnitStore(self.project_root / 'verify_cache.db', clock=lambda: self.now)
        self.evidence = EvidenceFiles.of(self.project_root)
        self.filing = self.filing_to(url)

    def filing_to(self, url: str) -> DivergenceFiling:
        return DivergenceFiling(
            project_root=self.project_root, store=self.store, evidence=self.evidence, task_server_url=url,
            dark_factory_root=self._dark_factory_root, clock=lambda: self.now,
        )

    def _dark_factory_root(self) -> Path:
        if self.dark_factory is None:
            raise CheckoutRootError('no checkout of project dark_factory')
        return self.dark_factory

    async def diverge(self, *divergences: docs.Divergence) -> None:
        """What admission does with a report's *divergences*."""
        await self.filing.keep_evidence(divergences)
        await self.store.record_divergences(divergences)

    async def verify(self, *divergences: docs.Divergence, run_id: str = 'verify-run-1') -> None:
        """A verify whose report has *divergences*, and the pass it asks for."""
        await self.diverge(*divergences)
        await self.filing.run_pass(run_id)

    async def tasks(self) -> dict[str, pins.TaskRef | None]:
        """The task of each pin, by its subject."""
        return {pin.subject: pin.task for pin in await self.store.pins()}

    async def programs_of(self, task: pins.TaskRef) -> list[str]:
        """The program of each pin of a Rust unit that holds *task*."""
        return [docs.rust_unit_program(subject) for subject, held in (await self.tasks()).items() if held == task]


@pytest.fixture
def tasks() -> FakeTaskServer:
    return FakeTaskServer()


@pytest.fixture
def dispatcher(tmp_path: Path, tasks: FakeTaskServer) -> Iterator[_Dispatcher]:
    with tasks.serve() as server:
        dispatcher = _Dispatcher(tmp_path, server.url)
        tasks.clock = lambda: dispatcher.now
        yield dispatcher


def _missed(unit: str = _UNIT) -> docs.Divergence:
    return divergence(K.MISSED_INPUT, unit)


def _ref(task: dict[str, Any], project: str = 'dark_factory') -> pins.TaskRef:
    return pins.TaskRef(project, int(task['id']))


class TestWhereATaskGoes:
    @pytest.mark.parametrize(('kind', 'project'), [
        (K.MISSED_INPUT, 'dark-factory'), (K.UNSTABLE_OBSERVATIONS, 'dark-factory'), (K.UNCLASSIFIED, 'dark-factory'),
        (K.UNSTABLE_RESULT, 'reify'), (K.WRONG_BUILD, 'reify'), (K.SHARED_PATH, 'reify'),
    ])
    async def test_each_kind_files_one_task_into_the_project_its_row_names(
        self, tmp_path: Path, dispatcher: _Dispatcher, tasks: FakeTaskServer, kind: docs.DivergenceKind, project: str,
    ):
        subject = PROGRAM if kind is K.WRONG_BUILD else _UNIT

        await dispatcher.verify(divergence(kind, subject))

        [task] = tasks.created_tasks()
        assert tasks.created_tasks(str(tmp_path / project)) == (task,)
        assert await dispatcher.tasks() == {subject: _ref(task, project.replace('-', '_'))}

    async def test_dark_factorys_own_dispatcher_files_both_sides_into_its_one_store(
        self, tmp_path: Path, tasks: FakeTaskServer,
    ):
        with tasks.serve() as server:
            dispatcher = _Dispatcher(tmp_path, server.url)
            dispatcher.project_root = tmp_path / 'dark-factory'
            dispatcher.filing = dispatcher.filing_to(server.url)
            await dispatcher.verify(_missed(), divergence(K.UNSTABLE_RESULT, _ELSEWHERE))

        created = tasks.created_tasks(str(tmp_path / 'dark-factory'))
        assert len(created) == len(tasks.created_tasks()) == 2
        assert all('filed_from_project' not in task['metadata'] for task in created)


class TestWhatATaskCarries:
    async def test_the_kind_the_unit_both_traces_and_the_later_runs(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        ran = parts.ObservationSet((*OBSERVATIONS, parts.Observation(parts.ObservationKind.FILE, '/etc/hosts', 'sha256:aa')))
        await dispatcher.verify(docs.Divergence(
            K.MISSED_INPUT, _UNIT, RUST, parts.ObservationSet(OBSERVATIONS), ran, (_FAILED, _FAILED)))

        [task] = tasks.created_tasks()
        assert 'missed input' in task['title'] and PROGRAM in task['title']
        for told in (_UNIT, 'failed, failed', '/etc/hosts', 'recording observed 2', 'run observed 3'):
            assert told in task['description']
        [kept] = dispatcher.evidence.directory.iterdir()
        assert str(kept) in task['description']
        assert task['metadata']['filed_from_project'] == 'reify'
        assert task['metadata']['x_finding_run'] == 'verify-run-1'
        assert 'files' not in task['metadata']

    async def test_a_shared_paths_task_says_that_no_run_exists(self, dispatcher: _Dispatcher, tasks: FakeTaskServer):
        await dispatcher.verify(docs.Divergence(
            K.SHARED_PATH, _UNIT, RUST, parts.ObservationSet(OBSERVATIONS), None))

        [task] = tasks.created_tasks()
        assert 'no run' in task['description']

    async def test_evidence_that_cannot_be_written_keeps_nothing_from_being_filed(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, caplog: pytest.LogCaptureFixture,
    ):
        dispatcher.evidence.directory.parent.mkdir(parents=True)
        dispatcher.evidence.directory.write_text('a file where the directory goes')

        with caplog.at_level(logging.WARNING):
            await dispatcher.verify(_missed())

        [task] = tasks.created_tasks()
        assert 'is not kept' in task['description']
        assert any('evidence' in message for message in caplog.messages)


class TestOneTaskPerSite:
    async def test_units_of_one_program_share_a_task_that_names_them(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(_missed(_UNIT), _missed(_SIBLING))

        [task] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: _ref(task), _SIBLING: _ref(task)}
        assert _UNIT in task['description'] and _SIBLING in task['description']

    async def test_a_later_unit_of_the_program_joins_its_open_task(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(_missed(_UNIT))
        await dispatcher.verify(_missed(_SIBLING))

        [task] = tasks.created_tasks()
        assert (await dispatcher.tasks())[_SIBLING] == _ref(task)

    async def test_another_program_another_kind_and_another_class_have_their_own(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(
            _missed(_UNIT), _missed(_ELSEWHERE), divergence(K.UNSTABLE_OBSERVATIONS, _SIBLING),
            divergence(K.MISSED_INPUT, _SCRIPT, INFRA),
        )

        assert len(tasks.created_tasks()) == 4
        assert len(set((await dispatcher.tasks()).values())) == 4

    async def test_the_same_divergence_again_while_the_task_is_open_files_nothing(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(_missed())
        dispatcher.now += HOUR
        await dispatcher.verify(_missed())

        [task] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: _ref(task)}

    async def test_with_no_pins_the_server_is_not_called(self, dispatcher: _Dispatcher, tasks: FakeTaskServer):
        await dispatcher.verify()

        assert tasks.calls() == ()


class TestAFilingThatFails:
    async def test_a_server_that_cannot_be_reached_keeps_the_pin_and_the_next_pass_files_it_whole(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        reachable = dispatcher.filing
        with refused_port() as port:
            dispatcher.filing = dispatcher.filing_to(f'http://127.0.0.1:{port}')
            await dispatcher.verify(docs.Divergence(
                K.MISSED_INPUT, _UNIT, RUST, parts.ObservationSet(OBSERVATIONS), parts.ObservationSet(OBSERVATIONS),
                (_FAILED, _FAILED)))
        assert await dispatcher.tasks() == {_UNIT: None}

        dispatcher.filing = reachable
        await dispatcher.verify()

        [task] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: _ref(task)}
        assert 'failed, failed' in task['description']

    async def test_a_submission_without_a_ticket_is_made_again(self, dispatcher: _Dispatcher, tasks: FakeTaskServer):
        tasks.refuse_next('submit_task')
        await dispatcher.verify(_missed())
        assert await dispatcher.tasks() == {_UNIT: None}

        await dispatcher.verify()

        [task] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: _ref(task)}

    async def test_a_ticket_not_decided_yet_is_followed_and_not_submitted_again(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        target = tasks.seed('pending', {})
        await dispatcher.diverge(_missed())
        [kept] = dispatcher.evidence.directory.iterdir()
        tasks.script_next_ticket(kept.stem, _UNDECIDED, {'status': 'combined', 'task_id': target})
        await dispatcher.verify()
        assert await dispatcher.tasks() == {_UNIT: None}

        await dispatcher.verify()

        assert await dispatcher.tasks() == {_UNIT: pins.TaskRef('dark_factory', int(target))}
        assert len(tasks.calls('submit_task')) == 1

    @pytest.mark.defect('review:15452:b5ac5086fc54')
    async def test_a_site_whose_submissions_fail_is_submitted_twice_at_most_whatever_other_classes_file(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.diverge(_missed())
        [rust] = dispatcher.evidence.names()
        await dispatcher.diverge(divergence(K.MISSED_INPUT, _SCRIPT, INFRA))
        [infra] = dispatcher.evidence.names() - {rust}
        tasks.script_next_ticket(infra, _UNDECIDED)

        for _ in range(4):
            tasks.script_next_ticket(rust, {'status': 'failed', 'reason': 'server_restart'})
            await dispatcher.verify()

        assert tasks.submitted_keys().count(rust) == 2

    async def test_an_unknown_dark_factory_root_is_named_and_holds_back_its_side_alone(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, caplog: pytest.LogCaptureFixture,
    ):
        root, dispatcher.dark_factory = dispatcher.dark_factory, None
        with caplog.at_level(logging.WARNING):
            await dispatcher.verify(_missed(), divergence(K.UNSTABLE_RESULT, _ELSEWHERE))
        [task] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: None, _ELSEWHERE: _ref(task, 'reify')}
        assert any('no checkout of project dark_factory' in message for message in caplog.messages)

        dispatcher.dark_factory = root
        await dispatcher.verify()

        assert (await dispatcher.tasks())[_UNIT] is not None


class TestTheHeldLoopClock:
    """Guards this module's loop_clock_held mark: on a running clock the pass files nothing, and the next tries again."""

    async def test_a_stall_past_every_deadline_of_a_pass_costs_none_of_its_calls_an_answer(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, monkeypatch: pytest.MonkeyPatch,
    ):
        loop_class = type(asyncio.get_running_loop())
        running = loop_class.time
        await dispatcher.diverge(_missed())

        with tasks.holding() as holds_a_call:
            filing = asyncio.create_task(dispatcher.filing.run_pass('verify-run-1'))
            await asyncio.to_thread(holds_a_call.wait)
            monkeypatch.setattr(loop_class, 'time', lambda loop: running(loop) + SERVER_DEADLINE_SECS)
            await asyncio.sleep(0)
        await filing

        [task] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: _ref(task)}


class TestAfterTheTaskClosed:
    @pytest.mark.parametrize('closed', ['done', 'cancelled'])
    async def test_a_divergence_after_the_closing_files_a_new_task(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, closed: str,
    ):
        await dispatcher.verify(_missed())
        [first] = tasks.created_tasks()
        tasks.set_status(first['id'], closed, NOW + HOUR)

        dispatcher.now = NOW + 2 * HOUR
        await dispatcher.verify(_missed())

        [_, second] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: _ref(second)}
        assert second['metadata']['x_supersedes_task'] == first['id']

    async def test_it_is_filed_though_the_closed_task_was_written_again_before_the_retry(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        """updatedAt is the only closing time there is, and any later write moves it."""
        await dispatcher.verify(_missed())
        [first] = tasks.created_tasks()
        tasks.set_status(first['id'], 'done', NOW + HOUR)
        dispatcher.now = NOW + 2 * HOUR
        tasks.refuse_next('submit_task')
        await dispatcher.verify(_missed())
        tasks.set_status(first['id'], 'done', NOW + 3 * HOUR)

        dispatcher.now = NOW + 4 * HOUR
        await dispatcher.verify()

        [_, second] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: _ref(second)}

    async def test_one_from_before_the_closing_belongs_to_the_closed_task(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(_missed())
        [task] = tasks.created_tasks()
        tasks.set_status(task['id'], 'done', NOW + HOUR)

        dispatcher.now = NOW + 2 * HOUR
        await dispatcher.verify()

        assert await dispatcher.tasks() == {_UNIT: _ref(task)}
        assert len(tasks.created_tasks()) == 1

    @staticmethod
    async def _closed_before_its_ticket_was_read(
        dispatcher: _Dispatcher, tasks: FakeTaskServer, *divergences: docs.Divergence,
    ) -> dict[str, Any]:
        """The task of _UNIT's divergence, created after the pass that submitted it and closed an hour later;
        then two hours after the divergence a verify with *divergences*."""
        await dispatcher.diverge(_missed())
        [kept] = dispatcher.evidence.directory.iterdir()
        tasks.script_next_ticket(kept.stem, _UNDECIDED, {'status': 'created'})
        await dispatcher.verify()
        [task_id] = tasks.curate()
        tasks.set_status(task_id, 'done', NOW + HOUR)

        dispatcher.now = NOW + 2 * HOUR
        await dispatcher.verify(*divergences)
        return tasks.task(task_id)

    async def test_one_whose_task_closed_before_its_ticket_was_read_belongs_to_that_task(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        first = await self._closed_before_its_ticket_was_read(dispatcher, tasks)
        assert await dispatcher.tasks() == {_UNIT: _ref(first)}

        dispatcher.now += HOUR
        await dispatcher.verify()

        assert await dispatcher.tasks() == {_UNIT: _ref(first)}
        assert len(tasks.created_tasks()) == 1

    @pytest.mark.defect('review:15452:b5ac5086fc54')
    async def test_one_whose_ticket_was_decided_while_another_class_was_filed_belongs_to_that_task(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.diverge(_missed())
        [rust] = dispatcher.evidence.names()
        tasks.script_next_ticket(rust, _UNDECIDED, {'status': 'created'})
        await dispatcher.verify(divergence(K.MISSED_INPUT, _SCRIPT, INFRA))
        created = tasks.created_tasks()
        assert len(created) == 2
        for task in created:
            tasks.set_status(task['id'], 'done', NOW + HOUR)

        dispatcher.now = NOW + 2 * HOUR
        await dispatcher.verify()

        [first] = [task for task in created if rust in task['metadata']['x_finding_key']]
        assert (await dispatcher.tasks())[_UNIT] == _ref(first)
        assert len(tasks.created_tasks()) == 2

    async def test_one_after_such_a_closing_files_a_new_task_once_the_closing_is_read(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        first = await self._closed_before_its_ticket_was_read(dispatcher, tasks, _missed())

        dispatcher.now += HOUR
        await dispatcher.verify()

        [_, second] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: _ref(second)}
        assert second['metadata']['x_supersedes_task'] == first['id']

    @pytest.mark.defect('review:15452:bcce20b45bcd')
    async def test_one_after_the_closing_of_a_task_its_ticket_was_folded_into_files_a_new_task(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.diverge(_missed())
        [key] = dispatcher.evidence.names()
        another = tasks.seed('pending', {}, project_root=str(dispatcher.dark_factory))
        tasks.script_next_ticket(key, _UNDECIDED, {'status': 'combined', 'task_id': another})
        await dispatcher.verify()
        tasks.set_status(another, 'done', NOW + HOUR)

        dispatcher.now = NOW + 2 * HOUR
        await dispatcher.verify(_missed())
        assert await dispatcher.tasks() == {_UNIT: _ref(tasks.task(another))}
        dispatcher.now += HOUR
        await dispatcher.verify()

        [new] = tasks.created_tasks()
        assert await dispatcher.tasks() == {_UNIT: _ref(new)}

    @pytest.mark.parametrize('closed', ['done', 'cancelled'])
    async def test_a_day_of_holding_later_the_pin_lifts_and_its_evidence_goes(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, closed: str,
    ):
        await dispatcher.verify(_missed(_UNIT), _missed(_ELSEWHERE))
        for task in tasks.created_tasks():
            tasks.set_status(task['id'], closed, NOW + HOUR)
        for dispatcher.now in (NOW + 2 * HOUR, NOW + 2 * HOUR + DAY):
            await dispatcher.store.note_held(pins.PinSubject.TEST_UNIT, [_UNIT])

        await dispatcher.verify()

        assert list(await dispatcher.tasks()) == [_ELSEWHERE]
        [kept] = dispatcher.evidence.directory.iterdir()
        assert _ELSEWHERE in kept.read_text()

    async def test_evidence_stays_while_another_unit_of_the_site_is_pinned(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(_missed(_UNIT), _missed(_SIBLING))
        [task] = tasks.created_tasks()
        tasks.set_status(task['id'], 'done', NOW + HOUR)
        for dispatcher.now in (NOW + 2 * HOUR, NOW + 2 * HOUR + DAY):
            await dispatcher.store.note_held(pins.PinSubject.TEST_UNIT, [_UNIT])

        await dispatcher.verify()

        assert list(await dispatcher.tasks()) == [_SIBLING]
        assert len(list(dispatcher.evidence.directory.iterdir())) == 1

    async def test_an_open_task_holds_its_pin_however_long_it_held(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(_missed())
        [task] = tasks.created_tasks()
        tasks.set_status(task['id'], 'blocked', NOW)
        for dispatcher.now in (NOW + HOUR, NOW + 30 * DAY):
            await dispatcher.store.note_held(pins.PinSubject.TEST_UNIT, [_UNIT])

        await dispatcher.verify()

        assert await dispatcher.tasks() == {_UNIT: _ref(task)}

    async def test_a_status_that_cannot_be_read_changes_no_pin_and_one_the_store_lacks_is_named(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, caplog: pytest.LogCaptureFixture,
    ):
        await dispatcher.verify(_missed())
        [task] = tasks.created_tasks()
        tasks.set_status(task['id'], 'done', NOW + HOUR)
        dispatcher.now = NOW + 30 * DAY
        tasks.refuse_next('get_tasks')

        with caplog.at_level(logging.WARNING):
            await dispatcher.verify()
            assert await dispatcher.tasks() == {_UNIT: _ref(task)}
            assert any('scripted refusal of get_tasks' in message for message in caplog.messages)
            tasks.remove(task['id'])
            await dispatcher.verify()

        assert await dispatcher.tasks() == {_UNIT: _ref(task)}
        assert any(f'dark_factory#{task["id"]}' in message for message in caplog.messages)


def _programs(first: int, last: int, kind: docs.DivergenceKind = K.MISSED_INPUT) -> list[docs.Divergence]:
    """One divergence of *kind* in each of the programs numbered *first* to *last*."""
    return [divergence(kind, rust_unit('tests::adds', f'crate-{number:02}@debug')) for number in range(first, last + 1)]


def _is_summary(task: dict[str, Any]) -> bool:
    return 'more divergences' in task['title']


def _own_tasks(tasks: FakeTaskServer, project_root: Path | None = None) -> list[dict[str, Any]]:
    """The created tasks that are about one site."""
    root = None if project_root is None else str(project_root)
    return [task for task in tasks.created_tasks(root) if not _is_summary(task)]


def _summaries(tasks: FakeTaskServer, project_root: Path | None = None) -> list[dict[str, Any]]:
    root = None if project_root is None else str(project_root)
    return [task for task in tasks.created_tasks(root) if _is_summary(task)]


@pytest.fixture
def another_authors(dispatcher: _Dispatcher, tasks: FakeTaskServer) -> dict[str, Any]:
    """A pending dark-factory task somebody wrote, into which the curator folds the summary of NOW's Rust storm."""
    task_id = tasks.seed(
        'pending', {}, project_root=str(dispatcher.dark_factory),
        details='FILES_TO_MODIFY: a.rs\nDETAILS: the plan a human wrote')
    tasks.script_next_ticket(_SUMMARY_KEY, {'status': 'combined', 'task_id': task_id})
    return tasks.task(task_id)


class TestStorms:
    async def test_eleven_sites_in_one_day_file_ten_tasks_and_a_summary(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(*_programs(1, 11))

        assert len(_own_tasks(tasks)) == 10
        [summary] = _summaries(tasks)
        [listed] = [subject for subject, ref in (await dispatcher.tasks()).items() if ref == _ref(summary)]
        assert listed.partition('$')[0] in summary['details']
        assert None not in (await dispatcher.tasks()).values()
        [filed] = (await dispatcher.store.class_records())[RUST].filings
        assert (filed.day, filed.filed) == (NOW.date(), 10)

    async def test_ten_sites_need_no_summary(self, dispatcher: _Dispatcher, tasks: FakeTaskServer):
        await dispatcher.verify(*_programs(1, 10))

        assert (len(_own_tasks(tasks)), _summaries(tasks)) == (10, [])

    async def test_the_passes_of_one_day_share_its_ten_and_its_one_summary(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(*_programs(1, 6))
        dispatcher.now += HOUR
        await dispatcher.verify(*_programs(7, 11))
        dispatcher.now += HOUR
        await dispatcher.verify(*_programs(12, 12))

        assert len(_own_tasks(tasks)) == 10
        [summary] = _summaries(tasks)
        listed = [subject for subject, ref in (await dispatcher.tasks()).items() if ref == _ref(summary)]
        assert len(listed) == 2
        assert all(subject.partition('$')[0] in summary['details'] for subject in listed)
        assert None not in (await dispatcher.tasks()).values()

    async def test_the_two_projects_share_the_ten_of_a_class_and_each_lists_its_own_rest(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(*_programs(1, 11), *_programs(21, 21, K.UNSTABLE_RESULT))

        assert len(_own_tasks(tasks, dispatcher.dark_factory)) == 10
        assert _own_tasks(tasks, dispatcher.project_root) == []
        [_] = _summaries(tasks, dispatcher.dark_factory)
        [summary] = _summaries(tasks, dispatcher.project_root)
        assert 'crate-21@debug' in summary['details']
        assert (await dispatcher.tasks())[rust_unit('tests::adds', 'crate-21@debug')] == _ref(summary, 'reify')

    async def test_each_class_has_its_own_ten(self, dispatcher: _Dispatcher, tasks: FakeTaskServer):
        await dispatcher.verify(*_programs(1, 11), divergence(K.MISSED_INPUT, _SCRIPT, INFRA))

        assert len(_own_tasks(tasks)) == 11
        records = await dispatcher.store.class_records()
        assert {unit_class: record.filings[-1].filed for unit_class, record in records.items()} == {RUST: 10, INFRA: 1}

    async def test_a_listed_site_that_diverges_again_belongs_to_the_open_summary(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(*_programs(1, 11))
        [summary] = _summaries(tasks)
        [listed] = [subject for subject, ref in (await dispatcher.tasks()).items() if ref == _ref(summary)]
        sibling = rust_unit('tests::subtracts', listed.partition('$')[0])

        dispatcher.now += DAY
        await dispatcher.verify(_missed(sibling))

        assert (await dispatcher.tasks())[sibling] == _ref(summary)
        assert len(tasks.created_tasks()) == 11

    async def test_a_listed_site_that_diverges_after_the_summary_closed_gets_a_task_of_its_own(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(*_programs(1, 11))
        [summary] = _summaries(tasks)
        [listed] = [subject for subject, ref in (await dispatcher.tasks()).items() if ref == _ref(summary)]
        tasks.set_status(summary['id'], 'done', NOW + HOUR)

        dispatcher.now = NOW + DAY
        await dispatcher.verify(_missed(listed))

        newest = tasks.created_tasks()[-1]
        assert not _is_summary(newest)
        assert (await dispatcher.tasks())[listed] == _ref(newest)

    async def test_the_next_day_has_ten_of_its_own_and_a_summary_of_its_own(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(*_programs(1, 11))
        dispatcher.now += DAY
        await dispatcher.verify(*_programs(21, 31))

        assert len(_own_tasks(tasks)) == 20
        assert len(_summaries(tasks)) == 2

    async def test_a_submission_without_a_ticket_leaves_its_place_in_the_ten(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        tasks.refuse_next('submit_task')
        await dispatcher.verify(*_programs(1, 10))
        assert len(_own_tasks(tasks)) == 9

        await dispatcher.verify()

        assert (len(_own_tasks(tasks)), _summaries(tasks)) == (10, [])

    @pytest.mark.parametrize('refused', ['get_task', 'update_task'])
    async def test_a_summary_that_cannot_be_told_of_another_site_holds_no_pin_of_it_until_it_is(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, caplog: pytest.LogCaptureFixture, refused: str,
    ):
        await dispatcher.verify(*_programs(1, 11))
        tasks.refuse_next(refused)
        with caplog.at_level(logging.WARNING):
            await dispatcher.verify(*_programs(12, 12))
        assert list((await dispatcher.tasks()).values()).count(None) == 1
        assert any(f'scripted refusal of {refused}' in message for message in caplog.messages)

        await dispatcher.verify()

        [summary] = _summaries(tasks)
        programs = await dispatcher.programs_of(_ref(summary))
        assert [summary['details'].count(f'`{program}`') for program in programs] == [1, 1]

    @pytest.mark.parametrize('decided', ['between two passes', 'when its ticket is read'])
    async def test_a_summary_undecided_at_midnight_is_still_the_task_of_what_it_lists(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, decided: str,
    ):
        tasks.script_next_ticket(_SUMMARY_KEY, _UNDECIDED, _UNDECIDED, {'status': 'created'})
        await dispatcher.verify(*_programs(1, 11))

        dispatcher.now = NOW + DAY
        await dispatcher.verify(*_programs(12, 12))
        assert list((await dispatcher.tasks()).values()).count(None) == 1
        if decided == 'between two passes':
            tasks.curate()
        dispatcher.now += HOUR
        await dispatcher.verify()

        [summary] = _summaries(tasks)
        [listed] = await dispatcher.programs_of(_ref(summary))
        assert summary['details'].count(f'`{listed}`') == 1
        assert len(_own_tasks(tasks)) == 11
        assert None not in (await dispatcher.tasks()).values()

    async def test_a_summary_folded_after_midnight_adds_its_list_to_the_text_there(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, another_authors: dict[str, Any],
    ):
        tasks.script_next_ticket(
            _SUMMARY_KEY, _UNDECIDED, {'status': 'combined', 'task_id': another_authors['id']})
        await dispatcher.verify(*_programs(1, 11))

        dispatcher.now = NOW + DAY
        await dispatcher.verify()

        details = tasks.task(another_authors['id'])['details']
        [listed] = await dispatcher.programs_of(_ref(another_authors))
        assert details.startswith(another_authors['details'])
        assert details.count(f'`{listed}`') == 1
        assert (len(_own_tasks(tasks)), _summaries(tasks)) == (10, [])

    @pytest.mark.defect('review:15452:b5ac5086fc54')
    async def test_tickets_decided_while_the_summary_is_filed_give_their_sites_the_tasks_they_became(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.diverge(*_programs(1, 15))
        for key in dispatcher.evidence.names():
            tasks.script_next_ticket(key, _UNDECIDED, {'status': 'created'})
        await dispatcher.verify()
        tasks.curate()
        for task in tasks.created_tasks():
            tasks.set_status(task['id'], 'done', NOW + HOUR)

        dispatcher.now = NOW + 2 * HOUR
        await dispatcher.verify()

        [summary] = _summaries(tasks)
        own = _own_tasks(tasks)
        assert len(own) == 10
        assert all([len(await dispatcher.programs_of(_ref(task))) == 1 for task in own])
        assert len(await dispatcher.programs_of(_ref(summary))) == 5

    @pytest.mark.defect('review:15452:bcce20b45bcd')
    @pytest.mark.parametrize('closed', ['done', 'cancelled'])
    async def test_sites_over_the_ten_after_the_summary_closed_get_a_new_summary_that_day(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, closed: str,
    ):
        tasks.script_next_ticket(_SUMMARY_KEY, _UNDECIDED, {'status': 'created'})
        await dispatcher.verify(*_programs(1, 11))
        dispatcher.now = NOW + HOUR / 6
        await dispatcher.verify()
        [first] = _summaries(tasks)
        tasks.set_status(first['id'], closed, NOW + HOUR)
        as_closed = tasks.task(first['id'])

        for hours in (2, 3):
            dispatcher.now = NOW + hours * HOUR
            await dispatcher.verify(*(_programs(12, 14) if hours == 2 else ()))

        [_, second] = _summaries(tasks)
        assert tasks.task(first['id']) == as_closed
        assert second['metadata']['x_supersedes_task'] == first['id']
        assert await dispatcher.programs_of(_ref(second)) == [f'crate-{number}@debug' for number in (12, 13, 14)]
        assert len(await dispatcher.programs_of(_ref(first))) == 1

    async def test_a_summary_not_filed_yet_is_followed_by_the_next_pass(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(*_programs(1, 10))
        tasks.refuse_next('submit_task')
        await dispatcher.verify(*_programs(11, 11))
        assert list((await dispatcher.tasks()).values()).count(None) == 1

        await dispatcher.verify()

        [summary] = _summaries(tasks)
        assert (await dispatcher.tasks())[rust_unit('tests::adds', 'crate-11@debug')] == _ref(summary)

    async def test_a_storm_of_hundreds_lists_some_and_counts_the_rest(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        await dispatcher.verify(*(
            divergence(K.MISSED_INPUT, rust_unit('tests::adds', f'crate-{number}@debug')) for number in range(300)))

        [summary] = _summaries(tasks)
        assert summary['details'].count('@debug`') == SITES_LISTED
        assert f'and {290 - SITES_LISTED} more' in summary['details']
        assert list((await dispatcher.tasks()).values()).count(_ref(summary)) == 290

        dispatcher.now += HOUR
        await dispatcher.verify(*(
            divergence(K.MISSED_INPUT, rust_unit('tests::adds', f'crate-{number}@debug')) for number in range(300, 305)))

        [summary] = _summaries(tasks)
        assert summary['details'].count('@debug`') == SITES_LISTED
        assert 'and 5 more' in summary['details']
        assert list((await dispatcher.tasks()).values()).count(_ref(summary)) == 295

    @pytest.mark.defect('review:15452:4d572f3965e4')
    async def test_a_summary_folded_into_anothers_task_adds_its_list_to_the_text_there(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, another_authors: dict[str, Any],
    ):
        await dispatcher.verify(*_programs(1, 11))

        details = tasks.task(another_authors['id'])['details']
        [program] = await dispatcher.programs_of(_ref(another_authors))
        assert details.startswith(another_authors['details'])
        assert details.count(f'`{program}`') == 1
        assert _summaries(tasks) == []

    @pytest.mark.defect('review:15452:4d572f3965e4')
    async def test_a_later_pass_adds_its_own_site_to_that_text_and_repeats_none(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, another_authors: dict[str, Any],
    ):
        await dispatcher.verify(*_programs(1, 11))
        dispatcher.now += HOUR
        await dispatcher.verify(*_programs(12, 12))

        details = tasks.task(another_authors['id'])['details']
        programs = await dispatcher.programs_of(_ref(another_authors))
        assert details.startswith(another_authors['details'])
        assert len(programs) == 2
        assert [details.count(f'`{program}`') for program in programs] == [1, 1]
        assert _summaries(tasks) == []


class TestPassesInTheBackground:
    async def test_what_is_asked_for_during_a_pass_gets_one_after_it(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer,
    ):
        with tasks.holding() as holds_a_call:
            await dispatcher.diverge(_missed(_UNIT))
            dispatcher.filing.ask('verify-run-1')
            await asyncio.to_thread(holds_a_call.wait)
            await dispatcher.diverge(_missed(_ELSEWHERE))
            dispatcher.filing.ask('verify-run-2')
            dispatcher.filing.ask('verify-run-3')
        await dispatcher.filing.settled()

        assert [task['metadata']['x_finding_run'] for task in tasks.created_tasks()] == ['verify-run-1', 'verify-run-3']
        assert None not in (await dispatcher.tasks()).values()

    async def test_a_pass_that_raises_is_logged_and_the_next_one_is_made(
        self, dispatcher: _Dispatcher, tasks: FakeTaskServer, caplog: pytest.LogCaptureFixture,
    ):
        whole = dispatcher.filing

        def broken() -> Path:
            raise RuntimeError('the probe broke')

        await dispatcher.diverge(_missed())
        failing = dataclasses.replace(whole, dark_factory_root=broken)
        with caplog.at_level(logging.WARNING):
            failing.ask('verify-run-1')
            await failing.settled()
        assert any('the probe broke' in message for message in caplog.messages)

        whole.ask('verify-run-2')
        await whole.settled()

        assert len(tasks.created_tasks()) == 1

    async def test_one_that_was_never_asked_for_has_settled(self, dispatcher: _Dispatcher):
        await dispatcher.filing.settled()


class TestDarkFactorysRoot:
    async def test_dark_factorys_own_dispatcher_is_at_it(self, tmp_path: Path):
        assert dark_factory_root_for(tmp_path / 'dark-factory') == tmp_path / 'dark-factory'

    async def test_another_projects_dispatcher_finds_one_with_dark_factorys_id(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, f'{tmp_path / "reify"},{tmp_path / "dark-factory"}')

        assert project_id_for_root(dark_factory_root_for(tmp_path / 'reify')) == 'dark_factory'
