"""A red task verify is recorded as a task_verify_red event, and the next green links back to it (task 12333).

Driven through the real verify loop by orchestrator/tests/_task_verify_red_scene.py.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from _task_verify_red_scene import (
    FAILING_TEST_FILE,
    FIXTURE_FILE,
    OTHER_TEST_FILE,
    SOURCE_FILE,
    TASK_ID,
    TaskVerifyRedScene,
    fix,
    green,
    infra_red,
    rebase_then_fix,
    red,
)

from orchestrator.event_store import EventType
from orchestrator.task_verify_reds import FAILING_TEST_IDS_CAP
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

_FAILING = (f'{FAILING_TEST_FILE}::test_b', f'{FAILING_TEST_FILE}::test_a', f'{OTHER_TEST_FILE}::test_c')


@pytest.fixture
def scene(tmp_path: Path) -> TaskVerifyRedScene:
    return TaskVerifyRedScene(tmp_path)


def _warnings_of_the_refused_emit(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records
        if r.levelno == logging.WARNING and TASK_ID in r.getMessage()
        and r.exc_info is not None and 'refused by the scene' in str(r.exc_info[1])
    ]


class TestTheRedRecord:
    @pytest.mark.asyncio
    async def test_red_then_green_records_one_red_with_its_failures(self, scene: TaskVerifyRedScene) -> None:
        red_head = scene.head()

        done = await scene.dispatch(
            [red(_FAILING, duration_secs=12.3456), green()], [fix({SOURCE_FILE: 'fixed\n'})],
        )

        assert done.outcome is WorkflowOutcome.DONE
        assert done.debugger_invocations == 1
        [row] = scene.reds()
        assert row.data == {
            'attempt': 1,
            'sha': red_head,
            'base_sha': scene.fork_point(),
            'runner': 'local',
            'duration_ms': 12346,
            'category': 'test_failure',
            'run_key': done.verify_calls[0].run_key,
            'failing_test_count': 3,
            'failing_test_ids': sorted(_FAILING),
            'failing_test_files': [FAILING_TEST_FILE, OTHER_TEST_FILE],
            'test_unit': None,
        }

    @pytest.mark.asyncio
    async def test_two_reds_are_two_rows_at_the_heads_they_verified(self, scene: TaskVerifyRedScene) -> None:
        done = await scene.dispatch(
            [red(_FAILING[:1]), red(_FAILING[1:]), green()],
            [fix({SOURCE_FILE: 'try 1\n'}), fix({SOURCE_FILE: 'try 2\n'})],
        )

        assert done.outcome is WorkflowOutcome.DONE
        assert [(row.data['attempt'], row.data['sha']) for row in scene.reds()] == [
            (1, done.verify_calls[0].sha), (2, done.verify_calls[1].sha),
        ]
        assert done.verify_calls[0].sha != done.verify_calls[1].sha

    @pytest.mark.asyncio
    async def test_a_red_beyond_the_cap_keeps_an_exact_count_and_the_first_ids(
        self, scene: TaskVerifyRedScene,
    ) -> None:
        failing = [f'{FAILING_TEST_FILE}::test_{i:04d}' for i in range(FAILING_TEST_IDS_CAP + 5)]

        await scene.dispatch([red(failing[::-1]), green()], [fix({SOURCE_FILE: 'fixed\n'})])

        [row] = scene.reds()
        assert row.data['failing_test_count'] == FAILING_TEST_IDS_CAP + 5
        assert row.data['failing_test_ids'] == sorted(failing)[:FAILING_TEST_IDS_CAP]
        assert row.data['failing_test_files'] == [FAILING_TEST_FILE]

    @pytest.mark.asyncio
    async def test_an_infrastructure_red_retried_in_window_is_recorded_without_failures(
        self, scene: TaskVerifyRedScene,
    ) -> None:
        done = await scene.dispatch([infra_red('semaphore_timeout'), green()])

        assert done.outcome is WorkflowOutcome.DONE
        assert done.debugger_invocations == 0
        [row] = scene.reds()
        assert (row.data['attempt'], row.data['category'], row.data['run_key']) == (1, 'semaphore_timeout', None)
        assert (
            row.data['failing_test_count'], row.data['failing_test_ids'], row.data['failing_test_files'],
        ) == (None, None, None)

    @pytest.mark.asyncio
    async def test_a_red_returned_by_a_remote_host_names_that_runner(self, scene: TaskVerifyRedScene) -> None:
        await scene.dispatch(
            [red(_FAILING), green()], [fix({SOURCE_FILE: 'fixed\n'})], remote_runners={1: 'laptop'},
        )

        [row] = scene.reds()
        assert row.data['runner'] == 'laptop'

    @pytest.mark.asyncio
    async def test_a_green_with_no_red_records_no_red(self, scene: TaskVerifyRedScene) -> None:
        done = await scene.dispatch([green()])

        assert done.outcome is WorkflowOutcome.DONE
        assert scene.reds() == []
        assert len(scene.greens()) == 1

    @pytest.mark.asyncio
    async def test_a_store_refusing_the_red_row_leaves_the_verify_loop_standing(
        self, scene: TaskVerifyRedScene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            done = await scene.dispatch(
                [red(_FAILING), green()], [fix({SOURCE_FILE: 'fixed\n'})],
                refuse_emit=EventType.task_verify_red,
            )

        assert done.outcome is WorkflowOutcome.DONE
        assert done.debugger_invocations == 1
        assert scene.reds() == []
        assert len(scene.greens()) == 1
        assert _warnings_of_the_refused_emit(caplog)


def _split(failing: list[str], other: list[str], non_test: list[str]) -> dict[str, list[str]]:
    return {'failing_test_files': failing, 'other_test_files': other, 'non_test_files': non_test}


class TestTheGreenLink:
    @pytest.mark.asyncio
    async def test_the_green_names_the_red_it_followed_and_splits_the_fix(self, scene: TaskVerifyRedScene) -> None:
        done = await scene.dispatch(
            [red([f'{FAILING_TEST_FILE}::test_app']), green()],
            [fix({
                FAILING_TEST_FILE: 'def test_app():\n    assert 1\n',
                OTHER_TEST_FILE: 'def test_other():\n    assert 1\n',
                FIXTURE_FILE: '{"fixed": true}\n',
                SOURCE_FILE: 'def app():\n    return 2\n',
            })],
        )

        assert done.outcome is WorkflowOutcome.DONE
        [red_row] = scene.reds()
        [green_row] = scene.greens()
        [link] = scene.links()
        assert link.data == {
            'green_event_id': green_row.id,
            'red_event_id': red_row.id,
            'red_sha': done.verify_calls[0].sha,
            'green_sha': done.verify_calls[1].sha,
            'changed_files': _split([FAILING_TEST_FILE], [FIXTURE_FILE, OTHER_TEST_FILE], [SOURCE_FILE]),
        }

    @pytest.mark.asyncio
    async def test_after_two_reds_the_green_names_the_latest(self, scene: TaskVerifyRedScene) -> None:
        await scene.dispatch(
            [red(_FAILING[:1]), red(_FAILING[1:]), green()],
            [fix({SOURCE_FILE: 'try 1\n'}), fix({SOURCE_FILE: 'try 2\n'})],
        )

        [_first, latest] = scene.reds()
        [link] = scene.links()
        assert link.data['red_event_id'] == latest.id

    @pytest.mark.asyncio
    async def test_a_green_after_an_infrastructure_red_at_the_same_tip_changed_nothing(
        self, scene: TaskVerifyRedScene,
    ) -> None:
        done = await scene.dispatch([infra_red('semaphore_timeout'), green()])

        [red_row] = scene.reds()
        [link] = scene.links()
        assert link.data['red_event_id'] == red_row.id
        assert link.data['red_sha'] == link.data['green_sha'] == done.verify_calls[0].sha
        assert link.data['changed_files'] == _split([], [], [])

    @pytest.mark.asyncio
    async def test_a_green_with_no_red_links_nothing(self, scene: TaskVerifyRedScene) -> None:
        await scene.dispatch([green()])

        assert scene.links() == []

    @pytest.mark.asyncio
    async def test_files_a_rebase_brought_from_main_are_not_counted_as_changed(
        self, scene: TaskVerifyRedScene,
    ) -> None:
        scene.advance_main({'docs/main_only.md': 'main moved on\n'})

        done = await scene.dispatch(
            [red([f'{FAILING_TEST_FILE}::test_app']), green()],
            [rebase_then_fix({SOURCE_FILE: 'def app():\n    return 2\n'})],
        )

        assert done.outcome is WorkflowOutcome.DONE
        [link] = scene.links()
        assert link.data['changed_files'] == _split([], [], [SOURCE_FILE])

    @pytest.mark.asyncio
    async def test_a_green_in_a_later_dispatch_names_the_red_of_an_earlier_one(
        self, scene: TaskVerifyRedScene,
    ) -> None:
        blocked = await scene.dispatch([red(_FAILING)], max_verify_attempts=1)
        assert blocked.outcome is WorkflowOutcome.BLOCKED
        scene.commit({SOURCE_FILE: 'def app():\n    return 2\n'}, 'fixed between dispatches')

        done = await scene.dispatch([green()])

        assert done.outcome is WorkflowOutcome.DONE
        [red_row] = scene.reds()
        [link] = scene.links()
        assert link.data['red_event_id'] == red_row.id
        assert link.run_id != red_row.run_id

    @pytest.mark.asyncio
    async def test_a_red_already_linked_is_not_linked_again(self, scene: TaskVerifyRedScene) -> None:
        await scene.dispatch([red(_FAILING), green()], [fix({SOURCE_FILE: 'fixed\n'})])
        scene.commit({SOURCE_FILE: 'more work\n'}, 'more work after the green')

        done = await scene.dispatch([green()])

        assert done.outcome is WorkflowOutcome.DONE
        assert len(scene.greens()) == 2
        assert len(scene.links()) == 1

    @pytest.mark.asyncio
    async def test_a_green_after_a_green_links_no_older_red(self, scene: TaskVerifyRedScene) -> None:
        await scene.dispatch(
            [red(_FAILING[:1]), red(_FAILING[1:]), green()],
            [fix({SOURCE_FILE: 'try 1\n'}), fix({SOURCE_FILE: 'try 2\n'})],
        )
        scene.commit({SOURCE_FILE: 'more work\n'}, 'more work after the green')

        await scene.dispatch([green()])

        [_first, latest] = scene.reds()
        assert [link.data['red_event_id'] for link in scene.links()] == [latest.id]

    @pytest.mark.asyncio
    async def test_a_green_after_a_green_whose_link_was_lost_links_no_older_red(
        self, scene: TaskVerifyRedScene,
    ) -> None:
        await scene.dispatch(
            [red(_FAILING), green()], [fix({SOURCE_FILE: 'fixed\n'})],
            refuse_emit=EventType.task_verify_green_after_red,
        )
        scene.commit({SOURCE_FILE: 'more work\n'}, 'more work after the green')

        done = await scene.dispatch([green()])

        assert done.outcome is WorkflowOutcome.DONE
        assert len(scene.greens()) == 2
        assert scene.links() == []

    @pytest.mark.asyncio
    async def test_a_store_refusing_the_link_row_leaves_the_verify_loop_standing(
        self, scene: TaskVerifyRedScene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            done = await scene.dispatch(
                [red(_FAILING), green()], [fix({SOURCE_FILE: 'fixed\n'})],
                refuse_emit=EventType.task_verify_green_after_red,
            )

        assert done.outcome is WorkflowOutcome.DONE
        assert len(scene.reds()) == 1
        assert scene.links() == []
        assert _warnings_of_the_refused_emit(caplog)
