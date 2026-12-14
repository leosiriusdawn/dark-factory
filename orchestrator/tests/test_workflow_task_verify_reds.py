"""A red task verify is recorded as a task_verify_red event, and the next green links back to it (task 12333).

Driven through the real verify loop by orchestrator/tests/_task_verify_red_scene.py.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from _task_verify_red_scene import (
    FAILING_TEST_FILE,
    OTHER_TEST_FILE,
    SOURCE_FILE,
    TASK_ID,
    TaskVerifyRedScene,
    fix,
    green,
    infra_red,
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
