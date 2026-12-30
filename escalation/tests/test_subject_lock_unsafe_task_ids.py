"""A filing subject whose task_id is not a safe filename still gets its subject lock.

``escalation/queue.py::subject_lock`` names a sidecar file after the subject.
A task_id holding ``/`` (every pytest node id, which the flake ledger's
regression subject carries) or one longer than a filename may be must still
lock, exclude a second holder, and file through the door.
"""

from __future__ import annotations

import threading
from pathlib import Path

import pytest

from escalation.categories import EscalationCategory
from escalation.filing import EscalationDraft, EscalationFiler, Filed, FilingPolicy, TaskSubject
from escalation.queue import EscalationQueue, subject_lock

DEFECT = 'followup:9810:94effc72c3ca'
NODE_ID = 'orchestrator/tests/test_x.py::test_a[a/b]'
LONG_ID = 'x' * 300


@pytest.mark.defect(DEFECT)
@pytest.mark.parametrize('task_id', [NODE_ID, LONG_ID], ids=['slash', 'over-name-max'])
def test_an_unsafe_task_id_locks_and_excludes_a_second_holder(tmp_path: Path, task_id: str) -> None:
    trace: list[str] = []
    first_in = threading.Event()
    release_first = threading.Event()
    errors: list[BaseException] = []

    def first() -> None:
        try:
            with subject_lock(tmp_path, task_id):
                trace.append('first-enter')
                first_in.set()
                assert release_first.wait(30)
                trace.append('first-exit')
        except BaseException as exc:  # surfaced below, not swallowed
            errors.append(exc)
            first_in.set()

    def second() -> None:
        try:
            with subject_lock(tmp_path, task_id):
                trace.append('second-enter')
        except BaseException as exc:
            errors.append(exc)

    t1 = threading.Thread(target=first)
    t1.start()
    assert first_in.wait(30)
    t2 = threading.Thread(target=second)
    t2.start()
    release_first.set()
    t1.join(30)
    t2.join(30)

    assert errors == []
    assert trace == ['first-enter', 'first-exit', 'second-enter']
    assert all(path.parent == tmp_path for path in tmp_path.rglob('*'))
    assert all(path.name.startswith('esc-') for path in tmp_path.iterdir())


@pytest.mark.defect(DEFECT)
def test_a_task_id_with_a_slash_files_through_the_door(tmp_path: Path) -> None:
    queue = EscalationQueue(tmp_path / 'queue')
    draft = EscalationDraft(
        subject=TaskSubject(NODE_ID),
        agent_role='test',
        severity='blocking',
        category=EscalationCategory.INFRA_ISSUE,
        summary='a filing about a pytest node id',
        id_namespace='node-id-filing',
    )

    outcome = EscalationFiler(queue).file_blocking(draft, FilingPolicy.none())

    assert isinstance(outcome, Filed)
    record = queue.get(outcome.id)
    assert record is not None and record.task_id == NODE_ID


def test_a_safe_task_id_keeps_its_readable_sidecar_name(tmp_path: Path) -> None:
    with subject_lock(tmp_path, '__fm_read_storm__'):
        pass

    assert [path.name for path in tmp_path.iterdir()] == ['esc-__fm_read_storm__.subject.json.lock']
