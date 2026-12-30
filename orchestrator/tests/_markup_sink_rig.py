"""What a suite needs to drive ``orchestrator.mcp.markup_sink.make_escalation_sink``.

Shared by every suite that builds the sink directly, reads who a server's
sink attributed a record to, or steers a server's markup channels, so a change
to the queue interface the sink drives, to its loss-sink contract, to how a
subject is seeded or to how channels are steered is one edit here.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Any

import pytest
from escalation.filing import EscalationFiler
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.artifacts import TaskArtifacts
from orchestrator.mcp.markup_sink import LossCause, MarkupChannels


class LossRecorder:
    """A loss sink that keeps every record handed to it."""

    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    async def __call__(self, record: dict[str, Any]) -> None:
        self.records.append(record)


class RefusingQueue(EscalationQueue):
    """A real queue under *queue_dir* whose ``submit`` fails as a full disk would."""

    def submit(self, escalation: Escalation) -> str:
        raise OSError('No space left on device')


class RecordingQueue(EscalationQueue):
    """A real queue under *queue_dir* that keeps every record it takes for the row to read."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.submitted: list[Escalation] = []

    def submit(self, escalation: Escalation) -> str:
        self.submitted.append(escalation)
        return super().submit(escalation)


#: Every way the queue can fail to take a record, as
#: ``(resolve_root, open_channel, cause)``: the sink's two seams, and the
#: :class:`LossCause` it must name for that failure.
QUEUE_LOSS_SHAPES = [
    pytest.param(
        lambda worktree: None, lambda root: None,
        LossCause.ROOT_UNRESOLVED, id='root-unresolved',
    ),
    pytest.param(
        lambda worktree: worktree, lambda root: None,
        LossCause.QUEUE_UNOPENED, id='queue-unopened',
    ),
    pytest.param(
        lambda worktree: worktree, lambda root: EscalationFiler(RefusingQueue(Path(root) / 'queue')),
        LossCause.SUBMIT_FAILED, id='submit-raised',
    ),
]


def seed_plan(artifacts: TaskArtifacts, task_id: str) -> None:
    """Write the plan a record is attributed to.

    Both servers' ``_markup_subject_task_id`` read ``plan.json``'s own
    ``task_id``, NOT ``metadata.json``'s. ``TaskArtifacts.init`` writes only
    metadata, so a row that wants the real attribution answer rather than
    ``markup_sink.resolve_subject``'s worktree-name fallback seeds it here.
    """
    artifacts.write_plan({
        'task_id': task_id,
        'title': 'Test task',
        'analysis': 'A test',
        'prerequisites': [],
        'steps': [],
    })


def channels_rooted_at(root: Path | None) -> MarkupChannels:
    """Production markup channels whose project root is *root* for every worktree.

    The real opener files into *root*'s queue and the fact journal lands
    under *root*; ``None`` makes the root unresolvable, so neither is reached.
    """
    return dataclasses.replace(
        MarkupChannels.production(), resolve_project_root=lambda _worktree: root,
    )
