"""A sandboxed guard's escalation records reach the main queue through a task-root outbox.

The OS sandbox keeps the main checkout's ``data/escalations`` read-only, so a
sandboxed plan-tools spools each record it would have filed to an outbox under
its task root, and the unsandboxed orchestrator delivers that outbox into the
queue (task 7927). These rows drive both halves against a real main checkout,
a linked lane and a real ``EscalationQueue``.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import pytest
from _git_checkouts import main_checkout_with_lane
from _markup_helpers import LT, closer, param_opener
from _markup_sink_rig import LossRecorder, RefusingQueue
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.mcp_markup_middleware import (
    MARKUP_STORM_ERROR_TYPE,
    MARKUP_UNREPAIRABLE_ERROR_TYPE,
    SpooledResidue,
)
from shared.project_layout import escalation_queue_dir

from orchestrator.mcp import markup_outbox, plan_tools

SPEC = plan_tools.MARKUP_SINK_SPEC
SUBJECT = 'T'
OUTBOX_LOGGER = 'orchestrator.mcp.markup_outbox'


def leaked_value(tag: str) -> str:
    return 'a decision ' + tag + ' ' + closer('parameter') + param_opener('rationale') + 'tail'


def residue_record(tag: str = 'one') -> dict[str, Any]:
    return {
        'error_type': MARKUP_UNREPAIRABLE_ERROR_TYPE,
        'category': 'mcp_markup_residue',
        'owner': 'l2-escalation-watcher',
        'level': 2,
        'tool': 'add_design_decision',
        'field': 'decision',
        'matched_pattern': closer('parameter'),
        'agent_id': None,
        'project': None,
        'raw_value': leaked_value(tag),
        'summary': 'Unrepairable MCP envelope markup in add_design_decision.decision',
        'suggested_action': 'Recover the raw_value.',
    }


def storm_record() -> dict[str, Any]:
    return {
        'error_type': MARKUP_STORM_ERROR_TYPE,
        'count': 7,
        'threshold': 5,
        'window_seconds': 3600,
        'outcome': 'repaired',
        'project': None,
        'callers': [],
    }


@pytest.fixture
def checkout_and_lane(tmp_path: Path) -> tuple[Path, Path]:
    return main_checkout_with_lane(tmp_path)


@pytest.fixture
def outbox(tmp_path: Path) -> markup_outbox.MarkupOutbox:
    return markup_outbox.MarkupOutbox(root=tmp_path / 'task-root' / 'markup_outbox', spec=SPEC)


def entries(outbox: markup_outbox.MarkupOutbox) -> list[Path]:
    if not outbox.records_dir.is_dir():
        return []
    return sorted(outbox.records_dir.glob('*.json'))


def main_queue(checkout: Path) -> EscalationQueue:
    return EscalationQueue(escalation_queue_dir(checkout))


def pending_under(checkout: Path, anchor: str) -> list[Escalation]:
    return main_queue(checkout).get_by_task(anchor, status='pending')


async def spool(
    outbox: markup_outbox.MarkupOutbox,
    lane: Path,
    *records: dict[str, Any],
    losses: LossRecorder | None = None,
) -> list[Any]:
    sink = markup_outbox.outbox_escalation_sink(
        outbox, worktree=lane, subject_task_id=lambda: SUBJECT,
        loss_sink=LossRecorder() if losses is None else losses,
    )
    return [await sink(record) for record in records]


class CountingResolver:
    """A project-root resolver that raises, counting every call.

    ``deliver_outbox`` never raises, so the count, not the raise, is what a
    row asserts on.
    """

    def __init__(self) -> None:
        self.calls = 0

    def __call__(self, worktree: Path) -> Path | None:
        self.calls += 1
        raise AssertionError('an empty outbox must not resolve a project root')


class TestTheWriterSpoolsEachRecord:
    @pytest.mark.asyncio
    async def test_a_residue_is_spooled_and_named_to_the_caller(
        self, checkout_and_lane, outbox,
    ):
        checkout, lane = checkout_and_lane

        (spooled,) = await spool(outbox, lane, residue_record())

        assert isinstance(spooled, SpooledResidue)
        path = Path(spooled.path)
        assert path.is_absolute()
        assert path.parent == outbox.records_dir
        assert path.name.endswith('.json')
        assert path.exists()
        assert entries(outbox) == [path]
        assert not any(p.name.endswith('.tmp') for p in outbox.records_dir.iterdir())
        assert not escalation_queue_dir(checkout).exists()

    @pytest.mark.asyncio
    async def test_the_entry_round_trips_with_no_raw_envelope_literal(
        self, checkout_and_lane, outbox,
    ):
        _checkout, lane = checkout_and_lane
        record = residue_record()

        (spooled,) = await spool(outbox, lane, record)

        raw = Path(spooled.path).read_bytes()
        assert LT.encode('utf-8') not in raw
        assert json.loads(raw) == {
            'worktree': str(lane), 'subject_task_id': SUBJECT, 'record': record,
        }

    @pytest.mark.asyncio
    async def test_entries_sort_in_write_order(self, checkout_and_lane, outbox):
        _checkout, lane = checkout_and_lane
        first, second = residue_record('first'), residue_record('second')

        spooled = await spool(outbox, lane, first, second)

        assert [Path(s.path) for s in spooled] == entries(outbox)
        assert [json.loads(p.read_text())['record'] for p in entries(outbox)] == [first, second]

    @pytest.mark.asyncio
    async def test_an_unwritable_outbox_is_a_counted_loss(self, checkout_and_lane, outbox):
        _checkout, lane = checkout_and_lane
        outbox.root.parent.mkdir(parents=True)
        outbox.root.write_text('not a directory\n', encoding='utf-8')
        losses = LossRecorder()

        assert await spool(outbox, lane, residue_record(), losses=losses) == [None]

        (loss,) = losses.records
        assert loss['cause'] == 'outbox_unwritable'


class TestDeliveryFilesIntoTheMainQueue:
    @pytest.mark.asyncio
    async def test_a_spooled_residue_is_filed_verbatim_and_its_entry_removed(
        self, checkout_and_lane, outbox,
    ):
        checkout, lane = checkout_and_lane
        record = residue_record()
        await spool(outbox, lane, record)

        report = markup_outbox.deliver_outbox(outbox, worktree=lane)

        assert report == markup_outbox.OutboxDelivery(filed=1, kept=0, rejected=0)
        (filed,) = pending_under(checkout, SPEC.residue_anchor_task_id)
        assert filed.summary.startswith(f'[{SUBJECT}] ')
        assert filed.worktree == str(lane)
        assert filed.detail.endswith(record['raw_value'])
        assert entries(outbox) == []

    @pytest.mark.asyncio
    async def test_two_spooled_storms_fold_into_one_open_alarm(
        self, checkout_and_lane, outbox,
    ):
        checkout, lane = checkout_and_lane
        await spool(outbox, lane, storm_record(), storm_record())

        report = markup_outbox.deliver_outbox(outbox, worktree=lane)

        assert report == markup_outbox.OutboxDelivery(filed=2, kept=0, rejected=0)
        assert len(pending_under(checkout, SPEC.storm_anchor_task_id)) == 1
        assert entries(outbox) == []


class TestAFailedDeliveryIsRetriedWithoutDuplication:
    @pytest.mark.asyncio
    async def test_an_unresolved_root_keeps_every_entry_for_the_next_delivery(
        self, checkout_and_lane, outbox,
    ):
        checkout, lane = checkout_and_lane
        await spool(outbox, lane, residue_record('a'), residue_record('b'))

        kept = markup_outbox.deliver_outbox(outbox, worktree=lane, resolve_root=lambda _wt: None)

        assert kept == markup_outbox.OutboxDelivery(filed=0, kept=2, rejected=0)
        assert len(entries(outbox)) == 2
        assert not escalation_queue_dir(checkout).exists()

        filed = markup_outbox.deliver_outbox(outbox, worktree=lane)

        assert filed == markup_outbox.OutboxDelivery(filed=2, kept=0, rejected=0)
        assert len(pending_under(checkout, SPEC.residue_anchor_task_id)) == 2
        assert entries(outbox) == []

    @pytest.mark.asyncio
    async def test_a_refused_submit_keeps_the_entry_and_logs_why(
        self, checkout_and_lane, outbox, caplog,
    ):
        checkout, lane = checkout_and_lane
        await spool(outbox, lane, residue_record())

        with caplog.at_level(logging.INFO, logger=OUTBOX_LOGGER):
            report = markup_outbox.deliver_outbox(
                outbox, worktree=lane, open_channel=lambda _root: (Escalation, RefusingQueue()),
            )

        assert report == markup_outbox.OutboxDelivery(filed=0, kept=1, rejected=0)
        assert len(entries(outbox)) == 1
        (traced,) = [
            r for r in caplog.records
            if r.name == OUTBOX_LOGGER and r.levelno >= logging.ERROR and r.exc_info
        ]
        assert isinstance(traced.exc_info[1], OSError)

        assert markup_outbox.deliver_outbox(outbox, worktree=lane).filed == 1
        assert len(pending_under(checkout, SPEC.residue_anchor_task_id)) == 1


MALFORMED_ENTRIES = [
    pytest.param('{not json', id='not-json'),
    pytest.param(
        json.dumps({'worktree': '/w', 'record': {}}), id='no-subject',
    ),
    pytest.param(
        json.dumps({'worktree': '/w', 'subject_task_id': 7, 'record': {}}), id='int-subject',
    ),
    pytest.param(
        json.dumps({'subject_task_id': 'T', 'record': {}}), id='no-worktree',
    ),
    pytest.param(
        json.dumps({'worktree': '/w', 'subject_task_id': 'T', 'record': ['x']}),
        id='record-not-object',
    ),
    pytest.param(json.dumps(['a list']), id='not-an-object'),
]


class TestAgentWritableEntriesAreParsedAtTheBoundary:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('text', MALFORMED_ENTRIES)
    async def test_a_malformed_entry_is_set_aside_and_its_siblings_still_filed(
        self, checkout_and_lane, outbox, caplog, text,
    ):
        checkout, lane = checkout_and_lane
        await spool(outbox, lane, residue_record())
        bad = outbox.records_dir / '00000000000000000000-0-malformed.json'
        bad.write_text(text, encoding='utf-8')

        with caplog.at_level(logging.INFO, logger=OUTBOX_LOGGER):
            report = markup_outbox.deliver_outbox(outbox, worktree=lane)

        assert report == markup_outbox.OutboxDelivery(filed=1, kept=0, rejected=1)
        assert not bad.exists()
        assert bad.with_name(bad.name + '.rejected').exists()
        assert any(
            r.levelno >= logging.ERROR and bad.name in r.getMessage()
            for r in caplog.records if r.name == OUTBOX_LOGGER
        )
        assert len(pending_under(checkout, SPEC.residue_anchor_task_id)) == 1
        assert entries(outbox) == []


class TestAnEmptyOutboxCostsNothing:
    def test_an_absent_outbox(self, tmp_path, outbox):
        resolver = CountingResolver()

        report = markup_outbox.deliver_outbox(outbox, worktree=tmp_path, resolve_root=resolver)

        assert report == markup_outbox.OutboxDelivery(filed=0, kept=0, rejected=0)
        assert resolver.calls == 0

    def test_an_outbox_holding_no_entries(self, tmp_path, outbox):
        outbox.records_dir.mkdir(parents=True)
        (outbox.records_dir / 'old.json.rejected').write_text('{', encoding='utf-8')
        resolver = CountingResolver()

        report = markup_outbox.deliver_outbox(outbox, worktree=tmp_path, resolve_root=resolver)

        assert report == markup_outbox.OutboxDelivery(filed=0, kept=0, rejected=0)
        assert resolver.calls == 0
