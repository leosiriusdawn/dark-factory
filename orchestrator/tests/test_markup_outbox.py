"""A sandboxed guard's escalation records reach the main queue through a task-root outbox.

The OS sandbox keeps the main checkout's ``data/escalations`` read-only, so a
sandboxed plan-tools spools each record it would have filed to an outbox under
its task root, and the unsandboxed orchestrator delivers that outbox into the
queue (task 7927). These rows drive both halves against a real main checkout,
a linked lane and a real ``EscalationQueue``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _git_checkouts import main_checkout_with_lane
from _markup_helpers import LT, closer, param_opener
from _markup_records import declared_residue_record, storm_record
from _markup_sink_rig import LossRecorder, RefusingQueue
from escalation.filing import EscalationFiler, FilingOnLoopThread
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.mcp_markup_middleware import SpooledResidue
from shared.project_layout import escalation_queue_dir

from orchestrator.mcp import markup_outbox, plan_tools

pytestmark = pytest.mark.medium

SPEC = plan_tools.MARKUP_SINK_SPEC
SUBJECT = 'T'
OUTBOX_LOGGER = 'orchestrator.mcp.markup_outbox'


def leaked_value(tag: str) -> str:
    return 'a decision ' + tag + ' ' + closer('parameter') + param_opener('rationale') + 'tail'


def residue_record(tag: str = 'one') -> dict[str, Any]:
    return declared_residue_record(leaked_value(tag), closer('parameter'))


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


async def deliver_off_loop(
    outbox: markup_outbox.MarkupOutbox, **kwargs: Any,
) -> markup_outbox.OutboxDelivery:
    """Deliver *outbox* on a worker thread, as the orchestrator's relay does.

    The filing door refuses a blocking filing on a thread running an event loop.
    """
    return await asyncio.to_thread(markup_outbox.deliver_outbox, outbox, **kwargs)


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


class UnopenableQueue:
    """A channel opener whose queue never opens, counting every attempt."""

    def __init__(self) -> None:
        self.calls = 0

    def __call__(self, project_root: Path) -> None:
        self.calls += 1


def error_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name == OUTBOX_LOGGER and r.levelno >= logging.ERROR]


def snapshot(directory: Path) -> dict[str, bytes]:
    """Every file under *directory*, dotfiles and subdirectories included, as its bytes.

    The walk is recursive because a queue dir holds subdirectories of its own:
    the per-task landing index (``by-task/``, task 9177) sits beside the records.
    """
    return {
        str(path.relative_to(directory)): path.read_bytes()
        for path in sorted(directory.rglob('*'))
        if path.is_file()
    }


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
    async def test_the_first_spool_creates_the_outbox_a_delivery_looks_for(
        self, checkout_and_lane, outbox,
    ):
        """``has_outbox`` is the workflow's gate on its relay (``TaskWorkflow._has_markup_outbox``)."""
        _, lane = checkout_and_lane
        assert not markup_outbox.has_outbox(outbox.root)

        await spool(outbox, lane, residue_record())

        assert markup_outbox.has_outbox(outbox.root)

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

        report = await deliver_off_loop(outbox, worktree=lane)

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

        report = await deliver_off_loop(outbox, worktree=lane)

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

        kept = await deliver_off_loop(outbox, worktree=lane, resolve_root=lambda _wt: None)

        assert kept == markup_outbox.OutboxDelivery(filed=0, kept=2, rejected=0)
        assert len(entries(outbox)) == 2
        assert not escalation_queue_dir(checkout).exists()

        filed = await deliver_off_loop(outbox, worktree=lane)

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
            report = await deliver_off_loop(
                outbox, worktree=lane,
                open_channel=lambda _root: EscalationFiler(RefusingQueue(checkout / 'refusing-queue')),
            )

        assert report == markup_outbox.OutboxDelivery(filed=0, kept=1, rejected=0)
        assert len(entries(outbox)) == 1
        (traced,) = [
            r for r in caplog.records
            if r.name == OUTBOX_LOGGER and r.levelno >= logging.ERROR and r.exc_info
        ]
        assert isinstance(traced.exc_info[1], OSError)

        assert (await deliver_off_loop(outbox, worktree=lane)).filed == 1
        assert len(pending_under(checkout, SPEC.residue_anchor_task_id)) == 1

    @pytest.mark.asyncio
    async def test_a_delivery_on_the_loop_thread_keeps_every_entry(
        self, checkout_and_lane, outbox, caplog,
    ):
        """A wrong-thread delivery is a programming error, not a record the queue refused.

        The door refuses the blocking filing, and the entry stays for the next
        delivery rather than being set aside as ``.rejected``, which is never
        retried.
        """
        checkout, lane = checkout_and_lane
        await spool(outbox, lane, residue_record())

        with caplog.at_level(logging.INFO, logger=OUTBOX_LOGGER):
            report = markup_outbox.deliver_outbox(outbox, worktree=lane)

        assert report == markup_outbox.OutboxDelivery(filed=0, kept=1, rejected=0)
        assert len(entries(outbox)) == 1
        assert sorted(outbox.records_dir.glob('*.rejected')) == []
        assert any(
            r.exc_info and isinstance(r.exc_info[1], FilingOnLoopThread)
            for r in error_records(caplog)
        )

        assert (await deliver_off_loop(outbox, worktree=lane)).filed == 1
        assert len(pending_under(checkout, SPEC.residue_anchor_task_id)) == 1

    @pytest.mark.asyncio
    async def test_an_unopened_queue_stops_the_walk_and_keeps_every_entry(
        self, checkout_and_lane, outbox,
    ):
        checkout, lane = checkout_and_lane
        await spool(outbox, lane, residue_record('a'), residue_record('b'))
        opener = UnopenableQueue()

        report = await deliver_off_loop(outbox, worktree=lane, open_channel=opener)

        assert report == markup_outbox.OutboxDelivery(filed=0, kept=2, rejected=0)
        assert opener.calls == 1
        assert len(entries(outbox)) == 2
        assert not escalation_queue_dir(checkout).exists()

    @pytest.mark.asyncio
    async def test_a_raising_seam_is_contained_and_keeps_every_entry(
        self, checkout_and_lane, outbox, caplog,
    ):
        checkout, lane = checkout_and_lane
        await spool(outbox, lane, residue_record('a'), residue_record('b'))

        def broken_root(_worktree: Path) -> Path | None:
            raise RuntimeError('git is gone')

        with caplog.at_level(logging.INFO, logger=OUTBOX_LOGGER):
            report = await deliver_off_loop(outbox, worktree=lane, resolve_root=broken_root)

        assert report == markup_outbox.OutboxDelivery(filed=0, kept=2, rejected=0)
        assert len(entries(outbox)) == 2
        assert any(
            r.exc_info and isinstance(r.exc_info[1], RuntimeError) for r in error_records(caplog)
        )
        assert not escalation_queue_dir(checkout).exists()


def writes(text: str) -> Callable[[Path], object]:
    return lambda path: path.write_text(text, encoding='utf-8')


def a_symlink_to_a_valid_entry(path: Path) -> None:
    target = path.parent.parent / 'outside-the-outbox'
    target.write_text(
        json.dumps({'worktree': '/w', 'subject_task_id': 'T', 'record': {}}), encoding='utf-8',
    )
    path.symlink_to(target)


def an_oversized_file(path: Path) -> None:
    with path.open('wb') as handle:
        handle.truncate(markup_outbox.MAX_ENTRY_BYTES + 1)


#: Every entry the writer could not have produced, as what plants it at a path.
UNPRODUCIBLE_ENTRIES = [
    pytest.param(writes('{not json'), id='not-json'),
    pytest.param(writes(json.dumps({'worktree': '/w', 'record': {}})), id='no-subject'),
    pytest.param(
        writes(json.dumps({'worktree': '/w', 'subject_task_id': 7, 'record': {}})),
        id='int-subject',
    ),
    pytest.param(writes(json.dumps({'subject_task_id': 'T', 'record': {}})), id='no-worktree'),
    pytest.param(
        writes(json.dumps({'worktree': '/w', 'subject_task_id': 'T', 'record': ['x']})),
        id='record-not-object',
    ),
    pytest.param(writes(json.dumps(['a list'])), id='not-an-object'),
    pytest.param(writes('[' * 100_000), id='nested-past-the-recursion-limit'),
    pytest.param(Path.mkdir, id='a-directory'),
    pytest.param(os.mkfifo, id='a-fifo'),
    pytest.param(a_symlink_to_a_valid_entry, id='a-symlink'),
    pytest.param(an_oversized_file, id='oversized'),
]


#: Well-formed entries whose record the queue refuses for its content, as
#: what each overrides in a valid residue.
CONTENT_REFUSED_RECORDS = [
    pytest.param({'summary': 7}, id='non-str-summary'),
    pytest.param({'category': 'not_a_registered_category'}, id='unregistered-category'),
]


class TestAgentWritableEntriesAreParsedAtTheBoundary:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('plant', UNPRODUCIBLE_ENTRIES)
    async def test_an_unproducible_entry_is_set_aside_and_its_siblings_still_filed(
        self, checkout_and_lane, outbox, caplog, plant,
    ):
        checkout, lane = checkout_and_lane
        await spool(outbox, lane, residue_record())
        bad = outbox.records_dir / '00000000000000000000-0-planted.json'
        plant(bad)

        with caplog.at_level(logging.INFO, logger=OUTBOX_LOGGER):
            report = await deliver_off_loop(outbox, worktree=lane)

        assert report == markup_outbox.OutboxDelivery(filed=1, kept=0, rejected=1)
        assert not os.path.lexists(bad)
        assert os.path.lexists(bad.with_name(bad.name + '.rejected'))
        assert any(bad.name in r.getMessage() for r in error_records(caplog))
        assert len(pending_under(checkout, SPEC.residue_anchor_task_id)) == 1
        assert entries(outbox) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('override', CONTENT_REFUSED_RECORDS)
    async def test_a_record_refused_for_its_content_is_set_aside_not_retried(
        self, checkout_and_lane, outbox, override,
    ):
        checkout, lane = checkout_and_lane
        await spool(outbox, lane, {**residue_record('forged'), **override}, residue_record('valid'))

        first = await deliver_off_loop(outbox, worktree=lane)
        second = await deliver_off_loop(outbox, worktree=lane)

        assert first == markup_outbox.OutboxDelivery(filed=1, kept=0, rejected=1)
        assert second == markup_outbox.OutboxDelivery(filed=0, kept=0, rejected=0)
        (filed,) = pending_under(checkout, SPEC.residue_anchor_task_id)
        assert filed.detail.endswith(leaked_value('valid'))
        assert len(list(outbox.records_dir.glob('*.rejected'))) == 1


NOTHING_DELIVERED = markup_outbox.OutboxDelivery(filed=0, kept=0, rejected=0)


def link_the_records_dir(outbox: markup_outbox.MarkupOutbox, victim: Path) -> Path:
    victim.mkdir()
    outbox.root.mkdir(parents=True)
    outbox.records_dir.symlink_to(victim)
    return victim


def link_the_outbox_root(outbox: markup_outbox.MarkupOutbox, victim: Path) -> Path:
    target = victim / outbox.spec.server_label
    target.mkdir(parents=True)
    outbox.root.parent.mkdir(parents=True)
    outbox.root.symlink_to(victim)
    return target


#: Each outbox directory an agent could replace with a symlink, as what plants
#: the link and answers the directory the delivery would act in through it.
SYMLINKED_DIRECTORIES = [
    pytest.param(link_the_records_dir, id='symlinked-records-dir'),
    pytest.param(link_the_outbox_root, id='symlinked-outbox-root'),
]


def the_outbox_root(outbox: markup_outbox.MarkupOutbox) -> Path:
    outbox.root.parent.mkdir(parents=True)
    return outbox.root


def the_records_dir(outbox: markup_outbox.MarkupOutbox) -> Path:
    outbox.root.mkdir(parents=True)
    return outbox.records_dir


class TestDeliveryActsOnlyOnRealOutboxDirectories:
    """The outbox's directories are agent-writable, and Landlock does not bound a symlink's target."""

    @pytest.mark.defect('review:7927:7a3e89998d31')
    @pytest.mark.asyncio
    @pytest.mark.parametrize('link', SYMLINKED_DIRECTORIES)
    async def test_a_symlinked_directory_leaves_its_target_untouched(
        self, tmp_path, checkout_and_lane, outbox, caplog, link,
    ):
        checkout, lane = checkout_and_lane
        target = link(outbox, tmp_path / 'victim')
        (target / 'esc-123-1.json').write_text(json.dumps({'id': 'esc-123-1'}), encoding='utf-8')
        (target / '.claude.json').write_text('{}', encoding='utf-8')
        (target / 'valid.json').write_text(
            markup_outbox.OutboxEntry(lane, SUBJECT, residue_record()).to_json(), encoding='utf-8',
        )
        before = snapshot(target)

        with caplog.at_level(logging.INFO, logger=OUTBOX_LOGGER):
            report = await deliver_off_loop(outbox, worktree=lane)

        assert report == NOTHING_DELIVERED
        assert snapshot(target) == before
        assert not escalation_queue_dir(checkout).exists()
        assert any(str(outbox.root) in r.getMessage() for r in error_records(caplog))

    @pytest.mark.defect('review:7927:7a3e89998d31')
    @pytest.mark.asyncio
    async def test_a_records_dir_linked_to_the_queue_cannot_set_a_record_aside(
        self, tmp_path, checkout_and_lane, outbox,
    ):
        checkout, lane = checkout_and_lane
        other = markup_outbox.MarkupOutbox(root=tmp_path / 'other-task-root' / 'markup_outbox', spec=SPEC)
        await spool(other, lane, residue_record('queued'))
        await deliver_off_loop(other, worktree=lane)
        (queued,) = pending_under(checkout, SPEC.residue_anchor_task_id)
        outbox.root.mkdir(parents=True)
        outbox.records_dir.symlink_to(escalation_queue_dir(checkout))
        before = snapshot(escalation_queue_dir(checkout))

        report = await deliver_off_loop(outbox, worktree=lane)

        assert report == NOTHING_DELIVERED
        assert snapshot(escalation_queue_dir(checkout)) == before
        assert [e.id for e in pending_under(checkout, SPEC.residue_anchor_task_id)] == [queued.id]

    @pytest.mark.defect('review:7927:7a3e89998d31')
    @pytest.mark.parametrize('directory', [
        pytest.param(the_outbox_root, id='outbox-root-is-a-file'),
        pytest.param(the_records_dir, id='records-dir-is-a-file'),
    ])
    def test_a_non_directory_is_reported_and_left_alone(
        self, checkout_and_lane, outbox, caplog, directory,
    ):
        _checkout, lane = checkout_and_lane
        planted = directory(outbox)
        planted.write_text('x', encoding='utf-8')

        with caplog.at_level(logging.INFO, logger=OUTBOX_LOGGER):
            report = markup_outbox.deliver_outbox(outbox, worktree=lane)

        assert report == NOTHING_DELIVERED
        (error,) = error_records(caplog)
        assert str(outbox.root) in error.getMessage()
        assert planted.read_bytes() == b'x'

    @pytest.mark.parametrize('prepare', [
        pytest.param(lambda outbox: None, id='absent-outbox-root'),
        pytest.param(lambda outbox: outbox.root.mkdir(parents=True), id='absent-records-dir'),
    ])
    def test_an_absent_directory_is_quiet(self, tmp_path, outbox, caplog, prepare):
        prepare(outbox)
        resolver = CountingResolver()

        with caplog.at_level(logging.INFO, logger=OUTBOX_LOGGER):
            report = markup_outbox.deliver_outbox(outbox, worktree=tmp_path, resolve_root=resolver)

        assert report == NOTHING_DELIVERED
        assert resolver.calls == 0
        assert error_records(caplog) == []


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
