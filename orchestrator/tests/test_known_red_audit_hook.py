"""The known-red book's audit hook: a reproduced verify-cache-audit red arms the book from the pass head.

plans/rotating-merge-test-schedule-prd.md §6.6 (the audit as an arming source), §7 row 24 and open question 8
(the detect and the confirm run on one main commit). Driven through ``KnownRedAuditHook.__call__`` and
``audit_book_owners`` over ``make_book``, a fake lane-record reader and a fake present-files port.
"""
from __future__ import annotations

import logging
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

import pytest
from _known_red_fakes import BookScene, evidence, file_check, make_book
from _lane_episode_fakes import T0, _episode, _run

from orchestrator.merge_known_red_config import MergeKnownRedConfig
from orchestrator.merge_lane.known_red import ArmSource
from orchestrator.merge_lane.known_red_audit_hook import KnownRedAuditHook, audit_book_owners
from orchestrator.offline_lane_confirm import (
    Confirmed,
    ConfirmMode,
    Outage,
    PassOutcome,
    Unconfirmable,
    UnconfirmableReason,
)
from orchestrator.offline_lane_episode_state import CommandRecord, Episode
from orchestrator.offline_lane_records import Phase, ProbeKind, ProbeResult, RunRecord
from orchestrator.verify_cache.audit_run import AUDIT_COMMAND

pytestmark = pytest.mark.asyncio

H = 'h' * 40
OTHER_HEAD = 'b' * 40
GREEN = 'g' * 40
EPISODE_GREEN = 'e' * 40
DESCENDANT = 'd' * 40
F = 'pkg/tests/test_probe.py'
T = file_check('t')
U = file_check('u')
NODE = 'pkg::tests/test_probe.py::test_t'
U_NODE = 'pkg::tests/test_probe.py::test_u'


def confirmed(*nodes: str) -> Confirmed:
    return Confirmed(ConfirmMode.INTERSECTED, nodes, (), ())


def records(detect_head: str | None = H, confirm_head: str | None = H) -> tuple[RunRecord, ...]:
    """The pass's detect and confirm records, each at its head; None leaves that record out."""
    runs = [
        replace(_run(phase, head, T0, failing=(NODE,)), command=AUDIT_COMMAND)
        for phase, head in ((Phase.DETECT, detect_head), (Phase.CONFIRM, confirm_head)) if head is not None
    ]
    return tuple(runs)


@dataclass
class Present:
    """The present-files port: the files of *at* present at each head; every other head holds nothing."""

    at: Mapping[str, Collection[str]] = field(default_factory=lambda: {H: {F}})
    calls: list[tuple[str, frozenset[str]]] = field(default_factory=list)

    async def __call__(self, head: str, files: Collection[str]) -> frozenset[str]:
        self.calls.append((head, frozenset(files)))
        return frozenset(files) & frozenset(self.at.get(head, ()))


@dataclass
class LaneRecords:
    """The lane-record reader: each command's record, else an empty one."""

    by_command: dict[str, CommandRecord] = field(default_factory=dict)

    def __call__(self, command: str) -> CommandRecord:
        return self.by_command.get(command, CommandRecord.empty(command))


@dataclass
class Rig:
    scene: BookScene
    present: Present
    lane: LaneRecords
    hook: KnownRedAuditHook

    async def call(
        self, outcome: PassOutcome, run_records: tuple[RunRecord, ...] | None = None, *, command: str = AUDIT_COMMAND,
    ) -> Any:
        return await self.hook(command, H, outcome, records() if run_records is None else run_records)


async def rig_of(
    tmp_path, *, present: Present | None = None, lane: LaneRecords | None = None, **settings: Any,
) -> Rig:
    scene = await make_book(tmp_path, **{'mode': 'on', **settings})
    present = present or Present()
    lane = lane or LaneRecords()
    hook = KnownRedAuditHook(
        scene.book, settings=lambda: MergeKnownRedConfig(**scene.settings), lane_record=lane, present=present,
    )
    return Rig(scene, present, lane, hook)


def with_green(green: str | None = GREEN, episodes: Mapping[str, Episode] | None = None) -> LaneRecords:
    record = replace(CommandRecord.empty(AUDIT_COMMAND), last_green_head=green, episodes=dict(episodes or {}))
    return LaneRecords({AUDIT_COMMAND: record})


async def test_scenario_24_found_first_by_the_audit_arms_the_book_from_the_pass_head(tmp_path):
    rig = await rig_of(tmp_path, lane=with_green())

    notes = await rig.call(confirmed(NODE))

    assert notes == ()
    (entry,) = rig.scene.book.open()
    assert (entry.check, entry.first_red_sha, entry.armed_by, entry.last_green_sha, entry.collects) == (
        T, H, ArmSource.AUDIT, GREEN, True,
    )
    assert {head for head, _ in rig.present.calls} == {H}
    rig.scene.ancestry.known[(H, DESCENDANT)] = True
    assert T in rig.scene.book.cover_for(DESCENDANT, member_task_ids=()).checks


async def test_scenario_24_a_node_of_a_tree_rooted_module_takes_the_file_present_at_the_head(tmp_path):
    rig = await rig_of(tmp_path, present=Present({H: {'tests/test_probe.py'}}))

    await rig.call(confirmed(NODE))

    (entry,) = rig.scene.book.open()
    assert (entry.check.file, entry.check.test_id) == ('tests/test_probe.py', 'tests/test_probe.py::test_t')


@pytest.mark.parametrize('mode', ['off', 'log'])
async def test_scenario_24_off_and_log_arm_nothing(tmp_path, mode):
    rig = await rig_of(tmp_path, mode=mode)

    assert await rig.call(confirmed(NODE)) == ()

    assert rig.scene.book.open() == ()


OUTAGE = Outage(ProbeResult(ProbeKind.OUTAGE, 1, None, '', 0.5))
UNCONFIRMABLE = Unconfirmable(UnconfirmableReason.CONFIRM_EXITED_NONZERO_NAMING_NO_TEST, '2')


@pytest.mark.parametrize(
    ('command', 'outcome'),
    [
        ('integration', confirmed(NODE)),
        (AUDIT_COMMAND, UNCONFIRMABLE),
        (AUDIT_COMMAND, OUTAGE),
        (AUDIT_COMMAND, confirmed()),
        (AUDIT_COMMAND, confirmed('pkg::__leg__.py::lint')),
        (AUDIT_COMMAND, confirmed('no-separator')),
        (AUDIT_COMMAND, confirmed('pkg/tests/test_probe.py::test_t')),
    ],
    ids=['not-the-audit', 'unconfirmable', 'outage', 'nothing-reproduced', 'leg-node', 'unparseable', 'module-a-file'],
)
async def test_only_a_reproduced_pytest_node_of_the_audit_arms(tmp_path, command, outcome):
    rig = await rig_of(tmp_path)

    assert await rig.call(outcome, command=command) == ()

    assert rig.scene.book.open() == ()


@pytest.mark.parametrize(
    'run_records',
    [records(detect_head=OTHER_HEAD), records(confirm_head=OTHER_HEAD)],
    ids=['detect-elsewhere', 'confirm-elsewhere'],
)
async def test_open_question_8_records_at_another_head_arm_nothing_and_warn_naming_both(tmp_path, caplog, run_records):
    rig = await rig_of(tmp_path)

    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane.known_red_audit_hook'):
        await rig.call(confirmed(NODE), run_records)

    assert rig.scene.book.open() == ()
    assert any(H in record.getMessage() and OTHER_HEAD in record.getMessage() for record in caplog.records), caplog.text


@pytest.mark.parametrize(
    'run_records', [records(confirm_head=None), records(detect_head=None), ()], ids=['no-confirm', 'no-detect', 'none'],
)
async def test_open_question_8_a_missing_record_arms_nothing_and_warns(tmp_path, caplog, run_records):
    rig = await rig_of(tmp_path)

    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane.known_red_audit_hook'):
        await rig.call(confirmed(NODE), run_records)

    assert rig.scene.book.open() == ()
    assert any(H in record.getMessage() for record in caplog.records), caplog.text


async def test_a_node_naming_no_file_present_at_the_head_is_skipped(tmp_path):
    rig = await rig_of(tmp_path)

    await rig.call(confirmed(NODE, 'other::tests/test_gone.py::test_g'))

    assert [entry.check for entry in rig.scene.book.open()] == [T]


async def test_a_node_whose_test_id_names_only_its_file_arms_as_not_collecting(tmp_path):
    rig = await rig_of(tmp_path)

    await rig.call(confirmed('pkg::tests/test_probe.py'))

    (entry,) = rig.scene.book.open()
    assert (entry.check.file, entry.check.test_id, entry.collects) == (F, 'tests/test_probe.py', False)


async def test_last_green_is_the_live_episodes_when_the_lane_record_has_one(tmp_path):
    lane = with_green(episodes={NODE: _episode(NODE, last_green_head=EPISODE_GREEN)})
    rig = await rig_of(tmp_path, lane=lane)

    await rig.call(confirmed(NODE, U_NODE))

    by_test = {entry.check: entry.last_green_sha for entry in rig.scene.book.open()}
    assert by_test == {T: EPISODE_GREEN, U: GREEN}


async def test_an_ended_episode_leaves_last_green_to_the_lane_record(tmp_path):
    lane = with_green(episodes={NODE: _episode(NODE, last_green_head=EPISODE_GREEN, ended_at=T0)})
    rig = await rig_of(tmp_path, lane=lane)

    await rig.call(confirmed(NODE))

    (entry,) = rig.scene.book.open()
    assert entry.last_green_sha == GREEN


@pytest.mark.defect('review:12440:7e0c8623f8d8')
@pytest.mark.parametrize(
    ('node', 'file'),
    [
        (NODE, F),
        ('tests/repo_guards::tests/repo_guards/test_y.py::test_t', 'tests/repo_guards/test_y.py'),
    ],
    ids=['self-rooted', 'tree-rooted'],
)
async def test_scenario_24_an_audit_node_resolves_to_the_fix_task_of_the_entry_it_armed(tmp_path, node, file):
    rig = await rig_of(tmp_path, present=Present({H: {file}}), search=False)

    await rig.call(confirmed(node))

    (entry,) = rig.scene.book.open()
    assert entry.fix_task_id is not None
    assert audit_book_owners(rig.scene.book)(AUDIT_COMMAND, [node]) == {node: entry.fix_task_id}


@pytest.mark.defect('review:12440:7e0c8623f8d8')
async def test_scenario_24_either_module_s_spelling_of_one_root_run_test_resolves_to_one_owner(tmp_path):
    rig = await rig_of(tmp_path, present=Present({H: {'tests/scripts/test_a.py'}}), search=False)
    as_scripts = 'scripts::tests/scripts/test_a.py::t'
    as_tests_scripts = 'tests/scripts::tests/scripts/test_a.py::t'

    await rig.call(confirmed(as_tests_scripts))

    (entry,) = rig.scene.book.open()
    assert entry.fix_task_id is not None
    owners = audit_book_owners(rig.scene.book)
    assert owners(AUDIT_COMMAND, [as_scripts, as_tests_scripts]) == {
        as_scripts: entry.fix_task_id, as_tests_scripts: entry.fix_task_id,
    }


async def test_audit_book_owners_maps_each_owned_entry_s_audit_node_to_its_fix_task(tmp_path):
    scene = await make_book(tmp_path, mode='on')
    W = file_check('w', 'pkg/tests/test_other.py')
    w_node = 'pkg::tests/test_other.py::test_w'
    await scene.book.arm([T], first_red_sha=H, source=ArmSource.AUDIT, evidence=evidence([T], H), fix_task_id='7')
    await scene.book.arm([W], first_red_sha=H, source=ArmSource.AUDIT, evidence=evidence([W], H))

    owners = audit_book_owners(scene.book)

    asked = [NODE, U_NODE, w_node, 'pkg::__leg__.py::lint', 'no-separator']
    assert owners(AUDIT_COMMAND, asked) == {NODE: '7'}
    assert owners('integration', [NODE]) == {}
    assert audit_book_owners(None)(AUDIT_COMMAND, [NODE]) == {}
