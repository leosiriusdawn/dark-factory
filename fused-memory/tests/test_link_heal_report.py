"""Rendering one link-heal sweep run's records as a report (task 7159).

The renderer is pure: a :class:`SweepRunView` built by hand renders to a JSON
document and a Markdown page, and the same view always renders the same bytes.
"""

from __future__ import annotations

import dataclasses
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from fused_memory.maintenance.link_heal import (
    BasisSource,
    HealAction,
    LinkImage,
    PlannedAction,
    Report,
    RunCounts,
    Verdict,
)
from fused_memory.maintenance.link_heal_executor import undo_command
from fused_memory.maintenance.link_heal_ledger import (
    MAX_UNREAD_SWEEPS,
    ActionRow,
    ActionState,
    CandidateRecord,
    Disposition,
    RecordSnapshot,
    SweptWindow,
    UnreadLink,
)
from fused_memory.maintenance.link_heal_report import (
    NONE_CELL,
    CalibrationStatus,
    LedgerRun,
    SweepRunView,
    WritesWithheld,
    render_run_report,
    report_paths,
    run_headline,
)
from fused_memory.maintenance.link_heal_store import CreatedWindow

DF = 'dark_factory'
REIFY = 'reify'
PLAN_RUN = 'a1' * 16
APPLY_RUN = 'b2' * 16
CALIBRATION_RUN = 'c3' * 16
LEDGER = Path('/var/lib/fused-memory/link_heal.db')
WINDOW = CreatedWindow(
    since=datetime(2026, 11, 1, 2, 15, tzinfo=UTC), until=datetime(2026, 11, 2, 2, 15, tzinfo=UTC),
)
WINDOWS = (
    SweptWindow(DF, WINDOW, complete=True),
    SweptWindow(
        REIFY,
        CreatedWindow(since=datetime(2026, 10, 11, 10, 52, tzinfo=UTC), until=WINDOW.until),
        complete=False,
    ),
)
WINDOWS_BLOCK = {
    DF: {
        'since': '2026-11-01T02:15:00+00:00', 'until': '2026-11-02T02:15:00+00:00',
        'complete': True,
    },
    REIFY: {
        'since': '2026-10-11T10:52:00+00:00', 'until': '2026-11-02T02:15:00+00:00',
        'complete': False,
    },
}
CALIBRATED = CalibrationStatus(
    model='opus', prompt_sha256='9' * 64, calibration_run_id=CALIBRATION_RUN, passed=True,
)
UNCALIBRATED = CalibrationStatus(
    model='opus', prompt_sha256='9' * 64, calibration_run_id=None, passed=False,
)
MISFILE_SHARE = 'link-heal-misfile-share'
STORM = 'link-heal-adjudicator'


def _snapshot(snapshot_id: int, memory_id: str, parent_id: str | None) -> RecordSnapshot:
    metadata = {} if parent_id is None else {'parent_id': parent_id, 'kind': 'sighting'}
    return RecordSnapshot(
        snapshot_id=snapshot_id,
        project_id=DF,
        memory_id=memory_id,
        content=f'text of {memory_id}',
        content_sha256='0' * 64,
        metadata=metadata,
        metadata_sha256='1' * 64,
        created_at='2026-11-01T12:00:00+00:00',
        updated_at=None,
    )


def _record(
    n: int,
    *,
    project: str,
    decision: HealAction | Report,
    verdict: Verdict | None,
    applied: bool = False,
    disposition: Disposition = Disposition.REPORTED,
) -> CandidateRecord:
    child_id = f'child-{n}'
    before = _snapshot(n * 10, child_id, f'parent-{n}')
    after = _snapshot(n * 10 + 1, child_id, None) if applied else before
    return CandidateRecord(
        run_id=PLAN_RUN,
        project_id=project,
        child_id=child_id,
        parent_id=f'parent-{n}',
        before_child=before,
        before_parent=_snapshot(n * 10 + 2, f'parent-{n}', None),
        basis_source=None if verdict is None else BasisSource.ADJUDICATOR,
        basis_key=None if verdict is None else str(n),
        decision=decision,
        disposition=disposition,
        action_id=n if isinstance(decision, HealAction) else None,
        action_taken=decision if applied and isinstance(decision, HealAction) else None,
        action_state=ActionState.APPLIED if applied else None,
        after_child=after,
        at='2026-11-02T02:16:00+00:00',
        adjudication_id=None if verdict is None else n,
        verdict=verdict,
    )


RECORDS = (
    _record(1, project=DF, decision=HealAction.DETACH, verdict=Verdict.RELATED,
            applied=True, disposition=Disposition.STAGED),
    _record(2, project=DF, decision=HealAction.DETACH, verdict=Verdict.RELATED,
            applied=True, disposition=Disposition.STAGED),
    _record(3, project=DF, decision=HealAction.RELABEL, verdict=Verdict.EXTENDS,
            applied=True, disposition=Disposition.STAGED),
    _record(4, project=DF, decision=Report.NO_ACTION, verdict=Verdict.SAME),
    _record(5, project=REIFY, decision=Report.HAS_CHILDREN, verdict=None),
    _record(6, project=REIFY, decision=HealAction.FLAG, verdict=Verdict.CORRECTS,
            disposition=Disposition.NOT_ENABLED),
)

PLAN_COUNTS = RunCounts(examined=6, planned=3, not_enabled=1, would_escape=(MISFILE_SHARE,))
APPLY_COUNTS = RunCounts(applied=3, escaped=({'anchor': STORM, 'escalation_id': 'esc-7159-9'},))
APPLIED = LedgerRun(run_id=APPLY_RUN, counts=APPLY_COUNTS)


def _view(
    *,
    apply: LedgerRun | None = APPLIED,
    calibration: CalibrationStatus = CALIBRATED,
    withheld: WritesWithheld | None = None,
    records: tuple[CandidateRecord, ...] = RECORDS,
) -> SweepRunView:
    return SweepRunView(
        plan=LedgerRun(run_id=PLAN_RUN, counts=PLAN_COUNTS),
        apply=apply,
        records=records,
        windows=WINDOWS,
        calibration=calibration,
        withheld=withheld,
        ledger_path=LEDGER,
    )


def _document(view: SweepRunView) -> dict[str, Any]:
    json_text, _ = render_run_report(view)
    return json.loads(json_text)


def _markdown(view: SweepRunView) -> str:
    _, markdown = render_run_report(view)
    return markdown


class TestCounts:
    def test_by_project_counts_each_decision(self):
        counts = _document(_view())['counts']
        assert counts['by_project'] == {
            DF: {'detach': 2, 'relabel': 1, 'no_action': 1},
            REIFY: {'has_children': 1, 'flag': 1},
        }

    def test_by_verdict_counts_an_unadjudicated_record_as_none(self):
        assert _document(_view())['counts']['by_verdict'] == {
            'RELATED': 2, 'EXTENDS': 1, 'SAME': 1, 'CORRECTS': 1, 'none': 1,
        }

    def test_by_action_counts_what_was_taken(self):
        assert _document(_view())['counts']['by_action'] == {
            'detach': 2, 'relabel': 1, NONE_CELL: 3,
        }

    def test_by_action_state_tells_an_applied_heal_from_no_heal(self):
        assert _document(_view())['counts']['by_action_state'] == {
            ActionState.APPLIED.value: 3, NONE_CELL: 3,
        }

    def test_the_cross_tab_is_one_row_per_project_decision_verdict_action_and_state(self):
        cross_tab = _document(_view())['counts']['cross_tab']
        applied = ActionState.APPLIED.value
        assert cross_tab == [
            {'project': DF, 'decision': 'detach', 'verdict': 'RELATED',
             'action_taken': 'detach', 'action_state': applied, 'count': 2},
            {'project': DF, 'decision': 'no_action', 'verdict': 'SAME',
             'action_taken': NONE_CELL, 'action_state': NONE_CELL, 'count': 1},
            {'project': DF, 'decision': 'relabel', 'verdict': 'EXTENDS',
             'action_taken': 'relabel', 'action_state': applied, 'count': 1},
            {'project': REIFY, 'decision': 'flag', 'verdict': 'CORRECTS',
             'action_taken': NONE_CELL, 'action_state': NONE_CELL, 'count': 1},
            {'project': REIFY, 'decision': 'has_children', 'verdict': 'none',
             'action_taken': NONE_CELL, 'action_state': NONE_CELL, 'count': 1},
        ]

    def test_each_run_discloses_its_own_counts(self):
        runs = _document(_view())['runs']
        assert runs['plan'] == {'run_id': PLAN_RUN, 'counts': PLAN_COUNTS.as_json()}
        assert runs['apply'] == {'run_id': APPLY_RUN, 'counts': APPLY_COUNTS.as_json()}

    def test_a_run_with_no_apply_discloses_none(self):
        view = _view(apply=None, withheld=WritesWithheld.WRITES_OFF)
        assert _document(view)['runs']['apply'] is None


class TestEscapes:
    def test_filed_and_would_escape_are_both_disclosed_with_their_run(self):
        escapes = _document(_view())['escapes']
        assert escapes['filed'] == [
            {'run_id': APPLY_RUN, 'anchor': STORM, 'escalation_id': 'esc-7159-9'},
        ]
        assert escapes['would_escape'] == [{'run_id': PLAN_RUN, 'anchor': MISFILE_SHARE}]

    def test_a_run_with_no_escapes_discloses_empty_lists(self):
        view = SweepRunView(
            plan=LedgerRun(run_id=PLAN_RUN, counts=RunCounts()),
            apply=None,
            records=(),
            windows=WINDOWS,
            calibration=UNCALIBRATED,
            withheld=WritesWithheld.DRY_RUN,
            ledger_path=LEDGER,
        )
        assert _document(view)['escapes'] == {'filed': [], 'would_escape': []}


class TestUndo:
    def test_undo_names_the_apply_run_when_a_heal_applied(self):
        assert _document(_view())['undo_run_id'] == APPLY_RUN

    def test_undo_is_null_when_the_apply_run_applied_nothing(self):
        view = _view(apply=LedgerRun(run_id=APPLY_RUN, counts=RunCounts(stopped_by='share')))
        assert _document(view)['undo_run_id'] is None

    def test_undo_is_null_without_an_apply_run(self):
        view = _view(apply=None, withheld=WritesWithheld.UNCALIBRATED, calibration=UNCALIBRATED)
        assert _document(view)['undo_run_id'] is None


class TestIdentity:
    def test_the_json_gives_each_projects_window_and_whether_it_completed(self):
        assert _document(_view())['windows'] == WINDOWS_BLOCK

    def test_the_headline_carries_the_windows_so_the_run_report_escalation_does(self):
        assert run_headline(_view())['windows'] == WINDOWS_BLOCK

    def test_the_calibration_status_is_present(self):
        assert _document(_view())['calibration'] == {
            'model': 'opus',
            'prompt_sha256': '9' * 64,
            'calibration_run_id': CALIBRATION_RUN,
            'passed': True,
        }

    def test_the_writes_disclose_mode_and_reason(self):
        assert _document(_view())['writes'] == {'mode': 'applied', 'withheld': None}
        withheld = _view(apply=None, withheld=WritesWithheld.UNCALIBRATED, calibration=UNCALIBRATED)
        assert _document(withheld)['writes'] == {'mode': 'withheld', 'withheld': 'uncalibrated'}
        dry = _view(apply=None, withheld=WritesWithheld.DRY_RUN)
        assert _document(dry)['writes'] == {'mode': 'dry_run', 'withheld': 'dry_run'}

    def test_the_records_ref_names_the_ledger_and_the_plan_and_apply_runs(self):
        assert _document(_view())['records_ref'] == {
            'ledger': str(LEDGER), 'plan_run_id': PLAN_RUN, 'apply_run_id': APPLY_RUN,
        }


class TestMarkdown:
    def test_one_table_per_project(self):
        markdown = _markdown(_view())
        assert f'## {DF}' in markdown
        assert f'## {REIFY}' in markdown
        assert markdown.count('| decision | verdict | action | action state | count |') == 2
        assert '| detach | RELATED | detach | applied | 2 |' in markdown
        assert '| has_children | none | none | none | 1 |' in markdown

    def test_one_window_line_per_project_with_only_the_incomplete_one_marked(self):
        lines = [
            line for line in _markdown(_view()).splitlines() if line.startswith('- window: ')
        ]

        df_line, reify_line = lines
        assert df_line.startswith(f'- window: {DF} ')
        assert '`2026-11-01T02:15:00+00:00` to `2026-11-02T02:15:00+00:00`' in df_line
        assert 'incomplete' not in df_line
        assert reify_line.startswith(f'- window: {REIFY} ')
        assert '`2026-10-11T10:52:00+00:00` to `2026-11-02T02:15:00+00:00`' in reify_line
        assert 'incomplete' in reify_line

    def test_the_writes_line_says_applied(self):
        assert '- Writes: applied' in _markdown(_view())

    def test_the_writes_line_says_withheld_with_its_reason(self):
        view = _view(apply=None, withheld=WritesWithheld.UNCALIBRATED, calibration=UNCALIBRATED)
        assert '- Writes: withheld (uncalibrated)' in _markdown(view)

    @pytest.mark.parametrize('withheld', [WritesWithheld.WRITES_OFF, WritesWithheld.DRY_RUN])
    def test_the_writes_line_says_dry_run(self, withheld):
        assert '- Writes: dry-run' in _markdown(_view(apply=None, withheld=withheld))

    def test_the_undo_command_is_given_when_undo_is_set(self):
        assert f'link_heal.py undo --run {APPLY_RUN}' in _markdown(_view())

    def test_the_undo_command_is_the_one_operators_are_shown(self):
        view = _view()
        assert view.undo_run_id is not None
        assert undo_command(view.undo_run_id) in _markdown(view)

    def test_no_undo_command_when_nothing_applied(self):
        view = _view(apply=None, withheld=WritesWithheld.DRY_RUN)
        assert 'link_heal.py undo' not in _markdown(view)

    def test_a_run_that_examined_nothing_says_so(self):
        view = _view(apply=None, withheld=WritesWithheld.DRY_RUN, records=())
        assert 'No links were examined.' in _markdown(view)


def test_the_same_view_renders_the_same_bytes():
    assert render_run_report(_view()) == render_run_report(_view())


class TestViewInvariants:
    def test_a_view_without_an_apply_run_says_why(self):
        with pytest.raises(ValueError, match='withheld'):
            _view(apply=None, withheld=None)

    def test_a_view_with_an_apply_run_withheld_nothing(self):
        with pytest.raises(ValueError, match='withheld'):
            _view(withheld=WritesWithheld.DRY_RUN)

    def test_a_passed_calibration_names_its_run(self):
        with pytest.raises(ValueError, match='calibration run'):
            CalibrationStatus(model='opus', prompt_sha256='9' * 64, calibration_run_id=None, passed=True)


class TestReportPaths:
    def test_paths_carry_the_date_and_the_plan_run_prefix(self, tmp_path):
        now = datetime(2026, 11, 2, 2, 15, tzinfo=UTC)
        assert report_paths(tmp_path, now, PLAN_RUN) == (
            tmp_path / f'link-heal-sweep-2026-11-02-{PLAN_RUN[:8]}.json',
            tmp_path / f'link-heal-sweep-2026-11-02-{PLAN_RUN[:8]}.md',
        )

    def test_a_naive_now_is_refused(self, tmp_path):
        with pytest.raises(ValueError, match='timezone'):
            report_paths(tmp_path, datetime(2026, 11, 2, 2, 15), PLAN_RUN)


def _action_row(
    n: int, *, project: str, action: HealAction, state: ActionState, run: str = APPLY_RUN,
) -> ActionRow:
    """A heal apply run *run* executed, left in *state*."""
    return ActionRow(
        action_id=n,
        run_id=PLAN_RUN,
        planned=PlannedAction.planned(
            project_id=project,
            child_id=f'child-{n}',
            action=action,
            pre_image=LinkImage(parent_id=f'parent-{n}', kind='sighting', contested=None),
            basis_source=BasisSource.ADJUDICATOR,
            basis_key=str(n),
            child_sha256='0' * 64,
            parent_sha256='2' * 64,
        ),
        state=state,
        detail=None,
        executed_run_id=run,
        undone_run_id=None,
    )


APPLY_ACTIONS = (
    _action_row(1, project=DF, action=HealAction.DETACH, state=ActionState.APPLIED),
    _action_row(2, project=DF, action=HealAction.RELABEL, state=ActionState.APPLIED),
    _action_row(3, project=DF, action=HealAction.DETACH, state=ActionState.APPLIED),
    _action_row(4, project=DF, action=HealAction.DETACH, state=ActionState.SKIPPED_CAP),
)
LEFT_COUNTS = RunCounts(
    applied=3, skipped_cap=1, left_out_of_scope={REIFY: 3}, left_dry_run_only={DF: 2},
)


def _acting_view(
    *, counts: RunCounts = LEFT_COUNTS, actions: tuple[ActionRow, ...] = APPLY_ACTIONS,
) -> SweepRunView:
    return SweepRunView(
        plan=LedgerRun(run_id=PLAN_RUN, counts=PLAN_COUNTS),
        apply=LedgerRun(run_id=APPLY_RUN, counts=counts),
        records=RECORDS,
        windows=WINDOWS,
        calibration=CALIBRATED,
        withheld=None,
        ledger_path=LEDGER,
        apply_actions=actions,
    )


class TestActionsThisRunTook:
    def test_the_json_counts_the_apply_runs_own_rows_and_what_it_left(self):
        taken = _document(_acting_view())['actions_taken']

        assert taken == {
            'apply_run_id': APPLY_RUN,
            'rows': [
                {'project': DF, 'action': 'detach', 'state': 'applied', 'count': 2},
                {'project': DF, 'action': 'detach', 'state': 'skipped_cap', 'count': 1},
                {'project': DF, 'action': 'relabel', 'state': 'applied', 'count': 1},
            ],
            'left_out_of_scope': {REIFY: 3},
            'left_dry_run_only': {DF: 2},
        }

    def test_the_markdown_has_one_table_row_per_cell(self):
        markdown = _markdown(_acting_view())

        assert '## Actions this run took' in markdown
        section = markdown.split('## Actions this run took', 1)[1]
        assert '| project | action | state | count |' in section
        assert f'| {DF} | detach | applied | 2 |' in section
        assert f'| {DF} | detach | skipped_cap | 1 |' in section
        assert f'| {DF} | relabel | applied | 1 |' in section

    def test_the_markdown_names_each_project_whose_heals_were_left(self):
        section = _markdown(_acting_view()).split('## Actions this run took', 1)[1]

        assert f"Left pending outside this run's projects: {REIFY} 3" in section
        assert f'Left pending, staged only by a dry run: {DF} 2' in section

    def test_nothing_left_names_no_left_line(self):
        section = _markdown(_acting_view(counts=RunCounts(applied=3, skipped_cap=1))).split(
            '## Actions this run took', 1,
        )[1]

        assert 'Left pending' not in section

    def test_the_markdown_says_what_each_count_covers(self):
        markdown = _markdown(_acting_view())

        assert (
            'The per-project tables count this window\'s examinations and the heals '
            'carried from earlier plans, one row per examined link'
        ) in markdown
        assert "this section counts the apply run's own ledger rows" in markdown

    def test_a_run_with_no_apply_run_takes_no_actions(self):
        view = _view(apply=None, withheld=WritesWithheld.UNCALIBRATED)

        assert _document(view)['actions_taken'] is None
        section = _markdown(view).split('## Actions this run took', 1)[1]
        assert 'No apply run.' in section

    def test_an_apply_run_that_executed_nothing_says_none(self):
        section = _markdown(_acting_view(counts=RunCounts(), actions=())).split(
            '## Actions this run took', 1,
        )[1]

        assert 'None.' in section

    def test_apply_actions_without_an_apply_run_are_refused(self):
        with pytest.raises(ValueError, match=PLAN_RUN):
            SweepRunView(
                plan=LedgerRun(run_id=PLAN_RUN, counts=PLAN_COUNTS),
                apply=None,
                records=RECORDS,
                windows=WINDOWS,
                calibration=UNCALIBRATED,
                withheld=WritesWithheld.UNCALIBRATED,
                ledger_path=LEDGER,
                apply_actions=APPLY_ACTIONS,
            )

    def test_an_action_another_run_executed_is_refused(self):
        stranger = _action_row(
            9, project=DF, action=HealAction.DETACH, state=ActionState.APPLIED, run='d4' * 16,
        )

        with pytest.raises(ValueError, match='d4' * 16):
            _acting_view(actions=(*APPLY_ACTIONS, stranger))

    def test_the_same_view_renders_the_same_bytes(self):
        assert render_run_report(_acting_view()) == render_run_report(_acting_view())


REVISITED = (
    _action_row(11, project=DF, action=HealAction.DETACH, state=ActionState.FAILED, run=PLAN_RUN),
    _action_row(
        12, project=DF, action=HealAction.RELABEL, state=ActionState.WITHHELD_UNCALIBRATED,
        run=PLAN_RUN,
    ),
    _action_row(13, project=REIFY, action=HealAction.DETACH, state=ActionState.SKIPPED_STALE),
    _action_row(14, project=DF, action=HealAction.DETACH, state=ActionState.FAILED),
)
REVISITED_BLOCK = {
    'count': 4,
    'rows': [
        {'project': DF, 'state': 'failed', 'count': 2},
        {'project': DF, 'state': 'withheld_uncalibrated', 'count': 1},
        {'project': REIFY, 'state': 'skipped_stale', 'count': 1},
    ],
}


def _revisiting_view(revisited: tuple[ActionRow, ...] = REVISITED) -> SweepRunView:
    return SweepRunView(
        plan=LedgerRun(run_id=PLAN_RUN, counts=PLAN_COUNTS),
        apply=APPLIED,
        records=RECORDS,
        windows=WINDOWS,
        calibration=CALIBRATED,
        withheld=None,
        ledger_path=LEDGER,
        revisited=revisited,
    )


class TestRevisited:
    """The heals whose link the run re-read because they ended withheld, stale or
    failed (task 9602), counted by project and state."""

    def test_the_json_counts_them_by_project_and_state(self):
        assert _document(_revisiting_view())['revisited'] == REVISITED_BLOCK

    def test_the_headline_carries_them_so_the_run_report_escalation_does(self):
        assert run_headline(_revisiting_view())['revisited'] == REVISITED_BLOCK

    def test_the_markdown_names_each_project_and_state_on_one_line(self):
        (line,) = [
            line for line in _markdown(_revisiting_view()).splitlines()
            if line.startswith('- revisited:')
        ]

        assert '4 earlier heal(s) whose link this run set out to re-read' in line
        assert f'{DF} failed 2' in line
        assert f'{DF} withheld_uncalibrated 1' in line
        assert f'{REIFY} skipped_stale 1' in line

    def test_a_run_that_revisited_nothing_says_so_in_the_json_only(self):
        view = _revisiting_view(())

        assert _document(view)['revisited'] == {'count': 0, 'rows': []}
        assert '- revisited:' not in _markdown(view)


UNREAD = (
    UnreadLink(DF, 'child-21', failures=1),
    UnreadLink(REIFY, 'child-22', failures=MAX_UNREAD_SWEEPS),
    UnreadLink(REIFY, 'child-23', failures=MAX_UNREAD_SWEEPS - 1),
)
UNREAD_BLOCK = {
    'carried': 2,
    'not_carried': 0,
    'given_up': [{'project': REIFY, 'child_id': 'child-22', 'failures': MAX_UNREAD_SWEEPS}],
}


def _unread_view(unread: tuple[UnreadLink, ...] = UNREAD) -> SweepRunView:
    return dataclasses.replace(_view(), unread=unread)


class TestUnread:
    """The links the run could not read: how many later sweeps re-read, and which are
    given up on."""

    def test_the_json_counts_the_carried_links_and_names_the_given_up_one(self):
        assert _document(_unread_view())['unread'] == UNREAD_BLOCK

    def test_the_headline_carries_them_so_the_run_report_escalation_does(self):
        assert run_headline(_unread_view())['unread'] == UNREAD_BLOCK

    def test_the_markdown_counts_the_carried_and_names_the_given_up(self):
        lines = _markdown(_unread_view()).splitlines()

        (carried,) = [line for line in lines if line.startswith('- unread:')]
        assert '2 link(s)' in carried
        (given_up,) = [line for line in lines if line.startswith('- given up:')]
        assert '`child-22`' in given_up
        assert REIFY in given_up
        assert f'{MAX_UNREAD_SWEEPS} sweeps' in given_up
        assert "once its project's window completes, only a `sweep --since`" in given_up

    def test_a_dry_run_promises_no_re_read_of_a_link_the_ledger_does_not_carry(self):
        """The ledger still carries the link an earlier sweep failed to read, but records
        nothing for one only this dry run failed to read."""
        view = dataclasses.replace(
            _view(apply=None, withheld=WritesWithheld.DRY_RUN),
            unread=(
                UnreadLink(DF, 'child-24', failures=0),
                UnreadLink(DF, 'child-25', failures=0),
                UnreadLink(REIFY, 'child-26', failures=1),
            ),
        )

        assert _document(view)['unread'] == {'carried': 1, 'not_carried': 2, 'given_up': []}
        lines = _markdown(view).splitlines()
        (carried,) = [line for line in lines if line.startswith('- unread:')]
        assert '1 link(s)' in carried
        assert 'the next sweeps re-read them' in carried
        (not_carried,) = [line for line in lines if line.startswith('- unread, not carried:')]
        assert '2 link(s)' in not_carried
        assert 'only if its window admits it' in not_carried

    def test_a_run_that_read_every_link_says_so_in_the_json_only(self):
        view = _unread_view(())

        assert _document(view)['unread'] == {'carried': 0, 'not_carried': 0, 'given_up': []}
        markdown = _markdown(view)
        assert '- unread' not in markdown
        assert '- given up:' not in markdown
