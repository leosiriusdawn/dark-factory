"""The landed-test report, per arm against the control (evals/landed_test_report.py).

Driven over ArmRecords built with the landed_test_records constructors; no
git, no pytest, no LLM.
"""

from __future__ import annotations

import json
from dataclasses import replace

import pytest
from _shadow_report_seed import build_cell, landed_table_rows

from orchestrator.evals.landed_test_check import (
    LandedTestRun,
    SkippedCell,
    SkipReason,
    TaskCheck,
    TaskOutcome,
)
from orchestrator.evals.landed_test_records import (
    AdapterRuling,
    AdapterVerdict,
    ArmRecord,
    ArmUnmeasured,
    AuditMark,
    AuditVerdict,
    CannotRunCause,
    Disposition,
    FailureKind,
    TestOutcome,
    TestRecord,
    TestRun,
    landed_tests_path,
    save_arm_record,
)
from orchestrator.evals.landed_test_report import (
    WEAKENED_CEILING,
    AuditTag,
    StoredRecords,
    build_landed_test_report,
    line_shares,
    read_arm_records,
    render_text,
)

pytestmark = pytest.mark.medium

CONTROL = 'implementer-opus-xhigh-control'
ALPHA = 'implementer-alpha'
BETA = 'implementer-beta'
PATH = 'pkg/tests/test_calc.py'

PASSED = TestRun(TestOutcome.PASSED)
ASSERTION = TestRun(TestOutcome.FAILED, failure=FailureKind.ASSERTION, detail='assert 5 == 6')
CANNOT_RUN = TestRun(TestOutcome.CANNOT_RUN, cause=CannotRunCause.IMPORT, detail='ImportError: mul')

_serial = iter(range(10_000))


def _id() -> str:
    return f'{PATH}::test_{next(_serial)}'


def passed_unmodified(*, base: TestRun = CANNOT_RUN) -> TestRecord:
    return TestRecord(_id(), PATH, PASSED, on_base_original=base)


def behavioural_failure() -> TestRecord:
    return TestRecord(_id(), PATH, ASSERTION, on_base_original=CANNOT_RUN)


def _adapted(run: TestRun, *, audit: AuditMark | None = None, on_base: TestRun = CANNOT_RUN) -> TestRecord:
    node_id = _id()
    return TestRecord(
        node_id, PATH, CANNOT_RUN, on_base_original=CANNOT_RUN,
        ruling=AdapterRuling(node_id, AdapterVerdict.ADAPTED, 'renamed'),
        adapted=run, adapted_round=1, on_base_adapted=on_base, audit=audit,
    )


def passed_adapted(*, audit: AuditMark | None = None) -> TestRecord:
    return _adapted(PASSED, audit=audit)


def still_cannot_run() -> TestRecord:
    return _adapted(CANNOT_RUN)


def hollowed() -> TestRecord:
    return _adapted(PASSED, on_base=PASSED)


def not_portable() -> TestRecord:
    node_id = _id()
    return TestRecord(
        node_id, PATH, CANNOT_RUN, on_base_original=CANNOT_RUN,
        ruling=AdapterRuling(node_id, AdapterVerdict.NOT_PORTABLE, 'reaches a table', internal='calc._TABLE'),
    )


SKIPPED = TestRun(TestOutcome.CANNOT_RUN, cause=CannotRunCause.SKIPPED)


def harness_gap() -> TestRecord:
    return TestRecord(_id(), PATH, SKIPPED, on_base_original=SKIPPED)


def adapter_unmeasured() -> TestRecord:
    return TestRecord(_id(), PATH, CANNOT_RUN, on_base_original=CANNOT_RUN, adapter_unmeasured=True)


CLEAN = AuditMark(AuditVerdict.NOT_WEAKENED, 'same assertions')
WEAKENED = AuditMark(AuditVerdict.WEAKENED, 'expected value changed')
UNMEASURED_AUDIT = AuditMark(AuditVerdict.UNMEASURED, 'usage cap')


def arm(candidate: str, task_id: str, *tests: TestRecord, unmeasured: ArmUnmeasured | None = None) -> ArmRecord:
    return ArmRecord(
        project_id='demo', task_id=task_id, cell_id=f'cell-{candidate}-{task_id}', candidate=candidate,
        base_sha='a' * 40, reference_sha='b' * 40, tip_sha='e' * 40, tests=tests, unmeasured=unmeasured,
    )


def _alpha_records() -> list[ArmRecord]:
    return [
        arm(ALPHA, 't1', passed_adapted(audit=CLEAN), not_portable(), still_cannot_run()),
        arm(ALPHA, 't2', passed_unmodified(base=PASSED), behavioural_failure(), hollowed()),
    ]


def _records() -> list[ArmRecord]:
    return [
        arm(CONTROL, 't1', passed_unmodified(), passed_unmodified()),
        arm(CONTROL, 't2', passed_unmodified(), behavioural_failure()),
        arm(CONTROL, 't3', passed_unmodified()),
        *_alpha_records(),
        arm(BETA, 't3', passed_unmodified()),
    ]


def _line(report, candidate: str):
    (line,) = [line for line in report.lines if line.candidate == candidate]
    return line


class TestPerArmShares:
    def test_each_arm_is_set_against_the_control_on_the_tasks_both_measured(self):
        report = build_landed_test_report(_records(), control=CONTROL)

        assert [line.candidate for line in report.lines] == [ALPHA, BETA]
        alpha = _line(report, ALPHA)
        assert alpha.tasks == ('t1', 't2')
        assert (alpha.arm.tests, alpha.arm.tasks) == (6, 2)
        assert alpha.arm.pass_unmodified == pytest.approx(1 / 6)
        assert alpha.arm.pass_after_adaptation == pytest.approx(2 / 6)
        assert alpha.arm.pass_adapted_only == pytest.approx(1 / 6)
        assert alpha.arm.not_portable == pytest.approx(1 / 6)
        assert alpha.arm.behavioural_failure == pytest.approx(1 / 6)
        assert (alpha.arm.count(Disposition.STILL_CANNOT_RUN), alpha.arm.count(Disposition.HOLLOWED)) == (1, 1)
        assert (alpha.arm.count(Disposition.AUDIT_WEAKENED), alpha.arm.count(Disposition.ADAPTER_UNMEASURED)) == (0, 0)
        assert alpha.arm.base_pass == 1
        assert (alpha.control.tests, alpha.control.pass_unmodified, alpha.control.behavioural_failure) == (
            4, pytest.approx(3 / 4), pytest.approx(1 / 4),
        )
        assert _line(report, BETA).tasks == ('t3',)
        assert (report.control_line.tests, report.control_line.tasks) == (5, 3)
        assert report.control_line.pass_unmodified == pytest.approx(4 / 5)

    def test_not_portable_is_in_the_denominator_and_never_a_behavioural_failure(self):
        report = build_landed_test_report(
            [arm(CONTROL, 't1', passed_unmodified()), arm(ALPHA, 't1', not_portable(), not_portable())],
            control=CONTROL,
        )

        alpha = _line(report, ALPHA).arm
        assert (alpha.not_portable, alpha.behavioural_failure, alpha.pass_after_adaptation) == (1.0, 0.0, 0.0)

    def test_a_harness_gap_is_counted_apart_and_outside_every_share(self):
        shares = line_shares([arm(ALPHA, 't1', passed_unmodified(), behavioural_failure(), harness_gap())])

        assert (shares.tests, shares.harness_gaps) == (2, 1)
        assert (shares.pass_unmodified, shares.behavioural_failure) == (0.5, 0.5)
        assert shares.to_dict()['harness_gaps'] == 1
        report = build_landed_test_report(
            [arm(CONTROL, 't1', passed_unmodified()), arm(ALPHA, 't1', passed_unmodified(), harness_gap())],
            control=CONTROL,
        )
        assert landed_table_rows(render_text(report))[ALPHA]['harness gap'] == '1'

    def test_the_pilot_figures_count_tests_that_ran_unmodified_were_adapted_or_were_not_portable(self):
        alpha = _line(build_landed_test_report(_records(), control=CONTROL), ALPHA).arm

        assert (alpha.ran_unmodified, alpha.adapted, alpha.count(Disposition.NOT_PORTABLE)) == (2, 3, 1)

    def test_line_shares_is_the_arm_side_of_a_line(self):
        report = build_landed_test_report(_records(), control=CONTROL)

        assert line_shares(_alpha_records()) == _line(report, ALPHA).arm


class TestAudit:
    def test_a_weakened_share_above_the_ceiling_tags_the_report_and_every_line_unreliable(self):
        records = [
            arm(CONTROL, 't1', passed_adapted(audit=CLEAN)),
            arm(ALPHA, 't1', passed_adapted(audit=WEAKENED)),
            arm(BETA, 't1', passed_unmodified()),
        ]

        report = build_landed_test_report(records, control=CONTROL)

        assert (report.audit.audited, report.audit.weakened, report.audit.weakened_share) == (2, 1, 0.5)
        assert report.audit.tag is AuditTag.UNRELIABLE
        assert [line.tag for line in report.lines] == [AuditTag.UNRELIABLE, AuditTag.UNRELIABLE]

    def test_a_weakened_share_at_the_ceiling_is_reliable(self):
        clean = [passed_adapted(audit=CLEAN) for _ in range(9)]
        records = [arm(CONTROL, 't1', *clean, passed_adapted(audit=WEAKENED)), arm(ALPHA, 't1', passed_unmodified())]

        report = build_landed_test_report(records, control=CONTROL, weakened_ceiling=WEAKENED_CEILING)

        assert report.audit.weakened_share == pytest.approx(0.1)
        assert report.audit.tag is None

    def test_adapted_tests_with_no_measured_audit_are_unaudited(self):
        records = [
            arm(CONTROL, 't1', passed_adapted(audit=CLEAN)),
            arm(ALPHA, 't1', passed_adapted(audit=UNMEASURED_AUDIT), passed_adapted()),
            arm(BETA, 't1', passed_unmodified()),
        ]

        report = build_landed_test_report(records, control=CONTROL)

        assert report.audit.audited == 1
        assert [(line.candidate, line.tag) for line in report.lines] == [(ALPHA, AuditTag.UNAUDITED), (BETA, None)]
        assert report.control_tag is None

    def test_no_measured_audit_anywhere_leaves_the_report_unaudited(self):
        records = [arm(CONTROL, 't1', passed_adapted()), arm(ALPHA, 't1', passed_unmodified())]

        report = build_landed_test_report(records, control=CONTROL)

        assert (report.audit.audited, report.audit.weakened_share, report.audit.tag) == (0, None, AuditTag.UNAUDITED)


class TestCompleteness:
    def test_unmeasured_arm_records_are_counted_per_arm_and_make_the_report_incomplete(self):
        records = [*_records(), arm(BETA, 't1', unmeasured=ArmUnmeasured.PROVISIONING_FAILED)]

        report = build_landed_test_report(records, control=CONTROL)

        assert dict(report.unmeasured) == {BETA: 1}
        assert _line(report, BETA).unmeasured_records == 1
        assert _line(report, BETA).tasks == ('t3',)
        assert not report.complete
        assert build_landed_test_report(_records(), control=CONTROL).complete

    def test_skipped_cells_and_tasks_without_landed_tests_come_from_the_run(self):
        skipped = SkippedCell('cell-x', 't4', ALPHA, SkipReason.NO_TIP)
        run = LandedTestRun(
            tasks=(TaskCheck('t5', TaskOutcome.NO_LANDED_TESTS), TaskCheck('t1', TaskOutcome.CHECKED)),
            skipped=(skipped,), written=(), kept=(), audited=(),
        )

        report = build_landed_test_report(_records(), control=CONTROL, run=run)

        assert report.skipped == (skipped,)
        assert report.without_landed_tests == ('t5',)
        assert report.complete

    @pytest.mark.defect('review:11772:b63c72e43f2e')
    def test_a_task_whose_base_failed_to_provision_is_listed_and_makes_the_report_incomplete(self):
        run = LandedTestRun(
            tasks=(TaskCheck('t6', TaskOutcome.BASE_UNPROVISIONED), TaskCheck('t1', TaskOutcome.CHECKED)),
            skipped=(), written=(), kept=(), audited=(),
        )
        assert run.base_unprovisioned == ('t6',)

        report = build_landed_test_report(_records(), control=CONTROL, run=run)

        assert report.base_unprovisioned == ('t6',)
        assert not report.unmeasured
        assert report.complete is False
        data = json.loads(json.dumps(report.to_dict()))
        assert (data['base_unprovisioned'], data['complete']) == (['t6'], False)
        preamble = render_text(report).split('\n\n', 1)[0]
        assert [line for line in preamble.splitlines() if line.startswith('Incomplete:') and 't6' in line]


class TestRendering:
    def test_to_dict_is_json_with_the_report_fields(self):
        run = LandedTestRun(
            tasks=(TaskCheck('t5', TaskOutcome.NO_LANDED_TESTS),),
            skipped=(SkippedCell('cell-x', 't4', ALPHA, SkipReason.NO_RESULT_PATH),), written=(), kept=(), audited=(),
        )
        report = build_landed_test_report(_records(), control=CONTROL, run=run)

        data = json.loads(json.dumps(report.to_dict()))

        assert (data['control'], data['weakened_ceiling'], data['complete']) == (CONTROL, WEAKENED_CEILING, True)
        alpha = next(line for line in data['lines'] if line['candidate'] == ALPHA)
        assert alpha['tasks'] == ['t1', 't2']
        assert alpha['arm']['pass_adapted_only'] == pytest.approx(1 / 6)
        assert alpha['arm']['counts']['hollowed'] == 1
        assert alpha['control']['tests'] == 4
        assert data['control_line']['tests'] == 5
        assert data['audit'] == {'audited': 1, 'weakened': 0, 'weakened_share': 0.0, 'tag': None}
        assert data['unmeasured'] == {}
        assert data['skipped'] == [{'cell_id': 'cell-x', 'task_id': 't4', 'candidate': ALPHA, 'reason': 'no_result_path'}]
        assert data['without_landed_tests'] == ['t5']

    def test_render_text_names_the_control_ceiling_and_preregistration_then_aligns_the_table(self):
        records = [*_records(), arm(BETA, 't3b', passed_adapted(audit=WEAKENED))]

        text = render_text(build_landed_test_report(records, control=CONTROL))

        preamble = text.split('\n\n', 1)[0]
        assert CONTROL in preamble
        assert '10%' in preamble
        assert "Production's landed tests (task 11772)" in preamble
        rows = landed_table_rows(text)
        assert set(rows) == {CONTROL, ALPHA, BETA}
        assert (rows[ALPHA]['unmod'], rows[ALPHA]['adapt'], rows[ALPHA]['np'], rows[ALPHA]['fail']) == (
            '16.7%', '33.3%', '16.7%', '16.7%',
        )
        assert (rows[ALPHA]['ctl unmod'], rows[ALPHA]['ctl fail']) == ('75.0%', '25.0%')
        assert rows[ALPHA]['tag'] == 'UNRELIABLE'
        assert rows[CONTROL]['ctl unmod'] == '-'
        assert rows[CONTROL]['tests'] == '5'


class TestReadArmRecords:
    def test_records_are_read_beside_each_cell_result_and_cells_without_one_are_passed_over(self, tmp_path):
        with_record = build_cell(result_path=tmp_path / 'results' / 'one.json')
        without_record = build_cell(result_path=tmp_path / 'results' / 'two.json')
        no_result = build_cell()
        stored = replace(arm(ALPHA, with_record.task_id, passed_unmodified()), cell_id=with_record.cell_id)
        assert with_record.result_path is not None
        save_arm_record(stored, with_record.result_path)

        assert read_arm_records([with_record, without_record, no_result]) == StoredRecords((stored,), ())

    def test_an_unreadable_record_is_a_gap_naming_its_cell_and_makes_the_report_incomplete(self, tmp_path):
        readable = build_cell(cell_id='cell-readable', result_path=tmp_path / 'results' / 'one.json')
        broken = build_cell(cell_id='cell-broken', candidate=ALPHA, result_path=tmp_path / 'results' / 'two.json')
        stored = replace(arm(CONTROL, readable.task_id, passed_unmodified()), cell_id=readable.cell_id)
        assert readable.result_path is not None and broken.result_path is not None
        save_arm_record(stored, readable.result_path)
        landed_tests_path(broken.result_path).write_text('{not json', encoding='utf-8')

        read = read_arm_records([readable, broken])
        report = build_landed_test_report(read.records, control=CONTROL, unreadable=read.unreadable)

        assert read.records == (stored,)
        (gap,) = read.unreadable
        assert (gap.cell_id, gap.candidate, gap.path) == ('cell-broken', ALPHA, landed_tests_path(broken.result_path))
        assert report.complete is False
        assert report.to_dict()['unreadable'][0]['cell_id'] == 'cell-broken'
        assert f'Incomplete: unreadable record of cell cell-broken ({ALPHA}' in render_text(report)
