"""The landed-test check's typed values (evals/landed_test_records.py).

Outcomes are parsed once from ``verify.py::NodeIdResult``; the junit details
below are copied from shapes measured with pytest on 2026-12-13.
"""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest

from orchestrator.evals.landed_test_records import (
    AdapterRuling,
    AdapterVerdict,
    ArmRecord,
    ArmRecordLoadError,
    ArmUnmeasured,
    AuditMark,
    AuditVerdict,
    CannotRunCause,
    Disposition,
    FailureKind,
    FileAdaptation,
    FileEdit,
    TestOutcome,
    TestRecord,
    TestRun,
    classify_run,
    landed_tests_path,
    load_arm_record,
    save_arm_record,
)
from orchestrator.verify import NodeIdResult

NODE_ID = 'pkg/tests/test_calc.py::test_mul'
TEST_PATH = 'pkg/tests/test_calc.py'

PASSED = TestRun(TestOutcome.PASSED)
ASSERTION_FAILED = TestRun(TestOutcome.FAILED, failure=FailureKind.ASSERTION, detail='assert 6 == 7')
ERROR_FAILED = TestRun(TestOutcome.FAILED, failure=FailureKind.ERROR, detail='AttributeError: x')
IMPORT_CANNOT_RUN = TestRun(
    TestOutcome.CANNOT_RUN, cause=CannotRunCause.IMPORT, detail="ImportError: cannot import name 'mul'",
)
SKIPPED = classify_run(NodeIdResult('skipped'))
UNREPORTED = classify_run(NodeIdResult('error'))
COLLECTION_ERROR = classify_run(NodeIdResult('error', 'collection failure'))

ADAPTED = AdapterRuling(NODE_ID, AdapterVerdict.ADAPTED, reason='mul is named multiply here')
LEFT_AS_IS = AdapterRuling(NODE_ID, AdapterVerdict.LEFT_AS_IS, reason='real behavioural difference')
NOT_PORTABLE = AdapterRuling(
    NODE_ID, AdapterVerdict.NOT_PORTABLE, reason='reaches a private cache', internal='calc._CACHE',
)


def _record(node_id: str = NODE_ID, **fields) -> TestRecord:
    return TestRecord(node_id=node_id, path=TEST_PATH, **fields)


def _adapted_record(node_id: str = NODE_ID, **fields) -> TestRecord:
    defaults = {
        'unmodified': IMPORT_CANNOT_RUN,
        'on_base_original': ASSERTION_FAILED,
        'ruling': AdapterRuling(node_id, AdapterVerdict.ADAPTED, reason='mul is named multiply here'),
        'adapted': PASSED,
        'adapted_round': 1,
        'on_base_adapted': ASSERTION_FAILED,
    }
    return _record(node_id, **{**defaults, **fields})


class TestClassifyRun:
    @pytest.mark.parametrize(
        ('result', 'outcome', 'failure', 'cause'),
        [
            (NodeIdResult('pass'), TestOutcome.PASSED, None, None),
            (
                NodeIdResult('fail', 'assert 6 == 7\n +  where 6 = mul(2, 3)\npkg/tests/test_calc.py:4: AssertionError'),
                TestOutcome.FAILED, FailureKind.ASSERTION, None,
            ),
            (NodeIdResult('fail', 'AssertionError: boom'), TestOutcome.FAILED, FailureKind.ASSERTION, None),
            (
                NodeIdResult('fail', "Failed: DID NOT RAISE <class 'ValueError'>"),
                TestOutcome.FAILED, FailureKind.ASSERTION, None,
            ),
            (
                NodeIdResult('fail', "TypeError: mul() got an unexpected keyword argument 'c'"),
                TestOutcome.CANNOT_RUN, None, CannotRunCause.SIGNATURE,
            ),
            (
                NodeIdResult('fail', "TypeError: mul() missing 1 required positional argument: 'b'"),
                TestOutcome.CANNOT_RUN, None, CannotRunCause.SIGNATURE,
            ),
            (
                NodeIdResult('fail', 'TypeError: mul() takes 2 positional arguments but 3 were given'),
                TestOutcome.CANNOT_RUN, None, CannotRunCause.SIGNATURE,
            ),
            (
                NodeIdResult('fail', "TypeError: mul() got multiple values for argument 'a'"),
                TestOutcome.CANNOT_RUN, None, CannotRunCause.SIGNATURE,
            ),
            (
                NodeIdResult('fail', "TypeError: unsupported operand type(s) for *: 'int' and 'str'"),
                TestOutcome.FAILED, FailureKind.ERROR, None,
            ),
            (
                NodeIdResult('fail', "ModuleNotFoundError: No module named 'x'"),
                TestOutcome.CANNOT_RUN, None, CannotRunCause.IMPORT,
            ),
            (
                NodeIdResult('fail', "ImportError: cannot import name 'mul' from 'calc'"),
                TestOutcome.CANNOT_RUN, None, CannotRunCause.IMPORT,
            ),
            (
                NodeIdResult('fail', "AttributeError: module 'calc' has no attribute 'multiply'"),
                TestOutcome.FAILED, FailureKind.ERROR, None,
            ),
            (
                NodeIdResult('error', 'collection failure\nImportError while importing test module'),
                TestOutcome.CANNOT_RUN, None, CannotRunCause.COLLECTION_OR_SETUP,
            ),
            (NodeIdResult('error'), TestOutcome.CANNOT_RUN, None, CannotRunCause.UNREPORTED),
            (NodeIdResult('skipped'), TestOutcome.CANNOT_RUN, None, CannotRunCause.SKIPPED),
        ],
    )
    def test_each_junit_shape_parses_to_one_outcome(self, result, outcome, failure, cause):
        run = classify_run(result)

        assert (run.outcome, run.failure, run.cause) == (outcome, failure, cause)
        assert run.detail == result.detail

    def test_cannot_run_and_error_failures_are_offered_to_the_adapter(self):
        offered = [classify_run(NodeIdResult('error', 'collection failure')), ERROR_FAILED, IMPORT_CANNOT_RUN]
        not_offered = [PASSED, ASSERTION_FAILED]

        assert [run.offered_to_adapter for run in offered] == [True, True, True]
        assert [run.offered_to_adapter for run in not_offered] == [False, False]

    def test_ran_is_false_only_for_cannot_run(self):
        assert (PASSED.ran, ASSERTION_FAILED.ran, ERROR_FAILED.ran, IMPORT_CANNOT_RUN.ran) == (
            True, True, True, False,
        )


class TestTestRunInvariants:
    @pytest.mark.parametrize(
        ('fields', 'named'),
        [
            ({'outcome': TestOutcome.FAILED}, 'failure'),
            ({'outcome': TestOutcome.CANNOT_RUN}, 'cause'),
            ({'outcome': TestOutcome.PASSED, 'failure': FailureKind.ERROR}, 'failure'),
            ({'outcome': TestOutcome.PASSED, 'cause': CannotRunCause.SKIPPED}, 'cause'),
            ({'outcome': TestOutcome.FAILED, 'failure': FailureKind.ERROR, 'cause': CannotRunCause.SKIPPED}, 'cause'),
            ({'outcome': TestOutcome.CANNOT_RUN, 'cause': CannotRunCause.IMPORT, 'failure': FailureKind.ERROR}, 'failure'),
        ],
    )
    def test_an_incoherent_run_is_refused_naming_the_field(self, fields, named):
        with pytest.raises(ValueError, match=named):
            TestRun(**fields)


class TestDisposition:
    def test_passed_unmodified(self):
        assert _record(unmodified=PASSED).disposition is Disposition.PASSED_UNMODIFIED

    def test_an_assertion_failure_unmodified_is_behavioural(self):
        assert _record(unmodified=ASSERTION_FAILED).disposition is Disposition.BEHAVIOURAL_FAILURE

    def test_left_as_is_is_behavioural(self):
        record = _record(unmodified=ERROR_FAILED, ruling=LEFT_AS_IS)

        assert record.disposition is Disposition.BEHAVIOURAL_FAILURE

    def test_not_portable_names_its_internal(self):
        record = _record(unmodified=IMPORT_CANNOT_RUN, ruling=NOT_PORTABLE)

        assert record.disposition is Disposition.NOT_PORTABLE
        assert record.ruling is not None
        assert record.ruling.internal == 'calc._CACHE'

    def test_a_test_skipped_on_the_base_and_in_the_arm_is_a_harness_gap_needing_no_ruling(self):
        record = _record(unmodified=SKIPPED, on_base_original=SKIPPED)

        assert record.harness_gap
        assert record.disposition is Disposition.HARNESS_GAP

    def test_a_ruling_on_a_harness_gap_is_refused(self):
        with pytest.raises(ValueError, match='ruling'):
            _record(unmodified=SKIPPED, on_base_original=SKIPPED, ruling=LEFT_AS_IS)

    @pytest.mark.parametrize(
        ('arm', 'base'),
        [(SKIPPED, None), (SKIPPED, COLLECTION_ERROR), (SKIPPED, UNREPORTED), (UNREPORTED, UNREPORTED),
         (UNREPORTED, SKIPPED)],
    )
    def test_anything_but_a_skip_on_both_is_no_harness_gap_and_is_offered(self, arm, base):
        with pytest.raises(ValueError, match='ruling'):
            _record(unmodified=arm, on_base_original=base)

        record = _record(unmodified=arm, on_base_original=base, ruling=NOT_PORTABLE)

        assert not record.harness_gap
        assert record.disposition is Disposition.NOT_PORTABLE

    def test_an_unmeasured_adapter_is_its_own_disposition(self):
        record = _record(unmodified=IMPORT_CANNOT_RUN, adapter_unmeasured=True)

        assert record.disposition is Disposition.ADAPTER_UNMEASURED

    @pytest.mark.parametrize(
        'audit', [None, AuditMark(AuditVerdict.NOT_WEAKENED, 'same assertion')],
    )
    def test_an_adapted_test_that_passes_and_survives_sanity_and_audit(self, audit):
        assert _adapted_record(audit=audit).disposition is Disposition.PASSED_ADAPTED

    def test_an_adapted_test_that_fails_is_behavioural(self):
        assert _adapted_record(adapted=ASSERTION_FAILED).disposition is Disposition.BEHAVIOURAL_FAILURE

    def test_an_adapted_test_that_still_cannot_run(self):
        assert _adapted_record(adapted=IMPORT_CANNOT_RUN).disposition is Disposition.STILL_CANNOT_RUN

    @pytest.mark.parametrize('adapted', [PASSED, ASSERTION_FAILED])
    def test_an_adaptation_passing_on_base_where_the_original_did_not_is_hollowed(self, adapted):
        record = _adapted_record(
            adapted=adapted, on_base_adapted=PASSED, audit=AuditMark(AuditVerdict.WEAKENED, 'assert True'),
        )

        assert record.disposition is Disposition.HOLLOWED

    def test_an_adaptation_passing_on_base_where_the_original_did_too_is_not_hollowed(self):
        record = _adapted_record(on_base_original=PASSED, on_base_adapted=PASSED)

        assert record.disposition is Disposition.PASSED_ADAPTED

    def test_a_weakened_audit_rejects_the_adaptation(self):
        record = _adapted_record(audit=AuditMark(AuditVerdict.WEAKENED, 'expected value changed'))

        assert record.disposition is Disposition.AUDIT_WEAKENED

    def test_an_unmeasured_audit_is_not_read_as_weakened(self):
        record = _adapted_record(audit=AuditMark(AuditVerdict.UNMEASURED, 'usage cap'))

        assert record.disposition is Disposition.PASSED_ADAPTED

    def test_not_portable_without_a_named_internal_is_refused(self):
        with pytest.raises(ValueError, match='internal'):
            AdapterRuling(NODE_ID, AdapterVerdict.NOT_PORTABLE, reason='reaches an internal')

    def test_an_adapted_ruling_without_its_run_is_refused(self):
        with pytest.raises(ValueError, match='adapted'):
            _record(unmodified=IMPORT_CANNOT_RUN, ruling=ADAPTED)

    def test_a_ruling_on_a_test_never_offered_is_refused(self):
        with pytest.raises(ValueError, match='ruling'):
            _record(unmodified=ASSERTION_FAILED, ruling=LEFT_AS_IS)

    def test_a_ruling_for_another_test_is_refused(self):
        with pytest.raises(ValueError, match='node_id'):
            _record(unmodified=ERROR_FAILED, ruling=AdapterRuling('other::test', AdapterVerdict.LEFT_AS_IS, 'r'))


def _full_arm_record() -> ArmRecord:
    edit = FileEdit(TEST_PATH, old='from calc import mul', new='from calc import multiply as mul', why='renamed')
    original = 'from calc import mul\n\n\ndef test_mul():\n    assert mul(2, 3) == 6\n'
    adaptation = FileAdaptation(
        path=TEST_PATH, round=1, edits=(edit,), original=original,
        adapted=original.replace('from calc import mul', 'from calc import multiply as mul'),
    )
    tests = (
        _record(unmodified=PASSED, on_base_original=ASSERTION_FAILED),
        TestRecord(node_id='pkg/tests/test_calc.py::test_assert', path=TEST_PATH, unmodified=ASSERTION_FAILED),
        _adapted_record('pkg/tests/test_calc.py::test_weak', audit=AuditMark(AuditVerdict.WEAKENED, 'changed == 6')),
        TestRecord(
            node_id='pkg/tests/test_calc.py::test_np', path=TEST_PATH, unmodified=IMPORT_CANNOT_RUN,
            ruling=AdapterRuling('pkg/tests/test_calc.py::test_np', AdapterVerdict.NOT_PORTABLE, 'r', internal='x'),
        ),
        TestRecord(
            node_id='pkg/tests/test_calc.py::test_um', path=TEST_PATH, unmodified=ERROR_FAILED,
            adapter_unmeasured=True,
        ),
        _adapted_record(
            'pkg/tests/test_calc.py::test_stuck', adapted=IMPORT_CANNOT_RUN, adapted_round=3,
            audit=AuditMark(AuditVerdict.UNMEASURED, 'cap'),
        ),
    )
    return ArmRecord(
        project_id='demo', task_id='42', cell_id='cell-1', candidate='implementer-x',
        base_sha='a' * 40, reference_sha='b' * 40, tip_sha='c' * 40,
        tests=tests, adaptations=(adaptation,), unsupported_files=('pkg/tests/fixtures/data.json',),
        adapter_cost_usd=1.25, audit_cost_usd=0.5, production_sources={TEST_PATH: 'from calc import mul\n'},
    )


class TestArmRecord:
    def test_json_round_trip_keeps_every_kind_of_record(self):
        record = _full_arm_record()

        assert ArmRecord.from_dict(json.loads(json.dumps(record.to_dict()))) == record

    def test_an_unmeasured_record_round_trips(self):
        record = ArmRecord(
            project_id='demo', task_id='42', cell_id='cell-2', candidate='implementer-x',
            base_sha='a' * 40, reference_sha='b' * 40, tip_sha='c' * 40,
            unmeasured=ArmUnmeasured.PROVISIONING_FAILED,
        )

        assert ArmRecord.from_dict(json.loads(json.dumps(record.to_dict()))) == record
        assert record.unmeasured == 'provisioning_failed'

    def test_a_record_is_complete_unless_unmeasured_or_holding_an_adapter_unmeasured_test(self):
        record = replace(_full_arm_record(), tests=(_record(unmodified=PASSED),))
        unmeasured = replace(record, tests=(), adaptations=(), unmeasured=ArmUnmeasured.PROVISIONING_FAILED)
        adapter_unmeasured = replace(record, tests=(_record(unmodified=IMPORT_CANNOT_RUN, adapter_unmeasured=True),))

        assert (record.complete, unmeasured.complete, adapter_unmeasured.complete) == (True, False, False)

    def test_an_unmeasured_record_holds_no_test_outcomes(self):
        with pytest.raises(ValueError, match='unmeasured'):
            ArmRecord(
                project_id='demo', task_id='42', cell_id='cell-2', candidate='implementer-x',
                base_sha='a' * 40, reference_sha='b' * 40, tip_sha='c' * 40,
                tests=(_record(unmodified=PASSED),), unmeasured=ArmUnmeasured.PROVISIONING_FAILED,
            )

    def test_two_records_for_one_test_are_refused(self):
        with pytest.raises(ValueError, match=NODE_ID):
            ArmRecord(
                project_id='demo', task_id='42', cell_id='cell-2', candidate='implementer-x',
                base_sha='a' * 40, reference_sha='b' * 40, tip_sha='c' * 40,
                tests=(_record(unmodified=PASSED), _record(unmodified=ASSERTION_FAILED)),
            )

    def test_a_blank_identity_is_refused_naming_the_field(self):
        with pytest.raises(ValueError, match='cell_id'):
            ArmRecord(
                project_id='demo', task_id='42', cell_id=' ', candidate='implementer-x',
                base_sha='a' * 40, reference_sha='b' * 40, tip_sha='c' * 40,
            )

    def test_the_adaptation_diff_changes_only_the_edited_lines(self):
        diff = _full_arm_record().adaptations[0].diff

        changed = [line for line in diff.splitlines() if line[:1] in '+-' and line[:3] not in ('+++', '---')]
        assert changed == ['-from calc import mul', '+from calc import multiply as mul']


class TestLoadArmRecord:
    def test_a_saved_record_loads_and_a_cell_without_one_loads_none(self, tmp_path):
        result = tmp_path / 'cell-1.json'
        record = _full_arm_record()

        save_arm_record(record, result)

        assert load_arm_record(result) == record
        assert load_arm_record(tmp_path / 'cell-2.json') is None

    @pytest.mark.parametrize(
        'stored', ['{not json', '[]', json.dumps({'project_id': 'demo'})],
        ids=['malformed', 'not-an-object', 'older-schema'],
    )
    def test_an_unreadable_record_raises_one_typed_error_naming_its_path(self, tmp_path, stored):
        result = tmp_path / 'cell-1.json'
        landed_tests_path(result).write_text(stored, encoding='utf-8')

        with pytest.raises(ArmRecordLoadError) as raised:
            load_arm_record(result)

        assert raised.value.path == landed_tests_path(result)
        assert str(landed_tests_path(result)) in str(raised.value)


def test_landed_tests_path_sits_beside_the_result():
    result = Path('/runs/shadow/cell-1.json')

    assert landed_tests_path(result) == Path('/runs/shadow/cell-1.landed-tests.json')
