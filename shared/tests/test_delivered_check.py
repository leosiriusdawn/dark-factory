"""Tests for shared.delivered_check — the typed models of a task's ``metadata.delivered_checks`` entries and its ``metadata.delivered_checks_stamp``.

  - TestCheckFieldsBase: the sidecar ``DeliveredCheck`` shares the descriptor
    field declarations through ``CheckFieldsBase``.
  - TestDeliveredCheckMeta / TestMechanicalCheckKinds: the
    ``metadata.delivered_checks`` entry model and the derived
    MECHANICAL_CHECK_KINDS vocabulary its consumers import.
  - TestDeliveredChecksSlice: parse_metadata over the ``delivered_checks`` slice.
  - TestDeliveredChecksStamp: the ``metadata.delivered_checks_stamp`` base record.
"""

from __future__ import annotations

from typing import get_args

import pytest
from pydantic import BaseModel, ValidationError

import shared.delivered_check as delivered_check_module
import shared.task_metadata as task_metadata_module
from shared.capability_manifest import DeliveredCheck
from shared.delivered_check import (
    MECHANICAL_CHECK_KINDS,
    CheckFieldsBase,
    DeliveredCheckMeta,
    DeliveredChecksStamp,
)
from shared.task_metadata import parse_metadata

pytestmark = [pytest.mark.whole_tree_guard]


class TestCheckFieldsBase:
    def test_the_sidecar_check_subclasses_the_shared_field_base(self):
        # One declaration of the shared descriptor fields: the sidecar model
        # and the metadata entry model both inherit it.
        assert issubclass(DeliveredCheck, CheckFieldsBase)
        assert issubclass(DeliveredCheckMeta, CheckFieldsBase)


class TestDeliveredCheckMeta:
    def test_grep_entry_with_name_constructs(self):
        check = DeliveredCheckMeta(name='cap-one', kind='grep', pattern='foo', expect='present')
        assert check.name == 'cap-one'
        assert check.kind == 'grep'
        assert check.pattern == 'foo'
        assert check.expect == 'present'

    def test_script_entry_with_name_constructs(self):
        check = DeliveredCheckMeta(
            name='cap-two', kind='script', script='scripts/x.sh', timeout_secs=30
        )
        assert check.name == 'cap-two'
        assert check.kind == 'script'
        assert check.script == 'scripts/x.sh'
        assert check.timeout_secs == 30

    def test_path_entry_with_name_constructs(self):
        check = DeliveredCheckMeta(
            name='cap-three',
            kind='path',
            expect='present',
            paths=['orchestrator/tests/test_x.py'],
        )
        assert check.name == 'cap-three'
        assert check.kind == 'path'
        assert check.expect == 'present'
        assert check.paths == ['orchestrator/tests/test_x.py']

    def test_path_entry_absent_constructs(self):
        check = DeliveredCheckMeta(
            name='cap-four', kind='path', expect='absent', paths=['legacy/dead.py']
        )
        assert check.expect == 'absent'

    def test_manual_kind_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(name='cap-one', kind='manual')  # type: ignore[arg-type]

    def test_path_missing_expect_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(name='cap-one', kind='path', paths=['a/one.py'])

    def test_path_missing_paths_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(name='cap-one', kind='path', expect='present')

    def test_path_empty_paths_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(name='cap-one', kind='path', expect='present', paths=[])

    def test_path_with_script_field_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(
                name='cap-one',
                kind='path',
                expect='present',
                paths=['a/one.py'],
                script='scripts/x.sh',
            )

    def test_path_error_names_deliveredcheckmeta_and_the_field(self):
        with pytest.raises(ValidationError) as exc_info:
            DeliveredCheckMeta(name='cap-one', kind='path', expect='present')
        message = str(exc_info.value)
        assert 'DeliveredCheckMeta' in message
        assert 'paths' in message

    def test_missing_name_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(kind='grep', pattern='foo', expect='present')  # type: ignore[call-arg]

    def test_grep_missing_pattern_rejected(self):
        # Parity with DeliveredCheck's grep/script cross-field rules.
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(name='cap-one', kind='grep', expect='present')

    def test_grep_with_script_field_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(
                name='cap-one',
                kind='grep',
                pattern='foo',
                expect='present',
                script='scripts/x.sh',
            )

    def test_script_missing_timeout_secs_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(name='cap-one', kind='script', script='scripts/x.sh')

    def test_script_with_pattern_field_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(
                name='cap-one',
                kind='script',
                script='scripts/x.sh',
                timeout_secs=30,
                pattern='foo',
            )

    def test_unknown_field_rejected(self):
        with pytest.raises(ValidationError):
            DeliveredCheckMeta(name='cap-one', kind='manual', typo='x')  # type: ignore[call-arg]

    def test_error_names_deliveredcheckmeta_not_deliveredcheck(self):
        # A DeliveredCheckMeta failure must name itself, not the sidecar
        # DeliveredCheck model — they share validation via
        # check_kind_conditional_fields, which threads a model_name.
        with pytest.raises(ValidationError) as exc_info:
            DeliveredCheckMeta(name='cap-one', kind='grep', expect='present')
        message = str(exc_info.value)
        assert 'DeliveredCheckMeta: pattern is required' in message


class TestMechanicalCheckKinds:
    """MECHANICAL_CHECK_KINDS — the one place "mechanical" is defined.

    Mechanical is not an independent concept that happens to coincide with
    DeliveredCheckMeta's vocabulary — it IS that vocabulary, definitionally:
    mechanical means "copied into metadata.delivered_checks", and
    DeliveredCheckMeta is precisely the model of a metadata entry. The
    derivation assertion below is the point of this class: it is what makes
    adding a future kind impossible to half-apply.
    """

    def test_value_is_the_three_mechanical_kinds(self):
        assert MECHANICAL_CHECK_KINDS == ('grep', 'script', 'path')

    def test_is_derived_from_the_delivered_check_meta_literal(self):
        assert (
            get_args(DeliveredCheckMeta.model_fields['kind'].annotation)
            == MECHANICAL_CHECK_KINDS
        )

    def test_does_not_contain_manual(self):
        # Derived from DeliveredCheckMeta, NOT DeliveredCheck: the latter
        # also carries 'manual', the one kind that must never be copied
        # into metadata.
        assert 'manual' not in MECHANICAL_CHECK_KINDS
        assert 'manual' in get_args(DeliveredCheck.model_fields['kind'].annotation)

    def test_is_exported_in_module_all(self):
        assert 'MECHANICAL_CHECK_KINDS' in delivered_check_module.__all__


class TestDeliveredChecksSlice:
    def test_registered_under_delivered_checks_key(self):
        assert task_metadata_module._SUBMODEL_REGISTRY['delivered_checks'] is DeliveredCheckMeta

    def test_registered_with_list_cardinality(self):
        # delivered_checks is the ONE genuinely list-valued metadata slice
        # (orchestrator/delivered_checks.py reads it and
        # verify_delivered_checks_on_main iterates it). The declaration is
        # what keeps parse_metadata's enforced shape gate from rejecting a
        # well-formed list — 'dict' is the fail-closed default (task 4142).
        assert task_metadata_module._SUBMODEL_CARDINALITY['delivered_checks'] == 'list'

    def test_parse_metadata_write_enforce_accepts_typed_list_and_round_trips(self):
        grep_entry = {'name': 'cap-one', 'kind': 'grep', 'pattern': 'foo', 'expect': 'present'}
        script_entry = {
            'name': 'cap-two',
            'kind': 'script',
            'script': 'scripts/x.sh',
            'timeout_secs': 30,
        }
        model, warnings = parse_metadata(
            {'delivered_checks': [grep_entry, script_entry]},
            direction='write',
            enforce=True,
        )
        assert warnings == []
        slice_value = model.delivered_checks  # type: ignore[attr-defined]
        assert isinstance(slice_value, list)
        assert all(isinstance(item, DeliveredCheckMeta) for item in slice_value)
        assert [item.name for item in slice_value] == ['cap-one', 'cap-two']
        dumped = model.model_dump()['delivered_checks']
        assert all(not isinstance(item, BaseModel) for item in dumped)
        # Full dump includes every field (defaults included), not just the
        # sparse input — pins the round-tripped shape.
        assert dumped == [
            {
                'name': 'cap-one',
                'kind': 'grep',
                'pattern': 'foo',
                'expect': 'present',
                'paths': [],
                'script': None,
                'args': [],
                'timeout_secs': None,
            },
            {
                'name': 'cap-two',
                'kind': 'script',
                'pattern': None,
                'expect': None,
                'paths': [],
                'script': 'scripts/x.sh',
                'args': [],
                'timeout_secs': 30,
            },
        ]

    def test_no_unknown_key_warning_for_delivered_checks(self):
        grep_entry = {'name': 'cap-one', 'kind': 'grep', 'pattern': 'foo', 'expect': 'present'}
        _model, warnings = parse_metadata(
            {'delivered_checks': [grep_entry]}, direction='write', enforce=True
        )
        assert not any(w.code == 'unknown_key' for w in warnings)

    def test_manual_kind_in_metadata_read_warns(self):
        model, warnings = parse_metadata(
            {'delivered_checks': [{'name': 'cap-one', 'kind': 'manual'}]},
            direction='read',
        )
        assert len(warnings) == 1
        assert warnings[0].field == 'delivered_checks'
        assert warnings[0].code == 'invalid_submodel'
        assert model.model_dump()['delivered_checks'] == [{'name': 'cap-one', 'kind': 'manual'}]

    def test_manual_kind_in_metadata_write_enforce_raises(self):
        with pytest.raises(ValidationError):
            parse_metadata(
                {'delivered_checks': [{'name': 'cap-one', 'kind': 'manual'}]},
                direction='write',
                enforce=True,
            )

    def test_dict_shaped_slice_warns_wrong_cardinality(self):
        # The mirror direction (task 4142): a bare mapping for the
        # list-declared slice used to validate silently into a SINGLE
        # DeliveredCheckMeta. verify_delivered_checks_on_main ITERATES this
        # value, so a dict would iterate its string keys and yield garbage
        # checks against a mark-done gate.
        grep_entry = {'name': 'cap-one', 'kind': 'grep', 'pattern': 'foo', 'expect': 'present'}
        model, warnings = parse_metadata(
            {'delivered_checks': dict(grep_entry)}, direction='write', enforce=False
        )
        assert len(warnings) == 1
        assert warnings[0].field == 'delivered_checks'
        assert warnings[0].code == 'wrong_cardinality'
        assert model.model_dump()['delivered_checks'] == grep_entry

    def test_dict_shaped_slice_write_enforce_raises(self):
        # A perfectly VALID single entry — the shape is the only defect, so
        # this cannot pass for an element-validation reason.
        with pytest.raises(TypeError):
            parse_metadata(
                {
                    'delivered_checks': {
                        'name': 'cap-one',
                        'kind': 'grep',
                        'pattern': 'foo',
                        'expect': 'present',
                    }
                },
                direction='write',
                enforce=True,
            )


def _stamp_fields(**overrides):
    fields = {
        'sidecar': 'plans/x-prd.capability-manifest.yaml',
        'label': 'α',
        'sidecar_digest': 'a0e873436482ecd5e812a3850521b2300cead0439a35e2f179e78747696bd25e',
        'copied_digest': 'a0e873436482ecd5e812a3850521b2300cead0439a35e2f179e78747696bd25e',
        'main_at_stamp': 'a' * 40,
    }
    fields.update(overrides)
    return fields


class TestDeliveredChecksStamp:
    def test_constructs_with_its_five_fields(self):
        stamp = DeliveredChecksStamp(**_stamp_fields())
        assert stamp.model_dump() == _stamp_fields()

    def test_is_frozen(self):
        stamp = DeliveredChecksStamp(**_stamp_fields())
        with pytest.raises(ValidationError):
            stamp.label = 'β'

    @pytest.mark.parametrize('missing', ['copied_digest', 'main_at_stamp'])
    def test_a_missing_field_is_rejected(self, missing):
        fields = _stamp_fields()
        del fields[missing]
        with pytest.raises(ValidationError):
            DeliveredChecksStamp(**fields)

    def test_a_list_valued_stamp_is_the_wrong_cardinality(self):
        """Registered as ONE object: a list of stamps warns on read and is refused on write."""
        _model, warnings = parse_metadata({'delivered_checks_stamp': [_stamp_fields()]}, direction='read')
        assert [(w.field, w.code) for w in warnings] == [('delivered_checks_stamp', 'wrong_cardinality')]
        with pytest.raises(TypeError, match='cardinality'):
            parse_metadata({'delivered_checks_stamp': [_stamp_fields()]}, direction='write', enforce=True)

    def test_parse_metadata_accepts_a_well_formed_stamp_without_warnings(self):
        model, warnings = parse_metadata(
            {'delivered_checks_stamp': _stamp_fields()}, direction='write', enforce=True
        )
        assert warnings == []
        assert model.model_extra is not None
        assert isinstance(model.model_extra['delivered_checks_stamp'], DeliveredChecksStamp)
        assert model.model_dump()['delivered_checks_stamp'] == _stamp_fields()

    @pytest.mark.parametrize('missing', ['copied_digest', 'main_at_stamp'])
    def test_parse_metadata_read_warns_on_an_incomplete_stamp(self, missing):
        fields = _stamp_fields()
        del fields[missing]
        model, warnings = parse_metadata({'delivered_checks_stamp': fields}, direction='read')
        assert [(w.field, w.code) for w in warnings] == [('delivered_checks_stamp', 'invalid_submodel')]
        assert model.model_dump()['delivered_checks_stamp'] == fields

    @pytest.mark.parametrize('missing', ['copied_digest', 'main_at_stamp'])
    def test_parse_metadata_write_enforce_rejects_an_incomplete_stamp(self, missing):
        fields = _stamp_fields()
        del fields[missing]
        with pytest.raises(ValidationError):
            parse_metadata({'delivered_checks_stamp': fields}, direction='write', enforce=True)
