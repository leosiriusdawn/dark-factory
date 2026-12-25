"""The curator-retain marker and its refusal, judged through ``fused_memory.curator_retain``."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from fused_memory.curator_retain import CuratorRetainedError, is_curator_retained

_RETAINED_A = '4521aaaa-0000-4000-8000-00000000000a'
_RETAINED_B = '4521bbbb-0000-4000-8000-00000000000b'
_TAKEN_A = '4521cccc-0000-4000-8000-00000000000c'
_TAKEN_B = '4521dddd-0000-4000-8000-00000000000d'


class TestMarkerProtects:
    def test_the_live_stamp_shape(self):
        assert is_curator_retained({'curator_retain': True}) is True

    @pytest.mark.parametrize(
        'value',
        [
            pytest.param('true', id='str-true'),
            pytest.param('false', id='str-false'),
            pytest.param(1, id='int-one'),
            pytest.param(0, id='int-zero'),
            pytest.param('', id='empty-str'),
            pytest.param('yes', id='str-yes'),
        ],
    )
    def test_a_mistyped_stamp_still_protects(self, value):
        assert is_curator_retained({'curator_retain': value}) is True


class TestMarkerAbsent:
    @pytest.mark.parametrize(
        'metadata',
        [
            pytest.param({'curator_retain': False}, id='explicit-false'),
            pytest.param({'curator_retain': None}, id='explicit-none'),
            pytest.param({}, id='empty'),
        ],
    )
    def test_no_marker(self, metadata):
        assert is_curator_retained(metadata) is False

    @pytest.mark.parametrize(
        'metadata',
        [
            pytest.param(None, id='none'),
            pytest.param(['curator_retain'], id='list'),
            pytest.param('curator_retain', id='str'),
            pytest.param(MagicMock(), id='magicmock'),
        ],
    )
    def test_a_non_mapping_never_protects(self, metadata):
        assert is_curator_retained(metadata) is False

    @pytest.mark.parametrize(
        'metadata',
        [
            pytest.param({'topic': 'harness-layout-gate-decision-rule'}, id='topic'),
            pytest.param({'canonical': True}, id='canonical'),
            pytest.param({'x_curator_gate': '6073'}, id='x-curator-gate'),
            pytest.param(
                {'x_curator_sitting': 'curator-sitting-2026-09-11-reify'},
                id='x-curator-sitting',
            ),
        ],
    )
    def test_other_metadata_does_not_protect(self, metadata):
        assert is_curator_retained(metadata) is False


class TestCuratorRetainedError:
    def test_retained_is_a_copy(self):
        retained: dict[str, object] = {_RETAINED_A: True}
        err = CuratorRetainedError(retained=retained)
        retained[_RETAINED_B] = 'yes'
        assert err.retained == {_RETAINED_A: True}

    def test_message_names_every_id_and_the_key(self):
        err = CuratorRetainedError(retained={_RETAINED_A: True, _RETAINED_B: 'true'})
        message = str(err)
        assert _RETAINED_A in message
        assert _RETAINED_B in message
        assert 'curator_retain' in message

    def test_with_nothing_deleted_it_says_so(self):
        err = CuratorRetainedError(retained={_RETAINED_A: True})
        assert err.cascade_deleted == []
        assert 'nothing was deleted' in str(err)

    def test_a_late_cascade_refusal_names_what_was_already_deleted(self):
        taken = [_TAKEN_A, _TAKEN_B]
        err = CuratorRetainedError(retained={_RETAINED_A: True}, cascade_deleted=taken)
        taken.append(_RETAINED_B)
        message = str(err)
        assert err.cascade_deleted == [_TAKEN_A, _TAKEN_B]
        assert _TAKEN_A in message
        assert _TAKEN_B in message
        assert 'nothing was deleted' not in message
