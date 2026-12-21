"""Tests for shared.route_rejection: the routing-rejection vocabulary and its one string decoder.

Contract: plans/review-all-s25-scripts-instruments-prd.md C4 (the leaf), D7 (event-only
structured values) and D8 (``parse_legacy`` is the only string decoder, pinned by a round trip).
"""

from __future__ import annotations

import dataclasses
import itertools
from typing import Any

import pytest

from shared.route_rejection import (
    MODEL_REJECTIONS,
    RejectionLayer,
    RejectionReason,
    RouteRejection,
)

_MODEL = 'claude-fable-5-1'


def _rejection(layer: RejectionLayer, reason: RejectionReason) -> RouteRejection:
    # A ladder miss forms no candidate, so it names no model (D7).
    model = None if reason is RejectionReason.NOT_IN_LADDER else _MODEL
    return RouteRejection(layer, reason, model)


_EVERY_REJECTION = [
    _rejection(layer, reason) for layer, reason in itertools.product(RejectionLayer, RejectionReason)
]


def test_render_is_the_legacy_mirror_spelling():
    rejection = RouteRejection(RejectionLayer.CONFIG, RejectionReason.CEILING_EXHAUSTED, _MODEL)

    assert rejection.render() == 'config:model-ceiling-exhausted'


@pytest.mark.parametrize('rejection', _EVERY_REJECTION, ids=lambda r: r.render())
class TestRoundTrip:
    def test_parse_legacy_inverts_render_without_the_model(self, rejection: RouteRejection):
        assert RouteRejection.parse_legacy(rejection.render()) == dataclasses.replace(
            rejection, model=None
        )

    def test_from_dict_inverts_to_dict(self, rejection: RouteRejection):
        assert RouteRejection.from_dict(rejection.to_dict()) == rejection

    def test_to_dict_holds_exactly_the_three_plain_fields(self, rejection: RouteRejection):
        encoded = rejection.to_dict()

        assert encoded == {
            'layer': rejection.layer.value,
            'reason': rejection.reason.value,
            'model': rejection.model,
        }
        assert type(encoded['layer']) is str
        assert type(encoded['reason']) is str


def test_to_dict_spells_the_values_plainly():
    rejection = RouteRejection(RejectionLayer.CONFIG, RejectionReason.CEILING_EXHAUSTED, _MODEL)

    assert rejection.to_dict() == {
        'layer': 'config',
        'reason': 'model-ceiling-exhausted',
        'model': _MODEL,
    }


_GOOD = {'layer': 'config', 'reason': 'model-not-in-allowlist', 'model': _MODEL}


@pytest.mark.parametrize(
    ('payload', 'named'),
    [
        pytest.param({**_GOOD, 'layer': 'bogus-layer'}, 'bogus-layer', id='unknown-layer'),
        pytest.param({**_GOOD, 'reason': 'model-bogus'}, 'model-bogus', id='unknown-reason'),
        pytest.param({'layer': 'config', 'model': _MODEL}, 'reason', id='missing-reason'),
        pytest.param({**_GOOD, 'model': 42}, '42', id='non-str-model'),
    ],
)
def test_from_dict_refuses_with_a_message_naming_the_offending_value(
    payload: dict[str, object], named: str
):
    with pytest.raises(ValueError, match=named):
        RouteRejection.from_dict(payload)


@pytest.mark.parametrize(
    'entry',
    [
        '',
        'config',
        'config:bogus',
        'bogus:model-not-in-allowlist',
        'config:model-not-in-allowlist:extra',
    ],
)
def test_parse_legacy_returns_none_for_an_unparseable_entry(entry: str):
    assert RouteRejection.parse_legacy(entry) is None


def test_model_rejections_are_the_four_candidate_refusals():
    assert isinstance(MODEL_REJECTIONS, frozenset)
    assert MODEL_REJECTIONS == {
        RejectionReason.NOT_IN_ALLOWLIST,
        RejectionReason.CEILING_EXHAUSTED,
        RejectionReason.CEILING_UNEVALUATED,
        RejectionReason.CAPACITY_EXHAUSTED,
    }
    assert RejectionReason.NOT_IN_LADDER not in MODEL_REJECTIONS


def test_a_ladder_miss_naming_a_model_is_refused():
    with pytest.raises(ValueError, match='opus'):
        RouteRejection(RejectionLayer.POLICY_RULE, RejectionReason.NOT_IN_LADDER, 'opus')


def test_a_layer_that_is_not_an_enum_member_is_refused():
    layer: Any = 'config'

    with pytest.raises(ValueError, match='layer'):
        RouteRejection(layer, RejectionReason.NOT_IN_ALLOWLIST, _MODEL)


def test_a_reason_that_is_not_an_enum_member_is_refused():
    reason: Any = 'model-not-in-allowlist'

    with pytest.raises(ValueError, match='reason'):
        RouteRejection(RejectionLayer.CONFIG, reason, _MODEL)


@pytest.mark.parametrize('model', ['', 7])
def test_a_model_that_is_neither_none_nor_a_non_empty_str_is_refused(model: Any):
    with pytest.raises(ValueError, match='model'):
        RouteRejection(RejectionLayer.CONFIG, RejectionReason.NOT_IN_ALLOWLIST, model)
