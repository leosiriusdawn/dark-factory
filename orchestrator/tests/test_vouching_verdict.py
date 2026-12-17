"""``resting_verdict``: the verify a landing actually rested on (task 11001).

The drift check samples that verify's commit and host, so the choice between
an adoption's vouch, a chain head's tip verdict and the landing's own verify
is pinned here.
"""

from __future__ import annotations

from orchestrator.merge_lane.vouching_verdict import (
    ORDINARY_LANDING,
    LandingAttribution,
    VouchingVerdict,
    resting_verdict,
)

_OWN = VouchingVerdict(request_id='req-head', merge_sha='head-commit', host='local')
_TIP = VouchingVerdict(request_id='req-tip', merge_sha='tip-commit', host='laptop')
_ADOPTER = VouchingVerdict(request_id='req-adopter', merge_sha='adopter-commit', host='laptop')


def test_an_adopted_entry_rests_on_the_verify_that_adopted_it() -> None:
    attribution = LandingAttribution(vouched_by=_ADOPTER)

    assert resting_verdict(attribution, _TIP, _OWN) == _ADOPTER
    assert resting_verdict(attribution, None, _OWN) == _ADOPTER


def test_a_chain_head_on_its_own_verify_rests_on_its_tip_s_verdict() -> None:
    attribution = LandingAttribution(landed_via_chain=1)

    verdict = resting_verdict(attribution, _TIP, _OWN)

    assert verdict == _TIP
    assert (verdict.merge_sha, verdict.host) == ('tip-commit', 'laptop')


def test_an_ordinary_landing_rests_on_its_own_verify() -> None:
    assert resting_verdict(ORDINARY_LANDING, None, _OWN) == _OWN


def test_an_own_verify_with_no_known_host_is_returned_as_is() -> None:
    hostless = VouchingVerdict(request_id='req-head', merge_sha='head-commit', host=None)

    assert resting_verdict(ORDINARY_LANDING, None, hostless) is hostless
