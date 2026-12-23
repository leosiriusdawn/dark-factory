"""The reviewer-config identity the tree-hash verdict cache is keyed under.

``reviewer_config_fingerprint`` must move whenever the reviewers that would run
change (roster, model, effort, turn cap, a per-task model pin) and must stay put
across per-dispatch inputs, or the cross-dispatch cache could never hit.
"""

from __future__ import annotations

import logging

import pytest

from orchestrator.agents.review_briefing import ReviewBriefing
from orchestrator.agents.roles import reviewers_for
from orchestrator.config import OrchestratorConfig
from orchestrator.reviewer_fingerprint import reviewer_config_fingerprint


def _digest(config: OrchestratorConfig, metadata: dict | None = None) -> str:
    digest = reviewer_config_fingerprint(config, metadata, task_id='7')
    assert digest is not None
    return digest


def test_the_digest_is_stable_for_a_fixed_config() -> None:
    config = OrchestratorConfig()

    assert _digest(config) == _digest(config)


def test_reviewer_effort_moves_the_digest() -> None:
    config = OrchestratorConfig()
    before = _digest(config)

    config.effort.reviewer = 'low' if config.effort.reviewer != 'low' else 'high'

    assert _digest(config) != before


def test_reviewer_turn_cap_moves_the_digest() -> None:
    config = OrchestratorConfig()
    before = _digest(config)

    config.max_turns.reviewer = config.max_turns.reviewer + 1

    assert _digest(config) != before


def test_reviewer_model_moves_the_digest() -> None:
    config = OrchestratorConfig()
    before = _digest(config)

    config.models.reviewer = 'opus' if config.models.reviewer != 'opus' else 'sonnet'

    assert _digest(config) != before


def test_a_per_task_model_pin_moves_the_digest() -> None:
    config = OrchestratorConfig()
    role = reviewers_for(config.review.reviewer_briefing)[0]

    pinned = _digest(config, {'model_overrides': {role.name: 'sonnet'}})

    assert pinned != _digest(config, {})


def test_the_reviewer_generation_moves_the_digest() -> None:
    config = OrchestratorConfig()
    config.review.reviewer_briefing = ReviewBriefing.DIFF_ONLY
    diff_only = _digest(config)

    config.review.reviewer_briefing = ReviewBriefing.CONTEXT_COMPLETE

    assert _digest(config) != diff_only


def test_per_dispatch_metadata_leaves_the_digest_alone() -> None:
    config = OrchestratorConfig()
    per_dispatch = {'dispatch_count': 7, 'routing': {'routing_tier': 2, 'simple_saturated': True}}

    assert _digest(config, per_dispatch) == _digest(config, {}) == _digest(config, None)


def test_an_unreadable_config_cannot_confirm_identity_and_names_the_task(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger='orchestrator.reviewer_fingerprint')
    config = OrchestratorConfig()
    config.review = config.review.model_copy(update={'reviewer_briefing': 'no-such-generation'})

    assert reviewer_config_fingerprint(config, {}, task_id='4242') is None
    assert 'Task 4242' in caplog.text


def _severity_check_config(on: bool) -> OrchestratorConfig:
    return OrchestratorConfig().model_copy(update={'review_blocker_severity_check': on})


def test_the_severity_check_switch_moves_the_digest() -> None:
    assert _digest(_severity_check_config(False)) != _digest(_severity_check_config(True))


def test_a_severity_checker_pin_moves_the_digest_only_while_the_check_is_on() -> None:
    pin = {'model_overrides': {'blocker_severity_checker': 'opus'}}
    on, off = _severity_check_config(True), _severity_check_config(False)

    assert _digest(on, pin) != _digest(on, {})
    assert _digest(off, pin) == _digest(off, {})
