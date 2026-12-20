"""The reviewer-config identity a cached review verdict is minted under."""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from orchestrator.agents.blocker_severity_checker import BLOCKER_SEVERITY_CHECKER
from orchestrator.agents.roles import reviewers_for
from orchestrator.routing import _config_key

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

logger = logging.getLogger(__name__)


def reviewer_config_fingerprint(
    config: OrchestratorConfig, task_metadata: Mapping[str, Any] | None, *, task_id: str,
) -> str | None:
    """Short sha256 digest of the reviewer roster and each reviewer's configured model,
    effort and turn cap.

    Hashes the roster (``reviewers_for`` the configured generation) and, per reviewer
    role, its configured model, effort and turn cap (read at the ``_config_key``
    collapsed key ``resolve_route``'s config layer reads), its role-default model,
    its prompt harness version, and the task's ``metadata.model_overrides`` pin
    (keyed by the full role name, as the resolver's override layer is). While the
    blocker severity check is on, its identity (role default model and per-task
    pin) is part of the digest too.

    Excludes per-dispatch inputs: dispatch count, routing tier, plan shape,
    spend / ceilings, and ``routing.rules`` outputs (rules match on those inputs,
    and none targets a reviewer role). Folding them in would churn the digest
    every dispatch and defeat the cross-dispatch verdict cache. Each reviewer's
    harness backend (``config.backends``) is not hashed either.

    ``None`` means "cannot confirm identity", which forces a review; the warning
    names *task_id*, which is not hashed.
    """
    try:
        overrides = (task_metadata or {}).get('model_overrides') or {}
        if not isinstance(overrides, dict):
            overrides = {}
        roster = []
        for role in reviewers_for(config.review.reviewer_briefing):
            key = _config_key(role.name)
            override = overrides.get(role.name)
            roster.append([
                role.name,
                _configured(config.models, key),
                str(role.default_model),
                None if override is None else str(override),
                str(role.prompt_harness_version),
                _configured(config.effort, key),
                _configured(config.max_turns, key),
            ])
        if config.review_blocker_severity_check is True:
            roster.append(_severity_checker_entry(overrides))
        payload = json.dumps(sorted(roster), sort_keys=True)
        return hashlib.sha256(payload.encode()).hexdigest()[:16]
    except Exception as exc:
        logger.warning(
            'Task %s: reviewer-config fingerprint failed (%s) — verdict cache will '
            'force a full review',
            task_id, exc,
        )
        return None


def _severity_checker_entry(overrides: Mapping[str, Any]) -> list[str | None]:
    # The None slots keep the reviewer entries' shape: the checker has no
    # ModelsConfig, effort or max_turns seat and no prompt harness version.
    override = overrides.get(BLOCKER_SEVERITY_CHECKER.name)
    return [
        BLOCKER_SEVERITY_CHECKER.name,
        None,
        str(BLOCKER_SEVERITY_CHECKER.default_model),
        None if override is None else str(override),
        None,
        None,
        None,
    ]


def _configured(role_config: object, key: str) -> str | None:
    value = getattr(role_config, key, None)
    return None if value is None else str(value)
