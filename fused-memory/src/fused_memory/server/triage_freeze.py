"""The write-triage rollout's epoch-freeze policy: what an epoch is frozen under, over which projects, and what drifted (PRD write-triage-shadow §5, leaf η).

An epoch is armed under an :class:`~fused_memory.services.triage_controls.EpochFreeze`
that ``triage_rollout.py rearm`` writes and the controller checks at startup
(``server/triage_controller.py::TriageController``). Both compute it here, from
the same config file, so the freeze a rearm writes is the one the server
computes. A live epoch whose freeze differs from :func:`current_freeze` on any
field :func:`drifted_fields` names has DRIFTED.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance.triage_audit_setup import expected_adjudicator
from fused_memory.maintenance.triage_gates import GATE_POLICY
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST
from fused_memory.server.triage_observer import settings_digest
from fused_memory.services.triage_controls import EpochFreeze

__all__ = ['current_freeze', 'drifted_fields', 'epoch_scope']


def current_freeze(config: FusedMemoryConfig, memory_service: Any, *, project_scope: Iterable[str]) -> EpochFreeze:
    """What an epoch armed by this process now would be frozen under, over *project_scope*.

    The triage settings digest (read live, as the write path reads them), the
    embedder identity and dimensions, the candidate and gate policy digests,
    the renderer version and the sweep adjudicator's fingerprint.
    """
    digest, _judge_model = settings_digest(memory_service)
    adjudicator = expected_adjudicator(config)
    return EpochFreeze(
        settings_digest=digest,
        embedder_provider=config.embedder.provider,
        embedder_model=config.embedder.model,
        embedder_dimensions=config.embedder.dimensions,
        candidate_policy_digest=CANDIDATE_POLICY_DIGEST,
        gate_policy_digest=GATE_POLICY.digest(),
        renderer_version=config.triage_audit.renderer_version,
        adjudicator_fingerprint=f'{adjudicator.model}:{adjudicator.prompt_sha256 or "legacy"}',
        project_scope=frozenset(project_scope),
    )


def epoch_scope(config: FusedMemoryConfig) -> frozenset[str]:
    """The projects an epoch armed now is frozen over: ``link_heal.projects`` while ``write_triage.enabled``, else none.

    PRD §5 freezes the intersection of the enabled triage projects, the
    readers' authorized scopes and the nightly link_heal projects. On this
    base triage is enabled service-wide and the readers carry no per-project
    setting, so neither narrows the sweep's projects.
    """
    return frozenset(config.link_heal.projects) if config.write_triage.enabled else frozenset()


def drifted_fields(frozen: EpochFreeze, current: EpochFreeze) -> list[str]:
    """The freeze fields *current* differs on; the scope is frozen at arm and never compared."""
    mine, theirs = frozen.as_record(), current.as_record()
    return sorted(name for name in mine if name != 'project_scope' and mine[name] != theirs[name])
