"""What the write-triage audit is set up against: its expectations, the deployed renderer and the sibling reader.

The one home of these definitions (PRD plans/write-triage-shadow-prd.md §4,
leaves ε and η). The audit command (``fused-memory/scripts/triage_audit.py``)
and the rollout controller's evaluation (``server/triage_evaluation.py``) build
their ``maintenance/triage_audit.py::AuditDeps`` from them, so there is no
second copy of the expectations or of the renderer's argv.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance.link_adjudicator import RATER_BRIEF_PATH, prompt_sha256
from fused_memory.maintenance.triage_audit import AuditExpectations, ControlSampler
from fused_memory.maintenance.triage_audit_render import RECORDED_RECALL_MODULE, RendererCommand
from fused_memory.maintenance.triage_readers import QUESTIONS_DIGEST
from fused_memory.maintenance.triage_sweep_evidence import AdjudicatorFingerprint
from fused_memory.server.grouped_read import DEFAULT_AMENDMENT_TEXT_CHARS, build_grouped_document
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST

__all__ = [
    'GroupedSiblings',
    'deployed_renderer',
    'expectations',
    'expected_adjudicator',
    'expected_policy_digest',
]


def expected_policy_digest() -> str:
    return CANDIDATE_POLICY_DIGEST


def expected_adjudicator(config: FusedMemoryConfig) -> AdjudicatorFingerprint:
    """The sweep adjudicator a matching examination was judged by: its model and prompt version."""
    brief = RATER_BRIEF_PATH.read_text(encoding='utf-8')
    return AdjudicatorFingerprint(
        model=config.link_heal.adjudicator_model,
        prompt_sha256=prompt_sha256(brief, config.link_heal.field_chars),
    )


def expectations(config: FusedMemoryConfig) -> AuditExpectations:
    audit = config.triage_audit
    return AuditExpectations(
        policy_digest=expected_policy_digest(),
        adjudicator=expected_adjudicator(config),
        renderer_version=audit.renderer_version,
        questions_digest=QUESTIONS_DIGEST,
        sampler=ControlSampler(seed=audit.control_seed),
    )


def deployed_renderer(config: FusedMemoryConfig) -> RendererCommand:
    """The δ2 renderer as deployed: this interpreter's workspace runs ``recorded_recall``."""
    return RendererCommand(
        argv=(sys.executable, '-m', RECORDED_RECALL_MODULE),
        timeout=config.triage_audit.renderer_timeout_seconds,
        renderer_version=config.triage_audit.renderer_version,
    )


@dataclass(frozen=True)
class GroupedSiblings:
    """An earlier record's existing children, read as the live grouped reads read them."""

    service: Any
    text_cap: int = DEFAULT_AMENDMENT_TEXT_CHARS

    async def grouped_block(self, project_id: str, earlier_id: str) -> Mapping[str, Any] | None:
        return await build_grouped_document(
            self.service, project_id, earlier_id, amendment_text_chars=self.text_cap,
        )
