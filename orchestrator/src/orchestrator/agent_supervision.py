"""What becomes of one attempt on this machine, and the proof that nothing of it is left running."""

from __future__ import annotations

from datetime import UTC, datetime

from orchestrator.agent_protocol import (
    ExitEvidence,
    ExitProof,
    NotLaunched,
    SealedManifest,
    pins_of,
)
from orchestrator.agent_worker_store import StoredAttempt

__all__ = ['seal_unlaunched']


def seal_unlaunched(attempt: StoredAttempt, reason: str, *, boot_id: str) -> None:
    """Seal *attempt* as one that never started a provider process, so it may safely be run elsewhere."""
    pins = pins_of(attempt.spec())
    attempt.seal(SealedManifest(
        request=attempt.request, input_digest=pins.input_digest, base_sha=pins.base_sha, head_sha=pins.tip_sha,
        outcome=NotLaunched(reason=reason), outputs=(), covered=(), omissions=(),
        exit_proof=ExitProof(
            evidence=ExitEvidence.NEVER_STARTED, observed_at=datetime.now(UTC), boot_id=boot_id),
    ))
