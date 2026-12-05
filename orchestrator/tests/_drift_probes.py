"""DivergenceProbe doubles for DriftDetector.check tests (task 11000)."""

from __future__ import annotations

from orchestrator.drift_conclusion import DriftLeg
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import MergeVerifySpec, VerifyRunnerPool


class ReplayProbe:
    """Re-runs a leg on the pool's own runner for that leg.

    Main sits at *tip* (None: main has not moved past the checked commit).
    Every re-run is recorded in ``calls``.
    """

    def __init__(self, pool: VerifyRunnerPool, spec: MergeVerifySpec, *, tip: str | None = None) -> None:
        self._pool = pool
        self._spec = spec
        self._tip = tip
        self.calls: list[tuple[DriftLeg, str]] = []

    async def rerun(self, leg: DriftLeg, sha: str) -> VerifyResult | None:
        self.calls.append((leg, sha))
        runner = self._pool.local_runner if leg is DriftLeg.LOCAL else self._pool.eligible_remote()
        assert runner is not None, f'no {leg} runner to re-run'
        return await runner.run_merge_verify(sha, self._spec)

    async def descendant_tip(self, sha: str) -> str | None:
        return self._tip


class UncalledProbe:
    """A probe for a check that must never re-run a leg."""

    async def rerun(self, leg: DriftLeg, sha: str) -> VerifyResult | None:
        raise AssertionError(f'unexpected re-run of the {leg} leg at {sha}')

    async def descendant_tip(self, sha: str) -> str | None:
        raise AssertionError(f'unexpected main-tip lookup for {sha}')
