"""How a docs-lane request lands: down the code pipeline when it is busy, inline here when it is idle.

``docs_route`` decides once, at the pick. A docs-lane request picked while the
pipeline is busy rides it: a chain link or batch member, verified by the full
gate on whatever host it leases (task 14035). One picked while the lane is idle
lands here, alone on the main tip, through its own CAS (task 10996).

On the idle route the request holds the host it leased for the whole landing:
the fastest free host by ``verify_host_policy``, else the local host once free;
under ``local_last_resort`` it first waits for a remote while the policy
withholds the local host (``inline_host.py``).
A narrow gate's checks run there, its plan riding the wire spec to a remote
(task 14033); a remote that gives no usable verdict is swapped for the local
host once. The request merges onto the main tip and runs the docs checks only
when the narrow gate decides that real merge is docs-only; any other decision
returns it to the normal lane. When main moves under it, the docs
gate is decided again on the rebased tree against the new main tip, as a
fresh docs-lane merge onto that tip would be. Only a miss in the request's own
change returns it. Each lost CAS or rebase spends a retry, reported through the
ports, and a landing resumes from the count it is given, so a restart does not
refund what a killed landing spent. An operator or admission halt holds the
landing before main advances. A landing that raises or is cancelled after its merge still discards
the merge worktree. Rationale: docs/narrow-merge-gate.md.
"""
from __future__ import annotations

import contextlib
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, TypeVar

from orchestrator.merge_lane.pipeline_items import Decided
from orchestrator.merge_lane.reverify_gate_decision import DecidedGate
from orchestrator.merge_lane.types import MergeLaneName, MergeOutcome, MergeRequest
from orchestrator.narrow_gate_class import GateMiss, MergeGateResolution, MissReason, is_docs_path
from orchestrator.verify import narrow_merge_gate_decision
from orchestrator.verify_runner import RunnerUnavailable

if TYPE_CHECKING:
    from orchestrator.git_ops import AdvanceOutcome
    from orchestrator.narrow_gate_plan import NarrowGateDecision
    from orchestrator.verify_runner import HostLease


class DocsRoute(StrEnum):
    """Where a picked docs-lane request goes: landed inline here, or down the code pipeline."""

    INLINE = 'inline'
    PIPELINE = 'pipeline'


def docs_route(
    *,
    picked_id: str,
    in_flight_ids: Collection[str],
    waiting_by_lane: Mapping[MergeLaneName, int],
    lane_halted: Callable[[MergeLaneName], bool],
) -> DocsRoute:
    """The busy/idle rule for a picked docs-lane request; rationale: docs/narrow-merge-gate.md."""
    if any(request_id != picked_id for request_id in in_flight_ids):
        return DocsRoute.PIPELINE
    code_waiting = any(
        count > 0 and lane != 'docs' and not lane_halted(lane) for lane, count in waiting_by_lane.items()
    )
    return DocsRoute.PIPELINE if code_waiting else DocsRoute.INLINE


@dataclass(frozen=True)
class DocsMerge:
    """A docs-lane request merged in *merge_wt* as *merge_sha*, on the main *base_sha*."""

    merge_wt: Path
    merge_sha: str
    base_sha: str


@dataclass(frozen=True)
class DocsSettled:
    """The request reached terminal *outcome*: landed on main, decided at the merge, red, or blocked."""

    outcome: MergeOutcome


@dataclass(frozen=True)
class DocsReturned:
    """The request's own change was not docs-only, by *miss*, so it goes back to the normal lane."""

    miss: GateMiss


@dataclass(frozen=True)
class DocsAbandoned:
    """The request was cancelled before main advanced."""


@dataclass(frozen=True)
class DocsHeld:
    """A halt arrived before main advanced; the request goes back to its lane unchanged."""


DocsLandingResult = DocsSettled | DocsReturned | DocsAbandoned | DocsHeld
_Ending = TypeVar('_Ending', bound=DocsLandingResult)


class DocsLandingPorts(Protocol):
    """What a docs landing needs from the merge worker."""

    async def lease_host(self) -> HostLease:
        """The fastest free host by ``verify_host_policy``, else the local host once free.

        ``inline_host.py::lease_inline_host``, which waits only while ``local_last_resort``
        withholds the local host and no halt is in force, then
        ``verify_runner.py::HostAllocator.acquire_local_when_free``.
        """
        ...

    async def fall_back_to_local(self, lease: HostLease, exc: RunnerUnavailable) -> HostLease:
        """Bench remote *lease*, which gave no usable verdict by *exc*, and return the local host once free.

        It releases *lease* before it waits for local, so the caller owns no host until it returns.
        """
        ...

    async def release_host(self, lease: HostLease) -> None:
        """Give *lease* back: ``verify_runner.py::HostAllocator.release``."""
        ...

    async def main_sha(self) -> str:
        """The tip of main: ``git_ops.py::GitOps.get_main_sha``."""
        ...

    async def merge_onto(self, req: MergeRequest, main_sha: str) -> DocsMerge | Decided:
        """*req* merged onto *main_sha*: ``worker.py::classify_and_merge``, never speculative."""
        ...

    async def verify(
        self, req: MergeRequest, merge: DocsMerge, lease: HostLease, gate: DecidedGate,
    ) -> MergeOutcome | None:
        """*gate*'s checks on *merge*, None when green: ``post_merge_verify.py::run_post_merge_verify``."""
        ...

    async def advance(self, req: MergeRequest, merge: DocsMerge, expected_main: str) -> AdvanceOutcome:
        """One CAS of main to *merge*, rebasing behind the gate: ``worker.py::_journal_landed_then_advance``."""
        ...

    async def settle(self, req: MergeRequest, merge: DocsMerge, advance: AdvanceOutcome) -> MergeOutcome:
        """The outcome of the advance that ended the loop: ``worker.py::_finalize_advanced_merge`` or the failure mapping."""
        ...

    async def discard(self, merge: DocsMerge) -> None:
        """Remove *merge*'s worktree: ``git_ops.py::GitOps.cleanup_merge_worktree``."""
        ...

    def abandoned(self, req: MergeRequest) -> bool:
        """Whether *req* was cancelled: its result future is settled."""
        ...

    def halted(self) -> bool:
        """An operator halt or an admission halt is in force, from ``worker.py::SpeculativeMergeWorker`` halt predicates."""
        ...

    def retry_spent(self, req: MergeRequest, total: int) -> None:
        """A lost CAS or a rebase spent a retry; *total* is the landing's new count, kept across a restart."""
        ...


class _LandingHost:
    """The host one landing holds: the lease it took, swapped for local once if that remote gives no verdict.

    ``lease`` is None while the swap waits for local: the port has already released the remote,
    so a landing cancelled in that wait has no lease to release.
    """

    def __init__(self, ports: DocsLandingPorts, lease: HostLease) -> None:
        self._ports = ports
        self.lease: HostLease | None = lease

    async def verify(self, req: MergeRequest, merge: DocsMerge, gate: DecidedGate) -> MergeOutcome | None:
        """*gate*'s checks on *merge* on the held host; a remote's ``RunnerUnavailable`` re-runs them on local."""
        held = self._held()
        try:
            return await self._ports.verify(req, merge, held, gate)
        except RunnerUnavailable as exc:
            if held.is_local:
                raise
            self.lease = None
            self.lease = await self._ports.fall_back_to_local(held, exc)
        return await self._ports.verify(req, merge, self.lease, gate)

    async def release(self) -> None:
        if self.lease is not None:
            await self._ports.release_host(self.lease)

    def _held(self) -> HostLease:
        if self.lease is None:
            raise RuntimeError('a docs landing verified while it held no host')
        return self.lease


async def land_docs_request(
    ports: DocsLandingPorts, req: MergeRequest, *, max_cas_retries: int, retries_already_spent: int = 0,
) -> DocsLandingResult:
    """Land *req* alone on the main tip, holding the host it leased until the landing ends.

    Its CAS loop starts from *retries_already_spent* of the *max_cas_retries* budget.
    """
    host = _LandingHost(ports, await ports.lease_host())
    try:
        if ports.halted():
            return DocsHeld()
        merge = await ports.merge_onto(req, await ports.main_sha())
        if isinstance(merge, Decided):
            return DocsSettled(merge.outcome)
        return await _land_merge(ports, req, host, merge, max_cas_retries, retries_already_spent)
    finally:
        await host.release()


async def _land_merge(
    ports: DocsLandingPorts, req: MergeRequest, host: _LandingHost, merge: DocsMerge,
    max_cas_retries: int, retries_already_spent: int,
) -> DocsLandingResult:
    """Verify and advance *merge*; a raise or cancel discards its worktree, which every rebased candidate shares."""
    try:
        gate = await narrow_merge_gate_decision(
            merge.merge_wt, req.config, base_sha=merge.base_sha, merge_sha=merge.merge_sha,
        )
        ending = await _docs_verify(ports, req, host, merge, gate, base_sha=merge.base_sha)
        if ending is not None:
            return await _discarded(ports, merge, ending)
        return await _advance_until_settled(ports, req, host, merge, max_cas_retries, retries_already_spent)
    except BaseException:
        with contextlib.suppress(Exception):
            await ports.discard(merge)
        raise


async def _docs_verify(
    ports: DocsLandingPorts, req: MergeRequest, host: _LandingHost, merge: DocsMerge,
    gate: NarrowGateDecision, *, base_sha: str,
) -> DocsSettled | DocsReturned | DocsHeld | None:
    """The docs checks *gate* decided, run on *merge*: None when green, else how the landing ends."""
    if gate.resolution is not MergeGateResolution.DOCS:
        return DocsReturned(_docs_miss(gate, req.config.narrow_merge_gate.docs_paths))
    if ports.halted():
        return DocsHeld()
    red = await host.verify(req, merge, DecidedGate(gate, base_sha, decided_by='docs_lane'))
    return None if red is None else DocsSettled(red)


async def _advance_until_settled(
    ports: DocsLandingPorts, req: MergeRequest, host: _LandingHost, merge: DocsMerge,
    max_cas_retries: int, retries_already_spent: int,
) -> DocsLandingResult:
    """CAS main to the verified candidate; a lost CAS retries it, a rebase re-decides its docs gate."""
    candidate, expected_main, retries = merge, merge.base_sha, retries_already_spent
    while True:
        stopped = _stopped(ports, req)
        if stopped is not None:
            return await _discarded(ports, candidate, stopped)
        advance = await ports.advance(req, candidate, expected_main)
        if advance.result not in ('cas_failed', 'rebased_pending_reverify'):
            return DocsSettled(await ports.settle(req, candidate, advance))
        if retries >= max_cas_retries:
            return await _discarded(ports, candidate, _retries_exhausted(advance, retries))
        retries += 1
        ports.retry_spent(req, retries)
        if advance.result == 'cas_failed':
            expected_main = await ports.main_sha()
            continue
        rebased = await _reverified_rebase(ports, req, host, candidate, advance)
        if not isinstance(rebased, DocsMerge):
            return rebased
        candidate = rebased
        expected_main = rebased.base_sha


async def _reverified_rebase(
    ports: DocsLandingPorts, req: MergeRequest, host: _LandingHost, verified: DocsMerge, advance: AdvanceOutcome,
) -> DocsMerge | DocsSettled | DocsReturned | DocsHeld:
    """The tree *advance* rebased onto a moved main, once its docs gate against the new tip passes."""
    if advance.advanced_sha is None or advance.rebased_onto is None:
        raise AssertionError(f'advance_main returned rebased_pending_reverify without SHA fields (task {req.task_id})')
    rebased = DocsMerge(verified.merge_wt, advance.advanced_sha, advance.rebased_onto)
    gate = await narrow_merge_gate_decision(
        rebased.merge_wt, req.config, base_sha=rebased.base_sha, merge_sha=rebased.merge_sha,
    )
    ending = await _docs_verify(ports, req, host, rebased, gate, base_sha=rebased.base_sha)
    if ending is not None:
        return await _discarded(ports, rebased, ending)
    return rebased


def _stopped(ports: DocsLandingPorts, req: MergeRequest) -> DocsAbandoned | DocsHeld | None:
    """Why the landing stops before advancing main, if it does: abandon before halt, as ``inflight_verify.py`` orders them."""
    if ports.abandoned(req):
        return DocsAbandoned()
    return DocsHeld() if ports.halted() else None


def _docs_miss(gate: NarrowGateDecision, docs_paths: Sequence[str]) -> GateMiss:
    """Why *gate* is not the docs gate: its own miss, or the first non-docs path of a comments-only change."""
    if gate.miss is not None:
        return gate.miss
    path = next((path for path in gate.changed_paths if not is_docs_path(path, docs_paths)), None)
    return GateMiss(MissReason.NOT_ALLOWLISTED, path)


def _retries_exhausted(advance: AdvanceOutcome, retries: int) -> DocsSettled:
    return DocsSettled(MergeOutcome(
        'blocked', reason=f'Docs-lane advance did not settle after {retries} retries (last: {advance.result})',
    ))


async def _discarded(ports: DocsLandingPorts, merge: DocsMerge, ending: _Ending) -> _Ending:
    await ports.discard(merge)
    return ending
