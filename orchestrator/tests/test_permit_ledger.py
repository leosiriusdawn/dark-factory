"""Unit tests for orchestrator.merge_lane.speculation_controller.PermitLedger
(MQ-refactor zeta / task 2159), over both tokens it issues; the tokens and the
item slots that hold them are test_merge_lane_pipeline_items.py's subject.

Steps covered:
  step-1 RED   — PermitLedger acquire path: SpecPermit identity + slot/live
                 bookkeeping
  step-2 GREEN — implement PermitLedger.acquire
  step-3 RED   — PermitLedger.release: idempotent double-release + live-assert
  step-4 GREEN — implement PermitLedger.release

This module imports orchestrator.merge_lane.speculation_controller LOCALLY inside
each test — PermitLedger does not exist until step-2 — so a not-yet-implemented
symbol never breaks collection of the rest of the file during the RED steps
(mirrors test_merge_speculation_controller.py's convention). Neither
PermitLedger nor SpecPermit has any git/GitOps dependency, so this suite has
no git_ops/git_repo fixtures at all.
"""

from __future__ import annotations

import asyncio

import pytest

# ---------------------------------------------------------------------------
# step-1 RED / step-2 GREEN: PermitLedger acquire path
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestPermitLedgerAcquire:
    """PermitLedger.acquire() -> SpecPermit (task 2159 step-1).

    RED until step-2 GREEN adds SpecPermit (pipeline_items.py) and PermitLedger
    (merge_speculation_controller.py).
    """

    @pytest.mark.parametrize('depth', [1, 2, 3])
    async def test_acquire_returns_a_fresh_unreleased_permit_registered_live(
        self, depth: int,
    ) -> None:
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(depth), depth)

        p = await ledger.acquire()

        assert p.released is False
        assert p in ledger.live

    @pytest.mark.parametrize('depth', [1, 2, 3])
    async def test_n_acquires_track_live_count_and_slot_available(
        self, depth: int,
    ) -> None:
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(depth), depth)

        for n in range(1, depth + 1):
            permit = await ledger.acquire()

            assert permit.released is False
            assert permit in ledger.live
            assert len(ledger.live) == n
            assert ledger.slot_available == depth - n
            # Construction identity (PRD invariant P-1): holds after every
            # acquire, by construction — no intervening await between the
            # semaphore decrement and the `live` registration.
            assert ledger.slot_available + len(ledger.live) == ledger.depth


# ---------------------------------------------------------------------------
# step-3 RED / step-4 GREEN: PermitLedger.release
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestPermitLedgerRelease:
    """PermitLedger.release() — idempotent + live-checked (task 2159 step-3).

    RED until step-4 GREEN adds PermitLedger.release.
    """

    @pytest.mark.parametrize('depth', [1, 2])
    async def test_release_restores_slot_and_marks_permit_released(
        self, depth: int,
    ) -> None:
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(depth), depth)
        p = await ledger.acquire()

        ledger.release(p)

        assert p.released is True
        assert p not in ledger.live
        assert ledger.slot_available == depth
        assert ledger.slot_available + len(ledger.live) == ledger.depth

    @pytest.mark.parametrize('depth', [1, 2])
    async def test_double_release_is_a_silent_noop(self, depth: int) -> None:
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(depth), depth)
        p = await ledger.acquire()
        ledger.release(p)

        ledger.release(p)  # second release — must not raise or over-release

        assert p.released is True
        assert p not in ledger.live
        assert ledger.slot_available == depth  # never exceeds depth
        assert ledger.slot_available + len(ledger.live) == ledger.depth

    async def test_release_of_a_never_acquired_permit_raises(self) -> None:
        from orchestrator.merge_lane.pipeline_items import SpecPermit
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(1), 1)
        stranger = SpecPermit()

        with pytest.raises(AssertionError):
            ledger.release(stranger)

    async def test_mixed_acquire_release_sequence_conserves_the_identity(
        self,
    ) -> None:
        """A realistic mixed sequence — acquire/acquire/release/acquire/
        double-release/release/release — keeps ``slot_available +
        len(live) == depth`` at every single step (the ledger-level B7, in
        isolation from any real verifier release).
        """
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        depth = 3
        ledger = PermitLedger(asyncio.Semaphore(depth), depth)

        def _assert_identity() -> None:
            assert ledger.slot_available + len(ledger.live) == ledger.depth

        _assert_identity()
        p1 = await ledger.acquire()
        _assert_identity()
        p2 = await ledger.acquire()
        _assert_identity()
        ledger.release(p1)
        _assert_identity()
        p3 = await ledger.acquire()
        _assert_identity()
        ledger.release(p1)  # double-release of an already-released token
        _assert_identity()
        ledger.release(p2)
        _assert_identity()
        ledger.release(p3)
        _assert_identity()
        assert ledger.slot_available == depth
        assert ledger.live == frozenset()


@pytest.mark.asyncio
class TestPermitLedgerTryAcquire:
    """``try_acquire`` takes a free slot without ever waiting (task 8524): a
    recovery re-merge on the verifier must not block on the merger's slot."""

    async def test_a_free_slot_yields_a_live_token(self) -> None:
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(2), 2)

        permit = ledger.try_acquire()

        assert permit is not None
        assert permit.released is False
        assert permit in ledger.live
        assert ledger.slot_available == 1
        assert ledger.slot_available + len(ledger.live) == ledger.depth

    async def test_no_free_slot_yields_none(self) -> None:
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(1), 1)
        held = await ledger.acquire()

        assert ledger.try_acquire() is None
        assert ledger.live == frozenset({held})
        assert ledger.slot_available + len(ledger.live) == ledger.depth

    async def test_a_parked_waiter_keeps_the_freed_slot(self) -> None:
        """A slot freed while the merger waits in ``acquire`` is the merger's."""
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(1), 1)
        held = await ledger.acquire()
        waiter = asyncio.create_task(ledger.acquire())
        await asyncio.sleep(0)

        assert ledger.try_acquire() is None
        assert ledger.slot_available + len(ledger.live) == ledger.depth

        ledger.release(held)
        assert ledger.try_acquire() is None

        merger_permit = await waiter
        assert ledger.live == frozenset({merger_permit})
        assert ledger.slot_available + len(ledger.live) == ledger.depth
        ledger.release(merger_permit)


# ---------------------------------------------------------------------------
# step-1 RED / step-2 GREEN (task 2161, merge-queue-reliability PRD scope-3
# theta -- distinct from the older MQ-refactor theta/task 1993
# SpeculationController): PermitLedger's token_factory param
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestPermitLedgerTokenFactory:
    """PermitLedger generalized over its token type via a ``token_factory``
    constructor param (task 2161 step-1), so a second ledger instance can own
    ``_merge_ahead_cap`` and issue :class:`CapPermit` tokens through the
    identical acquire/release/conservation machinery
    ``_speculation_ledger`` uses for :class:`SpecPermit`.

    RED until step-2 GREEN adds the ``token_factory`` parameter to
    ``PermitLedger.__init__``.
    """

    @pytest.mark.parametrize('depth', [1, 2, 3])
    async def test_acquire_returns_a_fresh_unreleased_cap_permit_registered_live(
        self, depth: int,
    ) -> None:
        from orchestrator.merge_lane.pipeline_items import CapPermit
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(depth), depth, token_factory=CapPermit)

        p = await ledger.acquire()

        assert isinstance(p, CapPermit)
        assert p.released is False
        assert p in ledger.live

    @pytest.mark.parametrize('depth', [1, 2, 3])
    async def test_n_acquire_release_cycles_conserve_the_identity(
        self, depth: int,
    ) -> None:
        """Mirrors TestPermitLedgerAcquire/TestPermitLedgerRelease's identity
        assertions, but for a CapPermit-backed ledger -- proves the
        generalization didn't special-case SpecPermit anywhere in the
        acquire/release/conservation path."""
        from orchestrator.merge_lane.pipeline_items import CapPermit
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(depth), depth, token_factory=CapPermit)

        def _assert_identity() -> None:
            assert ledger.slot_available + len(ledger.live) == ledger.depth

        _assert_identity()
        permits = []
        for n in range(1, depth + 1):
            permit = await ledger.acquire()
            assert isinstance(permit, CapPermit)
            assert permit.released is False
            assert permit in ledger.live
            assert len(ledger.live) == n
            assert ledger.slot_available == depth - n
            _assert_identity()
            permits.append(permit)

        for permit in permits:
            ledger.release(permit)
            _assert_identity()

        assert ledger.slot_available == depth
        assert ledger.live == frozenset()

    async def test_release_is_idempotent_for_cap_permits_too(self) -> None:
        from orchestrator.merge_lane.pipeline_items import CapPermit
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(1), 1, token_factory=CapPermit)
        p = await ledger.acquire()

        ledger.release(p)
        ledger.release(p)  # second release -- must not raise or over-release

        assert p.released is True
        assert p not in ledger.live
        assert ledger.slot_available == 1
        assert ledger.slot_available + len(ledger.live) == ledger.depth

    async def test_release_of_a_never_acquired_cap_permit_raises(self) -> None:
        from orchestrator.merge_lane.pipeline_items import CapPermit
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(1), 1, token_factory=CapPermit)
        stranger = CapPermit()

        with pytest.raises(AssertionError):
            ledger.release(stranger)

    async def test_default_token_factory_still_issues_spec_permits(self) -> None:
        """The existing ``PermitLedger(slot, depth)`` call (no token_factory)
        must keep issuing SpecPermit unchanged -- the default factory is
        additive, not a behaviour change for the existing
        ``_speculation_ledger`` construction."""
        from orchestrator.merge_lane.pipeline_items import SpecPermit
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        ledger = PermitLedger(asyncio.Semaphore(1), 1)

        p = await ledger.acquire()

        assert isinstance(p, SpecPermit)


# ---------------------------------------------------------------------------
# step-3 RED / step-4 GREEN (task 2161): PermitLedger.release_for_shutdown
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestPermitLedgerReleaseForShutdown:
    """PermitLedger.release_for_shutdown(count) -- shutdown-only valve that
    deliberately over-releases the wrapped semaphore to unblock any
    coroutine parked at ``acquire()`` (task 2161 step-3).

    RED until step-4 GREEN adds release_for_shutdown to PermitLedger.
    """

    async def test_raises_slot_available_by_count(self) -> None:
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        depth = 2
        ledger = PermitLedger(asyncio.Semaphore(depth), depth)
        await ledger.acquire()  # slot_available now 1
        before = ledger.slot_available

        ledger.release_for_shutdown(depth + 1)

        assert ledger.slot_available == before + (depth + 1)

    async def test_does_not_mutate_live(self) -> None:
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        depth = 2
        ledger = PermitLedger(asyncio.Semaphore(depth), depth)
        p1 = await ledger.acquire()
        live_before = ledger.live

        ledger.release_for_shutdown(depth + 1)

        assert ledger.live == live_before
        assert p1 in ledger.live
        assert p1.released is False  # release_for_shutdown never touches the token itself

    async def test_never_raises_when_over_releasing_past_depth(self) -> None:
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        depth = 1
        ledger = PermitLedger(asyncio.Semaphore(depth), depth)

        ledger.release_for_shutdown(depth + 1)  # no live permits at all -- still must not raise

        assert ledger.slot_available == depth + (depth + 1)
        assert ledger.live == frozenset()

    async def test_works_for_a_cap_permit_ledger_too(self) -> None:
        from orchestrator.merge_lane.pipeline_items import CapPermit
        from orchestrator.merge_lane.speculation_controller import PermitLedger

        depth = 2
        ledger = PermitLedger(asyncio.Semaphore(depth), depth, token_factory=CapPermit)
        p1 = await ledger.acquire()
        live_before = ledger.live
        before = ledger.slot_available

        ledger.release_for_shutdown(depth + 1)

        assert ledger.slot_available == before + (depth + 1)
        assert ledger.live == live_before
        assert p1 in ledger.live
