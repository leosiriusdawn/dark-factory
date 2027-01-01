"""The verify host of a merge the merger runs inline: a train's, or an idle-lane docs landing's."""
from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

from orchestrator.verify_host_policy import merge_host_policy

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig
    from orchestrator.merge_lane.ports import ClockPort
    from orchestrator.verify_runner import HostAllocator, HostLease, LocalRunner

INLINE_HOST_POLL_SECS = 10.0


async def lease_inline_host(
    allocator: HostAllocator,
    local_factory: Callable[[], LocalRunner],
    config: OrchestratorConfig,
    *,
    clock: ClockPort,
    give_up: Callable[[], bool],
) -> HostLease | None:
    """A host leased by *config*'s host policy, or None when no slot is free.

    It waits only while that policy withholds the workstation
    (``HostAllocator.withholds_local``), re-reading the policy on every poll so
    a config reload can end the wait.  *give_up* is asked before every acquire:
    once it is true no host is leased, and the answer is None.
    """
    while not give_up():
        policy = merge_host_policy(config)
        # Asked first, so a grace that runs out during this pass costs one more pass, never the slot.
        withheld = allocator.withholds_local(policy)
        lease = await allocator.acquire(local_factory, policy=policy)
        if lease is not None or not withheld:
            return lease
        await clock.sleep(INLINE_HOST_POLL_SECS)
    return None
