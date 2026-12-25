"""Shared queued-branch-name normalizers and the ref probe order for a submitted name.

The single home of both directions of the queued-branch prefix rule:
:func:`canonical_queued_branch_name` yields the full ref ("prepend the
queue's branch prefix unless already present") and
:func:`bare_queued_branch_id` yields the bare id every merge-lane producer
keys its records by. It is also the single home of the order in which a
submitted name's candidate refs are probed
(:func:`queued_branch_ref_candidates`, :func:`resolve_queued_ref`): whether
``'foo'`` is a task id or a full branch name cannot be told from the string,
so only the live refs can say. Relocated out of orchestrator/git_ops.py so
escalation's server.py — which cannot import orchestrator — can consume
them statically (escalation already imports ``shared`` directly, e.g.
``shared.timestamps``). The sha reader is injected, so this module does no
I/O of its own.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

__all__ = [
    'QueuedRef',
    'bare_queued_branch_id',
    'canonical_queued_branch_name',
    'queued_branch_ref_candidates',
    'resolve_queued_ref',
]


def canonical_queued_branch_name(branch: str, branch_prefix: str) -> str:
    """Return *branch* with *branch_prefix* prepended, unless already present.

    The pure-string half of the prefix rule: "prepend ``branch_prefix``
    unless ``branch`` already starts with it".  It does no I/O, so it names a
    full ref even when that ref is absent (a drop-log message, a marker
    search over a deleted branch).  A submitted name that may lie outside the
    prefix namespace needs the live refs to say which ref it is: resolve it
    with :func:`resolve_queued_ref`, whose answer on a miss is this name.
    """
    return branch if branch.startswith(branch_prefix) else f'{branch_prefix}{branch}'


def bare_queued_branch_id(branch: str, branch_prefix: str) -> str:
    """Return the bare id a queued branch is keyed by: the strip of its canonical full ref, the form every merge-lane producer writes."""
    return canonical_queued_branch_name(branch, branch_prefix).removeprefix(branch_prefix)


def queued_branch_ref_candidates(branch: str, branch_prefix: str) -> tuple[str, ...]:
    """Return the refs a submitted *branch* may name, in probe order.

    The canonical prefixed name comes first, so the orchestrator-owned prefix
    namespace wins a tie; the name as-is follows only when it differs, which
    is how a branch outside that namespace (``docs/x``, ``_solo-b2``) is found.
    """
    canonical = canonical_queued_branch_name(branch, branch_prefix)
    return (canonical,) if canonical == branch else (canonical, branch)


@dataclass(frozen=True, slots=True)
class QueuedRef:
    """A submitted name's resolved ref: *sha* is ``None`` when no candidate resolved, and *ref* is then the canonical name."""

    ref: str
    sha: str | None


async def resolve_queued_ref(
    branch: str,
    branch_prefix: str,
    resolve_sha: Callable[[str], Awaitable[str | None]],
) -> QueuedRef:
    """Probe :func:`queued_branch_ref_candidates` through *resolve_sha* and return the first that resolves.

    A reader exception propagates: each caller owns its own fail-open policy.
    """
    candidates = queued_branch_ref_candidates(branch, branch_prefix)
    for ref in candidates:
        sha = await resolve_sha(ref)
        if sha is not None:
            return QueuedRef(ref, sha)
    return QueuedRef(candidates[0], None)
