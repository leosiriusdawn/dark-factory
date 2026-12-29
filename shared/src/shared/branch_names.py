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
``shared.timestamps``). It also holds :class:`QueuedBranch`, the parsed
bare-id/full-name pair, moved here from the merge lane's types so git_ops can
accept one without importing ``orchestrator.merge_lane.types``
(``plans/review-all-s5-gitops-ports-query-contract-and-the-git-runner-prd.md``
D11). The sha reader is injected, so this module does no I/O of its own.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

__all__ = [
    'QueuedBranch',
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


@dataclass(frozen=True)
class QueuedBranch:
    """A merge-queue branch name in both its bare and full-ref shapes.

    ``full_name`` is the branch's real git ref; ``bare_id`` is that ref with
    the configured prefix stripped (``'task/4778'`` -> ``'4778'``), or the
    ref itself for a branch outside the prefix namespace (``'docs/x'``).

    Bare/full pairing lives only in this class's two constructors
    (parse-don't-validate, ``plans/merge-queue-reliability-prd.md`` DD7) —
    construct instances through them rather than the dataclass constructor
    directly. :meth:`parse` serves task ids, bare or prefixed, and pairs
    them in the prefix namespace via
    :func:`canonical_queued_branch_name`. :meth:`of_ref`
    serves a name already known to be a full ref, inside or outside that
    namespace. A raw external name, which could be either, is resolved
    against the live refs by
    ``orchestrator/src/orchestrator/merge_lane/branch_resolution.py::resolve_queued_branch``.
    Git refs should always be built from ``.full_name``; task/branch
    bookkeeping keys should use ``.bare_id``.

    Frozen (immutable) so two independently-parsed values compare equal by
    field value (and hash identically), regardless of which shape the raw
    input arrived in.

    Consumed in production as of task ν (``plans/merge-queue-reliability-prd.md``
    scope 5): ``orchestrator/src/orchestrator/merge_lane/types.py::MergeRequest.branch``
    and ``orchestrator/src/orchestrator/merge_lane/types.py::GroupMergeRequest.tip_branch``
    are typed ``QueuedBranch``, parsed at every construction boundary; consumers
    build git refs from ``.full_name`` and bookkeeping keys from ``.bare_id``.
    ν narrowed the original spec — ``canonical_queued_branch_name`` (this type's
    delegate) and ``GitOps.resolve_queued_branch_ref``'s try-both are RETAINED
    (still load-bearing for raw-input and str-branch callers); only the
    orchestrator-internal journal strip/re-add and re-exports were removed. Do
    not add further ad hoc prefix-stripping/prepending call sites; route them
    through :meth:`parse` or :meth:`of_ref` instead.
    """

    bare_id: str
    full_name: str

    def __post_init__(self) -> None:
        """Reject the grossest incoherent pairs: full_name must end with bare_id.

        :meth:`parse` and :meth:`of_ref` always produce this shape —
        ``full_name`` is ``branch_prefix + bare_id``, or equals ``bare_id``
        for a ref outside the prefix namespace — so
        ``full_name.endswith(bare_id)`` holds for every prefix. This guard
        never rejects their output for a non-empty bare id.

        This is a partial, not complete, realization of "mixed shape
        unrepresentable" (PRD DD7): ``__post_init__`` has no ``branch_prefix``
        to check against, so it cannot enforce the stronger invariant
        (``full_name`` is ``branch_prefix + bare_id``, or ``bare_id`` itself)
        — only the weaker ``endswith`` consequence of it. A pathological hand-built pair can
        still slip through, e.g. ``QueuedBranch(bare_id='778',
        full_name='task/4778')`` satisfies ``endswith`` even though
        ``bare_id`` is a truncation of the real id. ``parse()`` and
        ``of_ref()`` are the intended constructors and always satisfy it;
        this guard exists to catch gross incoherence (e.g. an unrelated or
        wrongly-prefixed ``full_name``) in pairs built by bypassing it.

        A degenerate empty ``bare_id`` is rejected outright rather than
        left to the ``endswith`` check above, since every string trivially
        ends with ``''`` — the ``endswith`` check alone cannot catch it.
        This is reachable via ``parse('', branch_prefix)`` or
        ``parse(branch_prefix, branch_prefix)`` (both strip to ``''``); no
        current caller passes either, but an empty task id is meaningless,
        so it is refused rather than silently producing a
        ``QueuedBranch(bare_id='', full_name=branch_prefix)``.
        """
        if not self.bare_id:
            raise ValueError(
                f'QueuedBranch is incoherent: bare_id is empty '
                f'(full_name={self.full_name!r})',
            )
        if not self.full_name.endswith(self.bare_id):
            raise ValueError(
                f'QueuedBranch is incoherent: full_name={self.full_name!r} '
                f'does not end with bare_id={self.bare_id!r}',
            )

    @classmethod
    def parse(cls, raw: str, branch_prefix: str) -> QueuedBranch:
        """Parse *raw* (bare or already-prefixed) into a canonical QueuedBranch.

        *raw* may arrive bare (``'4778'``) or already prefixed
        (``'task/4778'``); both parse to the same value. ``full_name`` is
        computed by delegating to
        :func:`canonical_queued_branch_name` — the
        existing single source of truth for the prepend-unless-present rule
        — rather than reimplementing it here; ``bare_id`` is derived by
        :func:`bare_queued_branch_id`, the inverse
        direction of that same rule. This and :meth:`of_ref` are the ONLY
        places branch-prefix *pairing* logic should live — callers should not
        reimplement prefix stripping/prepending elsewhere.
        """
        full_name = canonical_queued_branch_name(raw, branch_prefix)
        bare_id = bare_queued_branch_id(raw, branch_prefix)
        return cls(bare_id=bare_id, full_name=full_name)

    @classmethod
    def of_ref(cls, ref: str, branch_prefix: str) -> QueuedBranch:
        """Return the branch whose full git ref is exactly *ref*.

        A task ref (``'task/4778'``) gives the same value as :meth:`parse`;
        a ref outside the prefix namespace (``'docs/x'``) is its own bare id.
        """
        return cls(bare_id=ref.removeprefix(branch_prefix), full_name=ref)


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
