"""The orchestrator's sandbox policy: the process-global backend preference.

The preference is set once at startup from ``SandboxConfig.backend``.
``wrap_command`` applies it fail-open; ``resolve_backend_or_refuse`` is the
fail-closed refusal, with its escalation dedup. The mechanism (probes,
resolution order, builders) lives in ``shared.sandbox``.
"""

from __future__ import annotations

import logging
from pathlib import Path

from shared.sandbox.backends import (
    Backend,
    ResolvedBackend,
    build_wrapped_command,
    parse_sandbox_backend,
    resolve_available_backend,
)

from orchestrator.build_canon import session_bind_prefix

logger = logging.getLogger(__name__)

_preferred: Backend = 'auto'

# Process-global escalation-dedup state for resolve_backend_or_refuse (task
# 2908, INV-4). Keyed on the configured backend string (_preferred): holds the
# backend state for which a fail-closed escalation was last signalled, so the
# escalation fires exactly ONCE across N consecutive refusals and re-arms when
# the backend state changes. Lives here — alongside the process-global
# _preferred — rather than on a per-task TaskWorkflow, because the dedup is
# shared across every workflow in one orchestrator process. Reset (re-armed) on
# ANY non-refusing return of resolve_backend_or_refuse (healthy backend OR the
# 'none' escape hatch).
#
# Re-arm is driven ONLY by backend state, never by escalation lifecycle: an
# operator resolving the filed escalation does NOT re-arm this dedup. So while
# the backend stays unavailable, subsequent refusals remain deduped — they
# still fail-closed (raise SandboxUnavailable) but file NO new escalation —
# until the backend state actually changes (a config edit via sandbox.backend /
# reload, or a landlock/bwrap recovery). This is an observability caveat, not a
# safety gap (every refusal still raises); it is spelled out in the escalation
# detail so an operator who resolves without installing a backend understands
# the guard stays silent until the backend state changes (task 2908 review).
_escalated_backend_state: str | None = None


def set_backend(name: Backend) -> None:
    """Set the preferred sandbox backend. Called once at orchestrator startup.

    Raises TypeError if ``name`` is not a ``str``.
    Raises ValueError if ``name`` is a ``str`` but not in the Backend Literal.
    """
    global _preferred
    _preferred = parse_sandbox_backend(name)


def get_backend() -> Backend:
    return _preferred


def _checked_preferred() -> Backend:
    """The preference, re-validated: set_backend guards the public API, this guards a direct mutation."""
    try:
        return parse_sandbox_backend(_preferred)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f'sandbox_dispatch._preferred is corrupted: {_preferred!r}') from exc


def resolve_active_backend() -> ResolvedBackend:
    """Return the backend the current preference resolves to on this host.

    ``'none'`` when the preference is ``none`` or names nothing available;
    whether that means running unsandboxed or refusing is the caller's call.
    """
    return resolve_available_backend(_checked_preferred())


class SandboxUnavailable(RuntimeError):
    """Raised when confinement is required but no OS sandbox backend resolves.

    Fail-CLOSED guard for the sandboxed-dispatch call-site (task 2908, PRD
    plans/os-sandbox-worktree-containment-prd.md D4 / invariant INV-4). Mirrors
    reconciliation's ``RemediationSandboxUnavailable`` (task 1935,
    fused_memory/reconciliation/sandbox_guard.py): when sandboxing is required
    (``config.sandbox.enabled`` + ``role.sandboxed``) but the configured
    backend resolves to no available OS sandbox (landlock/bwrap), the caller
    must REFUSE to launch the agent unconfined rather than silently fall
    through to an unsandboxed run.

    Attributes:
        should_escalate: The process-global dedup decision — True on the first
            refusal for a given backend state, False on subsequent refusals
            (INV-4: exactly one escalation across N refused invocations).
        backend_state: The configured backend that failed to resolve
            (``_preferred``) — the dedup key and escalation detail.
    """

    def __init__(
        self, message: str, *, should_escalate: bool, backend_state: str,
    ) -> None:
        super().__init__(message)
        self.should_escalate = should_escalate
        self.backend_state = backend_state


def resolve_backend_or_refuse() -> ResolvedBackend:
    """Fail-CLOSED backend resolution for the sandboxed-dispatch call-site.

    Unlike ``resolve_active_backend()`` (which returns ``'none'`` when the
    configured backend is unavailable, leaving the caller free to run
    unsandboxed), this REFUSES: it raises ``SandboxUnavailable`` when
    confinement is required but no OS backend resolves.

    - ``backend == 'none'`` short-circuits FIRST: the explicit operator escape
      hatch. Returns ``'none'`` with a WARNING and never refuses (same effect
      as ``sandbox.enabled = false``; PRD D4). No availability probe is run.
    - Otherwise resolve via ``resolve_active_backend()``; return the real
      backend when landlock/bwrap is available.
    - RAISE ``SandboxUnavailable`` when the configured backend (auto/landlock/
      bwrap) resolves to nothing.
    """
    global _escalated_backend_state
    if _preferred == 'none':
        logger.warning(
            'sandbox enabled + role sandboxed but backend=none — running '
            'UNSANDBOXED (operator escape hatch)',
        )
        # Non-refusing return -> re-arm the dedup so a later re-break re-fires.
        _escalated_backend_state = None
        return 'none'
    resolved = resolve_active_backend()
    if resolved != 'none':
        # Healthy backend -> re-arm the dedup (recovery re-fires on next break).
        _escalated_backend_state = None
        return resolved
    # Refusal path: signal escalate only when the backend state differs from the
    # one we last escalated for (INV-4: exactly one escalation across N refusals,
    # re-armed on any backend-state change).
    should = _escalated_backend_state != _preferred
    if should:
        _escalated_backend_state = _preferred
    raise SandboxUnavailable(
        f'Sandboxing is required (sandbox.enabled + role.sandboxed) but the '
        f'configured backend={_preferred!r} resolved to no available OS '
        f'sandbox (landlock/bwrap). Refusing to launch the agent unconfined '
        f'(fail-closed, PRD D4). Install/enable landlock or bwrap, or set '
        f'sandbox.backend=none to explicitly run unsandboxed.',
        should_escalate=should,
        backend_state=_preferred,
    )


def reset_escalation_dedupe() -> None:
    """Re-arm the process-global fail-closed escalation dedup (test-only).

    Clears ``_escalated_backend_state`` so the next refusal re-signals escalate.
    Exposed for test fixtures that must isolate the process-global dedup state
    between tests; production re-arms implicitly on any non-refusing return of
    ``resolve_backend_or_refuse``.
    """
    global _escalated_backend_state
    _escalated_backend_state = None


def wrap_command(
    inner_cmd: list[str],
    cwd: Path,
    writable_modules: list[str],
    writable_extras: list[str] | None = None,
    *,
    canon_root: str = '',
    backend: ResolvedBackend | None = None,
) -> list[str]:
    """Wrap ``inner_cmd`` with the preferred sandbox backend.

    Fail-open: when the preference is ``none`` or resolves to no available
    backend, logs and returns ``inner_cmd`` unchanged.
    A caller that already resolved the backend passes it as *backend*, so its
    own decision and the wrap read the same value (no second resolution).
    A set *canon_root* binds *cwd* there ahead of the landlock helper, so a
    sandboxed session sees the lane at CANON (PRD C8 decision 7); a bwrap
    failure is then a failed launch. The bwrap backend gets no bind: its own
    read-only root would cover the submount, so it logs and wraps as before.
    """
    if backend is None:
        preferred = _checked_preferred()
        if preferred == 'none':
            logger.info('sandbox backend=none — running unsandboxed')
            return inner_cmd
        backend = resolve_available_backend(preferred)
        if backend == 'none':
            logger.warning('sandbox backend=%s resolved to none — running unsandboxed', preferred)
            return inner_cmd
    elif backend == 'none':
        preferred = _checked_preferred()
        log = logger.info if preferred == 'none' else logger.warning
        log('sandbox backend=%s resolved by the caller to none — running unsandboxed', preferred)
        return inner_cmd
    wrapped = build_wrapped_command(
        backend, inner_cmd, cwd, writable_modules, writable_extras=writable_extras or (),
    )
    if not canon_root:
        return wrapped
    if backend != 'landlock':
        logger.warning(
            'sandbox backend=%s gets no bind of the lane at build_canon.root=%s; only landlock does',
            backend, canon_root,
        )
        return wrapped
    return [*session_bind_prefix(canon_root, cwd), *wrapped]
