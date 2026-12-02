"""Which OS sandbox a confined launch gets, and the argv that applies it.

The availability probes and the builders are reached as attributes of their
home modules, so patching a public name there governs every caller.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from pathlib import Path
from typing import Literal, get_args

from shared.sandbox import bwrap, landlock

logger = logging.getLogger(__name__)

Backend = Literal['auto', 'bwrap', 'landlock', 'none']
ResolvedBackend = Literal['bwrap', 'landlock', 'none']


def resolve_available_backend(preferred: Backend) -> ResolvedBackend:
    """Resolve ``preferred`` to a backend this host can apply, or ``'none'``.

    ``'none'`` runs no probe; ``'auto'`` prefers landlock, then bwrap. An
    unavailable backend resolves to ``'none'``: whether to run unconfined or
    refuse is the caller's decision. Raises ValueError for a value outside
    ``Backend``.
    """
    vocabulary = get_args(Backend)
    if preferred not in vocabulary:
        raise ValueError(
            f'unknown sandbox backend {preferred!r}; expected one of {vocabulary}'
        )
    if preferred == 'none':
        return 'none'
    if preferred == 'auto':
        if landlock.is_landlock_available():
            return 'landlock'
        if bwrap.is_bwrap_available():
            return 'bwrap'
        logger.warning('sandbox backend=auto: neither landlock nor bwrap is available — resolving to none')
        return 'none'
    available = (
        landlock.is_landlock_available() if preferred == 'landlock'
        else bwrap.is_bwrap_available()
    )
    if available:
        return preferred
    logger.warning(
        'sandbox backend=%s configured but unavailable — resolving to none', preferred,
    )
    return 'none'


def build_wrapped_command(
    backend: Literal['bwrap', 'landlock'],
    cmd: list[str],
    cwd: Path,
    writable_modules: Sequence[str],
    *,
    writable_extras: Sequence[str] = (),
) -> list[str]:
    """Wrap ``cmd`` in ``backend``, granting the modules under ``cwd`` and the extras."""
    if backend == 'landlock':
        return landlock.build_landlock_command(
            cmd, cwd, list(writable_modules), writable_extras=list(writable_extras),
        )
    if backend == 'bwrap':
        return bwrap.build_bwrap_command(
            cmd, cwd, list(writable_modules), writable_extras=list(writable_extras),
        )
    raise ValueError(f'cannot wrap a command in sandbox backend {backend!r}')
