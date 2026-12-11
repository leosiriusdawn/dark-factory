"""Host-wide exclusion of one group's identity writes, held as a listening abstract Unix socket.

Contract C1 of plans/fm-cross-process-identity-exclusion-prd.md.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Final

PRODUCTION_NAMESPACE: Final = 'fused-memory'
MAX_NAME_BYTES: Final = 107
MAX_NAMESPACE_BYTES: Final = 32

_DIGEST_HEX_CHARS: Final = 32

_scoped: str | None = None


class IdentityHoldUnavailable(RuntimeError):
    """The host refused the socket a hold needs, for a reason other than another holder."""

    def __init__(self, name: str, errno: int) -> None:
        super().__init__(f'identity hold {name!r} unavailable: errno {errno} ({os.strerror(errno)})')
        self.name = name
        self.errno = errno


@dataclass(frozen=True)
class Holder:
    pid: int
    state: str


def _validate_namespace(namespace: str) -> None:
    if not namespace:
        raise ValueError(f'identity hold namespace must be non-empty, got {namespace!r}')
    if not namespace.isprintable():
        raise ValueError(f'identity hold namespace must be printable, got {namespace!r}')
    if ':' in namespace:
        raise ValueError(f"identity hold namespace must not contain ':', got {namespace!r}")
    if len(namespace.encode()) > MAX_NAMESPACE_BYTES:
        raise ValueError(
            f'identity hold namespace must be at most {MAX_NAMESPACE_BYTES} UTF-8 bytes, '
            f'got {namespace!r}'
        )


def _fits_verbatim(name: str) -> bool:
    return name.isprintable() and len(name.encode()) <= MAX_NAME_BYTES


def hold_name(namespace: str, group: str) -> str:
    """The abstract socket name holding *group* in *namespace*: verbatim when it fits,
    else a namespaced digest of the whole verbatim name."""
    _validate_namespace(namespace)
    if not group:
        raise ValueError(f'identity hold group must be non-empty, got {group!r}')
    verbatim = f'{namespace}:identity:{group}'
    if _fits_verbatim(verbatim):
        return verbatim
    digest = hashlib.sha256(verbatim.encode()).hexdigest()[:_DIGEST_HEX_CHARS]
    return f'{namespace}:identity-digest:{digest}'


def default_namespace() -> str:
    return _scoped or PRODUCTION_NAMESPACE


@contextmanager
def scoped_namespace(ns: str) -> Iterator[None]:
    """Make *ns* the default namespace for the block. The test suite is its only user."""
    global _scoped
    _validate_namespace(ns)
    if ns == PRODUCTION_NAMESPACE:
        raise ValueError(f'scoped_namespace refuses the production namespace {ns!r}')
    previous = _scoped
    _scoped = ns
    try:
        yield
    finally:
        _scoped = previous
