"""The ``build_canon:`` config group (plans/canonical-build-path-shared-cache-prd.md C8).

Each host reads the section from its own yaml; it is never carried in verify_env.
"""

from __future__ import annotations

import posixpath

from pydantic import BaseModel, Field, ValidationInfo, field_validator

__all__ = ['BuildCanonConfig']


class BuildCanonConfig(BaseModel):
    """Where this host's canonical build path and agent shim live."""

    root: str = Field(
        default='',
        description=(
            'CANON, the canonical build path (PRD C8). Empty means no verify-leg '
            'prefix and no agent-session binding. Host-local: read from this '
            "host's own yaml, never carried in verify_env."
        ),
    )
    shim_dir: str = Field(
        default='',
        description=(
            'Trampoline directory prepended to every agent PATH, with '
            '$HOME/.cargo/bin after it (PRD C8). Empty leaves PATH alone. '
            "Host-local: read from this host's own yaml, never carried in verify_env."
        ),
    )
    expect_canon: bool = Field(
        default=False,
        description=(
            'The host is converted, so a real-path verify is a degradation (PRD C8; '
            "consumed by task eta). Host-local: read from this host's own yaml, "
            'never carried in verify_env.'
        ),
    )

    @field_validator('root', 'shim_dir')
    @classmethod
    def _empty_or_absolute(cls, value: str, info: ValidationInfo) -> str:
        if value and not posixpath.isabs(value):
            raise ValueError(
                f'build_canon.{info.field_name} must be empty or an absolute path, got {value!r}'
            )
        return value
