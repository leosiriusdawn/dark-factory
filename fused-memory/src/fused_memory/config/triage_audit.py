"""The write-triage audit's config section (PRD plans/write-triage-shadow-prd.md §4, leaf ε).

Inert by default: ``enabled`` is False and both reader routes ship
unconfigured, so the audit command records a DISABLED heartbeat and makes no
call. The two readers' models are fixed constants in
``maintenance/triage_readers.py``; no field here can substitute one. A key
field holds the NAME of an environment variable, never a secret.

The Astra route's cross-field rule (its endpoint is the SDK default or exactly
``plan_route.proxy_url``) is checked by
``maintenance/triage_readers.py::build_routes``, which is given both sections,
so this module imports nothing from ``config/schema.py``.

Restart-only: absent from ``config/reload.py::RELOADABLE_FIELDS``; each audit
run reads the file afresh. Pydantic and the stdlib only, following
``config/holders.py``.
"""

from __future__ import annotations

import ipaddress
import re
from typing import Final
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator

__all__ = ['AstraRouteConfig', 'OpusRouteConfig', 'TriageAuditConfig']

_ENV_NAME: Final = re.compile(r'[A-Z_][A-Z0-9_]*')
_LOOPBACK_NAMES: Final = frozenset({'localhost'})


def _env_name(value: str | None) -> str | None:
    if value is not None and not _ENV_NAME.fullmatch(value):
        raise ValueError(
            'api_key_env holds the name of an environment variable (upper case, digits and '
            'underscores), never a key itself',
        )
    return value


def _http_url(value: str) -> str:
    parts = urlsplit(value)
    if parts.scheme not in ('http', 'https') or not parts.hostname:
        raise ValueError(f'base_url {value!r} is not an http(s) URL')
    return value


def is_loopback_url(value: str) -> bool:
    """Whether *value* is an http(s) URL whose host is this machine."""
    host = urlsplit(value).hostname
    if host is None:
        return False
    if host in _LOOPBACK_NAMES:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class OpusRouteConfig(BaseModel):
    """claude-opus-5-5 over Anthropic Messages, through the loopback plan proxy only."""

    model_config = ConfigDict(frozen=True, extra='forbid')

    base_url: str | None = Field(
        default=None,
        description='RESTART-ONLY: the loopback Messages endpoint (127.0.0.1, ::1 or localhost).',
    )
    api_key_env: str | None = Field(
        default=None,
        description='RESTART-ONLY: the environment variable holding the route key.',
    )

    @field_validator('base_url')
    @classmethod
    def _loopback(cls, value: str | None) -> str | None:
        if value is None:
            return None
        _http_url(value)
        if not is_loopback_url(value):
            raise ValueError(f'base_url {value!r} is not a loopback endpoint')
        return value

    @field_validator('api_key_env')
    @classmethod
    def _key_name(cls, value: str | None) -> str | None:
        return _env_name(value)

    @property
    def configured(self) -> bool:
        return self.base_url is not None and self.api_key_env is not None


class AstraRouteConfig(BaseModel):
    """gpt-6.3-astra over the Responses API: the SDK default endpoint, or the plan proxy."""

    model_config = ConfigDict(frozen=True, extra='forbid')

    base_url: str | None = Field(
        default=None,
        description=(
            'RESTART-ONLY: unset for the SDK default endpoint, or exactly plan_route.proxy_url.'
        ),
    )
    api_key_env: str | None = Field(
        default=None,
        description='RESTART-ONLY: the environment variable holding the route key.',
    )

    @field_validator('base_url')
    @classmethod
    def _url(cls, value: str | None) -> str | None:
        return None if value is None else _http_url(value)

    @field_validator('api_key_env')
    @classmethod
    def _key_name(cls, value: str | None) -> str | None:
        return _env_name(value)

    @property
    def configured(self) -> bool:
        return self.api_key_env is not None


class TriageAuditConfig(BaseModel):
    """Bounds and routes of the blind preview audit; see the module docstring."""

    model_config = ConfigDict(frozen=True, extra='forbid')

    enabled: bool = Field(default=False, description='RESTART-ONLY: False makes every run DISABLED.')
    opus: OpusRouteConfig = Field(default_factory=OpusRouteConfig)
    astra: AstraRouteConfig = Field(default_factory=AstraRouteConfig)
    daily_call_cap: int = Field(default=500, gt=0, description='Reader calls per UTC day, both readers.')
    in_flight: int = Field(default=1, ge=1, le=1, description='Requests in flight at once: always one.')
    pending_capacity: int = Field(default=2000, gt=0, description='Due audit items held at once.')
    throttle_floor_seconds: float = Field(
        default=60.0, gt=0, description='The shortest back-off after a 429, whatever Retry-After says.',
    )
    latch_after_failures: int = Field(
        default=5, gt=0, description='Consecutive failed probes that latch a reader route.',
    )
    receipt_deadline_hours: float = Field(
        default=72.0, gt=0, description='An item without both readers past this is OVERDUE.',
    )
    call_timeout_seconds: float = Field(default=180.0, gt=0, description='One reader call.')
    run_deadline_seconds: float = Field(
        default=1200.0, gt=0,
        description=(
            'One audit run, wall clock: the survey, the reader calls and the closing snapshot. '
            "Also bounds the snapshot command's survey."
        ),
    )
    renderer_version: int = Field(
        default=1, gt=0, description='The related-notes renderer version the witness must name.',
    )
    renderer_timeout_seconds: float = Field(default=30.0, gt=0, description='One renderer subprocess.')
    answer_fault_limit: int = Field(
        default=3, gt=0,
        description='Answer faults (malformed, incomplete or invalid evidence) after which a question is no longer asked.',
    )
    control_seed: int = Field(
        default=1580701, description='Seed of the deterministic retained-control sampler.',
    )
