"""The ``landing_test_probe:`` config group (docs/landing-test-probe.md)."""

from __future__ import annotations

from pydantic import BaseModel, Field

__all__ = ['LandingTestProbeConfig']


class LandingTestProbeConfig(BaseModel):
    """Knobs for the background pass that runs a landing's pre-edit tests against its landed source."""

    enabled: bool = Field(
        default=False,
        description=(
            'Register the landing-test-probe background service. Read when the '
            'lifecycle registry is built, so a change needs a restart.'
        ),
    )
    interval_secs: float = Field(
        default=1800,
        gt=0,
        description='Seconds between two probe passes. Read at registry build, so restart tier.',
    )
    lookback_days: float = Field(
        default=7,
        gt=0,
        description='Landings older than this many days are never probed.',
    )
    max_landings_per_pass: int = Field(
        default=20,
        ge=1,
        description='At most this many landings are probed by one pass; the rest wait for the next.',
    )
    max_attempts: int = Field(
        default=3,
        ge=1,
        description=(
            'A landing whose probe ended in error is retried by later passes '
            'until it has this many attempts.'
        ),
    )
    provision_command: str = Field(
        default='',
        description=(
            "Shell command run in the scratch checkout's root after each "
            "checkout, before any test runs. '' runs none."
        ),
    )
    pytest_command: list[str] = Field(
        default_factory=lambda: ['python', '-m', 'pytest'],
        min_length=1,
        description=(
            'The argv prefix that runs pytest in the scratch checkout; the '
            'probe appends its own flags and the test node ids.'
        ),
    )
    run_timeout_secs: float = Field(
        default=900,
        gt=0,
        description='Seconds one nested pytest invocation may run before its process group is killed.',
    )
