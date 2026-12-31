"""The write-triage rollout controller's config section (PRD plans/write-triage-shadow-prd.md §§5–6, leaf η).

Inert by default: ``enabled`` is False and no ``release_id`` is bound, so the
server builds no controller. Operations: ``OPERATIONS.md`` §"Write-triage
rollout controller (PRD write-triage-shadow η)".

Every leaf is RESTART-ONLY and frozen in process, except the two green-tier
emergency switches registered in ``config/reload.py::RELOADABLE_FIELDS``:
``suspend_overrides`` withholds authority over writes, and
``suspend_related_notes`` hides the related notes reads show. Both only take
away, so a reload can never skip a phase. Pydantic and the stdlib only, following
``config/triage_audit.py``.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, model_validator

__all__ = ['TriageRolloutConfig']


def _restart_only(default, description: str, **bounds):
    return Field(default=default, frozen=True, description=f'RESTART-ONLY: {description}', **bounds)


class TriageRolloutConfig(BaseModel):
    """The supervised trial's bounds; see the module docstring."""

    model_config = ConfigDict(extra='forbid', validate_assignment=True)

    enabled: bool = _restart_only(False, 'build and supervise the rollout controller.')
    release_id: str | None = _restart_only(
        None, 'the committed release this deploy expects an epoch for; consumed once.',
    )
    operator_project_root: str | None = _restart_only(
        None, "the project root whose escalation queue receives the rollout's alerts.",
    )
    suspend_overrides: bool = Field(
        default=False,
        description=(
            'GREEN-TIER emergency: forces baseline on every write and never promotes; '
            'read live per authorization.'
        ),
    )
    suspend_related_notes: bool = Field(
        default=False,
        description=(
            'GREEN-TIER emergency: reads show no related note, whatever wrote it; read live per reply. '
            'It ends a CANARY or FULL epoch at the first treated note that needs a preview: that note is '
            'filed under its parent instead, which the next evaluation stops as undelivered_change. '
            'It holds no promotion.'
        ),
    )
    heartbeat_seconds: float = _restart_only(30.0, 'worker heartbeat cadence.', gt=0)
    heartbeat_expiry_seconds: float = _restart_only(
        120.0, 'a heartbeat older than this disables overrides.', gt=0,
    )
    renderer_witness_expiry_seconds: float = _restart_only(
        900.0,
        "a renderer witness older than this holds promotion; the watchdog's watch rewrites it every ~300 s.",
        gt=0,
    )
    evaluation_interval_seconds: float = _restart_only(
        3600.0, 'cadence of the off-loop rollout evaluation.', gt=0,
    )
    evaluation_timeout_seconds: float = _restart_only(
        600.0, 'wall-clock bound of one evaluation.', gt=0,
    )
    throttle_floor_seconds: float = _restart_only(
        60.0, 'least back-off after one candidate 429 (or the longer Retry-After).', gt=0,
    )
    failure_latch: int = _restart_only(
        5,
        'consecutive failed probes or candidate failures, or consecutive ticks whose evidence store '
        'was only busy or slow, that latch a stop.',
        gt=0,
    )
    saturation_latch_seconds: float = _restart_only(
        300.0, 'persistent queue saturation that latches a stop.', gt=0,
    )
    pass_page: int = _restart_only(64, 'items one worker pass takes.', ge=1, le=256)
    store_deadline_seconds: float = _restart_only(
        5.0, 'bound of one store or observer pass.', gt=0,
    )
    audit_interval_seconds: float = _restart_only(
        21600.0, 'how long after a finished audit run the next one is due.', gt=0,
    )
    alert_reminder_hours: float = _restart_only(
        24.0, 'bounded reminder cadence for an open incident.', gt=0,
    )
    alert_retry_max_seconds: float = _restart_only(
        3600.0, 'cap of the exponential back-off of an undelivered alert.', gt=60,
    )
    commissioning_deadline_hours: float = _restart_only(
        12.0,
        'the fused-memory deploy interval (8 h) plus grace before a release with no epoch alerts.',
        gt=0,
    )

    @model_validator(mode='after')
    def _expiry_outlives_the_heartbeat(self) -> TriageRolloutConfig:
        if self.heartbeat_expiry_seconds <= self.heartbeat_seconds:
            raise ValueError('heartbeat_expiry_seconds must exceed heartbeat_seconds')
        return self
