"""The typed models of a task's ``metadata.delivered_checks`` entries and its ``metadata.delivered_checks_stamp``, and the sweep's default per-check bound."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final, Literal, get_args

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    model_serializer,
    model_validator,
)

from shared.declared_checks import PRODUCER, ROLE_FIELD, CheckRole
from shared.delivered_check_premise import CheckPremise

__all__ = [
    'DEFAULT_SWEEP_CHECK_TIMEOUT_SECS',
    'MECHANICAL_CHECK_KINDS',
    'CheckFieldsBase',
    'DeliveredCheckMeta',
    'DeliveredChecksStamp',
    'MechanicalCheckKind',
    'check_kind_conditional_fields',
]

DEFAULT_SWEEP_CHECK_TIMEOUT_SECS: Final[int] = 120
"""Default of the orchestrator's ``delivered_checks.check_timeout_secs``, the per-check bound the scheduler's sweep applies, so a script entry's ``timeout_secs`` above it is never reached."""

_PREMISE_FIELD: Final = 'premise'


def check_kind_conditional_fields(
    *,
    model_name: str,
    kind: str,
    pattern: str | None,
    expect: str | None,
    paths: list[str],
    script: str | None,
    args: list[str],
    timeout_secs: int | None,
    reason: str | None = None,
) -> None:
    """Shared grep/script/path/manual cross-field validation (PRD §Contract).

    Raises ``ValueError`` naming ``model_name`` (the calling model class),
    ``kind``, and the offending field, so the structured ``ValidationError``
    a caller sees names the entry and the model it failed on. Shared
    between ``shared/src/shared/capability_manifest.py::DeliveredCheck``
    (sidecar; allows ``kind='manual'`` and an optional manual-only
    ``reason``) and :class:`DeliveredCheckMeta`
    (``metadata.delivered_checks`` entries; its own ``kind`` type excludes
    ``'manual'`` and it has no ``reason`` field at all, so those branches
    are unreachable there but kept here so both models enforce identical
    mechanical rules). Callers without a ``reason`` field simply omit it
    (default ``None``), which never trips the ``reason``-forbidden checks
    below.

    The ``'path'`` arm is an explicit ``elif`` ahead of the trailing
    ``else:  # manual`` fallback, and that placement is load-bearing: a
    path check reaching the manual arm would be rejected for carrying
    ``paths`` — with a message naming ``'manual'``, a kind the author
    never wrote.
    """
    if kind == 'grep':
        if not pattern:
            raise ValueError(f'{model_name}: pattern is required when kind={kind!r}.')
        if expect is None:
            raise ValueError(f'{model_name}: expect is required when kind={kind!r}.')
        if script is not None:
            raise ValueError(f'{model_name}: script must not be set when kind={kind!r}.')
        if args:
            raise ValueError(f'{model_name}: args must not be set when kind={kind!r}.')
        if timeout_secs is not None:
            raise ValueError(f'{model_name}: timeout_secs must not be set when kind={kind!r}.')
        if reason is not None:
            raise ValueError(f'{model_name}: reason must not be set when kind={kind!r}.')
    elif kind == 'script':
        if not script:
            raise ValueError(f'{model_name}: script is required when kind={kind!r}.')
        if timeout_secs is None or timeout_secs <= 0:
            raise ValueError(
                f'{model_name}: timeout_secs is required and must be > 0 when kind={kind!r}.'
            )
        if pattern is not None:
            raise ValueError(f'{model_name}: pattern must not be set when kind={kind!r}.')
        if expect is not None:
            raise ValueError(f'{model_name}: expect must not be set when kind={kind!r}.')
        if paths:
            raise ValueError(f'{model_name}: paths must not be set when kind={kind!r}.')
        if reason is not None:
            raise ValueError(f'{model_name}: reason must not be set when kind={kind!r}.')
    elif kind == 'path':
        if expect is None:
            raise ValueError(f'{model_name}: expect is required when kind={kind!r}.')
        if not paths:
            raise ValueError(
                f'{model_name}: paths is required and must be non-empty when kind={kind!r}.'
            )
        for entry in paths:
            if not entry.strip() or Path(entry).is_absolute() or '..' in Path(entry).parts:
                raise ValueError(
                    f'{model_name}: paths entry {entry!r} is invalid when kind={kind!r} — '
                    'every entry must be a non-empty repo-relative path with no '
                    "'..' segment. Stricter than kind='grep' on the same field because "
                    'here the entry IS the assertion: a pathspec git cannot resolve '
                    'inside the repository exits 128, which the gate maps to ERRORED, '
                    'and ERRORED is a fail-safe wait with no streak bump and no '
                    'escalation — a silent indefinite hold on every dependent.'
                )
        if pattern is not None:
            raise ValueError(f'{model_name}: pattern must not be set when kind={kind!r}.')
        if script is not None:
            raise ValueError(f'{model_name}: script must not be set when kind={kind!r}.')
        if args:
            raise ValueError(f'{model_name}: args must not be set when kind={kind!r}.')
        if timeout_secs is not None:
            raise ValueError(f'{model_name}: timeout_secs must not be set when kind={kind!r}.')
        if reason is not None:
            raise ValueError(f'{model_name}: reason must not be set when kind={kind!r}.')
    else:  # manual
        if pattern is not None:
            raise ValueError(f'{model_name}: pattern must not be set when kind={kind!r}.')
        if expect is not None:
            raise ValueError(f'{model_name}: expect must not be set when kind={kind!r}.')
        if paths:
            raise ValueError(f'{model_name}: paths must not be set when kind={kind!r}.')
        if script is not None:
            raise ValueError(f'{model_name}: script must not be set when kind={kind!r}.')
        if args:
            raise ValueError(f'{model_name}: args must not be set when kind={kind!r}.')
        if timeout_secs is not None:
            raise ValueError(f'{model_name}: timeout_secs must not be set when kind={kind!r}.')


class CheckFieldsBase(BaseModel):
    """Shared check-descriptor fields (PRD §Contract).

    Base for ``shared/src/shared/capability_manifest.py::DeliveredCheck`` and
    :class:`DeliveredCheckMeta`, factoring out the eight descriptor fields
    common to both so a future field
    addition only needs to change in one place — the per-kind
    cross-field *rules* were already centralized in
    :func:`check_kind_conditional_fields`, but the field *declarations*
    were duplicated verbatim between the two models. ``kind`` (the two
    models use different ``Literal`` vocabularies) and ``DeliveredCheck``-only
    ``reason``/``DeliveredCheckMeta``-only ``name`` are left to the
    subclasses, as is the ``model_validator`` itself (it needs a
    subclass-specific ``model_name`` for error messages, and only
    ``DeliveredCheck`` has a ``reason`` to pass through).

    ``premise`` is the optional dated claim a world-claim check rests on, valid
    on every kind and left out of a dump when absent; ``docs/task-authoring.md``
    §3.3 holds its rules.

    ``role`` names whether the check asserts a PRODUCER deliverable (the
    default, left out of a dump so stamped digests stay stable) or a SUBSTRATE
    precondition the task relies on; ``docs/task-authoring.md`` §3.3 holds its
    rules.
    """

    model_config = ConfigDict(extra='forbid')

    pattern: str | None = None
    expect: Literal['present', 'absent'] | None = None
    paths: list[str] = Field(default_factory=list)
    script: str | None = None
    args: list[str] = Field(default_factory=list)
    timeout_secs: int | None = None
    premise: CheckPremise | None = None
    role: CheckRole = PRODUCER

    @model_serializer(mode='wrap')
    def _omit_default_annotations(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        dumped = handler(self)
        if self.premise is None:
            dumped.pop(_PREMISE_FIELD, None)
        if self.role == PRODUCER:
            dumped.pop(ROLE_FIELD, None)
        return dumped


MechanicalCheckKind = Literal['grep', 'script', 'path']


class DeliveredCheckMeta(CheckFieldsBase):
    """A single ``metadata.delivered_checks`` entry (PRD §Contract).

    The model of the ``metadata.delivered_checks`` slice:
    ``commit_planning``'s per-capability copy of a sidecar
    ``shared/src/shared/capability_manifest.py::DeliveredCheck``, minus the ``'manual'`` kind (a
    manual check is never copied to metadata — it stays sidecar-only and
    excluded from the automated gate) plus a required ``name`` (the
    capability name, so a gate-failure escalation can name which capability
    failed). Shares the sidecar check's descriptor fields (via
    :class:`CheckFieldsBase`) and per-kind cross-field validation (via
    :func:`check_kind_conditional_fields`).

    This ``kind`` Literal is the definition of "mechanical" — see
    :data:`MECHANICAL_CHECK_KINDS`, which derives from it.

    Shares the sidecar check's limits too: passing this model says the
    entry is well-SHAPED, not that it can ever change verdict. The
    authoring-time polarity rules that catch the un-satisfiable shapes live in
    :mod:`shared.delivered_check_polarity` and run against these entries in
    ``commit_planning`` and ``stamp_capability_manifests`` (task 3500).
    """

    name: str = Field(min_length=1)
    kind: MechanicalCheckKind

    @model_validator(mode='after')
    def _check_fields(self) -> DeliveredCheckMeta:
        check_kind_conditional_fields(
            model_name='DeliveredCheckMeta',
            kind=self.kind,
            pattern=self.pattern,
            expect=self.expect,
            paths=self.paths,
            script=self.script,
            args=self.args,
            timeout_secs=self.timeout_secs,
        )
        return self

    @classmethod
    def predicate_of(cls, raw: Mapping[str, Any]) -> DeliveredCheckMeta:
        """Validate *raw* without its premise: a premise annotates a check and never decides its verdict."""
        return cls.model_validate({k: v for k, v in raw.items() if k != _PREMISE_FIELD})


MECHANICAL_CHECK_KINDS: tuple[MechanicalCheckKind, ...] = get_args(
    DeliveredCheckMeta.model_fields['kind'].annotation
)
"""The check kinds the automated gate evaluates — everything but ``'manual'``.

DERIVED from :class:`DeliveredCheckMeta`'s ``kind`` Literal rather than
restated, because "mechanical" is not an independent concept that happens
to coincide with that vocabulary — it IS that vocabulary, definitionally:
mechanical means "copied into ``metadata.delivered_checks``", and
:class:`DeliveredCheckMeta` is precisely the model of a metadata entry. So
the two can never drift, and adding a kind is a one-place edit.

Deriving from :class:`DeliveredCheckMeta` and not
``shared/src/shared/capability_manifest.py::DeliveredCheck`` is load-bearing:
the latter also carries ``'manual'``, the one kind that must never be copied
into metadata.

The element type is :data:`MechanicalCheckKind`, not ``str``, so a
``kind in MECHANICAL_CHECK_KINDS`` test narrows a sidecar check's
``kind`` to one :class:`DeliveredCheckMeta` accepts.

Consumers: ``shared/src/shared/capability_manifest.py::mechanical_check_entries``
(the per-label copy that ``fused-memory``'s ``manifest_stamping`` and
``manifest_resync`` share) and
``scripts/audit_combine_gate_marker_loss.py``'s sweep. The stamper and
that sweep previously hand-kept their own copy of the tuple.
"""


class DeliveredChecksStamp(BaseModel):
    """``metadata.delivered_checks_stamp``: the base the manifest re-sync merges from.

    Written in the same ``update_task`` call as ``delivered_checks``.
    ``sidecar_digest`` is ``shared/src/shared/capability_manifest.py::checks_digest``
    of the label's mechanical sidecar entries before polarity screening,
    ``copied_digest`` of the list
    actually written, and ``main_at_stamp`` the commit ``main`` resolved to
    then, which lets the re-sync tell a lagging main from an edited one. The
    rule is ``fused-memory/src/fused_memory/server/manifest_resync.py``.
    """

    model_config = ConfigDict(frozen=True, extra='forbid')

    sidecar: str
    label: str
    sidecar_digest: str
    copied_digest: str
    main_at_stamp: str
