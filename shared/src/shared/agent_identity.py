"""Parsed caller identity: one grammar for every ``agent_id`` classification.

Contract: ``plans/review-all-s14-shared-leaves-prd.md`` decision 8 and
invariant I5. A caller's ``agent_id`` is self-reported text. Every gate that
classifies it (the recon-stage write gates, the transition authority's actor
class, the house-writer registry) asks :func:`parse_agent_identity`, so one
spelling cannot be RECONCILIATION to one gate and an ordinary caller to the
next. ``recon-stage-<stage>`` and ``reconciliation-stage[-]<stage>`` are both
the RECON_STAGE kind.

The prefix grammar lives once, in :data:`AGENT_KIND_PREFIXES`; the
:class:`~shared.task_transitions.ActorClass` each kind maps to lives once, in
:data:`AGENT_KIND_ACTOR_CLASS`. Agent-facing notes that name a kind set render
it with :func:`describe_agent_kinds` rather than restating the prefixes.

Operator-configured allowlists are a separate question: they stay raw prefix
lists, evaluated with :meth:`AgentIdentity.matches_prefix`.

Stdlib plus ``shared.task_transitions.ActorClass`` only; it imports nothing
that imports it.
"""

from __future__ import annotations

import enum
from collections.abc import Iterable, Set
from dataclasses import dataclass
from types import MappingProxyType

from shared.task_transitions import ActorClass

__all__ = [
    'AGENT_KIND_ACTOR_CLASS',
    'AGENT_KIND_PREFIXES',
    'AgentIdentity',
    'AgentKind',
    'describe_agent_kinds',
    'parse_agent_identity',
    'recon_stage_agent_id',
]


class AgentKind(enum.StrEnum):
    """What family a caller's ``agent_id`` belongs to."""

    RECON_STAGE = 'recon_stage'
    ORCHESTRATOR = 'orchestrator'
    DETERMINISTIC = 'deterministic'
    ESCALATION = 'escalation'
    TASK_AGENT = 'task_agent'
    INTERACTIVE = 'interactive'
    OTHER = 'other'
    """A non-empty id no prefix recognises."""
    ABSENT = 'absent'
    """No id: ``None``, ``''`` or a non-``str``."""


_RECON_STAGE_PREFIX = 'recon-stage-'
_RECON_STAGE_ALIAS_PREFIX = 'reconciliation-stage'

# Ordered, first match wins. A more specific prefix must precede the broader
# one it extends: 'orchestrator-deterministic' before 'orchestrator'.
AGENT_KIND_PREFIXES: tuple[tuple[str, AgentKind], ...] = (
    # The live recon-stage spelling (stages/base.py mints it).
    (_RECON_STAGE_PREFIX, AgentKind.RECON_STAGE),
    # The doc-convention / agent_role spelling ('reconciliation-stage-1',
    # 'reconciliation-stage1'); matched without a trailing dash.
    (_RECON_STAGE_ALIAS_PREFIX, AgentKind.RECON_STAGE),
    ('orchestrator-deterministic', AgentKind.DETERMINISTIC),
    ('orchestrator', AgentKind.ORCHESTRATOR),
    ('harness', AgentKind.ORCHESTRATOR),
    ('steward', AgentKind.ORCHESTRATOR),
    ('escalation', AgentKind.ESCALATION),
    ('claude-task-', AgentKind.TASK_AGENT),
    ('claude-interactive', AgentKind.INTERACTIVE),
)

# Total over AgentKind: every kind has a row, and the check below refuses an
# import that leaves one out. A kind with no stronger claim maps to HUMAN, the
# transition authority's safe-open class (task-status-authority PRD D5), but
# that choice is made per row, not by a fallback.
AGENT_KIND_ACTOR_CLASS: MappingProxyType[AgentKind, ActorClass] = MappingProxyType(
    {
        AgentKind.RECON_STAGE: ActorClass.RECONCILIATION,
        AgentKind.DETERMINISTIC: ActorClass.DETERMINISTIC,
        AgentKind.ORCHESTRATOR: ActorClass.ORCHESTRATOR,
        AgentKind.ESCALATION: ActorClass.ESCALATION,
        AgentKind.TASK_AGENT: ActorClass.HUMAN,
        AgentKind.INTERACTIVE: ActorClass.HUMAN,
        AgentKind.OTHER: ActorClass.HUMAN,
        AgentKind.ABSENT: ActorClass.HUMAN,
    }
)

_UNMAPPED_KINDS = sorted(set(AgentKind) - set(AGENT_KIND_ACTOR_CLASS))
if _UNMAPPED_KINDS:
    raise RuntimeError(
        'INV-2: AGENT_KIND_ACTOR_CLASS must name every AgentKind; missing '
        + ', '.join(repr(kind.value) for kind in _UNMAPPED_KINDS)
    )


@dataclass(frozen=True, slots=True)
class AgentIdentity:
    """A caller's ``agent_id``, parsed.

    ``raw`` is the id exactly as received when it was a ``str`` (``''``
    included), ``None`` otherwise; it is what provenance records. ``recon_stage`` is the stage
    name, and is set exactly when ``kind`` is RECON_STAGE. Every kind but ABSENT
    carries a non-empty ``raw``; ABSENT carries ``None`` or ``''``. Construction
    refuses any other combination.
    """

    raw: str | None
    kind: AgentKind
    recon_stage: str | None = None

    def __post_init__(self) -> None:
        if (self.recon_stage is not None) != (self.kind is AgentKind.RECON_STAGE):
            raise ValueError(
                'INV-2: AgentIdentity.recon_stage must be set exactly when kind is '
                f'{AgentKind.RECON_STAGE.value!r}; got kind={self.kind.value!r}, '
                f'recon_stage={self.recon_stage!r}'
            )
        if self.kind is AgentKind.ABSENT:
            if self.raw not in (None, ''):
                raise ValueError(
                    f'INV-2: AgentIdentity.raw must be None or an empty str when kind is '
                    f'{AgentKind.ABSENT.value!r}; got raw={self.raw!r}'
                )
        elif not isinstance(self.raw, str) or self.raw == '':
            raise ValueError(
                'INV-2: AgentIdentity.raw must be a non-empty str unless kind is '
                f'{AgentKind.ABSENT.value!r}; got kind={self.kind.value!r}, raw={self.raw!r}'
            )

    @property
    def actor_class(self) -> ActorClass:
        """The transition authority's actor class for this caller."""
        return AGENT_KIND_ACTOR_CLASS[self.kind]

    @property
    def is_recon_stage(self) -> bool:
        """True for either recon-stage spelling; implies ``raw`` is a ``str``."""
        return self.kind is AgentKind.RECON_STAGE

    def matches_prefix(self, prefixes: Iterable[str]) -> bool:
        """True iff ``raw`` is a non-empty str starting with one of *prefixes*.

        For operator-configured allowlists, which stay raw prefix lists: an
        allowlisted ``'recon-stage-'`` does not admit ``'reconciliation-stage-1'``.
        """
        raw = self.raw
        return isinstance(raw, str) and raw != '' and any(raw.startswith(p) for p in prefixes)


def parse_agent_identity(agent_id: object) -> AgentIdentity:
    """Parse a self-reported *agent_id*. Never raises.

    A non-``str`` or ``''`` is ABSENT; an id no prefix recognises is OTHER.
    A recon-stage prefix with nothing after it (``'recon-stage-'``,
    ``'reconciliation-stage'``, ``'reconciliation-stage-'``) is still
    RECON_STAGE, with ``recon_stage == ''``: the kind is decided by the prefix
    alone, and the stage is whatever text follows it, unvalidated.
    """
    if not isinstance(agent_id, str):
        return AgentIdentity(raw=None, kind=AgentKind.ABSENT)
    if agent_id == '':
        return AgentIdentity(raw=agent_id, kind=AgentKind.ABSENT)
    for prefix, kind in AGENT_KIND_PREFIXES:
        if not agent_id.startswith(prefix):
            continue
        if kind is AgentKind.RECON_STAGE:
            stage = agent_id[len(prefix) :]
            if prefix == _RECON_STAGE_ALIAS_PREFIX and stage.startswith('-'):
                stage = stage[1:]
            return AgentIdentity(raw=agent_id, kind=kind, recon_stage=stage)
        return AgentIdentity(raw=agent_id, kind=kind)
    return AgentIdentity(raw=agent_id, kind=AgentKind.OTHER)


def recon_stage_agent_id(stage: str) -> str:
    """The canonical agent_id a recon stage writes under: ``recon-stage-<stage>``.

    A ``StrEnum`` member renders as its value.
    """
    return f'{_RECON_STAGE_PREFIX}{str(stage)}'


def describe_agent_kinds(kinds: Set[AgentKind]) -> str:
    """Render the ``agent_id`` population of *kinds* for an agent-facing note.

    Names every prefix of an included kind, and as exclusions the prefixes of
    earlier, excluded rules that an included prefix would otherwise cover
    (``orchestrator-deterministic`` under ``orchestrator``). Raises
    ``ValueError`` when no kind in *kinds* has a prefix (only OTHER and ABSENT,
    or nothing), since such a set has no population to name.
    """
    included: list[str] = []
    excluded: list[str] = []
    for index, (prefix, kind) in enumerate(AGENT_KIND_PREFIXES):
        if kind not in kinds:
            continue
        included.append(prefix)
        for earlier, earlier_kind in AGENT_KIND_PREFIXES[:index]:
            if earlier_kind not in kinds and earlier.startswith(prefix) and earlier not in excluded:
                excluded.append(earlier)
    if not included:
        raise ValueError(
            'describe_agent_kinds: no kind in '
            + repr(sorted(kind.value for kind in kinds))
            + ' has an agent_id prefix to describe'
        )
    note = 'an agent_id starting with any of: ' + ', '.join(f'`{p}`' for p in included)
    if excluded:
        note += ', except one starting with ' + ' or '.join(f'`{p}`' for p in excluded)
    return note
