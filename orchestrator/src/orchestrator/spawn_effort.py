"""orchestrator.spawn_effort — the reasoning effort a /spawn session runs at.

The closed level set is the one ``claude --effort`` accepts. On the T3 lane a
level travels as one option inside the thread's ``modelSelection``, under the
id T3's ``orchestrator_capabilities`` catalogue gives that model's effort
option. The id differs by provider (:data:`EFFORT_OPTION_IDS`), and the
catalogue renders an option as ``{id, values, default?}`` only, so the id is
the one thing that marks an option as the effort.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any


class EffortLevel(StrEnum):
    LOW = 'low'
    MEDIUM = 'medium'
    HIGH = 'high'
    XHIGH = 'xhigh'
    MAX = 'max'


_LEVEL_RANK = {level.value: rank for rank, level in enumerate(EffortLevel)}


def in_level_order(levels: Iterable[str]) -> list[str]:
    """*levels* from low to max, any outside the closed set last."""
    return sorted(levels, key=lambda level: (_LEVEL_RANK.get(level, len(_LEVEL_RANK)), level))


CLAUDE_EFFORT_OPTION_ID = 'effort'

EFFORT_OPTION_IDS: tuple[str, ...] = (CLAUDE_EFFORT_OPTION_ID, 'reasoningEffort', 'thought_level')
"""The ids T3 lists a model's effort option under: Claude's, Codex's, and an ACP agent's ``thought_level`` (e.g. Antigravity)."""


@dataclass(frozen=True)
class EffortChoice:
    """A level to send to T3 and read back, both under one option id.

    The id has no default: a checked choice takes the id the catalogue lists
    (:meth:`ListedEffort.choose`), and the unchecked guess says so
    (:meth:`unverified`).
    """

    level: EffortLevel
    option_id: str

    @classmethod
    def unverified(cls, level: EffortLevel) -> EffortChoice:
        """*level* under Claude's ``effort`` id, unchecked: for a Claude instance the catalogue gave no effort option for.

        Only a Claude instance honours that id. Another provider ignores it
        yet echoes it back, so the read-back would hold the level while the
        thread runs at the provider's default effort.
        """
        return cls(level, CLAUDE_EFFORT_OPTION_ID)

    def __post_init__(self) -> None:
        if self.option_id not in EFFORT_OPTION_IDS:
            raise ValueError(
                f'{self.option_id!r} is not an effort option id; T3 lists effort under one of {", ".join(EFFORT_OPTION_IDS)}'
            )

    def option(self) -> dict[str, str]:
        """The level as one entry of a T3 ``modelSelection.options`` list."""
        return {'id': self.option_id, 'value': self.level.value}

    def held_by(self, model_selection: object) -> str | None:
        """The level *model_selection* holds under this choice's option id, or None when it holds none."""
        entry = _option_entry(model_selection.get('options') if isinstance(model_selection, Mapping) else None, self.option_id)
        value = entry.get('value') if entry is not None else None
        return value if isinstance(value, str) else None


@dataclass(frozen=True)
class ListedEffort:
    """The effort option ``orchestrator_capabilities`` lists for one model: its id and its levels."""

    option_id: str
    levels: frozenset[str]

    def choose(self, level: EffortLevel) -> EffortChoice | None:
        """*level* under this option's id, or None when the model does not offer it."""
        return EffortChoice(level, self.option_id) if level.value in self.levels else None


def listed_effort(capabilities: object, instance_id: str, model: str) -> ListedEffort | None:
    """The effort option ``orchestrator_capabilities`` lists for *model* on *instance_id*, or None when it lists none.

    *model* is matched by id, else it is the one model listed there: the
    single match of a search for an alias. The model must list exactly one
    option whose id is in :data:`EFFORT_OPTION_IDS`, with text values.
    """
    matched = _matched_model(capabilities, instance_id, model)
    options = matched.get('options') if matched is not None else None
    entries = [
        entry
        for entry in (options if isinstance(options, list) else [])
        if isinstance(entry, Mapping) and entry.get('id') in EFFORT_OPTION_IDS
    ]
    if len(entries) != 1:
        return None
    values = entries[0].get('values')
    if not isinstance(values, list):
        return None
    levels = frozenset(value for value in values if isinstance(value, str))
    return ListedEffort(entries[0]['id'], levels) if levels else None


def listed_driver(capabilities: object, instance_id: str) -> str | None:
    """The ``driverKind`` ``orchestrator_capabilities`` lists *instance_id* under, or None when it lists none.

    T3 lists every provider instance whatever the search matched, so an
    instance listing no model still has its driver.
    """
    provider = _listed_provider(capabilities, instance_id)
    driver = provider.get('driverKind') if provider is not None else None
    return driver if isinstance(driver, str) and driver else None


def _option_entry(options: object, option_id: str) -> Mapping[str, Any] | None:
    entries = options if isinstance(options, list) else []
    return next((entry for entry in entries if isinstance(entry, Mapping) and entry.get('id') == option_id), None)


def _matched_model(capabilities: object, instance_id: str, model: str) -> Mapping[str, Any] | None:
    models = _listed_models(capabilities, instance_id)
    matched = [listed for listed in models if listed.get('id') == model] or (models if len(models) == 1 else [])
    return matched[0] if len(matched) == 1 else None


def _listed_models(capabilities: object, instance_id: str) -> list[Mapping[str, Any]]:
    provider = _listed_provider(capabilities, instance_id)
    models = provider.get('models') if provider is not None else None
    return [listed for listed in models if isinstance(listed, Mapping)] if isinstance(models, list) else []


def _listed_provider(capabilities: object, instance_id: str) -> Mapping[str, Any] | None:
    providers = capabilities.get('providers') if isinstance(capabilities, Mapping) else None
    entries = providers if isinstance(providers, list) else []
    return next(
        (entry for entry in entries if isinstance(entry, Mapping) and entry.get('providerInstanceId') == instance_id),
        None,
    )
