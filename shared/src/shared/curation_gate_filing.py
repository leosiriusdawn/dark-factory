"""The metadata that files human-only curation work as a gate.

``submit_task`` turns a filing that carries it into a deterministic pure gate,
so no architect is dispatched for work only a curator sitting can do.
Contract: docs/task-authoring.md §4, "Human-only work is a `decision`, never a
normal task", and §8, "The human-curator-gate contract".
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from shared.task_metadata import HUMAN_CURATOR_GATE_KEY

__all__ = ['CURATION_GATE_METADATA']

CURATION_GATE_METADATA: Mapping[str, object] = MappingProxyType(
    {'execution_class': 'decision', HUMAN_CURATOR_GATE_KEY: True},
)
