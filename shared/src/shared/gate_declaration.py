"""C6: the one rule for "is a human gate", read on a task's stored metadata.

A task is a human gate when ``task_kind == 'deterministic'`` and ``always_escalates is True``
(OQ-10/D10): that is what dispatch hands to a human. It is read on the stored shape; a
submission is classified after
``fused-memory/src/fused_memory/middleware/operational_routing_guard.py::inject_operational_routing``. Two
consumers ask a different question and read their own named selectors, never "is a gate":
the blocked-gate audit (:attr:`GateDeclaration.awaits_human_after_deterministic_step`) and the
curator-gate resolution sweep (:attr:`GateDeclaration.carries_curator_resolution_mode`).
Contract: plans/review-all-s10-task-write-contract-metadata-modes-success-signal-and-registry-prd.md
§Contracts C6.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final

__all__ = [
    'CONSOLIDATION_GATE_METADATA_KEY',
    'GATE_DECLARATION_METADATA_KEYS',
    'GateDeclaration',
    'gate_declaration',
]

# x_ re-spelled: shared cannot import fused_memory.memory_metadata.EXPERIMENTAL_KEY_PREFIX;
# fused-memory/tests/test_consolidation_gate.py pins the equality.
CONSOLIDATION_GATE_METADATA_KEY: Final = 'x_recon_consolidation_gate'

GATE_DECLARATION_METADATA_KEYS: Final = (
    'task_kind',
    'always_escalates',
    'before_done',
    'operational_mode',
    'gate_escalated_at',
    CONSOLIDATION_GATE_METADATA_KEY,
)
"""Every metadata key :func:`gate_declaration` reads; a projected row read derives its keys from this."""


@dataclass(frozen=True)
class GateDeclaration:
    """What one task's metadata declares about gating; build it with :func:`gate_declaration`."""

    task_kind: str | None
    always_escalates: object
    has_before_done: bool
    operational_mode: object
    operational_mode_present: bool
    has_gate_escalated_at: bool
    has_gate_block: bool

    @property
    def is_human_gate(self) -> bool:
        """The rule: a deterministic task whose ``always_escalates`` is exactly ``True``."""
        return self.task_kind == 'deterministic' and self.always_escalates is True

    @property
    def is_pure_human_gate(self) -> bool:
        """A human gate with no ``before_done``; one carrying it is act-then-ask, still a gate."""
        return self.is_human_gate and not self.has_before_done

    @property
    def is_curator_gate(self) -> bool:
        """A human gate also carrying ``operational_mode == 'gate'``: the consolidation closure's reading."""
        return self.is_human_gate and self.operational_mode == 'gate'

    @property
    def awaits_human_after_deterministic_step(self) -> bool:
        """The blocked-gate audit's selector (deterministic with mode absent or ``'gate'``, or stamped).

        Never "is a gate".
        """
        declared = self.task_kind == 'deterministic' and (
            not self.operational_mode_present or self.operational_mode == 'gate'
        )
        return declared or self.has_gate_escalated_at

    @property
    def carries_curator_resolution_mode(self) -> bool:
        """The curator-gate resolution sweep's selector: tasks whose ``curator_gate_<id>`` Mem0 key exists.

        Never "is a gate".
        """
        return self.operational_mode == 'gate'


_NO_DECLARATION: Final = GateDeclaration(
    task_kind=None,
    always_escalates=None,
    has_before_done=False,
    operational_mode=None,
    operational_mode_present=False,
    has_gate_escalated_at=False,
    has_gate_block=False,
)


def gate_declaration(metadata: Mapping[str, Any] | None) -> GateDeclaration:
    """Read *metadata*'s stored gate declaration.

    A non-Mapping (``None``, an unparsed JSON string, anything else) declares
    nothing, so a caller holding an ``Any`` gets an answer; parsing JSON is the
    caller's job (fused-memory's ``raw_metadata_dict``).
    """
    if not isinstance(metadata, Mapping):
        return _NO_DECLARATION
    task_kind = metadata.get('task_kind')
    stamp = metadata.get('gate_escalated_at')
    return GateDeclaration(
        task_kind=task_kind if isinstance(task_kind, str) else None,
        always_escalates=metadata.get('always_escalates'),
        has_before_done=bool(metadata.get('before_done')),
        operational_mode=metadata.get('operational_mode'),
        operational_mode_present='operational_mode' in metadata,
        has_gate_escalated_at=isinstance(stamp, str) and bool(stamp),
        has_gate_block=isinstance(metadata.get(CONSOLIDATION_GATE_METADATA_KEY), Mapping),
    )
