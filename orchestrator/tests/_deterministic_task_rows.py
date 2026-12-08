"""Task-row metadata shapes for deterministic tasks, shared by the landing-evidence suites (task 13052)."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any

PURE_GATE_METADATA: Mapping[str, Any] = MappingProxyType({
    'task_kind': 'deterministic', 'always_escalates': True,
    'execution_class': 'operational',
})
