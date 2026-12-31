"""Whether a merge-gate pass at main's tip proves a red is not main's, with no probe of main,
and which of those answers a probe audits (task 15697)."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from orchestrator.junit_ids import (
    junit_classname_under,
    junit_container,
    junit_dotted_path,
    junit_id_container,
)

__all__ = ['AUDIT_SAMPLE_PERCENT', 'GatePass', 'skip_is_audited']

#: The share of cleared reds the guard probes anyway, to check the answer.
AUDIT_SAMPLE_PERCENT: Final = 10


def skip_is_audited(task_id: str, attempt: int) -> bool:
    """Whether a red cleared on this attempt is probed all the same: a sha256 sample of the pair."""
    digest = hashlib.sha256('\0'.join((task_id, str(attempt))).encode('utf-8')).hexdigest()
    return int(digest, 16) % 100 < AUDIT_SAMPLE_PERCENT


@dataclass(frozen=True)
class GatePass:
    """What one full-breadth merge-gate pass proved about its tree, test by test.

    A baseline id carries no module, so :meth:`clears` reads it both as
    repo-rooted and as relative to the failing id's module, and lets it cover
    everything under it. That can only over-match, and an over-match costs a
    probe of main, never a wrong answer.
    """

    #: The modules whose junit report the gate collected.
    modules: frozenset[str]
    #: The junit ids it did not see only green: those it skipped, and those that failed before they passed.
    unproven: frozenset[str]

    @classmethod
    def of(
        cls, skipped: Iterable[str] | None, failing_by_module: Mapping[str, Iterable[str]] | None,
    ) -> GatePass | None:
        """The pass of a gate run with these junit vectors; None when they say too little to clear any red."""
        if skipped is None or not failing_by_module:
            return None
        return cls(
            modules=frozenset(failing_by_module),
            unproven=frozenset(skipped).union(*failing_by_module.values()),
        )

    def clears(self, red_modules: frozenset[str], mapped_ids: Sequence[tuple[str, str]]) -> bool:
        """True when *mapped_ids*, each a module and a repo-root node id, account for every module of
        *red_modules*, and main ran each of them green or holds no such test."""
        if {module for module, _ in mapped_ids} != red_modules or not red_modules <= self.modules:
            return False
        unproven = {module: self._unproven_containers(module) for module in red_modules}
        return bool(mapped_ids) and not any(
            junit_classname_under(junit_container(node_id), unproven[module]) for module, node_id in mapped_ids
        )

    def _unproven_containers(self, module: str) -> frozenset[str]:
        as_written = frozenset(junit_id_container(junit_id) for junit_id in self.unproven)
        root = junit_dotted_path(module)
        return as_written | {f'{root}.{container}' for container in as_written}
