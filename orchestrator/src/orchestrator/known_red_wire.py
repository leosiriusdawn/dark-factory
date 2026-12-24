"""The known-red cover as it crosses to a runner and back: which failing checks a verify may pass over.

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 (K2, K4). The book keeps its own
Cover (merge_lane/known_red.py); a runner, local or remote, sees only a ``WireCover`` and answers
with ``VerifyResult.over_known_red``. Stdlib only, so verify.py and verify_runner.py can import it
without reaching into merge_lane.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

# How many covered checks an event row names before it only counts the rest.
EVENT_CHECKS_CAP = 20


@dataclass(frozen=True)
class CoveredCheck:
    """One known-red test: its module prefix (None for the root module), module-relative id and repo-relative file."""

    module: str | None
    test_id: str
    file: str

    @property
    def node_ids(self) -> frozenset[str]:
        """The printed spellings a pytest run reports this check under: module-relative, and repo-relative for a module."""
        if self.module is None:
            return frozenset({self.test_id})
        return frozenset({self.test_id, f'{self.module}/{self.test_id}'})

    def to_dict(self) -> dict[str, Any]:
        return {'module': self.module, 'test_id': self.test_id, 'file': self.file}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CoveredCheck:
        module = data.get('module')
        return cls(module=None if module is None else str(module), test_id=str(data['test_id']), file=str(data['file']))


def covered_from_wire(items: Iterable[CoveredCheck | Mapping[str, Any]]) -> tuple[CoveredCheck, ...]:
    """*items* as CoveredChecks; the generic result codec hands them back as plain dicts."""
    return tuple(item if isinstance(item, CoveredCheck) else CoveredCheck.from_dict(item) for item in items)


def not_passed_over(node_ids: Iterable[str], passed_over: Iterable[CoveredCheck]) -> list[str]:
    """*node_ids* in order, without any id that is a printed spelling of a check in *passed_over*."""
    spelled = frozenset().union(*(check.node_ids for check in passed_over))
    return [node_id for node_id in node_ids if node_id not in spelled]


@dataclass(frozen=True)
class WireCover:
    """The checks a verify of a tree on *root_sha* may pass over, because main already fails them there."""

    root_sha: str
    checks: tuple[CoveredCheck, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'checks', covered_from_wire(self.checks))

    def to_dict(self) -> dict[str, Any]:
        return {'root_sha': self.root_sha, 'checks': [check.to_dict() for check in self.checks]}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> WireCover:
        return cls(root_sha=str(data['root_sha']), checks=covered_from_wire(data.get('checks') or ()))


def covered_checks_field(checks: Iterable[CoveredCheck], cap: int = EVENT_CHECKS_CAP) -> dict[str, Any]:
    """*checks* rendered for an event row: at most *cap* of them by file and id, and how many more there were."""
    listed = tuple(checks)
    return {
        'checks': [{'file': check.file, 'test_id': check.test_id} for check in listed[:cap]],
        'overflow': max(0, len(listed) - cap),
    }
