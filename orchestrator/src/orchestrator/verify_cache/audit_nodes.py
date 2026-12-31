"""How the verify-cache audit names what failed, and which cache units each name points at.

Every name is ``<module prefix>::<rest>``. A failing pytest test's rest is its module-relative
node id. A red lint or type leg names no test, so its rest is ``__leg__.py::<leg>``: the
``.py::`` is what verify.py::parse_pytest_failures, the lane's failure parse, reads as a node.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from orchestrator.failing_test_owner import MEMBER_SEPARATOR, FailingTest
from orchestrator.verify_evidence import Leg, module_leg_name, per_test_unit_id

NODE_SEPARATOR = MEMBER_SEPARATOR
LEG_FILE = '__leg__.py'

#: The legs a LegNode names: the lint and type legs, whose reds name no test.
LEG_NODE_LEGS = (Leg.LINT, Leg.TYPE)


@dataclass(frozen=True)
class PytestNode:
    """A failing pytest test: the module prefix, then the module-relative pytest node id."""

    module: str
    test: str

    def __str__(self) -> str:
        return f'{self.module}{NODE_SEPARATOR}{self.test}'

    @property
    def repo_nodeids(self) -> tuple[str, str]:
        """The test's node id from the repository root, under a module rooted at its own directory, then at the tree.

        At most one names a real file: tests/repo_guards/test_module_test_path_twins.py fails on a twin.
        """
        return (f'{self.module}/{self.test}', self.test)

    @property
    def unit_ids(self) -> tuple[str, ...]:
        """Every cache unit a replay of this test's verdict is consumed under: its module's test leg, then itself."""
        return (module_leg_name(self.module, Leg.TEST), *(per_test_unit_id(nodeid) for nodeid in self.repo_nodeids))


def qualified_test_id(tree: Path, prefix: str, test: str) -> str | None:
    """*test*, a pytest id printed by module *prefix*, relative to *tree*; None when it names no file there.

    A module rooted at its own directory prints ids relative to it, and one rooted at the tree
    prints them relative to the tree, as ``scripts`` does for ``tests/scripts/...``.
    """
    for nodeid in PytestNode(prefix, test).repo_nodeids:
        if (tree / nodeid.split(NODE_SEPARATOR, 1)[0]).exists():
            return nodeid
    return None


@dataclass(frozen=True)
class LegNode:
    """A red lint or type leg of one module, which names no test."""

    module: str
    leg: Leg

    def __post_init__(self) -> None:
        if self.leg not in LEG_NODE_LEGS:
            raise ValueError(
                f'module {self.module!r}: a leg node names a lint or type leg, not the {self.leg} leg; '
                'a failing test is a PytestNode',
            )

    def __str__(self) -> str:
        return f'{self.module}{NODE_SEPARATOR}{LEG_FILE}{NODE_SEPARATOR}{self.leg}'

    @property
    def unit_ids(self) -> tuple[str, ...]:
        return (module_leg_name(self.module, self.leg),)


AuditNode = PytestNode | LegNode


def parse_node(text: str) -> AuditNode | None:
    """The audit node *text* names, or None for an id the audit never prints."""
    named = FailingTest.parse(text)
    module, rest = named.member, named.node
    if module is None:
        return None
    for leg in LEG_NODE_LEGS:
        if rest == f'{LEG_FILE}{NODE_SEPARATOR}{leg}':
            return LegNode(module, leg)
    return PytestNode(module, rest)
