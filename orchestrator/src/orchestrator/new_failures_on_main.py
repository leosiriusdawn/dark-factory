"""Which new failures of a merge red to run by themselves on bare main, and when main owns them (task 4585).

Main's baseline is one run, usually the gate pass that landed main's tip, and
its scheduler chose which tests shared a worker. A test that needs a neighbour
can pass there and fail next time, so its absence from the baseline does not
show that the branch broke it. A test run by itself has no neighbours.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from orchestrator.junit_ids import junit_spelling
from orchestrator.main_probe_answer import MainProbeVerdict
from orchestrator.verify_cache.audit_nodes import PytestNode, qualified_test_id

__all__ = [
    'MAX_SUSPECTS',
    'RUNS_ON_MAIN',
    'FailsAlone',
    'Suspect',
    'all_fail_alone',
    'printed_new_failures',
    'reproduction_note',
    'suspects_on_main',
]

#: Each suspect is a pytest process of its own, so a red with more new failures than this is blamed unchecked.
MAX_SUSPECTS: Final = 10
RUNS_ON_MAIN: Final = 2


@dataclass(frozen=True)
class Suspect:
    """A new failure as main can run it: its module and its repo-relative node id."""

    module: str
    node_id: str


#: Whether one run of a suspect by itself on main failed.
FailsAlone = Callable[[Suspect], Awaitable[bool]]


def _by_junit_id(module: str, node_ids: Iterable[str]) -> dict[str, PytestNode]:
    """Each of *node_ids*, read as printed by *module*, under both ids a junit report may give it."""
    by_junit_id: dict[str, PytestNode] = {}
    for node_id in node_ids:
        relative = node_id.removeprefix(f'{module}/')
        printed = PytestNode(module, node_id)
        by_junit_id[junit_spelling(relative)] = printed
        by_junit_id[junit_spelling(f'{module}/{relative}')] = printed
    return by_junit_id


def printed_new_failures(
    new_ids: Collection[str], ids_by_module: Mapping[str, Collection[str]], node_ids: Sequence[str],
) -> tuple[PytestNode, ...]:
    """The junit ids *new_ids*, as the modules in *ids_by_module* reported them, matched to the printed *node_ids*.

    Empty when any of them has no printed node id, or when there are more than MAX_SUSPECTS.
    """
    printed: list[PytestNode] = []
    for module, reported in sorted(ids_by_module.items()):
        printed_as = _by_junit_id(module, node_ids)
        for junit_id in sorted(set(reported).intersection(new_ids)):
            if junit_id not in printed_as or len(printed) == MAX_SUSPECTS:
                return ()
            printed.append(printed_as[junit_id])
    return tuple(printed)


def suspects_on_main(tree: Path, printed: Iterable[PytestNode]) -> tuple[Suspect, ...]:
    """Each of *printed* where *tree*, main's, holds its file; empty when *tree* does not hold one of them."""
    suspects: list[Suspect] = []
    for test in printed:
        node_id = qualified_test_id(tree, test.module, test.test)
        if node_id is None:
            return ()
        suspects.append(Suspect(test.module, node_id))
    return tuple(suspects)


async def all_fail_alone(suspects: Sequence[Suspect], fails_alone: FailsAlone) -> bool:
    """True when there are *suspects* and each fails all RUNS_ON_MAIN runs; the first run that does not fail ends it."""
    for suspect in suspects:
        for _ in range(RUNS_ON_MAIN):
            if not await fails_alone(suspect):
                return False
    return bool(suspects)


def reproduction_note(verdict: MainProbeVerdict) -> str:
    """How to reproduce a break that main's whole suite does not show; '' for any other *verdict*."""
    if not verdict.fails_only_alone:
        return ''
    return '\n'.join((
        f'Main at {verdict.main_sha[:8]} did not fail the tests below in its recorded whole-suite run, but fails each '
        'one, twice, when it runs by itself. Either their result depends on which tests run before them, or something '
        'outside the repo changed since that run. A green suite on main does not by itself refute this. To reproduce, '
        'run each one alone on main:',
        *(f'- {node_id}' for node_id in sorted(verdict.failed_twice_on_main)),
    ))
