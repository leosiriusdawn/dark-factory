"""Which new failures of a merge red to run by themselves on bare main, and when main owns them (task 4585).

Main's baseline is one run, usually the gate pass that landed main's tip, and
its scheduler chose which tests shared a worker. A test that needs a neighbour
can pass there and fail next time, so its absence from the baseline does not
show that the branch broke it. A test run by itself has no neighbours.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from orchestrator.junit_ids import junit_spelling
from orchestrator.main_probe_answer import MainProbeVerdict

__all__ = [
    'MAX_SUSPECTS',
    'RUNS_ON_MAIN',
    'FailsAlone',
    'Suspect',
    'all_fail_alone',
    'reproduction_note',
    'suspects_of',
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


def _by_junit_id(module: str, node_ids: Iterable[str]) -> dict[str, str]:
    """Each of *node_ids*, read as *module*'s and made repo-relative, under both ids a junit report may give it."""
    by_junit_id: dict[str, str] = {}
    for node_id in node_ids:
        relative = node_id.removeprefix(f'{module}/')
        qualified = f'{module}/{relative}'
        by_junit_id[junit_spelling(relative)] = qualified
        by_junit_id[junit_spelling(qualified)] = qualified
    return by_junit_id


def suspects_of(
    new_ids: Collection[str], ids_by_module: Mapping[str, Collection[str]], node_ids: Sequence[str],
) -> tuple[Suspect, ...]:
    """The junit ids *new_ids*, as the modules in *ids_by_module* reported them, matched to the printed *node_ids*.

    Empty when any of them has no printed node id, or when there are more than MAX_SUSPECTS.
    """
    suspects: list[Suspect] = []
    for module, reported in sorted(ids_by_module.items()):
        node_id_of = _by_junit_id(module, node_ids)
        for junit_id in sorted(set(reported).intersection(new_ids)):
            if junit_id not in node_id_of or len(suspects) == MAX_SUSPECTS:
                return ()
            suspects.append(Suspect(module, node_id_of[junit_id]))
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
        'one, twice, when it runs by itself: their result depends on which tests run before them. A green suite on '
        'main does not refute this. To reproduce, run each one alone on main:',
        *(f'- {node_id}' for node_id in sorted(verdict.failed_twice_on_main)),
    ))
