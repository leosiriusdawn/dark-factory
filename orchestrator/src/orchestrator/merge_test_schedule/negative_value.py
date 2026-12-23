"""D14's two lists at main's head (task 12430; plans/rotating-merge-test-schedule-prd.md §6.5).

Main's head is planned as one new request (m = e = 1), the way the plan CLI plans a tip
(plan_command.py::_plan_report), but the flake rows come from the caller rather than from a ledger read
that provisions the ledger. List 1 holds the files whose run time exceeds their catch value; list 2 the
files whose flake cost alone exceeds it. Both values come from model.value, the arithmetic's one home: the
catch value with seconds 0 and no flake rate, the flake cost as the drop the flake rate makes in it.
"""
from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from orchestrator.flake_ledger import FlakeOccurrenceRow
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.ledger_ids import LedgerIdIndex
from orchestrator.merge_test_schedule.model import FileClass, ModelFit, Prices, file_class, value
from orchestrator.merge_test_schedule.plan import ScheduleUnavailable, ScheduleUnavailableReason
from orchestrator.merge_test_schedule.state import ScheduleStore, read_snapshot, schedule_db_path
from orchestrator.verify_cache.audit_nodes import PytestNode, parse_node
from orchestrator.verify_plan import effective_merge_module_configs

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

#: The longest first list D14 shows.
LIST_CAP = 20

_REQUEST_ID = 'negative-value-readout'


@dataclass(frozen=True)
class NegativeValueEntry:
    """One listed file: its catch value at m = e = 1, and either its excess run time or its flake cost."""

    path: str
    cls: FileClass
    seconds: float
    catch_value: float
    #: seconds - catch value, set on list 1's entries.
    excess: float | None
    #: flake rate x K x U, set on list 2's entries.
    flake_cost: float | None
    #: The open de-flake task of a test in the file, or None for no owner.
    owner: str | None


@dataclass(frozen=True)
class NegativeValueLists:
    head: str
    #: List 1, ranked by excess, ties by path, capped.
    run_longer_than_value: tuple[NegativeValueEntry, ...]
    #: How many files list 1 holds before the cap.
    run_longer_total: int
    #: List 2, every file, ranked by flake cost over catch value, ties by path.
    flake_costlier_than_value: tuple[NegativeValueEntry, ...]


def _node(test_id: str) -> str:
    """The node part of a ledger id: what follows its ``.py`` segment, in either of ledger_ids.py's shapes."""
    parts = test_id.split('::')
    at = next((n for n, part in enumerate(parts) if part.endswith('.py')), len(parts) - 1)
    return '::'.join(parts[at + 1:])


class OpenDebtOwners:
    """Open flake debts' owners, each debt matched to the files its ledger id names (LedgerIdIndex, either id
    shape) and to its node there: the one owner policy D14's lists and the readout's subset-failures mark share.
    Where several debts match, the smallest owner id wins."""

    def __init__(self, paths: Iterable[str], open_owners: Mapping[str, str]) -> None:
        self._index = LedgerIdIndex(paths)
        self._by_node: dict[tuple[str, str], str] = {}
        for test_id, owner in sorted(open_owners.items()):
            node = _node(test_id)
            for path in self._index.files_of(test_id):
                self._by_node[path, node] = min(self._by_node.get((path, node), owner), owner)

    def of_file(self, path: str) -> str | None:
        """The owner of any open debt on a test in *path*."""
        return min((owner for (file, _node), owner in self._by_node.items() if file == path), default=None)

    def of_test(self, test_id: str) -> str | None:
        """The owner of an open debt on the test *test_id* names, matched at its file and node."""
        node = _node(test_id)
        return min(
            (self._by_node[path, node] for path in self._index.files_of(test_id) if (path, node) in self._by_node),
            default=None,
        )


def replay_test_files(test_id: str) -> tuple[str, ...]:
    """The repo-relative files a replay's failing id (replay.py writes ``<module>::<node id>``, a PytestNode)
    can name: its module-rooted and its tree-rooted reading (PytestNode.repo_nodeids); none for another id."""
    node = parse_node(test_id)
    if not isinstance(node, PytestNode):
        return ()
    return tuple(nodeid.partition('::')[0] for nodeid in node.repo_nodeids)


def _owners(paths: Sequence[str], open_owners: Mapping[str, str]) -> dict[str, str]:
    """Each file's owner: the smallest owner id among the open debts whose test id names it."""
    owners = OpenDebtOwners(paths, open_owners)
    return {path: owner for path in paths if (owner := owners.of_file(path)) is not None}


def _tree_at(head: str) -> TestedTree:
    """A one-member tree whose root and member are *head*: one new request on a main that is its own base."""
    own = TreeMember(request_id=_REQUEST_ID, task_id=_REQUEST_ID, merge_commit=head, tip=None, own=True)
    return TestedTree(base_commit=head, root_commit=head, members=(own,))


def negative_value_lists(
    project_root: Path,
    config: OrchestratorConfig,
    fit: ModelFit,
    flake_rows: Sequence[FlakeOccurrenceRow],
    open_owners: Mapping[str, str],
    now: datetime,
    *,
    cap: int = LIST_CAP,
) -> NegativeValueLists | ScheduleUnavailable:
    """D14's lists at main's head; synchronous, so call it with no running event loop. Reads only."""
    schedule = config.merge_test_schedule
    git = GitCli(project_root, config.git.main_branch)
    head = git.main_head()
    if head is None:
        return ScheduleUnavailable(ScheduleUnavailableReason.TIP_UNRESOLVED, f'{git.main_ref} does not resolve')
    tree = _tree_at(head)
    modules = effective_merge_module_configs(config, list(config.module_configs_or_empty.values()))
    snapshot = asyncio.run(read_snapshot(
        ScheduleStore(schedule_db_path(project_root)), git, flake_rows, tree, 0, modules, frozenset(), False, now,
        config=schedule,
    ))
    if isinstance(snapshot, ScheduleUnavailable):
        return snapshot
    params = schedule.schedule_params()
    owners = _owners([state.path for state in snapshot.files], open_owners)
    longer: list[NegativeValueEntry] = []
    flaky: list[NegativeValueEntry] = []
    for state in snapshot.files:
        cls = file_class(state.changed, state.gate_only, state.last_red_at, state.guard, now, params)
        seconds = fit.seconds.get(state.path, 0.0)
        catch = _value(cls, fit, params.prices, None)
        if seconds > catch:
            longer.append(NegativeValueEntry(state.path, cls, seconds, catch, seconds - catch, None, owners.get(state.path)))
        rate = None if fit.flake_rate is None else fit.flake_rate.get(state.path)
        flake_cost = None if rate is None else catch - _value(cls, fit, params.prices, rate)
        if flake_cost is not None and flake_cost > catch:
            flaky.append(NegativeValueEntry(state.path, cls, seconds, catch, None, flake_cost, owners.get(state.path)))
    longer.sort(key=lambda entry: (-(entry.excess or 0.0), entry.path))
    flaky.sort(key=lambda entry: (-((entry.flake_cost or 0.0) - entry.catch_value), entry.path))
    return NegativeValueLists(
        head=head,
        run_longer_than_value=tuple(longer[:cap]),
        run_longer_total=len(longer),
        flake_costlier_than_value=tuple(flaky),
    )


def _value(cls: FileClass, fit: ModelFit, prices: Prices, flake_rate: float | None) -> float:
    """model.value for one new request on a file covered one member back (m = e = 1), at zero seconds."""
    return value(cls, 0.0, flake_rate, 1, 1, fit, prices)
