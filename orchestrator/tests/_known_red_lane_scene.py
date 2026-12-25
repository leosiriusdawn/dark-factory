"""Known-red lane scenes: deep-chain lanes over a real tmp repo with the known-red book in mode on.

plans/rotating-merge-test-schedule-prd.md §7 rows 18 and 23. Shared by
test_known_red_release_lane.py and test_merge_evidence_readout.py, which reads
the rows these scenes' real producers wrote. ``scenario_18`` runs one request
released by the root control and then passing over T; ``scenario_23`` runs a
batch red on main's T and a member's U that the culprit scan arms and lands.
"""
from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Any

from _batch_state_scene import deep_scene, running, task_request
from _known_red_fakes import ByCheckRunner, make_book
from _merge_lane_fakes import (
    RestartScene,
    TreeAnswer,
    TreeKeyedVerifier,
    TreeScanRunner,
    TreeTest,
    TreeVerdict,
    passes,
    pinned_batch_size,
)
from _scan_scene import T, answers_by_tree, event_rows, holding, red_result, scanning
from shared.merge_evidence import Check, CheckKind

from orchestrator.event_store import EventType
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.culprit_scan import CheckStatus
from orchestrator.merge_lane.known_red import KnownRedBook
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.verify import VerifyResult

__all__ = [
    'T_CHECK',
    'T_FILE',
    'T_LISTED',
    'U',
    'Scenario',
    'on_scene',
    'red_on_t',
    'red_on_t_result',
    'releases',
    'scenario_18',
    'scenario_23',
]

T_FILE = f'orchestrator/{T.split("::")[0]}'
T_CHECK = FileCheck(Check(CheckKind.TEST, None, T), T_FILE)
T_LISTED = {'file': T_FILE, 'test_id': T}
#: A member's own failing test beside main's T (scenario 23).
U = 'tests/test_u.py::test_u'


def red_on_t_result(*more: str) -> VerifyResult:
    """A complete test-failure red on T alone (and *more*): what a cover may subtract from (K4)."""
    return dataclasses.replace(
        red_result(T, *more), category='test_failure', failing_leg_categories=['test_failure'],
        incomplete_causes=[],
    )


def red_on_t(where: TreeTest) -> TreeVerdict:
    """Red on T for every verified tree *where* selects, green otherwise."""
    red = red_on_t_result()
    return lambda files: red if where(files) else passes().result


def on_scene(tmp_path: Path, **overrides: Any) -> RestartScene:
    """A deep-chain scene whose requests carry ``merge_known_red`` mode on."""
    return deep_scene(tmp_path, merge_known_red=MergeKnownRedConfig(mode=KnownRedMode.ON), **overrides)


def releases(scene: RestartScene) -> list[dict[str, Any]]:
    """The data of every ``merge_main_red_release`` row, oldest first."""
    return event_rows(scene, EventType.merge_main_red_release)


@dataclasses.dataclass(frozen=True)
class Scenario:
    """A finished known-red lane scene: its scene, book, requests by task name, outcomes and root control."""

    scene: RestartScene
    book: KnownRedBook
    requests: dict[str, MergeRequest]
    outcomes: dict[str, MergeOutcome]
    control: ByCheckRunner


async def scenario_18(tmp_path: Path) -> Scenario:
    """Request R verified red on T alone, which main fails too: released by the root control, then passes over T."""
    scene = on_scene(tmp_path / 'lane', chain_cap=1)
    book = (await make_book(tmp_path / 'book', mode='on')).book
    control = ByCheckRunner(failing={T})
    request = await task_request(scene, 'R')

    async with running(
        scene, TreeKeyedVerifier(red_on_t(holding('R'))), known_red_book=book, root_control_run=control,
    ) as run:
        run.put(request)
        outcome = await run.run.outcome(request)
    return Scenario(scene, book, {'R': request}, {'R': outcome}, control)


async def scenario_23(tmp_path: Path) -> Scenario:
    """A batch A, B, C, D red on main's T, and on U where it holds C; the scan arms T and convicts C."""
    scene = on_scene(tmp_path / 'lane', chain_cap=4)
    book = (await make_book(tmp_path / 'book', mode='on')).book
    requests = {name: await task_request(scene, name) for name in ('A', 'B', 'C', 'D')}
    red_t_u, red_t = red_on_t_result(U), red_on_t_result()
    verifier = TreeKeyedVerifier(lambda files: red_t_u if holding('C')(files) else red_t)
    t_check, u_check = Check(CheckKind.TEST, None, T), Check(CheckKind.TEST, None, U)
    trees = answers_by_tree({
        'root': TreeAnswer(statuses={t_check: CheckStatus.FAIL}),
        'tip': TreeAnswer(statuses={t_check: CheckStatus.FAIL, u_check: CheckStatus.FAIL}),
        'C': TreeAnswer(statuses={u_check: CheckStatus.FAIL}),
    }, {'C': requests['C'].request_id})
    control = ByCheckRunner(failing={T})

    async with scanning(
        scene, verifier, TreeScanRunner(trees), merge_evidence=pinned_batch_size(4, scan='on'),
        known_red_book=book, root_control_run=control,
    ) as run:
        run.put(*requests.values())
        outcomes = {name: await run.run.outcome(request) for name, request in requests.items()}
    return Scenario(scene, book, requests, outcomes, control)
