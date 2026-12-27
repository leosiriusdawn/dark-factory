"""The rider pass briefing: ``BriefingAssembler.build_rider_offer_prompt`` (plans/followup-riders-prd.md §4.3)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
from _roles_helpers import tool_is_granted
from shared.followup_items import FollowupItem
from shared.rider_ledger import RiderMode

from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.agents.roles import ARCHITECT
from orchestrator.artifacts import TaskArtifacts
from orchestrator.mcp import plan_tools
from orchestrator.mcp.markup_sink import MarkupChannels
from orchestrator.plan_riders import ARCHITECT_DECLINE_REASONS, DECLINE_REASONS
from orchestrator.riders import RiderOffer

A, B, C = 'pkg/a.py', 'pkg/b.py', 'pkg/c.py'
_FORBIDDEN = '## Forbidden for this pass'
TASK: dict[str, Any] = {
    'id': '8500', 'title': 'Host title', 'description': 'Host description',
    'metadata': {'files': ['declared/only_in_metadata.py']},
}


def _step(step_id: str, description: str, **extra: Any) -> dict[str, Any]:
    return {'id': step_id, 'type': 'impl', 'description': description, 'status': 'pending', 'commit': None, **extra}


PLAN: dict[str, Any] = {
    'task_id': '8500', 'title': 'Host title', 'analysis': 'a', 'files': [A, B], 'prerequisites': [],
    'steps': [_step('step-1', 'the host work'), _step('step-9', 'earlier rider work', rider_id=8599)],
}


def _offer(rider_id: int, **changes: Any) -> RiderOffer:
    fields: dict[str, Any] = {
        'rider_id': rider_id, 'rank': 1, 'keys': frozenset({'pkg'}), 'files': (A, C), 'relation': 'sibling',
        'declines': 0, 'title': f'Rider title {rider_id}', 'description': f'Rider description {rider_id}', 'items': (),
    }
    return RiderOffer(**{**fields, **changes})


OFFERS = (
    _offer(8601, declines=2, items=(
        FollowupItem(key='k1', summary='First observation', files=(A,), origin_task='501'),
        FollowupItem(key='k2', summary='Second observation', files=(C,), origin_task='501'),
    )),
    _offer(8602, rank=2, files=(B,), relation='none', description=''),
)


async def _build(briefing: BriefingAssembler) -> str:
    return await briefing.build_rider_offer_prompt(TASK, PLAN, OFFERS, context='')


def _offer_block(prompt: str, rider_id: int) -> str:
    blocks = re.split(r'^### ', prompt, flags=re.MULTILINE)
    [block] = [block for block in blocks if block.startswith(f'Rider {rider_id}')]
    return block


@pytest.mark.asyncio
class TestRiderOfferPrompt:
    async def test_it_shows_the_plan_and_never_the_tasks_declared_files(self, briefing: BriefingAssembler) -> None:
        prompt = await _build(briefing)

        assert 'Host title' in prompt and 'Host description' in prompt
        assert 'declared/only_in_metadata.py' not in prompt
        assert f'- `{A}`' in prompt and f'- `{B}`' in prompt

    async def test_rider_steps_are_tagged_and_follow_the_hosts(self, briefing: BriefingAssembler) -> None:
        prompt = await _build(briefing)

        host, rider = (
            next(line for line in prompt.splitlines() if text in line) for text in ('the host work', 'earlier rider work')
        )
        assert '[rider ' not in host
        assert '[rider 8599]' in rider
        assert prompt.index(host) < prompt.index(rider)

    async def test_each_offer_shows_what_the_architect_judges_it_by(self, briefing: BriefingAssembler) -> None:
        block = _offer_block(await _build(briefing), 8601)

        for shown in ('Rider title 8601', 'Rider description 8601', f'`{A}`', f'`{C}`', 'sibling'):
            assert shown in block, shown
        assert re.search(r'1\. .*First observation', block) and re.search(r'2\. .*Second observation', block)
        assert re.search(r'[Dd]eclines so far: 2', block)

    async def test_an_offer_with_no_items_still_shows_its_title(self, briefing: BriefingAssembler) -> None:
        block = _offer_block(await _build(briefing), 8602)

        assert 'Rider title 8602' in block
        assert 'observation' not in block

    async def test_the_reasons_are_the_architects_own(self, briefing: BriefingAssembler) -> None:
        prompt = await _build(briefing)

        assert all(f'`{reason}`' in prompt for reason in ARCHITECT_DECLINE_REASONS)
        assert not any(reason in prompt for reason in DECLINE_REASONS - set(ARCHITECT_DECLINE_REASONS))

    async def test_a_file_the_plan_lacks_is_no_ground_to_decline(self, briefing: BriefingAssembler) -> None:
        """The selector matched lock keys, so a rider may bring a file the plan does not list (PRD §4.3)."""
        accept_rule = (await _build(briefing)).partition('1. **Accept**')[2].partition('2. **Decline**')[0]

        assert "inside the plan's" not in accept_rule
        assert re.search(r"covered by\s+this task's locks", accept_rule)
        assert re.search(r'adds any the\s+plan does not list', accept_rule)

    async def test_it_never_names_the_mode(self, briefing: BriefingAssembler, monkeypatch: pytest.MonkeyPatch) -> None:
        prompts = set()
        for mode in RiderMode:
            monkeypatch.setattr(briefing.config.riders, 'mode', mode)
            prompts.add(await _build(briefing))

        [prompt] = prompts
        assert not re.search(r'\b(mode|observe|shadow)\b', prompt, flags=re.IGNORECASE)
        assert not re.search(r'[`\'"]offer[`\'"]', prompt)

    async def test_every_tool_it_prescribes_is_registered_and_granted(
        self, briefing: BriefingAssembler, tmp_path: Path,
    ) -> None:
        artifacts = TaskArtifacts(tmp_path / 'wt')
        artifacts.init('8500', 'T', 'd')
        server = plan_tools.create_server(artifacts, channels=MarkupChannels.production())
        registry = {tool.name for tool in await server.list_tools()}
        prescribed, heading, forbidden = (await _build(briefing)).partition(_FORBIDDEN)
        assert heading

        named = set(re.findall(r'`(\w+)\(', prescribed))

        assert named == {'add_plan_step', 'accept_rider', 'decline_rider', 'confirm_plan'}
        assert named <= registry
        assert all(tool_is_granted(f'mcp__plan-tools__{name}', set(ARCHITECT.allowed_tools)) for name in named)
        assert '`create_plan`' in forbidden and 'report_' in forbidden
