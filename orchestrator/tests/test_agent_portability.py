"""Which attempt may leave this machine, and what it takes along (remote-agent-workers-prd.md §2, §3, task 15642)."""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Callable
from typing import Any

import pytest
from _agent_recovery_rig import scene
from _agent_review_scene import ReviewScene, reviews
from _agent_transport_rig import rig, worker_host
from _agent_worker_peer import RELAYING_REVIEWER
from _scene_git import git
from shared.backends import Backend
from shared.billing_mode import BillingMode
from shared.cli_result import AgentResult

from orchestrator.agent_execution import AgentAttemptSpec, AttemptContext, LaunchInputs
from orchestrator.agent_pool import NotPlaced, NotPlacedReason
from orchestrator.agent_portability import Departure, prepare_departure
from orchestrator.agent_protocol import InputKind, TransportPolicy
from orchestrator.agent_worker_profiles import WorkerProfile, profile_named
from orchestrator.agents.write_set import SANDBOX_TOOL_VARS

__all__ = ['reviews', 'rig', 'scene', 'worker_host']

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_REVIEWER = profile_named('reviewer')


class _Preparing:
    """An executor that only prepares the departure."""

    def __init__(self, reviews: ReviewScene, site: dict[str, Any], profile: WorkerProfile) -> None:
        self._site = reviews.site(**site)
        self._profile = profile
        self.answer: Departure | NotPlaced | None = None
        self.launch: LaunchInputs | None = None

    async def execute(self, spec: AgentAttemptSpec, context: AttemptContext) -> AgentResult:
        self.launch = spec.launch
        self.answer = await prepare_departure(
            spec, context, self._site, profile=self._profile, policy=TransportPolicy())
        return AgentResult(success=True, output='')


async def _prepared(
    reviews: ReviewScene, *, site: dict[str, Any] | None = None, profile: WorkerProfile = _REVIEWER, **launch: Any,
) -> tuple[Departure | NotPlaced, LaunchInputs]:
    executor = _Preparing(reviews, site or {}, profile)
    await reviews.launch(executor, role_policy=profile.role, **launch)
    assert executor.answer is not None
    assert executor.launch is not None
    return executor.answer, executor.launch


async def _departs(reviews: ReviewScene, **launch: Any) -> Departure:
    departure, _ = await _prepared(reviews, **launch)
    assert isinstance(departure, Departure), departure
    return departure


async def _stays(reviews: ReviewScene, *naming: str, **launch: Any) -> NotPlaced:
    """Why the attempt stays here, which has to name each of *naming*."""
    refusal, _ = await _prepared(reviews, **launch)
    assert isinstance(refusal, NotPlaced), refusal
    for name in naming:
        assert name in refusal.detail
    return refusal


class TestACleanCheckout:
    @pytest.mark.parametrize('named', ['sha', 'branch'])
    async def test_departs_with_both_commits_and_the_tasks_files(self, reviews: ReviewScene, named: str) -> None:
        checkouts = reviews.scene.rig.host.checkouts
        git(reviews.project, 'branch', 'the-base', checkouts.base)
        reviews.artifacts.write_plan({'task_id': '42', 'title': 't', 'steps': []})

        async def base() -> str:
            return {'sha': checkouts.base, 'branch': 'the-base'}[named]

        departure, launch = await _prepared(reviews, site={'base': base})

        assert isinstance(departure, Departure), departure
        assert (departure.base_sha, departure.tip_sha) == (checkouts.base, checkouts.tip)
        plan = reviews.artifacts.artifact_path('plan.json').read_bytes()
        assert departure.inputs.objects[departure.inputs.manifest.entries[0].sha256] == plan
        assert InputKind.PLAN in {entry.kind for entry in departure.inputs.manifest.entries}
        assert departure.launch == launch

    async def test_may_hold_ignored_files_and_its_lanes_own_directory(self, reviews: ReviewScene) -> None:
        (reviews.project / '.git/info/exclude').write_text('build/\n')
        (reviews.checkout / 'build').mkdir()
        (reviews.checkout / 'build/out.o').write_text('made here')
        assert (reviews.checkout / '.task').is_dir()
        await _departs(reviews)

    async def test_may_have_a_submodule_nobody_initialised(self, reviews: ReviewScene) -> None:
        _add_gitlink(reviews)
        await _departs(reviews)


def _add_gitlink(reviews: ReviewScene) -> None:
    tip = reviews.scene.rig.host.checkouts.tip
    git(reviews.checkout, 'update-index', '--add', '--cacheinfo', f'160000,{tip},vendored')
    (reviews.checkout / 'vendored').mkdir()
    git(reviews.checkout, 'commit', '-q', '-m', 'vendor something')


def _stage(reviews: ReviewScene) -> str:
    (reviews.checkout / 'lib.py').write_text('x = 3\n')
    git(reviews.checkout, 'add', 'lib.py')
    return 'lib.py'


def _edit(reviews: ReviewScene) -> str:
    (reviews.checkout / 'lib.py').write_text('x = 3\n')
    return 'lib.py'


def _delete(reviews: ReviewScene) -> str:
    (reviews.checkout / 'lib.py').unlink()
    return 'lib.py'


def _add(reviews: ReviewScene) -> str:
    (reviews.checkout / 'a new file.py').write_text('y = 1\n')
    return 'a new file.py'


@pytest.mark.parametrize('soil', [_stage, _edit, _delete, _add])
async def test_work_that_no_commit_holds_keeps_it_here(
    reviews: ReviewScene, soil: Callable[[ReviewScene], str],
) -> None:
    assert (await _stays(reviews, soil(reviews))).reason is NotPlacedReason.DIRTY


class TestWhatNoWorkerCanDo:
    @pytest.mark.parametrize(('launch', 'named'), [
        ({'resume_session_id': 'an-earlier-session'}, 'resume_session_id'),
        ({'canon_root': '/build/canon'}, '/build/canon'),
        ({'site': {'pooled': True}}, 'lane pool'),
        ({'backend': Backend.CODEX}, 'backend'),
        ({'billing': BillingMode.API}, 'billing'),
        ({'sandbox_modules': None}, 'sandboxed'),
        ({'oauth_token': None}, 'credential'),
    ], ids=lambda value: value if isinstance(value, str) else '')
    async def test_keeps_it_here(self, reviews: ReviewScene, launch: dict[str, Any], named: str) -> None:
        assert (await _stays(reviews, named, **launch)).reason is NotPlacedReason.UNSUPPORTED

    async def test_an_initialised_submodule(self, reviews: ReviewScene) -> None:
        _add_gitlink(reviews)
        git(reviews.project, 'clone', '-q', str(reviews.project), str(reviews.checkout / 'vendored'))
        assert (await _stays(reviews, 'vendored')).reason is NotPlacedReason.UNSUPPORTED

    async def test_an_input_that_may_not_be_sent(self, reviews: ReviewScene) -> None:
        plan = reviews.artifacts.artifact_path('plan.json')
        plan.unlink(missing_ok=True)
        plan.symlink_to('/etc/hostname')
        assert (await _stays(reviews, 'plan.json')).reason is NotPlacedReason.UNSUPPORTED

    @pytest.mark.parametrize('broken', ['git', 'base'])
    async def test_a_checkout_git_cannot_read(self, reviews: ReviewScene, broken: str) -> None:
        async def base() -> str:
            raise RuntimeError('nobody knows the base')
        if broken == 'git':
            (reviews.checkout / '.git').write_text('gitdir: /nowhere\n')
            refusal = await _stays(reviews)
        else:
            refusal = await _stays(reviews, 'nobody knows the base', site={'base': base})
        assert refusal.reason is NotPlacedReason.UNSUPPORTED


_CENTRAL = {
    'fused-memory': {'type': 'http', 'url': 'http://127.0.0.1:8002/mcp'},
    'escalation': {'type': 'http', 'url': 'http://127.0.0.1:8102/mcp', 'headers': {'X-Identity': 'the-header-value'}},
}


class TestASessionWithCentralTools:
    async def test_departs_when_its_own_configuration_says_where_they_are(self, reviews: ReviewScene) -> None:
        await _departs(reviews, profile=RELAYING_REVIEWER, mcp_config={'mcpServers': _CENTRAL})

    @pytest.mark.parametrize('missing', sorted(_CENTRAL))
    @pytest.mark.parametrize('instead', [None, {'command': 'a-server', 'args': []}], ids=['none', 'stdio'])
    async def test_stays_when_one_of_them_cannot_be_reached_from_here(
        self, reviews: ReviewScene, missing: str, instead: dict[str, Any] | None,
    ) -> None:
        servers = {name: entry for name, entry in _CENTRAL.items() if name != missing}
        if instead is not None:
            servers[missing] = instead
        refusal = await _stays(reviews, missing, profile=RELAYING_REVIEWER, mcp_config={'mcpServers': servers})
        assert refusal.reason is NotPlacedReason.UNSUPPORTED
        assert 'the-header-value' not in refusal.detail

    async def test_stays_when_it_has_no_configuration(self, reviews: ReviewScene) -> None:
        refusal = await _stays(reviews, 'fused-memory', profile=RELAYING_REVIEWER, mcp_config=None)
        assert refusal.reason is NotPlacedReason.UNSUPPORTED

    async def test_stays_when_it_sees_a_tool_without_a_policy(self, reviews: ReviewScene) -> None:
        unpoliced = 'mcp__fused-memory__get_tasks'
        role = dataclasses.replace(
            RELAYING_REVIEWER.role, allowed_tools=[*RELAYING_REVIEWER.role.allowed_tools, unpoliced])
        refusal = await _stays(
            reviews, unpoliced, profile=dataclasses.replace(RELAYING_REVIEWER, role=role),
            mcp_config={'mcpServers': _CENTRAL})
        assert refusal.reason is NotPlacedReason.UNSUPPORTED


class TestTheEnvironment:
    async def test_the_clis_settings_travel(self, reviews: ReviewScene) -> None:
        settings = {'MCP_TIMEOUT': '90000', 'CLAUDE_CODE_MESSAGES_PROMPT_CACHE_TTL': '5m'}
        departure, launch = await _prepared(reviews, env=settings)
        assert isinstance(departure, Departure), departure
        assert departure.launch.spawn_env == {**launch.spawn_env, **settings}

    async def test_what_the_worker_makes_itself_is_left_behind(self, reviews: ReviewScene) -> None:
        assert SANDBOX_TOOL_VARS
        departure, launch = await _prepared(reviews, env=dict.fromkeys(SANDBOX_TOOL_VARS, '/here/cache'))
        assert isinstance(departure, Departure), departure
        assert departure.launch == launch

    async def test_anything_else_is_refused_by_name_alone(
        self, reviews: ReviewScene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.DEBUG):
            refusal = await _stays(reviews, 'ANTHROPIC_BASE_URL', env={'ANTHROPIC_BASE_URL': 'https://secret.example'})
        assert refusal.reason is NotPlacedReason.UNSUPPORTED
        assert 'secret.example' not in refusal.detail + caplog.text
