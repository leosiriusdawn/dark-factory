"""The commits of one request on an agent host's repository (plans/remote-agent-workers-prd.md §3).

Both repositories are real and git's own ssh transport runs over ``_fake_ssh.py``.
"""

from __future__ import annotations

import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path

import pytest
from _agent_worker_peer import review_spec
from _fake_ssh import CONNECT_REFUSED, FakeSsh, install_fake_ssh
from _git_fixtures import RepoSeed, seed_repo
from _scene_git import commit, git

from orchestrator.agent_execution import RemotePins
from orchestrator.agent_protocol import RequestRef, pins_of
from orchestrator.agent_request_refs import RequestRefs
from orchestrator.gate_deployment import GateUnavailable, SshLink, run_captured

pytestmark = pytest.mark.medium


@dataclass(frozen=True)
class _Project:
    """A project on the workstation, whose task branch is one commit past its main, and its bare copy on the host."""

    checkout: Path
    host_copy: Path
    ssh: FakeSsh
    main: str
    tip: str

    def refs_of(self, request: RequestRef) -> RequestRefs:
        return RequestRefs(SshLink(ssh_host='box', run=run_captured), str(self.host_copy), request)

    def pins(self, **overrides: str) -> RemotePins:
        return pins_of(review_spec(**{'base_sha': self.main, 'tip_sha': self.tip, **overrides}))

    async def publish(self, request: RequestRef, **overrides: str) -> None:
        await self.refs_of(request).publish(self.pins(**overrides), project_root=self.checkout)

    def on_host(self, *args: str) -> str:
        return git(self.checkout, '--git-dir', str(self.host_copy), *args)

    def host_refs(self) -> dict[str, str]:
        listed = self.on_host('for-each-ref', '--format=%(refname) %(objectname)')
        return dict(line.split(' ', 1) for line in listed.splitlines())


def _request(generation: int = 1) -> RequestRef:
    return RequestRef(request_id=uuid.uuid4(), generation=generation)


def _names(request: RequestRef) -> tuple[str, str]:
    prefix = f'refs/df-agent/{request.request_id}-g{request.generation}'
    return f'{prefix}/base', f'{prefix}/tip'


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Project:
    checkout = seed_repo(tmp_path / 'project', RepoSeed(files=(('lib.py', 'x = 1\n'),), message='base'))
    main = git(checkout, 'rev-parse', 'HEAD')
    host_copy = tmp_path / 'host/project.git'
    subprocess.run(['git', 'init', '-q', '--bare', str(host_copy)], check=True)
    git(checkout, 'push', '-q', str(host_copy), 'HEAD:refs/heads/main')
    git(checkout, 'checkout', '-q', '-b', 'task/42')
    tip = commit(checkout, 'the change under review', {'lib.py': 'x = 2\n'})
    return _Project(checkout, host_copy, install_fake_ssh(tmp_path / 'ssh', monkeypatch), main=main, tip=tip)


@pytest.mark.asyncio
class TestPublishing:
    async def test_base_and_tip_arrive_under_the_requests_own_names(self, project: _Project) -> None:
        request, before = _request(), project.host_refs()

        await project.publish(request)

        base, tip = _names(request)
        assert project.host_refs() == {**before, base: project.main, tip: project.tip}
        assert project.on_host('log', '--format=%s', tip).splitlines() == ['the change under review', 'base']
        assert project.on_host('show', f'{tip}:lib.py') == 'x = 2'

    async def test_an_annotated_tag_of_that_history_comes_along(self, project: _Project) -> None:
        git(project.checkout, 'tag', '-a', 'v1', '-m', 'one', project.main)

        await project.publish(_request())

        assert project.on_host('describe', project.tip).startswith('v1-1-g')

    async def test_a_repeat_changes_nothing(self, project: _Project) -> None:
        git(project.checkout, 'tag', '-a', 'v1', '-m', 'one', project.main)
        request = _request()
        await project.publish(request)
        before = project.host_refs()

        await project.publish(request)

        assert project.host_refs() == before

    async def test_requests_and_generations_keep_apart(self, project: _Project) -> None:
        first = _request()
        requests = (first, RequestRef(request_id=first.request_id, generation=2), _request())
        for request in requests[1:]:
            await project.publish(request)

        await project.publish(requests[0], tip_sha=project.main)

        refs = project.host_refs()
        assert [refs[_names(request)[1]] for request in requests] == [project.main, project.tip, project.tip]

    async def test_a_commit_this_workstation_lacks_is_refused(self, project: _Project) -> None:
        before = project.host_refs()

        with pytest.raises(GateUnavailable, match='c' * 40):
            await project.publish(_request(), tip_sha='c' * 40)

        assert project.host_refs() == before

    async def test_a_host_that_cannot_be_reached_is_transport(self, project: _Project) -> None:
        before = project.host_refs()
        project.ssh.refuse((255, CONNECT_REFUSED))

        with pytest.raises(GateUnavailable) as unreachable:
            await project.publish(_request())

        assert unreachable.value.kind == 'transport'
        assert project.host_refs() == before


@pytest.mark.asyncio
class TestDeleting:
    async def test_only_the_requests_own_refs_go(self, project: _Project) -> None:
        before = project.host_refs()
        request, other = _request(), _request()
        await project.publish(request)
        await project.publish(other)

        await project.refs_of(request).delete()

        base, tip = _names(other)
        assert project.host_refs() == {**before, base: project.main, tip: project.tip}

    async def test_refs_that_are_gone_are_no_error(self, project: _Project) -> None:
        before = project.host_refs()

        await project.refs_of(_request()).delete()

        assert project.host_refs() == before

    async def test_a_host_that_cannot_be_reached_keeps_them(self, project: _Project) -> None:
        request = _request()
        await project.publish(request)
        before = project.host_refs()
        project.ssh.refuse((255, CONNECT_REFUSED))

        with pytest.raises(GateUnavailable):
            await project.refs_of(request).delete()

        assert project.host_refs() == before
