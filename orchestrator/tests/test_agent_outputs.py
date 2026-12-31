"""What a worker takes out of a finished attempt's workspace, and what it refuses to take (PRD §5.2, §5.3)."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from collections.abc import Callable
from pathlib import Path

import pytest
import pytest_asyncio
from _agent_worker_peer import WorkerHost, worker_host

from orchestrator.agent_outputs import CapturedOutputs, capture_outputs
from orchestrator.agent_protocol import OutputKind, TransportPolicy, pins_of
from orchestrator.agent_workspace import AgentWorkspace
from orchestrator.artifacts import MARKUP_OUTBOX

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

host = worker_host

_ROLE = 'reviewer_comprehensive'
_CREDENTIAL = 'sk-ant-oat01-the-selected-credential'
_EVERY_KIND = set(OutputKind)
_TURN = {'type': 'assistant', 'message': {'role': 'assistant', 'content': [{'type': 'text', 'text': 'ok'}]}}


class _Session:
    """A workspace as a finished review leaves it, and where each of its files is."""

    def __init__(self, workspace: AgentWorkspace, record_dir: Path, into: Path) -> None:
        self.workspace = workspace
        self.into = into
        self.session_id = str(workspace.spec.launch.session_id)
        projects = workspace.config_dir / 'projects' / '-the-lane'
        self.transcript = projects / f'{self.session_id}.jsonl'
        self.subagent = projects / self.session_id / 'subagents' / 'agent-1.jsonl'
        self.verdict = workspace.artifacts.artifact_path(f'verdicts/{_ROLE}.json')
        self.outbox_entry = workspace.artifacts.artifact_path(MARKUP_OUTBOX) / 'verdict-tools' / '1.json'
        self.record = record_dir / 'session-1.jsonl'

    def fill(self) -> None:
        for transcript in (self.transcript, self.subagent):
            transcript.parent.mkdir(parents=True, exist_ok=True)
            transcript.write_text(json.dumps(_TURN) + '\n')
        self.workspace.artifacts.write_verdict(_ROLE, {'role': _ROLE, 'verdict': {'verdict': 'PASS'}})
        self.outbox_entry.parent.mkdir(parents=True)
        self.outbox_entry.write_text('{"record": {}}')
        self.record.write_text('{"kind": "session"}\n')

    def capture(self, policy: TransportPolicy | None = None, **secrets: str) -> CapturedOutputs:
        return capture_outputs(self.workspace, self.into, policy=policy or TransportPolicy(), secrets=secrets)


@pytest_asyncio.fixture
async def session(host: WorkerHost) -> _Session:
    workspace = await host.created()
    context = await workspace.prepare_launch()
    assert context.pytest_record_dir is not None
    session = _Session(workspace, context.pytest_record_dir, host.root / 'outputs')
    session.fill()
    return session


def _reasons(captured: CapturedOutputs) -> dict[OutputKind, str]:
    assert len({omission.kind for omission in captured.omissions}) == len(captured.omissions)
    return {omission.kind: omission.reason for omission in captured.omissions}


def _paths(captured: CapturedOutputs) -> set[str]:
    return {entry.path for entry in captured.entries}


class TestAFinishedReview:
    async def test_every_file_is_copied_under_a_name_that_says_what_it_is(self, session: _Session) -> None:
        os.chmod(session.verdict, 0o640)

        captured = session.capture()

        sid = session.session_id
        assert _paths(captured) == {
            f'transcript/{sid}.jsonl', f'transcript/{sid}/subagents/agent-1.jsonl', f'verdict/{_ROLE}.json',
            'markup_outbox/verdict-tools/1.json', f'pytest_record/{session.record.parent.name}/session-1.jsonl',
        }
        for entry in captured.entries:
            copy = session.into / entry.path
            assert entry.kind.value == entry.path.split('/')[0]
            assert entry.size == copy.stat().st_size
            assert entry.sha256 == hashlib.sha256(copy.read_bytes()).hexdigest()
            assert entry.mode == stat.S_IMODE(copy.stat().st_mode)
        [verdict] = [entry for entry in captured.entries if entry.kind is OutputKind.VERDICT]
        assert verdict.mode == 0o640
        assert (session.into / verdict.path).read_bytes() == session.verdict.read_bytes()
        assert set(captured.covered) == _EVERY_KIND and captured.omissions == ()
        assert captured.head_sha == pins_of(session.workspace.spec).tip_sha

    async def test_capturing_again_gives_the_same_and_keeps_nothing_else(self, session: _Session) -> None:
        first = session.capture()
        (session.into / 'verdict' / 'an-earlier-one.json').write_text('{}')

        assert session.capture() == first
        kept = {str(p.relative_to(session.into)) for p in session.into.rglob('*') if p.is_file()}
        assert kept == _paths(first)

    async def test_no_markup_and_no_tests_is_complete(self, session: _Session) -> None:
        session.outbox_entry.unlink()
        session.record.unlink()

        captured = session.capture()

        assert set(captured.covered) == _EVERY_KIND
        assert {entry.kind for entry in captured.entries} == {OutputKind.TRANSCRIPT, OutputKind.VERDICT}

    async def test_a_session_that_left_no_transcript_or_verdict_says_so(self, session: _Session) -> None:
        session.transcript.unlink()
        session.verdict.unlink()

        captured = session.capture()

        reasons = _reasons(captured)
        assert set(reasons) == {OutputKind.TRANSCRIPT, OutputKind.VERDICT}
        assert session.session_id in reasons[OutputKind.TRANSCRIPT]
        assert _ROLE in reasons[OutputKind.VERDICT]
        assert set(captured.covered) == {OutputKind.MARKUP_OUTBOX, OutputKind.PYTEST_RECORD}


class TestAVerdictIsAboutTheDispatchedRevision:
    @pytest.mark.parametrize(('disturb', 'named'), [
        (lambda s: s.verdict.write_text('PASS'), 'not JSON'),
        (lambda s: s.verdict.write_text('["PASS"]'), 'role'),
        (lambda s: s.verdict.write_text('{"role": "judge", "verdict": {}}'), 'judge'),
        (lambda s: (s.workspace.worktree / 'lib.py').write_text('x = 3\n'), 'lib.py'),
        (lambda s: (s.workspace.worktree / '.git').unlink(), 'checkout'),
    ], ids=['not-json', 'not-an-envelope', 'another-role', 'source-changed', 'checkout-broken'])
    async def test_one_that_is_not_costs_only_the_verdict(
        self, session: _Session, disturb: Callable[[_Session], object], named: str,
    ) -> None:
        disturb(session)

        captured = session.capture()

        reasons = _reasons(captured)
        assert set(reasons) == {OutputKind.VERDICT}
        assert named in reasons[OutputKind.VERDICT]
        assert set(captured.covered) == _EVERY_KIND - {OutputKind.VERDICT}
        assert not any(path.startswith('verdict/') for path in _paths(captured))

    async def test_a_moved_head_is_reported_and_costs_the_verdict(
        self, host: WorkerHost, session: _Session,
    ) -> None:
        base = pins_of(session.workspace.spec).base_sha
        host.in_lane(session.workspace, 'reset', '-q', '--hard', base)

        captured = session.capture()

        assert captured.head_sha == base
        assert base in _reasons(captured)[OutputKind.VERDICT]

    async def test_a_build_leftover_costs_nothing(self, session: _Session) -> None:
        (session.workspace.worktree / 'build.log').write_text('left over')

        assert session.capture().omissions == ()


def _link_out(session: _Session) -> None:
    secret = session.into.with_name('not-yours.json')
    secret.write_text('{"private": true}')
    (session.outbox_entry.parent / 'bad.json').symlink_to(secret)


def _link_a_directory_out(session: _Session) -> None:
    elsewhere = session.into.with_name('elsewhere')
    elsewhere.mkdir()
    (elsewhere / 'not-yours.json').write_text('{"private": true}')
    (session.outbox_entry.parent / 'bad').symlink_to(elsewhere)


class TestOnlyPlainFilesOfTheAttemptAreTaken:
    @pytest.mark.parametrize(('plant', 'named'), [
        (_link_out, 'bad.json'),
        (_link_a_directory_out, 'bad'),
        (lambda s: os.mkfifo(s.outbox_entry.parent / 'bad.json'), 'bad.json'),
        (lambda s: (s.outbox_entry.parent / 'bad.json').write_bytes(b'x' * 5000), 'bad.json'),
        (lambda s: (s.outbox_entry.parent / os.fsdecode(b'bad\xff.json')).write_text('{}'), 'bad?.json'),
    ], ids=['symlink', 'symlinked-directory', 'fifo', 'too-large', 'name-without-text'])
    async def test_a_bad_file_costs_its_kind_and_not_its_neighbours(
        self, session: _Session, plant: Callable[[_Session], object], named: str,
    ) -> None:
        plant(session)

        captured = session.capture(TransportPolicy(max_chunk_bytes=100, max_file_bytes=4000))

        assert set(_reasons(captured)) == {OutputKind.MARKUP_OUTBOX}
        assert named in _reasons(captured)[OutputKind.MARKUP_OUTBOX]
        assert 'markup_outbox/verdict-tools/1.json' in _paths(captured)
        assert not any(b'private' in p.read_bytes() for p in session.into.rglob('*') if p.is_file())

    @pytest.mark.parametrize('replaced', ['the-outbox', 'the-transcripts'])
    async def test_a_kind_whose_directory_leads_out_is_not_followed(self, session: _Session, replaced: str) -> None:
        directory = session.outbox_entry.parent.parent if replaced == 'the-outbox' else session.transcript.parent
        elsewhere = session.into.with_name('elsewhere')
        directory.rename(elsewhere)
        directory.symlink_to(elsewhere)
        kind = OutputKind.MARKUP_OUTBOX if replaced == 'the-outbox' else OutputKind.TRANSCRIPT

        captured = session.capture()

        assert set(_reasons(captured)) == {kind}
        assert kind not in {entry.kind for entry in captured.entries}

    async def test_files_that_together_are_too_much_are_left_out(self, session: _Session) -> None:
        for number in range(3):
            (session.outbox_entry.parent / f'large-{number}.json').write_bytes(b'x' * 3000)

        captured = session.capture(TransportPolicy(
            max_chunk_bytes=100, max_file_bytes=4000, max_artifact_bytes=8000))

        assert 'large-' in _reasons(captured)[OutputKind.MARKUP_OUTBOX]
        assert sum(entry.size for entry in captured.entries) <= 8000
        assert {OutputKind.VERDICT, OutputKind.TRANSCRIPT} <= set(captured.covered)


class TestASecretStaysHere:
    async def test_the_credential_is_in_no_file_that_is_kept(self, session: _Session) -> None:
        leak = {**_TURN, 'text': f'my token is {_CREDENTIAL}'}
        session.transcript.write_text(json.dumps(leak) + '\n')
        session.workspace.artifacts.write_verdict(_ROLE, {'role': _ROLE, 'summary': _CREDENTIAL})

        captured = session.capture(CLAUDE_CODE_OAUTH_TOKEN=_CREDENTIAL)

        assert set(captured.covered) == _EVERY_KIND
        kept = [*session.into.rglob('*'), *session.workspace.config_dir.rglob('*')]
        assert not any(_CREDENTIAL.encode() in path.read_bytes() for path in kept if path.is_file())
        assert b'<redacted:CLAUDE_CODE_OAUTH_TOKEN>' in session.transcript.read_bytes()

    async def test_a_secret_of_the_workers_own_environment_is_one_too(
        self, session: _Session, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv('A_WORKER_SECRET_TOKEN', 'the-workers-own-secret-value')
        session.record.write_text('{"env": "the-workers-own-secret-value"}\n')

        session.capture()

        assert not any(b'own-secret-value' in p.read_bytes() for p in session.into.rglob('*') if p.is_file())
