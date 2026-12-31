"""The doubles at the seams of the rollout world: the candidate, both readers, the judge's client and a warm renderer.

Used by ``tests/triage_rollout_harness.py``. The candidate and the readers
answer from a marker in the note text, so a test says in a write what each of
them will make of it. The renderer is the deployed one, already started.
"""

from __future__ import annotations

import contextlib
import json
import subprocess
import sys
import tempfile
import types
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

import pytest
from _fm_polling import poll_until
from _sdk_client_stubs import sdk_client_double
from _triage_audit_fixtures import fill, question_of
from _triage_writer_fixtures import EXTENSION, SEPARATE, CheckTransport, Hook
from df_pytest_child_env import workspace_child_env

from fused_memory.llm.openai_responses import ResponsesReply, TokenUsage
from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.triage_audit_render import RendererCommand
from fused_memory.maintenance.triage_readers import ReaderId, ReaderReply
from fused_memory.server.triage_candidate import Check
from fused_memory.server.write_triage_judge import CANDIDATE_ID_KEY, VERDICT_KEY

# ---------------------------------------------------------------------------
# The transports: each answers from a marker in the note text.
# ---------------------------------------------------------------------------


class Candidate(StrEnum):
    """What the candidate answers on an amendment, by the marker its text carries."""

    KEEP = 'keep'
    VETO = 'veto'
    PREVIEW = 'veto-preview'

    @property
    def marker(self) -> str:
        return f'[candidate:{self.value}]'


_CANDIDATE_BODIES: Mapping[Candidate, Mapping[Check, Mapping[str, Any]]] = {
    Candidate.KEEP: {**SEPARATE, Check.SHARED_CLAIM: {'shared': 'the key', 'relation': 'same', 'separation': 5}},
    Candidate.VETO: SEPARATE,
    Candidate.PREVIEW: EXTENSION,
}


class MarkedCandidate:
    """The candidate transport: each check answers for the :class:`Candidate` marker in the pair it is asked about.

    *fault* is raised in place of every answer while it is set, and *on_call*
    runs inside each call before it answers, so a test can stop the epoch
    mid-decision. *calls* counts the checks asked.
    """

    def __init__(self) -> None:
        self._answers = {candidate: CheckTransport(bodies) for candidate, bodies in _CANDIDATE_BODIES.items()}
        self.fault: BaseException | None = None
        self.on_call: Hook | None = None
        self.calls = 0

    async def __call__(self, *, user_content: str, **request: Any) -> ResponsesReply:
        self.calls += 1
        if self.on_call is not None:
            await self.on_call()
        if self.fault is not None:
            raise self.fault
        (candidate,) = [candidate for candidate in Candidate if candidate.marker in user_content]
        return await self._answers[candidate](user_content=user_content, **request)


def useful_marker(reader: ReaderId) -> str:
    return f'[useful-to:{reader.value}]'


#: Each frozen question's reply, in the placeholder form ``_triage_audit_fixtures.fill`` completes.
_READER_REPLIES: Mapping[str, str] = {
    'membership': '{"verdicts": [{"id": "{{ITEM_ID}}", "verdict": "RELATED", "reason": "synthetic"}]}',
    'harm': '{"id": "{{ITEM_ID}}", "home": "YES", "conflict": "NO", "loss": "NO", "reason": "synthetic"}',
    'rendered': (
        '{"id": "{{ITEM_ID}}", "missing_detail": "NO", "previews": "{{PREVIEWS:USEFUL}}", "reason": "synthetic"}'
    ),
}


class MarkedReader:
    """One blind reader's transport: a separated link was wrong unless the note is marked useful to this reader.

    *fault* is raised in place of every answer while it is set.
    """

    def __init__(self, reader: ReaderId) -> None:
        self._useful = useful_marker(reader)
        self.fault: BaseException | None = None

    async def __call__(
        self, *, model: str, system: str, user: str, max_output_tokens: int, timeout: float,
    ) -> ReaderReply:
        if self.fault is not None:
            raise self.fault
        text = fill(_READER_REPLIES[question_of(system)], user)
        if self._useful in user:
            text = text.replace(f'"{Verdict.RELATED}"', f'"{Verdict.SAME}"')
        return ReaderReply(text, model, TokenUsage(input_tokens=10, output_tokens=5, reasoning_tokens=1), False)


@dataclass
class ScriptedJudge:
    """The judge's provider client: every call answers *verdict* naming *candidate_id*."""

    verdict: str = 'amends'
    candidate_id: str | None = None

    async def create(self, **_request: Any) -> Any:
        return types.SimpleNamespace(
            output_text=json.dumps({VERDICT_KEY: self.verdict, CANDIDATE_ID_KEY: self.candidate_id}),
            usage=types.SimpleNamespace(
                input_tokens=500, output_tokens=40,
                output_tokens_details=types.SimpleNamespace(reasoning_tokens=1),
            ),
            status='completed', incomplete_details=None,
        )

    def client(self) -> Any:
        client = sdk_client_double()
        client.responses.create = self.create
        return client


# ---------------------------------------------------------------------------
# The renderer, warm.
# ---------------------------------------------------------------------------

_RENDERER_SERVER = """
import io, pathlib, socketserver, sys, time
from orchestrator.agents import recorded_recall

HOME = pathlib.Path(sys.argv[1])

class Render(socketserver.StreamRequestHandler):
    def handle(self):
        document = self.rfile.read().decode()
        if (HOME / 'hold').exists():
            (HOME / 'entered').touch()
        while (HOME / 'hold').exists():
            time.sleep(0.01)
        out = io.StringIO()
        code = recorded_recall.main([], stdin=io.StringIO(document), stdout=out, stderr=sys.stderr)
        self.wfile.write(bytes([code]) + out.getvalue().encode())

class Server(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True
    request_queue_size = 64

with Server(str(HOME / 'socket'), Render) as server:
    print('ready', flush=True)
    server.serve_forever()
"""

_RENDERER_CLIENT = """
import socket, sys
connection = socket.socket(socket.AF_UNIX)
connection.connect(sys.argv[1])
connection.sendall(sys.stdin.buffer.read())
connection.shutdown(socket.SHUT_WR)
answer = connection.makefile('rb').read()
sys.stdout.buffer.write(answer[1:])
sys.exit(answer[0] if answer else 70)
"""


class WarmRenderer:
    """``orchestrator.agents.recorded_recall``'s ``main``, served from one process that imported it once.

    *command* is what a survey runs in place of the deployed command: a client
    that passes the document through and exits with the renderer's own code.
    """

    def __init__(self, home: Path) -> None:
        self._home = home
        self.command = RendererCommand(
            argv=(sys.executable, '-S', '-c', _RENDERER_CLIENT, str(home / 'socket')), timeout=120.0,
        )

    @contextlib.contextmanager
    def held(self) -> Iterator[None]:
        """Every render asked for in the block waits until it ends; :meth:`entered` says one is waiting."""
        hold = self._home / 'hold'
        (self._home / 'entered').unlink(missing_ok=True)
        hold.touch()
        try:
            yield
        finally:
            hold.unlink()

    async def entered(self) -> None:
        """Wait until a render is held."""
        await poll_until((self._home / 'entered').exists, timeout=None)


@pytest.fixture(name='renderer', scope='module')
def renderer_fixture() -> Iterator[WarmRenderer]:
    """One warm renderer process for the module's tests."""
    with tempfile.TemporaryDirectory(prefix='fm-render-') as directory:
        home = Path(directory)
        with subprocess.Popen(
            [sys.executable, '-c', _RENDERER_SERVER, str(home)], env=workspace_child_env(),
            stdout=subprocess.PIPE, text=True,
        ) as server:
            try:
                assert server.stdout is not None
                assert server.stdout.readline() == 'ready\n', 'the renderer server did not start'
                yield WarmRenderer(home)
            finally:
                server.terminate()
