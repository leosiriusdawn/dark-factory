"""The overtaken-claim adjudicator's in-process server (PRD fused-recall-relations-and-routes C7).

One ``create_mcp_server`` over a REAL ``MemoryService`` and a REAL task store:

- the memory service is built as ``_link_heal_harness.build_harness`` builds
  one, over :class:`NotesMem0`, a ``FakeMem0`` that also takes ``add_memory``
  writes and answers the declaring-notes scroll; write triage is off;
- the task store is ``_hermetic_task_stack.hermetic_task_stack``'s real
  ``SqliteTaskBackend`` and ``TaskInterceptor``, rooted at a git repository on
  ``main``, which ``known_projects`` maps :data:`PROJECT` to. It also
  registers :data:`OTHER_PROJECT`, whose tasks the same backend files under a
  root of their own, for cross-project links.

:meth:`OvertakenClaimsHarness.tool_caller` is the fake MCP transport, so every
port call runs the server's own tools. :meth:`OvertakenClaimsHarness.census`
is the production ``QdrantDeclaringNotesCensus`` over the fake's scroll.
:class:`ScriptedAsker` stands in for the judge's CLI call.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import subprocess
import uuid
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from _fm_git_repos import _init_git_repo, git_stdout
from _fm_helpers import install_identity_mocks
from _hermetic_task_stack import HermeticTaskStack, hermetic_task_stack
from _link_heal_harness import FakeMem0, in_process_tool_caller
from _out_of_band_task_writes import write_task_out_of_band
from shared.task_timestamp import format_task_timestamp

from fused_memory.backends.landed_files_index import Landing
from fused_memory.maintenance.link_adjudicator import ShardReply
from fused_memory.maintenance.link_heal_store import ToolCaller
from fused_memory.maintenance.overtaken_claim_adjudicator import (
    ClaimShard,
    FileMarkerItem,
    TaskLinkItem,
)
from fused_memory.maintenance.overtaken_claim_candidates import (
    ClaimVerdict,
    QdrantDeclaringNotesCensus,
)
from fused_memory.memory_metadata import FILE_LINKS_KEY, TASK_LINKS_KEY, stamp_declaration
from fused_memory.models.enums import MemoryCategory
from fused_memory.models.scope import Scope
from fused_memory.server.grouped_read import AMENDMENT_KIND, PARENT_ID_KEY
from fused_memory.services.memory_reads import SearchResults
from fused_memory.utils.referent_resolution import parse_declaration

PROJECT = 'dark_factory'
OTHER_PROJECT = 'reify'
COLLECTION_PREFIX = 'overtaken_claims_test'


def as_service_write(arguments: Mapping[str, Any]) -> dict[str, Any]:
    """A recorded ``add_memory`` tool call as ``MemoryService.add_memory`` receives it.

    ``server/tools.py``'s ``add_memory`` forwards ``entities`` verbatim as
    ``declared_referents``; this is the shape ``_code_writer_links`` reads.
    """
    return {
        'content': arguments['content'],
        'metadata': arguments['metadata'],
        'declared_referents': arguments['entities'],
    }


def _declares_a_link(payload: Mapping[str, Any]) -> bool:
    """What the census's Qdrant filter admits: a non-empty task_links or file_links."""
    return bool(payload.get(TASK_LINKS_KEY)) or bool(payload.get(FILE_LINKS_KEY))


class NotesMem0(FakeMem0):
    """``FakeMem0`` that stores ``add`` writes and scrolls a collection for the census."""

    def __init__(self) -> None:
        super().__init__()
        self.added: list[str] = []

    async def add(
        self, content: str, scope: Scope, metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        memory_id = str(uuid.uuid4())
        self.points[(scope.project_id, memory_id)] = {
            **(metadata or {}),
            'data': content,
            'hash': hashlib.md5(content.encode()).hexdigest(),
            'created_at': datetime.now(UTC).isoformat(),
            'user_id': scope.project_id,
        }
        self.added.append(memory_id)
        return {'results': [{'id': memory_id, 'memory': content, 'event': 'ADD'}]}

    async def scroll_collection_pages(
        self, collection_name: str, *, scroll_filter: Any = None,
    ) -> AsyncIterator[Any]:
        for (project_id, memory_id), payload in list(self.points.items()):
            in_collection = Scope(project_id=project_id).mem0_collection_name(COLLECTION_PREFIX)
            if in_collection == collection_name and _declares_a_link(payload):
                yield SimpleNamespace(id=memory_id, payload=dict(payload))


JUDGE_SENTENCE = (
    'The parked merge lane this note describes was released when its blocker landed.'
)


class ScriptedAsker:
    """Records each shard; answers *verdict* with *sentence* for every item, or fails.

    *during* runs inside each call, between judging and writing.
    """

    def __init__(
        self,
        *,
        verdict: ClaimVerdict = ClaimVerdict.OVERTAKEN,
        sentence: str = JUDGE_SENTENCE,
        fail: bool = False,
        during: Callable[[], None] | None = None,
    ) -> None:
        self.shards: list[ClaimShard] = []
        self._verdict = verdict
        self._sentence = sentence
        self._fail = fail
        self._during = during

    @property
    def items(self) -> list[TaskLinkItem | FileMarkerItem]:
        return [item for shard in self.shards for item in shard.items]

    async def __call__(self, shard: ClaimShard) -> ShardReply:
        self.shards.append(shard)
        if self._during is not None:
            self._during()
        if self._fail:
            return ShardReply(success=False, detail='the judge CLI is down')
        return ShardReply(success=True, structured_output={'verdicts': [
            {'id': item.item_id, 'verdict': self._verdict.value, 'sentence': self._sentence}
            for item in shard.items
        ]})


def _mock_graphiti() -> MagicMock:
    graphiti = MagicMock()
    graphiti.search = AsyncMock(return_value=[])
    graphiti.search_nodes = AsyncMock(return_value=[])
    install_identity_mocks(graphiti)
    return graphiti


def commit_file(root: Path, path: str, text: str, at: datetime, message: str = 'change') -> str:
    """Commit *text* to *path* on the checked-out branch at instant *at*; its sha."""
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text)
    git_stdout(root, 'add', '--', path)
    stamp = at.isoformat()
    subprocess.run(
        ['git', '-C', str(root), 'commit', '-q', '--no-verify', '-m', message],
        env={**os.environ, 'GIT_AUTHOR_DATE': stamp, 'GIT_COMMITTER_DATE': stamp},
        check=True, capture_output=True,
    )
    return git_stdout(root, 'rev-parse', 'HEAD')


@dataclass
class OvertakenClaimsHarness:
    mem0: NotesMem0
    stack: HermeticTaskStack
    repo: Path
    roots: Mapping[str, str]

    @property
    def root(self) -> str:
        return self.stack.root

    def tool_caller(self) -> ToolCaller:
        return in_process_tool_caller(self.stack.server)

    def recording_tool_caller(self, calls: list[tuple[str, dict[str, Any]]]) -> ToolCaller:
        """:meth:`tool_caller`, appending every call's tool and arguments to *calls*."""
        inner = self.tool_caller()

        async def call(tool: str, arguments: dict[str, Any]) -> dict[str, Any] | None:
            calls.append((tool, dict(arguments)))
            return await inner(tool, arguments)

        return call

    def census(self) -> QdrantDeclaringNotesCensus:
        return QdrantDeclaringNotesCensus(self.mem0, COLLECTION_PREFIX)

    def seed_note(
        self,
        text: str,
        entities: Sequence[Mapping[str, Any]] = (),
        *,
        created_at: datetime,
        parent: str | None = None,
        category: MemoryCategory = MemoryCategory.observations_and_summaries,
        **meta: Any,
    ) -> str:
        """A note declaring *entities* (``add_memory``'s entry shapes) in the store's payload shape; its id.

        A *parent* makes it an amendment child of that note.
        """
        memory_id = str(uuid.uuid4())
        payload: dict[str, Any] = dict(meta)
        stamp_declaration(
            payload, parse_declaration([dict(entry) for entry in entities], group_id=PROJECT),
            project_id=PROJECT,
        )
        if parent is not None:
            payload[PARENT_ID_KEY] = parent
            payload['kind'] = AMENDMENT_KIND
        self.mem0.points[(PROJECT, memory_id)] = {
            **payload,
            'data': text,
            'hash': f'hash-{memory_id}',
            'created_at': created_at.isoformat(),
            'user_id': PROJECT,
            'category': category.value,
        }
        return memory_id

    def payload(self, memory_id: str) -> dict[str, Any]:
        return self.mem0.payload(PROJECT, memory_id)

    def rewrite_note(self, memory_id: str, text: str) -> None:
        self.mem0.points[(PROJECT, memory_id)]['data'] = text

    async def add_task(self, title: str, *, project: str = PROJECT) -> str:
        added = await self.stack.backend.add_task(project_root=self.roots[project], title=title)
        return added['id']

    def ref(self, task_id: str | int, *, project: str = PROJECT) -> str:
        return f'{project}:{task_id}'

    def finish_task(
        self, task_id: str, *, how: str = 'merged', commit: str | None = None, project: str = PROJECT,
    ) -> None:
        """Close the task done with a completion record of kind *how*."""
        provenance = {'kind': how, 'commit': commit or 'a' * 40}
        write_task_out_of_band(
            self.roots[project], task_id, status='done',
            metadata=json.dumps({'done_provenance': provenance}),
        )

    def cancel_task(self, task_id: str, *, project: str = PROJECT) -> None:
        write_task_out_of_band(self.roots[project], task_id, status='cancelled', metadata='{}')

    def reopen_task(self, task_id: str, *, status: str = 'pending', project: str = PROJECT) -> None:
        write_task_out_of_band(self.roots[project], task_id, status=status, metadata='{}')

    def commit(self, path: str, text: str, at: datetime, message: str = 'change') -> str:
        return commit_file(self.repo, path, text, at, message)

    async def record_landing(
        self, task_id: str, *, commit: str, landed_at: datetime, paths: Sequence[str],
    ) -> None:
        """Record a merged landing of *task_id* on *paths* through the backend's writer."""
        await self.stack.backend.record_landed_files(
            self.root,
            Landing(
                task_id=int(task_id), commit_sha=commit,
                landed_at=format_task_timestamp(landed_at), paths=tuple(paths),
            ),
        )


@contextlib.asynccontextmanager
async def overtaken_claims_harness(
    tmp_path: Path, mock_config: Any, build_memory_service: Any,
) -> AsyncIterator[OvertakenClaimsHarness]:
    """Yield a harness over a fresh repository, task store and notes store under *tmp_path*."""
    repo = tmp_path / 'project'
    _init_git_repo(repo)
    root = str(repo.resolve())
    other = tmp_path / OTHER_PROJECT
    other.mkdir()
    known_projects = {PROJECT: root, OTHER_PROJECT: str(other.resolve())}
    mock_config.write_triage.enabled = False
    mem0 = NotesMem0()
    service = build_memory_service(
        mock_config, graphiti=_mock_graphiti(), mem0=mem0, known_projects=known_projects,
    )

    async def search(query: str, project_id: str, limit: int = 10, **_ignored: Any) -> SearchResults:
        return mem0.search_results(query, project_id, limit)

    with patch.object(service, 'search', search):
        async with hermetic_task_stack(
            Path(root), memory_service=service, known_projects=known_projects,
        ) as stack:
            yield OvertakenClaimsHarness(
                mem0=mem0, stack=stack, repo=Path(root), roots=dict(known_projects),
            )
