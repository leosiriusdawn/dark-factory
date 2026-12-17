"""SQLite-backed store of the task links a graph write declared, keyed by its episode.

A note keeps its declared links in its own metadata
(``memory_metadata.stamp_declaration``). An episode has no metadata of its
own, so the links a Graphiti write declared are kept here, one row per
``(episode, task)``, with the relation word claimed or NULL. Only an explicit
``entities`` declaration is recorded: a referent bridged from
``metadata['task_id']`` or scanned out of the content is not a declared link.

Contract: plans/fused-recall-relations-and-routes-prd.md C1, C2.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

from shared.async_sqlite_base import (
    AtomicConnection,
    CheckpointResult,
    apply_full_durability_pragmas,
    connect_daemon,
)

from fused_memory.services.journaled_ops import journaled_backend_call
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.canonical_labels import Referent
from fused_memory.utils.referent_resolution import DeclaredLink, Relation, qualified_referent

logger = logging.getLogger(__name__)

_DB_FILENAME = 'declared_links.db'

_BACKEND = 'declared_link_registry'

_CREATE_TABLE = """\
CREATE TABLE IF NOT EXISTS declared_links (
    episode_uuid TEXT NOT NULL,
    task_project TEXT NOT NULL,
    task_number  TEXT NOT NULL,
    relation     TEXT NULL,
    created_at   TEXT NOT NULL,
    PRIMARY KEY (episode_uuid, task_project, task_number)
);
"""

_CREATE_INDEX = """\
CREATE INDEX IF NOT EXISTS idx_dl_episode
    ON declared_links (episode_uuid);
"""


class DeclaredLinkRegistry:
    """The declared task links of graph writes, by episode uuid.

    Lifecycle::

        registry = DeclaredLinkRegistry(data_dir=cfg.queue.data_dir)
        await registry.initialize()
        ...
        await registry.close()
    """

    def __init__(self, data_dir: str | Path, *, access: AtomicConnection | None = None) -> None:
        self._data_dir = Path(data_dir)
        self._access = access

    async def initialize(self) -> None:
        """Create the database and its table; a second call is a no-op."""
        if self._access is not None:
            return
        await asyncio.to_thread(self._data_dir.mkdir, parents=True, exist_ok=True)
        db_path = self._data_dir / _DB_FILENAME
        conn = await connect_daemon(str(db_path))
        await apply_full_durability_pragmas(conn, busy_timeout_ms=5000)
        self._access = AtomicConnection(conn)
        async with self._access.write() as db:
            await db.execute(_CREATE_TABLE)
            await db.execute(_CREATE_INDEX)
        logger.info('DeclaredLinkRegistry initialized at %s', db_path)

    @classmethod
    async def open_read_only(cls, data_dir: str | Path) -> DeclaredLinkRegistry:
        """A read-only view that never creates the file; writes through it raise."""
        path = Path(data_dir) / _DB_FILENAME
        if not await asyncio.to_thread(path.is_file):
            raise FileNotFoundError(f'no declared link registry at {path}')
        resolved = await asyncio.to_thread(path.resolve)
        conn = await connect_daemon(f'{resolved.as_uri()}?mode=ro', uri=True)
        return cls(data_dir, access=AtomicConnection(conn))

    def _require_access(self) -> AtomicConnection:
        if self._access is None:
            raise RuntimeError('DeclaredLinkRegistry not initialized — call initialize() first')
        return self._access

    async def close(self) -> None:
        if self._access is not None:
            await self._access.close()
            self._access = None
        logger.info('DeclaredLinkRegistry closed')

    async def checkpoint(self) -> CheckpointResult:
        return await AtomicConnection.checkpoint_or_unavailable(self._access)

    async def record(
        self, episode_uuid: str, links: Sequence[DeclaredLink], *, project_id: str,
    ) -> None:
        """Keep *links* under *episode_uuid*, an own-project referent stored under *project_id*.

        Idempotent: a repeat call replaces each ``(episode, task)`` row.
        """
        created_at = datetime.now(UTC).isoformat()
        rows = []
        for link in links:
            referent = qualified_referent(link.referent, project_id=project_id)
            relation = link.relation.value if link.relation is not None else None
            rows.append((episode_uuid, referent.project_id, referent.number, relation, created_at))
        async with self._require_access().write() as db:
            await db.executemany(
                'INSERT OR REPLACE INTO declared_links '
                '(episode_uuid, task_project, task_number, relation, created_at) '
                'VALUES (?, ?, ?, ?, ?)',
                rows,
            )

    async def links_for_episodes(
        self, episode_uuids: Sequence[str],
    ) -> Mapping[str, tuple[DeclaredLink, ...]]:
        """Every asked episode's links, in one query; an episode with none maps to ``()``."""
        if not episode_uuids:
            return {}
        placeholders = ','.join('?' * len(episode_uuids))
        rows = await self._require_access().read_all(
            'SELECT episode_uuid, task_project, task_number, relation FROM declared_links '
            f'WHERE episode_uuid IN ({placeholders}) ORDER BY rowid',
            list(episode_uuids),
        )
        found: dict[str, list[DeclaredLink]] = {uuid: [] for uuid in episode_uuids}
        for episode_uuid, task_project, task_number, relation in rows:
            found[episode_uuid].append(DeclaredLink(
                Referent(number=task_number, project_id=task_project),
                Relation(relation) if relation is not None else None,
            ))
        return {uuid: tuple(links) for uuid, links in found.items()}


async def record_declared_links(
    registry: DeclaredLinkRegistry | None,
    journal: WriteJournal | None,
    *,
    episode_uuid: str | None,
    project_id: str,
    links: Sequence[DeclaredLink],
    write_op_id: str | None,
    causation_id: str | None,
) -> None:
    """Keep a graph write's declared links, journaling the attempt on the write; never raises.

    A failure here costs the links, never the episode that already landed: it
    is logged at WARNING and journaled as a failed ``declared_link_registry``
    backend op under the write's ``write_op_id``. An episode uuid the write
    result did not carry, or an unopened registry, is the same kind of loss.
    """
    if not links:
        return
    payload = {'episode_uuid': episode_uuid, 'links': len(links)}
    if registry is None or not episode_uuid:
        unkeepable = (
            'registry not open' if registry is None else 'no episode uuid in the write result'
        )
        logger.warning('Declared links of episode %s not kept: %s', episode_uuid, unkeepable)
        if journal is not None:
            await journal.log_backend_op(
                write_op_id=write_op_id, causation_id=causation_id,
                backend=_BACKEND, operation='record', payload=payload,
                success=False, error=unkeepable,
            )
        return
    try:
        if journal is None:
            await registry.record(episode_uuid, links, project_id=project_id)
        else:
            await journaled_backend_call(
                journal,
                write_op_id=write_op_id, causation_id=causation_id,
                backend=_BACKEND, operation='record', payload=payload,
                coro=registry.record(episode_uuid, links, project_id=project_id),
            )
    except Exception:
        logger.warning(
            'Declared links of episode %s not kept; the episode itself landed',
            episode_uuid, exc_info=True,
        )
