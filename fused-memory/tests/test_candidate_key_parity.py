"""The store, the curator and the corpus key one task identically (PRD review-all-s10 row 13).

A task's ``candidate_key`` is computed in three places: the store
(``SqliteTaskBackend``, which owns the UNIQUE index), the curator's in-memory
dedup (``TaskCurator._normalize_key`` over ``TaskInterceptor._build_candidate``)
and the curator corpus (``curator_types.stored_task_files``). All three read
the declared files through :func:`shared.declared_files.declared_files`, so
for any metadata blob the three keys are one key. The retired
``files_to_modify`` contributes nothing to any of them.
"""
from __future__ import annotations

import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from shared.declared_files import declared_files

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.candidate_key import compute_candidate_key
from fused_memory.middleware.curator_types import stored_task_files
from fused_memory.middleware.task_curator import TaskCurator
from fused_memory.middleware.task_interceptor import TaskInterceptor

TITLE = 'Fix the parser'

BLOBS: list[dict[str, Any]] = [
    {'files': 'a.py'},
    {'files': ['a.py', 'b.py']},
    {'files': ['a.py'], 'files_to_modify': ['b.py']},
    {'files_to_modify': ['b.py']},
    {'files': ['a.py', 42, '']},
]
IDS = ['str-files', 'list-files', 'legacy-both-keys', 'legacy-only', 'non-str-and-blank-entries']


@pytest_asyncio.fixture
async def backend(tmp_path: Path) -> AsyncIterator[SqliteTaskBackend]:
    store = SqliteTaskBackend(TaskmasterConfig(project_root=str(tmp_path)))
    await store.start()
    try:
        yield store
    finally:
        await store.close()


async def _store_key(backend: SqliteTaskBackend, root: str, blob: dict[str, Any]) -> str | None:
    added = await backend.add_task(project_root=root, title=TITLE, metadata=json.dumps(blob))
    return (await backend.get_task(added['id'], project_root=root))['candidate_key']


def _curator_key(blob: dict[str, Any]) -> str | None:
    candidate = TaskInterceptor._build_candidate({'title': TITLE, 'metadata': blob})
    assert candidate is not None
    return TaskCurator._normalize_key(candidate)


def _corpus_key(blob: dict[str, Any]) -> str | None:
    return compute_candidate_key(TITLE, stored_task_files({'title': TITLE, 'metadata': blob}))


@pytest.mark.asyncio
@pytest.mark.parametrize('blob', BLOBS, ids=IDS)
async def test_store_curator_and_corpus_keys_agree(
    backend: SqliteTaskBackend, tmp_path: Path, blob: dict[str, Any],
) -> None:
    expected = compute_candidate_key(TITLE, declared_files(blob))

    store_key = await _store_key(backend, str(tmp_path), blob)

    assert (store_key, _curator_key(blob), _corpus_key(blob)) == (expected, expected, expected)


@pytest.mark.parametrize('blob', BLOBS, ids=IDS)
def test_the_retired_key_contributes_nothing(blob: dict[str, Any]) -> None:
    without_retired = {key: value for key, value in blob.items() if key != 'files_to_modify'}

    assert _curator_key(blob) == _curator_key(without_retired)
    assert _corpus_key(blob) == _corpus_key(without_retired)
