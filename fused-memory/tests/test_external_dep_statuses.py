"""resolve_external_statuses: cross-project "<project_id>:<task_id>" deps to statuses or sentinels.

Shared by the get_external_statuses MCP tool and Gate 2 rule 6 (task 8599).
"""

from __future__ import annotations

from collections.abc import Mapping

import pytest

from fused_memory.services.external_dep_statuses import (
    MALFORMED,
    UNKNOWN_PROJECT,
    UNKNOWN_TASK,
    resolve_external_statuses,
)


class _RecordingReader:
    """An async status reader answering from a per-root dict and recording each read."""

    def __init__(self, answers: Mapping[str, Mapping[str, str]] | Exception | None = None):
        self.answers = answers if answers is not None else {}
        self.calls: list[tuple[str, list[str]]] = []

    async def __call__(self, project_root: str, ids: list[str]) -> Mapping[str, str]:
        self.calls.append((project_root, list(ids)))
        if isinstance(self.answers, Exception):
            raise self.answers
        return self.answers.get(project_root, {})


def test_sentinel_constants_match_the_mcp_contract():
    assert MALFORMED == 'malformed'
    assert UNKNOWN_PROJECT == 'unknown_project'
    assert UNKNOWN_TASK == 'unknown_task'


@pytest.mark.parametrize(
    'dep', ['nocolon', ':5', 'proj:', 'proj:15.2', 'proj:-1', 'proj:abc'],
)
@pytest.mark.asyncio
async def test_malformed_dep_resolves_to_malformed_without_a_read(dep):
    reader = _RecordingReader()

    result = await resolve_external_statuses(
        [dep], root_for_project={'proj': '/proj'}.get, read_statuses=reader,
    )

    assert result == {dep: MALFORMED}
    assert reader.calls == []


@pytest.mark.asyncio
async def test_unknown_project_resolves_to_sentinel_without_a_read():
    reader = _RecordingReader()

    result = await resolve_external_statuses(
        ['reify:5613'], root_for_project={}.get, read_statuses=reader,
    )

    assert result == {'reify:5613': UNKNOWN_PROJECT}
    assert reader.calls == []


@pytest.mark.asyncio
async def test_known_project_gets_one_read_in_dep_order():
    reader = _RecordingReader({'/reify': {'5613': 'pending', '12': 'done'}})

    result = await resolve_external_statuses(
        ['reify:5613', 'reify:12', 'reify:99'],
        root_for_project={'reify': '/reify'}.get,
        read_statuses=reader,
    )

    assert result == {'reify:5613': 'pending', 'reify:12': 'done', 'reify:99': UNKNOWN_TASK}
    assert reader.calls == [('/reify', ['5613', '12', '99'])]


@pytest.mark.asyncio
async def test_two_known_projects_get_one_read_each():
    reader = _RecordingReader({'/reify': {'5613': 'pending'}, '/df': {'13': 'done'}})

    result = await resolve_external_statuses(
        ['reify:5613', 'dark_factory:13'],
        root_for_project={'reify': '/reify', 'dark_factory': '/df'}.get,
        read_statuses=reader,
    )

    assert result == {'reify:5613': 'pending', 'dark_factory:13': 'done'}
    assert sorted(reader.calls) == [('/df', ['13']), ('/reify', ['5613'])]


@pytest.mark.asyncio
async def test_project_id_is_normalised_and_result_keyed_verbatim():
    reader = _RecordingReader({'/df': {'13': 'in-progress'}})

    result = await resolve_external_statuses(
        ['Dark-Factory:13'], root_for_project={'dark_factory': '/df'}.get, read_statuses=reader,
    )

    assert result == {'Dark-Factory:13': 'in-progress'}
    assert reader.calls == [('/df', ['13'])]


@pytest.mark.asyncio
async def test_two_spellings_of_one_project_share_one_lookup_and_one_read():
    lookups: list[str] = []

    def root_for_project(project_id: str) -> str | None:
        lookups.append(project_id)
        return {'dark_factory': '/df'}.get(project_id)

    reader = _RecordingReader({'/df': {'13': 'in-progress', '14': 'done'}})

    result = await resolve_external_statuses(
        ['Dark-Factory:13', 'dark_factory:14'],
        root_for_project=root_for_project,
        read_statuses=reader,
    )

    assert result == {'Dark-Factory:13': 'in-progress', 'dark_factory:14': 'done'}
    assert reader.calls == [('/df', ['13', '14'])]
    assert lookups == ['dark_factory']


@pytest.mark.asyncio
async def test_raising_reader_propagates():
    reader = _RecordingReader(RuntimeError('db locked'))

    with pytest.raises(RuntimeError, match='db locked'):
        await resolve_external_statuses(
            ['reify:5613'], root_for_project={'reify': '/reify'}.get, read_statuses=reader,
        )


@pytest.mark.asyncio
async def test_empty_deps_returns_empty_without_a_read():
    reader = _RecordingReader()

    result = await resolve_external_statuses(
        [], root_for_project={'reify': '/reify'}.get, read_statuses=reader,
    )

    assert result == {}
    assert reader.calls == []

