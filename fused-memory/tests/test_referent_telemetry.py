"""The windowed per-project referent-source counts (task 3674, PRD leaf iota).

The reader is driven against a real journal seeded only through the public
``WriteJournal.log_backend_op``, which stamps ``created_at = now``. Window tests
therefore move ``until`` and ``hours`` rather than a clock.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _fm_helpers import install_identity_mocks
from _injected_backends import injected_backends
from _queued_write_fixtures import queued

from fused_memory.backends.llm_token_usage import measure_llm_tokens
from fused_memory.services.queued_writes import DecodedReferents
from fused_memory.services.referent_telemetry import read_referent_source_window
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.canonical_labels import Referent
from fused_memory.utils.referent_resolution import REFERENT_SOURCES, ReferentResolution
from fused_memory.utils.validation import InputValidationError


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'wj')
    await j.initialize()
    yield j
    await j.close()


async def _seed(journal, *, write_op_id, group_id, source, success=True,
                backend='graphiti', operation='add_episode', count=0):
    payload = {'group_id': group_id, 'referent_count': count}
    if source is not None:
        payload['referent_source'] = source
    await journal.log_backend_op(
        write_op_id=write_op_id, backend=backend, operation=operation,
        payload=payload, success=success,
    )


def _soon():
    return datetime.now(UTC) + timedelta(seconds=1)


async def _window(journal, **kwargs):
    kwargs.setdefault('until', _soon())
    kwargs.setdefault('hours', 1)
    return await read_referent_source_window(journal.db_path, **kwargs)


def _by_project(window):
    return {p.project_id: p for p in window.projects}


class TestBuckets:
    @pytest.mark.asyncio
    async def test_every_project_carries_every_source_zero_filled(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p1', source='declared')
        await _seed(journal, write_op_id='w2', group_id='p1', source='declared')
        await _seed(journal, write_op_id='w3', group_id='p1', source='none')
        await _seed(journal, write_op_id='w4', group_id='p2', source='derived')

        projects = _by_project(await _window(journal))

        assert set(projects) == {'p1', 'p2'}
        for counts in projects.values():
            assert set(counts.writes) == set(REFERENT_SOURCES)
        assert dict(projects['p1'].writes) == {
            source: {'declared': 2, 'none': 1}.get(source, 0) for source in REFERENT_SOURCES
        }
        assert dict(projects['p2'].writes) == {
            source: {'derived': 1}.get(source, 0) for source in REFERENT_SOURCES
        }

    @pytest.mark.asyncio
    async def test_a_retried_write_counts_once_and_a_failed_write_still_counts(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p1', source='none', success=False)
        await _seed(journal, write_op_id='w1', group_id='p1', source='none', success=True)
        await _seed(journal, write_op_id='w2', group_id='p1', source='none', success=False)

        projects = _by_project(await _window(journal))

        assert projects['p1'].writes['none'] == 2

    @pytest.mark.asyncio
    async def test_rows_outside_the_window_are_excluded(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p1', source='declared')

        earlier = await _window(journal, until=datetime.now(UTC) - timedelta(hours=1), hours=1)
        current = await _window(journal, until=_soon(), hours=1)

        assert earlier.projects == ()
        assert _by_project(current)['p1'].writes['declared'] == 1

    @pytest.mark.asyncio
    async def test_other_backends_and_operations_are_ignored(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p1', source='declared', backend='mem0')
        await _seed(journal, write_op_id='w2', group_id='p1', source='declared',
                    operation='update_edge')

        assert (await _window(journal)).projects == ()

    @pytest.mark.asyncio
    async def test_a_missing_or_unknown_source_is_unrecorded_never_dropped(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p1', source=None)
        await _seed(journal, write_op_id='w2', group_id='p1', source='bogus')
        await _seed(journal, write_op_id='w3', group_id='p1', source='declared')

        p1 = _by_project(await _window(journal))['p1']

        assert p1.unrecorded == 2
        assert dict(p1.writes) == {
            source: {'declared': 1}.get(source, 0) for source in REFERENT_SOURCES
        }


class TestProjectFilter:
    @pytest.mark.asyncio
    async def test_the_filter_returns_only_that_project(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p1', source='declared')
        await _seed(journal, write_op_id='w2', group_id='p2', source='declared')

        window = await _window(journal, project_id='p1')

        assert [p.project_id for p in window.projects] == ['p1']

    @pytest.mark.asyncio
    async def test_a_filtered_project_with_no_writes_is_a_measured_zero(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p2', source='declared')

        window = await _window(journal, project_id='p1')

        assert [p.project_id for p in window.projects] == ['p1']
        p1 = window.projects[0]
        assert dict(p1.writes) == dict.fromkeys(REFERENT_SOURCES, 0)
        assert p1.unrecorded == 0


class TestDerivedFractions:
    @pytest.mark.asyncio
    async def test_fractions_are_over_recorded_and_exclude_unrecorded(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p1', source='declared')
        await _seed(journal, write_op_id='w2', group_id='p1', source='derived')
        await _seed(journal, write_op_id='w3', group_id='p1', source='none')
        await _seed(journal, write_op_id='w4', group_id='p1', source='none')
        await _seed(journal, write_op_id='w5', group_id='p1', source='bogus')

        p1 = _by_project(await _window(journal))['p1']

        assert p1.recorded == 4
        assert p1.undeclared_fraction == pytest.approx(3 / 4)
        assert p1.none_fraction == pytest.approx(2 / 4)

    @pytest.mark.asyncio
    async def test_fractions_are_none_when_nothing_is_recorded(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p1', source='bogus')

        p1 = _by_project(await _window(journal))['p1']

        assert p1.recorded == 0
        assert p1.undeclared_fraction is None
        assert p1.none_fraction is None


class TestWireForm:
    @pytest.mark.asyncio
    async def test_the_wire_form_is_json_and_names_its_unit_and_sources(self, journal):
        await _seed(journal, write_op_id='w1', group_id='p1', source='none')
        until = _soon()

        wire = json.loads(json.dumps((await _window(journal, until=until, hours=2)).to_wire()))

        assert wire['until'] == until.isoformat()
        assert wire['since'] == (until - timedelta(hours=2)).isoformat()
        assert wire['unit'] == 'writes'
        assert wire['sources'] == list(REFERENT_SOURCES)
        [project] = wire['projects']
        assert set(project) == {
            'project_id', 'writes', 'unrecorded', 'recorded',
            'undeclared_fraction', 'none_fraction',
        }
        assert project['project_id'] == 'p1'
        assert project['none_fraction'] == 1.0


class TestValidation:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('hours', [0, 745])
    async def test_hours_out_of_bounds_is_rejected(self, journal, hours):
        with pytest.raises(InputValidationError, match='744'):
            await _window(journal, hours=hours)

    @pytest.mark.asyncio
    async def test_a_naive_until_is_rejected(self, journal):
        naive = datetime(2026, 12, 1, 12, 0)
        with pytest.raises(InputValidationError, match=naive.isoformat()):
            await _window(journal, until=naive)


class TestRoundTripFromTheWriter:
    """The writer and the reader agree on the payload keys and the literals."""

    @pytest.mark.asyncio
    async def test_the_executor_journal_reads_back_per_source(
        self, journal, mock_config, build_memory_service,
    ):
        svc = build_memory_service(
            mock_config, graphiti=MagicMock(), mem0=MagicMock(), write_journal=journal,
        )
        graphiti = injected_backends(svc).graphiti
        graphiti.add_episode = AsyncMock(return_value=None)
        graphiti._require_client = MagicMock()
        graphiti.token_probe = lambda: measure_llm_tokens(None)
        install_identity_mocks(graphiti)
        base = {
            'name': 'episode_test',
            'content': 'Task 3127 landed',
            'source': 'text',
            'group_id': 'p1',
            'source_description': 'notes',
        }
        derived = DecodedReferents.from_resolution(ReferentResolution(
            source='derived', referents=(Referent(number='3127'),), ambiguous=(),
        )).to_wire()

        await svc._execute_graphiti_write(queued('add_episode', {**base, 'referents': derived}))
        await svc._execute_graphiti_write(queued('add_episode', base))

        p1 = _by_project(await _window(journal))['p1']
        assert p1.writes['derived'] == 1
        assert p1.writes['none'] == 1
        assert p1.unrecorded == 0
