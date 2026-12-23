"""Tests for the task lineage index: the typed projected read under it
(``dashboard.data.tasks.fetch_metadata_projection``) and the per-root cache
that serves it (PRD dashboard-prd-lanes §4.2, §5.1, §5.3).

The caches judge the TTL and the retry floor on their own clock, from when a
read lands, so a test forces either past by installing the lineage policies on
a fake clock and advancing it (:func:`_lineage_on`), not by advancing the
injected *now*.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from unittest.mock import patch

import httpx
import pytest
from _canned_mcp import CannedMCP, _raw_row
from shared.testing_fake_clock import FakeClock
from shared.testing_virtual_clock import virtual_clock_test

from dashboard.data import served_read, task_lineage
from dashboard.data.datum import DatumState, validate_datum
from dashboard.data.prd_attribution import (
    LINEAGE_METADATA_KEYS,
    PrdKey,
    attribute,
    lineage_entry,
)
from dashboard.data.task_lineage import acquire_lineage, clear_lineage_state
from dashboard.data.tasks import ProjectedTask, TaskReadOffline, fetch_metadata_projection
from dashboard.data.ttl_cache import (
    DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS,
    LINEAGE_FAILED_READS_POLICY,
    LINEAGE_POLICY,
    CacheRegistry,
    install_caches,
)

pytestmark = pytest.mark.medium

ROOT = '/proj/lineage'

# ---------------------------------------------------------------------------
# the typed projected read
# ---------------------------------------------------------------------------


def _rows() -> list[dict]:
    return [
        _raw_row(3, 'done', metadata={'prd_path': 'plans/a-prd.md', 'files': ['x.py']}),
        _raw_row(1, 'pending', metadata={'spawned_from': 3, 'prd': 'plans/b-prd.md'}),
        _raw_row(2, 'done', metadata={'files': ['y.py']}),
    ]


class TestCannedMCPFieldsProjection:
    """The substrate emulates α's ``fields`` projection (§5.1)."""

    async def test_fields_keep_id_and_only_the_requested_present_metadata_keys(self):
        canned = CannedMCP(_rows())
        answer = await canned(None, 'u', 'get_tasks', {
            'project_root': ROOT,
            'fields': ['id', 'metadata.prd_path', 'metadata.spawned_from'],
        })
        assert answer['tasks'] == [
            {'id': '1', 'metadata': {'spawned_from': 3}},
            {'id': '2', 'metadata': {}},
            {'id': '3', 'metadata': {'prd_path': 'plans/a-prd.md'}},
        ]

    async def test_no_fields_serves_rows_unchanged(self):
        canned = CannedMCP(_rows())
        answer = await canned(None, 'u', 'get_tasks', {'project_root': ROOT, 'fields': None})
        assert answer['tasks'] == sorted(_rows(), key=lambda row: int(row['id']))

    async def test_fields_compose_with_statuses(self):
        canned = CannedMCP(_rows())
        answer = await canned(None, 'u', 'get_tasks', {
            'project_root': ROOT, 'statuses': ['done'], 'fields': ['id', 'status'],
        })
        assert answer['tasks'] == [{'id': '2', 'status': 'done'}, {'id': '3', 'status': 'done'}]

    async def test_requesting_metadata_itself_keeps_the_whole_dict(self):
        canned = CannedMCP(_rows())
        answer = await canned(None, 'u', 'get_tasks', {
            'project_root': ROOT, 'fields': ['metadata', 'metadata.prd_path'],
        })
        assert answer['tasks'][2] == {
            'id': '3', 'metadata': {'prd_path': 'plans/a-prd.md', 'files': ['x.py']},
        }


class TestFetchMetadataProjection:
    """One unpaged ``get_tasks`` with ``fields``, typed, never a ``_shape_task`` row."""

    async def test_issues_one_unpaged_projected_get_tasks(self, dummy_client, dummy_config):
        canned = CannedMCP(_rows())
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            await fetch_metadata_projection(
                dummy_client, dummy_config, ROOT,
                metadata_keys=('prd_path', 'spawned_from'), timeout=1.5,
            )
        [call] = canned.calls_to('get_tasks')
        assert call['args'] == {
            'project_root': ROOT,
            'fields': ['id', 'status', 'metadata.prd_path', 'metadata.spawned_from'],
        }
        assert call['kwargs']['timeout'] == 1.5
        assert len(canned.calls) == 1

    async def test_returns_typed_rows_with_integer_ids(self, dummy_client, dummy_config):
        canned = CannedMCP(_rows())
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            result = await fetch_metadata_projection(
                dummy_client, dummy_config, ROOT,
                metadata_keys=('prd_path', 'spawned_from'), timeout=1.5,
            )
        assert isinstance(result, tuple)
        assert [(row.id, row.status, dict(row.metadata)) for row in result] == [
            (1, 'pending', {'spawned_from': 3}),
            (2, 'done', {}),
            (3, 'done', {'prd_path': 'plans/a-prd.md'}),
        ]
        assert all(isinstance(row, ProjectedTask) for row in result)

    async def test_skips_non_integer_ids_and_normalises_missing_metadata(
        self, dummy_client, dummy_config,
    ):
        async def _answer(client, url, tool, args, **kwargs):
            return {'tasks': [
                {'id': 'x-9', 'metadata': {'prd_path': 'plans/a-prd.md'}},
                {'id': '4'},
                {'id': 5, 'metadata': ['not', 'a', 'dict']},
                {'id': '6', 'metadata': {'prd_path': 'plans/c-prd.md'}},
            ]}

        with patch('dashboard.data.tasks.mcp_tool_call', new=_answer):
            result = await fetch_metadata_projection(
                dummy_client, dummy_config, ROOT, metadata_keys=('prd_path',),
            )
        assert isinstance(result, tuple)
        assert [(row.id, row.status, dict(row.metadata)) for row in result] == [
            (4, None, {}), (5, None, {}), (6, None, {'prd_path': 'plans/c-prd.md'}),
        ]

    async def test_a_status_that_is_not_a_string_reads_none(self, dummy_client, dummy_config):
        async def _answer(client, url, tool, args, **kwargs):
            return {'tasks': [{'id': '4', 'status': 7}, {'id': '5', 'status': 'review'}]}

        with patch('dashboard.data.tasks.mcp_tool_call', new=_answer):
            result = await fetch_metadata_projection(
                dummy_client, dummy_config, ROOT, metadata_keys=('prd_path',),
            )
        assert isinstance(result, tuple)
        assert [(row.id, row.status) for row in result] == [(4, None), (5, 'review')]

    async def test_every_url_failing_is_offline_naming_the_failure(
        self, dummy_client, dummy_config,
    ):
        canned = CannedMCP(_rows())
        canned.fail_when = lambda call: call['tool'] == 'get_tasks'
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            result = await fetch_metadata_projection(
                dummy_client, dummy_config, ROOT, metadata_keys=('prd_path',),
            )
        assert isinstance(result, TaskReadOffline)
        assert 'canned get_tasks read timeout' in result.detail

    async def test_a_structured_tool_error_is_a_soft_failure(self, dummy_client, dummy_config):
        async def _answer(client, url, tool, args, **kwargs):
            return {'error': 'cannot project spam', 'error_type': 'ValidationError'}

        with patch('dashboard.data.tasks.mcp_tool_call', new=_answer):
            result = await fetch_metadata_projection(
                dummy_client, dummy_config, ROOT, metadata_keys=('prd_path',),
            )
        assert isinstance(result, TaskReadOffline)
        assert 'cannot project spam' in result.detail


# ---------------------------------------------------------------------------
# acquire_lineage: the per-root, background-refreshed lineage index
# ---------------------------------------------------------------------------

T0 = datetime(2026, 11, 4, 12, 0, tzinfo=UTC)
OTHER_ROOT = '/proj/other'

LINEAGE_TTL = 300.0
"""How long a good read is cached, in the policies :func:`_lineage_on` installs."""

RETRY = 30.0
"""How long a failed read is held, in the policies :func:`_lineage_on` installs."""


def _lineage_on(clock: FakeClock) -> None:
    """Install a registry whose two lineage caches run on *clock*, at :data:`LINEAGE_TTL` and :data:`RETRY`.

    Every other field stays production's, so the failed-read cache's lock
    bound still outlasts ``task_lineage.LINEAGE_READ_TIMEOUT``.
    """
    install_caches(CacheRegistry.build({
        'lineage': replace(LINEAGE_POLICY, ttl_seconds=LINEAGE_TTL, clock=clock),
        'lineage_failed_reads': replace(LINEAGE_FAILED_READS_POLICY, ttl_seconds=RETRY, clock=clock),
    }))


@pytest.fixture(autouse=True)
def _fresh_lineage_state() -> Iterator[None]:
    clear_lineage_state()
    yield
    clear_lineage_state()


@pytest.fixture()
def quick_waits(monkeypatch):
    monkeypatch.setattr(task_lineage, 'LINEAGE_REQUEST_WAIT_SECONDS', 0.05)
    monkeypatch.setattr(task_lineage, 'LINEAGE_READ_TIMEOUT', 0.2)


def _projected_calls(canned: CannedMCP, root: str = ROOT) -> list[dict]:
    return [call for call in canned.calls_to('get_tasks') if call['args']['project_root'] == root]


class _Hanging:
    """A substrate whose projected reads hang until healed, then answer as *inner*."""

    def __init__(self, inner: CannedMCP) -> None:
        self.inner = inner
        self.hanging = True
        self.calls = 0

    async def __call__(self, client, url, tool, args, **kwargs):
        self.calls += 1
        if self.hanging:
            await asyncio.Event().wait()
        return await self.inner(client, url, tool, args, **kwargs)


class TestAcquireLineage:
    async def test_cold_first_read_is_fresh_at_the_request_instant(
        self, dummy_client, dummy_config,
    ):
        canned = CannedMCP(_rows())
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            datum = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)

        assert datum.state is DatumState.FRESH
        assert datum.as_of == T0
        assert datum.freshness_bound_seconds == task_lineage.LINEAGE_FRESHNESS_BOUND_SECONDS
        assert datum.value is not None
        assert dict(datum.value.entries) == {
            1: lineage_entry({'spawned_from': 3, 'prd': 'plans/b-prd.md'}, ROOT),
            2: lineage_entry({}, ROOT),
            3: lineage_entry({'prd_path': 'plans/a-prd.md'}, ROOT),
        }
        assert attribute(datum.value.entries)[0][3].prd == 'plans/a-prd.md'
        assert datum.value.entries[1].own_prd == PrdKey('plans/b-prd.md')
        [call] = _projected_calls(canned)
        assert call['args']['fields'] == [
            'id', 'status', *(f'metadata.{key}' for key in LINEAGE_METADATA_KEYS),
        ]

    async def test_the_index_carries_each_tasks_status_as_of_the_read(
        self, dummy_client, dummy_config,
    ):
        async def _answer(client, url, tool, args, **kwargs):
            return {'tasks': [
                {'id': '1', 'status': 'pending', 'metadata': {}},
                {'id': '2', 'status': 'done', 'metadata': {'prd_path': 'plans/a-prd.md'}},
                {'id': '3', 'metadata': {}},
            ]}

        with patch('dashboard.data.tasks.mcp_tool_call', new=_answer):
            datum = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)

        assert datum.value is not None
        assert dict(datum.value.statuses) == {1: 'pending', 2: 'done'}
        assert set(datum.value.entries) == {1, 2, 3}
        assert isinstance(datum.value.statuses, MappingProxyType)
        assert isinstance(datum.value.entries, MappingProxyType)

    async def test_a_served_value_keeps_its_identity_within_the_ttl(
        self, dummy_client, dummy_config,
    ):
        """prd_view._attributed_for memoises on the entries object's identity."""
        canned = CannedMCP(_rows())
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            first = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            again = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=1),
            )
        assert first.value is not None and again.value is not None
        assert again.value is first.value
        assert again.value.entries is first.value.entries

    async def test_a_value_within_its_ttl_is_served_without_a_read(
        self, dummy_client, dummy_config, fake_clock,
    ):
        _lineage_on(fake_clock)
        canned = CannedMCP(_rows())
        ttl = LINEAGE_TTL
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            fake_clock.advance(ttl - 1)
            within = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=ttl - 1),
            )
            assert len(_projected_calls(canned)) == 1
            assert within.as_of == T0
            fake_clock.advance(1)
            past = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=ttl + 1),
            )
        assert len(_projected_calls(canned)) == 2
        assert past.state is DatumState.FRESH
        assert past.as_of == T0 + timedelta(seconds=ttl + 1)

    async def test_a_failed_first_read_is_unknown_with_the_failure(
        self, dummy_client, dummy_config,
    ):
        canned = CannedMCP(_rows())
        canned.fail_when = lambda call: call['tool'] == 'get_tasks'
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            datum = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
        assert datum.state is DatumState.UNKNOWN
        assert datum.value is None
        assert datum.reason is not None
        assert 'canned get_tasks read timeout' in datum.reason

    async def test_a_failure_after_a_success_is_stale_at_the_original_as_of(
        self, dummy_client, dummy_config, fake_clock,
    ):
        _lineage_on(fake_clock)
        canned = CannedMCP(_rows())
        later = T0 + timedelta(seconds=LINEAGE_TTL + 1)
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            good = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            fake_clock.advance(LINEAGE_TTL + 1)
            canned.fail_when = lambda call: call['tool'] == 'get_tasks'
            datum = await acquire_lineage(dummy_client, dummy_config, ROOT, now=later)
        assert datum.state is DatumState.STALE
        assert datum.as_of == T0
        assert datum.value == good.value
        assert datum.reason is not None
        assert 'canned get_tasks read timeout' in datum.reason

    async def test_a_slow_first_read_answers_within_the_wait_then_lands_single_flight(
        self, dummy_client, dummy_config, quick_waits, monkeypatch,
    ):
        monkeypatch.setattr(task_lineage, 'LINEAGE_READ_TIMEOUT', 5.0)
        canned = CannedMCP(_rows(), metadata_projection_delay=0.5)
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            loop = asyncio.get_running_loop()
            started = loop.time()
            pending = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            assert loop.time() - started < 0.4
            assert pending.state is DatumState.UNKNOWN
            assert pending.reason is not None
            assert 'in flight' in pending.reason
            await asyncio.sleep(0.6)
            landed = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=1),
            )
        assert landed.state is DatumState.FRESH
        assert landed.as_of == T0
        assert len(_projected_calls(canned)) == 1

    async def test_a_read_that_outlives_its_request_wait_is_counted_and_joined(
        self, dummy_client, dummy_config, monkeypatch,
    ):
        monkeypatch.setattr(task_lineage, 'LINEAGE_REQUEST_WAIT_SECONDS', 0.05)
        canned = CannedMCP(_rows())
        release = asyncio.Event()

        async def held(client, url, tool, args, **kwargs):
            await release.wait()
            return await canned(client, url, tool, args, **kwargs)

        with patch('dashboard.data.tasks.mcp_tool_call', new=held):
            before = served_read.unanswered_wait_count()
            pending = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            assert pending.state is DatumState.UNKNOWN
            assert served_read.unanswered_wait_count() == before + 1
            release.set()
            assert await served_read.join_outlived_waits() == (f'served read for {ROOT!r}',)
            landed = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
        assert landed.state is DatumState.FRESH
        assert len(_projected_calls(canned)) == 1

    async def test_a_hung_read_ends_on_its_budget_and_frees_the_slot(
        self, dummy_client, dummy_config, quick_waits, fake_clock,
    ):
        _lineage_on(fake_clock)
        hanging = _Hanging(CannedMCP(_rows()))
        retry = RETRY
        with patch('dashboard.data.tasks.mcp_tool_call', new=hanging):
            await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            await asyncio.sleep(0.3)
            failed = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=1),
            )
            assert failed.state is DatumState.UNKNOWN
            assert failed.reason is not None
            assert 'budget' in failed.reason
            assert hanging.calls == 1
            hanging.hanging = False
            fake_clock.advance(retry)
            healed = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=retry + 1),
            )
        assert hanging.calls == 2
        assert healed.state is DatumState.FRESH
        assert healed.as_of == T0 + timedelta(seconds=retry + 1)

    async def test_a_hung_refresh_over_a_last_good_serves_it_stale(
        self, dummy_client, dummy_config, quick_waits, fake_clock,
    ):
        _lineage_on(fake_clock)
        hanging = _Hanging(CannedMCP(_rows()))
        hanging.hanging = False
        later = T0 + timedelta(seconds=LINEAGE_TTL + 1)
        with patch('dashboard.data.tasks.mcp_tool_call', new=hanging):
            good = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            hanging.hanging = True
            fake_clock.advance(LINEAGE_TTL + 1)
            in_flight = await acquire_lineage(dummy_client, dummy_config, ROOT, now=later)
            assert in_flight.as_of == T0
            assert in_flight.value == good.value
            await asyncio.sleep(0.3)
            datum = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=later + timedelta(seconds=1),
            )
        assert datum.state is DatumState.STALE
        assert datum.as_of == T0
        assert datum.value == good.value
        assert datum.reason is not None
        assert 'budget' in datum.reason

    async def test_a_last_good_past_its_bound_is_served_stale_while_its_refresh_is_in_flight(
        self, dummy_client, dummy_config, quick_waits, fake_clock,
    ):
        _lineage_on(fake_clock)
        hanging = _Hanging(CannedMCP(_rows()))
        hanging.hanging = False
        bound = task_lineage.LINEAGE_FRESHNESS_BOUND_SECONDS
        past_bound = T0 + timedelta(seconds=bound + 1)
        with patch('dashboard.data.tasks.mcp_tool_call', new=hanging):
            good = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            hanging.hanging = True
            fake_clock.advance(bound + 1)
            datum = await acquire_lineage(dummy_client, dummy_config, ROOT, now=past_bound)
            await asyncio.sleep(0.3)
        assert datum.state is DatumState.STALE
        assert datum.as_of == T0
        assert datum.value == good.value
        assert datum.reason is not None
        assert 'in flight' in datum.reason
        validate_datum(datum, past_bound)

    @pytest.mark.parametrize('seam', ['fetch_metadata_projection', 'lineage_entry'])
    async def test_an_unexpected_error_is_logged_as_a_bug_and_served_unknown(
        self, dummy_client, dummy_config, monkeypatch, caplog, seam,
    ):
        def _bug(*_args, **_kwargs):
            raise RuntimeError('lineage bug')

        monkeypatch.setattr(task_lineage, seam, _bug)
        with (
            patch('dashboard.data.tasks.mcp_tool_call', new=CannedMCP(_rows())),
            caplog.at_level(logging.WARNING, logger=task_lineage.__name__),
        ):
            datum = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
        assert datum.state is DatumState.UNKNOWN
        assert datum.reason == 'lineage read raised RuntimeError: lineage bug'
        [record] = [r for r in caplog.records if r.name == task_lineage.__name__]
        assert record.levelno == logging.WARNING
        assert record.exc_info is not None
        assert 'BUG' in record.getMessage()

    async def test_an_outage_is_served_without_a_bug_warning(
        self, dummy_client, dummy_config, caplog,
    ):
        canned = CannedMCP(_rows())
        canned.fail_when = lambda call: call['tool'] == 'get_tasks'
        with (
            patch('dashboard.data.tasks.mcp_tool_call', new=canned),
            caplog.at_level(logging.WARNING, logger=task_lineage.__name__),
        ):
            datum = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
        assert datum.state is DatumState.UNKNOWN
        assert [r for r in caplog.records if r.name == task_lineage.__name__] == []

    async def test_a_failed_read_is_not_retried_before_the_retry_floor(
        self, dummy_client, dummy_config, fake_clock,
    ):
        _lineage_on(fake_clock)
        canned = CannedMCP(_rows())
        canned.fail_when = lambda call: call['tool'] == 'get_tasks'
        retry = RETRY
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            fake_clock.advance(retry - 1)
            early = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=retry - 1),
            )
            assert len(_projected_calls(canned)) == 1
            assert early.state is DatumState.UNKNOWN
            canned.fail_when = lambda call: False
            fake_clock.advance(1)
            due = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=retry),
            )
        assert len(_projected_calls(canned)) == 2
        assert due.state is DatumState.FRESH

    async def test_roots_keep_separate_values_and_failures(self, dummy_client, dummy_config):
        canned = CannedMCP(_rows())
        canned.fail_when = lambda call: call['args'].get('project_root') == OTHER_ROOT
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            good = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            bad = await acquire_lineage(dummy_client, dummy_config, OTHER_ROOT, now=T0)
            again = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=1),
            )
        assert good.state is DatumState.FRESH
        assert bad.state is DatumState.UNKNOWN
        assert again.state is DatumState.FRESH
        assert again.value == good.value
        assert len(_projected_calls(canned, ROOT)) == 1

    async def test_a_read_abandoned_by_clear_does_not_repopulate_the_store(
        self, dummy_client, dummy_config, quick_waits,
    ):
        canned = CannedMCP(_rows(), metadata_projection_delay=0.15)
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            clear_lineage_state()
            await asyncio.sleep(0.25)
            canned.metadata_projection_delay = 0.0
            datum = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=1),
            )
        assert len(_projected_calls(canned)) == 2
        assert datum.state is DatumState.FRESH
        assert datum.as_of == T0 + timedelta(seconds=1)

    async def test_concurrent_requests_during_one_failing_read_share_its_failure(
        self, dummy_client, dummy_config, quick_waits,
    ):
        canned = CannedMCP(_rows(), metadata_projection_delay=5.0)
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            pending = await asyncio.gather(*(
                acquire_lineage(dummy_client, dummy_config, ROOT, now=T0) for _ in range(4)
            ))
            assert [datum.state for datum in pending] == [DatumState.UNKNOWN] * 4
            await served_read.join_outlived_waits()
            held = [
                await acquire_lineage(
                    dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=offset),
                )
                for offset in (1, 2)
            ]
        assert len(_projected_calls(canned)) == 1
        for datum in held:
            assert datum.state is DatumState.UNKNOWN
            assert datum.reason is not None
            assert 'budget' in datum.reason

    async def test_clear_also_forgets_a_held_failure(self, dummy_client, dummy_config):
        canned = CannedMCP(_rows())
        canned.fail_when = lambda call: call['tool'] == 'get_tasks'
        with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
            failed = await acquire_lineage(dummy_client, dummy_config, ROOT, now=T0)
            assert failed.state is DatumState.UNKNOWN
            clear_lineage_state()
            canned.fail_when = lambda call: False
            datum = await acquire_lineage(
                dummy_client, dummy_config, ROOT, now=T0 + timedelta(seconds=1),
            )
        assert len(_projected_calls(canned)) == 2
        assert datum.state is DatumState.FRESH
        assert datum.as_of == T0 + timedelta(seconds=1)

    @virtual_clock_test
    async def test_requests_behind_a_read_that_outlasts_the_lock_bound_share_its_one_failure(
        self, dummy_config,
    ):
        """A read that hangs past the default lock bound, then fails, is the only read.

        Requests queued behind it wait on the ServedRead's lock, and then on
        the failed-read cache's; both bounds outlast the whole read
        (``ttl_cache.py::LINEAGE_POLICY``, ``::LINEAGE_FAILED_READS_POLICY``).
        The failure is held in the failed-read cache, so they receive it
        rather than starting reads of their own.
        """
        read_budget = task_lineage.LINEAGE_READ_TIMEOUT
        assert read_budget > DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS, (
            "precondition: the read outlasts the ServedRead's default lock bound"
        )
        hanging = _Hanging(CannedMCP(_rows()))  # hangs until the read budget ends it
        loop = asyncio.get_running_loop()
        served = []
        async with httpx.AsyncClient() as client:
            with patch('dashboard.data.tasks.mcp_tool_call', new=hanging):
                for _ in range(20):  # 3 s polls, each also waiting out an in-flight read
                    served.append(await acquire_lineage(
                        client, dummy_config, ROOT, now=T0 + timedelta(seconds=loop.time()),
                    ))
                    await asyncio.sleep(3)
                await served_read.join_outlived_waits()

        assert hanging.calls == 1, (
            f'{hanging.calls} projected reads ran; every request behind the hung read '
            'must receive its outcome'
        )
        last = served[-1]  # requested after the read ended on its budget
        assert last.state is DatumState.UNKNOWN
        assert last.reason is not None
        assert 'budget' in last.reason

    @virtual_clock_test
    async def test_requests_behind_a_successful_read_that_outlasts_the_lock_bound_share_its_one_read(
        self, dummy_config,
    ):
        """A read slower than the default lock bound that then succeeds is the only read.

        Requests queued behind it wait on the ServedRead's lock, whose bound
        (``ttl_cache.py::LINEAGE_POLICY``) outlasts the whole read, so they
        receive the value it caches. Under the default bound they would
        bypass that lock, and a success is never held in the failed-read
        cache, so each bypass would run a projected read of its own.
        """
        read_seconds = 30.0
        assert DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS < read_seconds < task_lineage.LINEAGE_READ_TIMEOUT, (
            'precondition: the read outlasts the default lock bound and lands inside its budget'
        )
        canned = CannedMCP(_rows(), metadata_projection_delay=read_seconds)
        loop = asyncio.get_running_loop()
        served = []
        async with httpx.AsyncClient() as client:
            with patch('dashboard.data.tasks.mcp_tool_call', new=canned):
                for _ in range(20):  # 3 s polls, each also waiting out an in-flight read
                    served.append(await acquire_lineage(
                        client, dummy_config, ROOT, now=T0 + timedelta(seconds=loop.time()),
                    ))
                    await asyncio.sleep(3)
                await served_read.join_outlived_waits()

        reads = len(_projected_calls(canned))
        assert reads == 1, (
            f'{reads} projected reads ran; every request behind the slow read must be '
            'served the value it lands'
        )
        last = served[-1]  # requested after the read landed
        assert last.state is DatumState.FRESH
        assert last.value is not None
