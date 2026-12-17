"""Tests for fused_memory.maintenance._utils: override_config_path, maintenance_service,
maintenance_stores and open_qdrant_client."""

import logging
import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _fm_helpers import durable_queue_worker_tasks, seed_queue_store
from _fm_polling import poll_until_stable
from _served_queue import QueueServedAs, serve_queue_folder, served_queue

from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.config.checkout_anchor import resolve_data_dir
from fused_memory.maintenance._utils import override_config_path
from fused_memory.models.scope import configured_known_projects_map
from fused_memory.services.write_journal import WriteJournal

SERVICE_CLASS = 'fused_memory.services.memory_service.MemoryService'
_UTILS = 'fused_memory.maintenance._utils'


class TestOverrideConfigPath:
    """override_config_path sets/restores CONFIG_PATH env var around a block."""

    def test_sets_config_path(self, monkeypatch):
        """Sets CONFIG_PATH when config_path is provided and it was previously unset."""
        monkeypatch.delenv('CONFIG_PATH', raising=False)

        with override_config_path('/some/path/config.yaml'):
            assert os.environ.get('CONFIG_PATH') == '/some/path/config.yaml'

    def test_restores_original_value(self, monkeypatch):
        """Restores the previous CONFIG_PATH value after the block exits."""
        monkeypatch.setenv('CONFIG_PATH', '/original/config.yaml')

        with override_config_path('/new/path/config.yaml'):
            assert os.environ.get('CONFIG_PATH') == '/new/path/config.yaml'

        assert os.environ.get('CONFIG_PATH') == '/original/config.yaml'

    def test_removes_env_var_when_previously_unset(self, monkeypatch):
        """Removes CONFIG_PATH after block when it was not set before entry."""
        monkeypatch.delenv('CONFIG_PATH', raising=False)

        with override_config_path('/some/path/config.yaml'):
            pass  # set during block

        assert 'CONFIG_PATH' not in os.environ

    def test_noop_when_config_path_is_none(self, monkeypatch):
        """Does not touch CONFIG_PATH at all when config_path is None."""
        # Case 1: env var already set — should remain unchanged
        monkeypatch.setenv('CONFIG_PATH', '/existing/config.yaml')
        with override_config_path(None):
            assert os.environ.get('CONFIG_PATH') == '/existing/config.yaml'
        assert os.environ.get('CONFIG_PATH') == '/existing/config.yaml'

        # Case 2: env var not set — should remain absent
        monkeypatch.delenv('CONFIG_PATH', raising=False)
        with override_config_path(None):
            assert 'CONFIG_PATH' not in os.environ
        assert 'CONFIG_PATH' not in os.environ

    def test_restores_on_exception(self, monkeypatch):
        """Restores CONFIG_PATH even when the body raises an exception."""
        monkeypatch.delenv('CONFIG_PATH', raising=False)

        with pytest.raises(RuntimeError, match='boom'), override_config_path('/some/path/config.yaml'):
            raise RuntimeError('boom')

        assert 'CONFIG_PATH' not in os.environ

    def test_restores_prior_value_on_exception(self, monkeypatch):
        """Restores previous CONFIG_PATH value when the body raises an exception."""
        monkeypatch.setenv('CONFIG_PATH', '/original/config.yaml')

        with pytest.raises(RuntimeError, match='boom'), override_config_path('/new/path/config.yaml'):
            raise RuntimeError('boom')

        assert os.environ.get('CONFIG_PATH') == '/original/config.yaml'


def _service_class(service: AsyncMock) -> MagicMock:
    """A MemoryService class double whose one instance is *service*.

    The instance closes the journal it was constructed with before its own
    close runs, as MemoryService.close() does, so an opened journal is never
    leaked.
    """
    def construct(config, *, write_journal, **_collaborators):
        own_close = service.close

        async def close():
            await write_journal.close()
            await own_close()

        service.close = AsyncMock(side_effect=close)
        return service

    return MagicMock(side_effect=construct)


def _service_class_patch(service: AsyncMock):
    return patch(SERVICE_CLASS, _service_class(service))


# ---------------------------------------------------------------------------
# TestMaintenanceService: maintenance_service async context manager
# ---------------------------------------------------------------------------

class TestMaintenanceService:
    """maintenance_service encapsulates the full service lifecycle as an async context manager."""

    @pytest.mark.asyncio
    async def test_yields_config_and_service_tuple(self, mock_config):
        """maintenance_service yields a (FusedMemoryConfig, MemoryService) tuple."""
        from fused_memory.maintenance._utils import maintenance_service

        mock_cfg = mock_config
        mock_service = AsyncMock()

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig', return_value=mock_cfg),
            _service_class_patch(mock_service),
        ):
            async with maintenance_service(None) as (cfg, svc):
                assert cfg is mock_cfg
                assert svc is mock_service

    @pytest.mark.asyncio
    async def test_calls_initialize_before_yield(self, mock_config):
        """maintenance_service calls service.initialize() before yielding."""
        from fused_memory.maintenance._utils import maintenance_service

        call_order = []
        mock_cfg = mock_config
        mock_service = AsyncMock()
        mock_service.initialize = AsyncMock(side_effect=lambda: call_order.append('initialize'))

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig', return_value=mock_cfg),
            _service_class_patch(mock_service),
        ):
            async with maintenance_service(None):
                call_order.append('body')

        assert call_order == ['initialize', 'body']

    @pytest.mark.asyncio
    async def test_calls_close_on_normal_exit(self, mock_config):
        """maintenance_service calls service.close() when the body exits normally."""
        from fused_memory.maintenance._utils import maintenance_service

        mock_cfg = mock_config
        mock_service = AsyncMock()

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig', return_value=mock_cfg),
            _service_class_patch(mock_service),
        ):
            async with maintenance_service(None):
                pass

        mock_service.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_calls_close_on_exception(self, mock_config):
        """maintenance_service calls service.close() even when the body raises."""
        from fused_memory.maintenance._utils import maintenance_service

        mock_cfg = mock_config
        mock_service = AsyncMock()

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig', return_value=mock_cfg),
            _service_class_patch(mock_service),
            pytest.raises(RuntimeError, match='body error'),
        ):
            async with maintenance_service(None):
                raise RuntimeError('body error')

        mock_service.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_close_exception_does_not_mask_original_error(self, mock_config):
        """When both the body and close() raise, the original body error propagates."""
        from fused_memory.maintenance._utils import maintenance_service

        mock_cfg = mock_config
        mock_service = AsyncMock()
        mock_service.close = AsyncMock(side_effect=RuntimeError('close error'))

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig', return_value=mock_cfg),
            _service_class_patch(mock_service),
            pytest.raises(RuntimeError, match='original'),
        ):
            async with maintenance_service(None):
                raise RuntimeError('original')

    @pytest.mark.asyncio
    async def test_skips_close_when_config_fails(self):
        """When FusedMemoryConfig raises, service is never created and close() is not called."""
        from fused_memory.maintenance._utils import maintenance_service

        with (
            patch(
                'fused_memory.maintenance._utils.FusedMemoryConfig',
                side_effect=RuntimeError('config failed'),
            ),
            patch(SERVICE_CLASS) as mock_svc_cls,
            pytest.raises(RuntimeError, match='config failed'),
        ):
            async with maintenance_service(None):
                pass  # pragma: no cover

        mock_svc_cls.assert_not_called()

    @pytest.mark.asyncio
    async def test_config_path_set_during_config_construction(self, mock_config, monkeypatch):
        """FusedMemoryConfig is called with CONFIG_PATH set to config_path."""
        from fused_memory.maintenance._utils import maintenance_service

        monkeypatch.delenv('CONFIG_PATH', raising=False)
        captured: dict[str, str | None] = {}

        def capture_config(*args, **kwargs):
            captured['value'] = os.environ.get('CONFIG_PATH')
            return mock_config

        mock_service = AsyncMock()

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig', side_effect=capture_config),
            _service_class_patch(mock_service),
        ):
            async with maintenance_service('/tmp/custom.yaml'):
                pass

        assert captured['value'] == '/tmp/custom.yaml'

    @pytest.mark.asyncio
    async def test_config_path_restored_on_normal_exit(self, mock_config, monkeypatch):
        """CONFIG_PATH is restored to its original value after the context manager exits."""
        from fused_memory.maintenance._utils import maintenance_service

        monkeypatch.delenv('CONFIG_PATH', raising=False)
        mock_service = AsyncMock()

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig', return_value=mock_config),
            _service_class_patch(mock_service),
        ):
            async with maintenance_service('/tmp/custom.yaml'):
                pass

        assert 'CONFIG_PATH' not in os.environ

    @pytest.mark.asyncio
    async def test_config_path_none_does_not_touch_env(self, mock_config, monkeypatch):
        """When config_path is None, CONFIG_PATH is not modified."""
        from fused_memory.maintenance._utils import maintenance_service

        monkeypatch.setenv('CONFIG_PATH', '/existing/config.yaml')
        mock_service = AsyncMock()

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig', return_value=mock_config),
            _service_class_patch(mock_service),
        ):
            async with maintenance_service(None):
                assert os.environ.get('CONFIG_PATH') == '/existing/config.yaml'

        assert os.environ.get('CONFIG_PATH') == '/existing/config.yaml'


# ---------------------------------------------------------------------------
# TestServiceOpen: the opening modes and the config= overload
# ---------------------------------------------------------------------------


def _recording_service(
    calls: list[str], *, failing: str | None = None, served: bool = True,
) -> AsyncMock:
    """An AsyncMock service recording initialize / initialize_for_reads / close in *calls*.

    When *failing* names an opening method, that method records itself and raises.
    Its ``durable_queue`` is one this process served, or, when *served* is False,
    one no server has ever started.
    """
    service = AsyncMock()
    service.durable_queue = served_queue() if served else QueueServedAs(None)

    def recorder(name: str):
        def record(*args, **kwargs):
            calls.append(name)
            if name == failing:
                raise RuntimeError(f'{name} failed')

        return record

    for name in ('initialize', 'initialize_for_reads', 'close'):
        setattr(service, name, AsyncMock(side_effect=recorder(name)))
    return service


def _as_an_unchecked_caller(**kwargs):
    """Enter maintenance_service the way a caller outside pyright's gate can."""
    from fused_memory.maintenance._utils import maintenance_service

    return maintenance_service(**kwargs)


def _assert_built_with_the_live_collaborators(service_cls, config, *, recon_ledger=None):
    """The service is built with the server's journal location, project registry and
    config-built backends (S26-4)."""
    ((args, kwargs),) = service_cls.call_args_list
    assert args == (config,)
    journal = kwargs.pop('write_journal')
    assert isinstance(journal, WriteJournal)
    assert journal.data_dir == resolve_data_dir(config)
    assert isinstance(kwargs.pop('graphiti'), GraphitiBackend)
    assert isinstance(kwargs.pop('mem0'), Mem0Backend)
    assert kwargs == {
        'known_projects': configured_known_projects_map(config.taskmaster),
        'recon_ledger': recon_ledger,
    }


class TestServiceOpen:
    """maintenance_service opens the service as its open_as mode says, and closes it once."""

    @pytest.mark.asyncio
    async def test_default_opening_awaits_initialize_only(self, mock_config):
        from fused_memory.maintenance._utils import maintenance_service

        calls: list[str] = []
        service = _recording_service(calls)

        with _service_class_patch(service):
            async with maintenance_service(config=mock_config):
                assert calls == ['initialize']

        service.initialize.assert_awaited_once_with()
        service.initialize_for_reads.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reads_opening_awaits_initialize_for_reads_only(self, mock_config):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_service

        calls: list[str] = []
        service = _recording_service(calls)

        with _service_class_patch(service):
            async with maintenance_service(config=mock_config, open_as=ServiceOpen.READS):
                assert calls == ['initialize_for_reads']

        service.initialize_for_reads.assert_awaited_once_with()
        service.initialize.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_none_opening_awaits_nothing_and_yields_the_constructed_service(self, mock_config):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_service

        calls: list[str] = []
        service = _recording_service(calls)

        with patch(SERVICE_CLASS, _service_class(service)) as service_cls:
            async with maintenance_service(config=mock_config, open_as=ServiceOpen.NONE) as (_, svc):
                assert calls == []
                assert svc is service

        _assert_built_with_the_live_collaborators(service_cls, mock_config)
        service.initialize.assert_not_awaited()
        service.initialize_for_reads.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('open_as', ['full', 'reads', 'none'])
    async def test_close_is_awaited_once_on_a_normal_exit(self, mock_config, open_as):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_service

        calls: list[str] = []
        service = _recording_service(calls)

        with _service_class_patch(service):
            async with maintenance_service(config=mock_config, open_as=ServiceOpen(open_as)):
                pass

        service.close.assert_awaited_once_with()
        assert calls[-1] == 'close'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('open_as', 'opening'),
        [('full', 'initialize'), ('reads', 'initialize_for_reads')],
    )
    async def test_a_failed_opening_still_closes_and_propagates_its_own_error(
        self, mock_config, open_as, opening,
    ):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_service

        calls: list[str] = []
        service = _recording_service(calls, failing=opening)

        with (
            _service_class_patch(service),
            pytest.raises(RuntimeError, match=f'{opening} failed'),
        ):
            async with maintenance_service(config=mock_config, open_as=ServiceOpen(open_as)):
                calls.append('body')

        assert calls == [opening, 'close']

    @pytest.mark.asyncio
    async def test_a_full_opening_over_an_unserved_queue_is_refused_and_closed(self, mock_config):
        """PRD ζ row 18: a FULL opening over a queue folder no server has ever
        started raises QueueNotServed naming that folder, before the body runs,
        with the service already closed."""
        from fused_memory.maintenance._utils import QueueNotServed, maintenance_service

        calls: list[str] = []
        service = _recording_service(calls, served=False)

        with _service_class_patch(service), pytest.raises(QueueNotServed) as excinfo:
            async with maintenance_service(config=mock_config):
                pytest.fail('the body must not run')

        assert calls == ['initialize', 'close']
        folder = os.path.realpath(mock_config.queue.data_dir)
        assert excinfo.value.data_dir == folder
        assert folder in str(excinfo.value)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('open_as', ['reads', 'none'])
    async def test_reads_and_none_openings_over_an_unserved_queue_still_yield(
        self, mock_config, open_as,
    ):
        """Only FULL refuses: a READS or NONE run queues no Graphiti leg."""
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_service

        calls: list[str] = []
        service = _recording_service(calls, served=False)

        with _service_class_patch(service):
            async with maintenance_service(config=mock_config, open_as=ServiceOpen(open_as)):
                calls.append('body')

        assert 'body' in calls
        service.close.assert_awaited_once_with()

    @pytest.mark.asyncio
    async def test_a_given_config_is_used_untouched(self, mock_config, monkeypatch):
        from fused_memory.maintenance._utils import maintenance_service

        monkeypatch.setenv('CONFIG_PATH', '/existing/config.yaml')
        service = _recording_service([])

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig') as config_cls,
            patch(SERVICE_CLASS, _service_class(service)) as service_cls,
        ):
            async with maintenance_service(config=mock_config) as (cfg, svc):
                assert cfg is mock_config
                assert svc is service
                assert os.environ.get('CONFIG_PATH') == '/existing/config.yaml'

        config_cls.assert_not_called()
        _assert_built_with_the_live_collaborators(service_cls, mock_config)
        assert os.environ.get('CONFIG_PATH') == '/existing/config.yaml'

    @pytest.mark.asyncio
    async def test_both_config_sources_are_rejected_before_construction(self):
        from fused_memory.maintenance._utils import maintenance_service

        with (
            patch(SERVICE_CLASS) as service_cls,
            pytest.raises(ValueError, match='config_path') as excinfo,
        ):
            async with maintenance_service('/tmp/custom.yaml', config=MagicMock()):
                pytest.fail('the body must not run')

        assert 'config=' in str(excinfo.value)
        assert '/tmp/custom.yaml' in str(excinfo.value)
        service_cls.assert_not_called()

    @pytest.mark.asyncio
    async def test_an_unknown_opening_mode_is_rejected_before_construction(self):

        with (
            patch('fused_memory.maintenance._utils.FusedMemoryConfig') as config_cls,
            patch(SERVICE_CLASS) as service_cls,
            pytest.raises(ValueError, match='write'),
        ):
            async with _as_an_unchecked_caller(open_as='write'):
                pytest.fail('the body must not run')

        config_cls.assert_not_called()
        service_cls.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_given_recon_ledger_reaches_the_constructor(self, mock_config):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_service

        ledger = MagicMock()

        with patch(SERVICE_CLASS, _service_class(_recording_service([]))) as service_cls:
            async with maintenance_service(
                config=mock_config, open_as=ServiceOpen.NONE, recon_ledger=ledger,
            ):
                pass

        _assert_built_with_the_live_collaborators(service_cls, mock_config, recon_ledger=ledger)


# ---------------------------------------------------------------------------
# TestMaintenanceStores: the one construction home, and the handles it yields
# ---------------------------------------------------------------------------


@pytest.fixture
def backend_doubles(monkeypatch) -> tuple[MagicMock, MagicMock]:
    """The (graphiti, mem0) maintenance_stores builds, replaced on _utils."""
    graphiti, mem0 = MagicMock(name='graphiti'), MagicMock(name='mem0')
    monkeypatch.setattr(f'{_UTILS}.GraphitiBackend', MagicMock(return_value=graphiti))
    monkeypatch.setattr(f'{_UTILS}.Mem0Backend', MagicMock(return_value=mem0))
    return graphiti, mem0


class TestMaintenanceStores:
    """maintenance_stores yields the service and the very handles it was built over."""

    @pytest.mark.asyncio
    async def test_the_service_is_built_over_exactly_the_yielded_handles(
        self, mock_config, backend_doubles,
    ):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_stores

        graphiti, mem0 = backend_doubles
        service = _recording_service([])

        with patch(SERVICE_CLASS, _service_class(service)) as service_cls:
            async with maintenance_stores(config=mock_config, open_as=ServiceOpen.NONE) as stores:
                assert stores.config is mock_config
                assert stores.service is service
                assert stores.graphiti is graphiti
                assert stores.mem0 is mem0

        ((args, kwargs),) = service_cls.call_args_list
        assert args == (mock_config,)
        assert kwargs['graphiti'] is stores.graphiti
        assert kwargs['mem0'] is stores.mem0
        assert kwargs['write_journal'] is stores.write_journal
        assert isinstance(stores.write_journal, WriteJournal)
        assert stores.write_journal.data_dir == resolve_data_dir(mock_config)

    @pytest.mark.asyncio
    async def test_the_stores_are_frozen(self, mock_config, backend_doubles):
        import dataclasses

        from fused_memory.maintenance._utils import ServiceOpen, maintenance_stores

        with _service_class_patch(_recording_service([])):
            async with maintenance_stores(config=mock_config, open_as=ServiceOpen.NONE) as stores:
                for field in dataclasses.fields(stores):
                    with pytest.raises(dataclasses.FrozenInstanceError):
                        setattr(stores, field.name, MagicMock())

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('open_as', 'opened'),
        [('full', ['initialize']), ('reads', ['initialize_for_reads']), ('none', [])],
    )
    async def test_opened_per_service_open_and_closed_once(
        self, mock_config, backend_doubles, open_as, opened,
    ):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_stores

        calls: list[str] = []
        service = _recording_service(calls)

        with _service_class_patch(service):
            async with maintenance_stores(config=mock_config, open_as=ServiceOpen(open_as)):
                assert calls == opened

        assert calls == [*opened, 'close']

    @pytest.mark.asyncio
    async def test_a_body_error_still_closes_and_propagates(self, mock_config, backend_doubles):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_stores

        calls: list[str] = []
        service = _recording_service(calls)

        with _service_class_patch(service), pytest.raises(RuntimeError, match='body'):
            async with maintenance_stores(config=mock_config, open_as=ServiceOpen.NONE):
                raise RuntimeError('body')

        assert calls == ['close']

    @pytest.mark.asyncio
    async def test_maintenance_service_yields_the_stores_config_and_service(
        self, mock_config, backend_doubles,
    ):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_service

        graphiti, mem0 = backend_doubles
        service = _recording_service([])

        with patch(SERVICE_CLASS, _service_class(service)) as service_cls:
            async with maintenance_service(
                config=mock_config, open_as=ServiceOpen.NONE,
            ) as (cfg, svc):
                assert cfg is mock_config
                assert svc is service

        ((_, kwargs),) = service_cls.call_args_list
        assert kwargs['graphiti'] is graphiti
        assert kwargs['mem0'] is mem0
        service.close.assert_awaited_once_with()


# ---------------------------------------------------------------------------
# Boundary row 5c: what each opening opens, on a REAL service over doubles
# ---------------------------------------------------------------------------


def _journal_db(config) -> bool:
    return (resolve_data_dir(config) / 'write_journal.db').exists()


async def _queue_counts(service) -> dict[str, int]:
    return (await service.durable_queue.get_stats())['counts']


@pytest.fixture
def graphiti(monkeypatch) -> AsyncMock:
    """maintenance_service builds a real MemoryService whose backends are doubles."""
    graphiti = AsyncMock()
    monkeypatch.setattr(f'{_UTILS}.GraphitiBackend', MagicMock(return_value=graphiti))
    monkeypatch.setattr(f'{_UTILS}.Mem0Backend', MagicMock(return_value=AsyncMock()))
    return graphiti


class TestEachOpeningOnARealService:
    """FULL opens the journal and the queue store; READS and NONE open no queue store."""

    @pytest.mark.asyncio
    async def test_full_leaves_in_flight_and_pending_rows_untouched_and_runs_no_worker(
        self, graphiti, mock_config,
    ):
        """PRD ε row 16, the 6293 tripwire: a FULL opening over a folder holding
        another process's in_flight and pending rows neither recovers the
        in_flight rows nor drains anything, and runs no graph maintenance."""
        from fused_memory.maintenance._utils import maintenance_service

        # Served BEFORE seeding: start() recovers in_flight rows, and a FULL
        # opening requires a folder a server has served (PRD ζ).
        await serve_queue_folder(mock_config.queue.data_dir)
        await seed_queue_store(mock_config.queue.data_dir, pending=2, in_flight=2)

        async with maintenance_service(config=mock_config) as (_, service):
            assert _journal_db(mock_config)
            graphiti.initialize.assert_awaited_once()
            counts = await poll_until_stable(lambda: _queue_counts(service), settle=0.3)
            assert counts == {'pending': 2, 'in_flight': 2}
            assert durable_queue_worker_tasks() == []
            graphiti.add_episode.assert_not_awaited()
            graphiti.run_startup_maintenance.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_full_over_a_folder_never_started_is_refused_before_yield_with_the_service_closed(
        self, graphiti, mock_config,
    ):
        """PRD ζ row 18 on a real service: the folder was never started, so
        nothing a FULL run queued there would ever be drained."""
        from fused_memory.maintenance._utils import QueueNotServed, maintenance_service

        with pytest.raises(QueueNotServed) as excinfo:
            async with maintenance_service(config=mock_config):
                pytest.fail('the body must not run')

        assert excinfo.value.data_dir == os.path.realpath(mock_config.queue.data_dir)
        graphiti.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_full_over_a_folder_started_once_yields(self, graphiti, mock_config):
        """A folder a server has started yields; the factory itself still starts nothing."""
        from fused_memory.maintenance._utils import maintenance_service

        stamp = await serve_queue_folder(mock_config.queue.data_dir)

        async with maintenance_service(config=mock_config) as (_, service):
            assert await service.durable_queue.served() == stamp
            assert durable_queue_worker_tasks() == []

    @pytest.mark.asyncio
    async def test_reads_opens_no_queue_store_and_cannot_start(self, graphiti, mock_config):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_service

        async with maintenance_service(
            config=mock_config, open_as=ServiceOpen.READS,
        ) as (_, service):
            graphiti.initialize.assert_awaited_once_with()
            graphiti.run_startup_maintenance.assert_not_awaited()
            with pytest.raises(RuntimeError):
                await service.durable_queue.get_stats()
            with pytest.raises(RuntimeError):
                await service.start()
            assert durable_queue_worker_tasks() == []

    @pytest.mark.asyncio
    async def test_none_opens_nothing_and_cannot_start(self, graphiti, mock_config):
        from fused_memory.maintenance._utils import ServiceOpen, maintenance_service

        async with maintenance_service(
            config=mock_config, open_as=ServiceOpen.NONE,
        ) as (_, service):
            graphiti.initialize.assert_not_awaited()
            assert not _journal_db(mock_config)
            with pytest.raises(RuntimeError):
                await service.start()


class TestOpenQdrantClient:
    """open_qdrant_client: the raw Qdrant transport an operator script writes through."""

    @pytest.fixture
    def client_cls(self, monkeypatch):
        """The AsyncQdrantClient class double; its instance's close is awaitable."""
        client = MagicMock(name='AsyncQdrantClient()')
        client.close = AsyncMock()
        cls = MagicMock(name='AsyncQdrantClient', return_value=client)
        monkeypatch.setattr(f'{_UTILS}.AsyncQdrantClient', cls)
        return cls

    @staticmethod
    def _close_warnings(caplog) -> list[logging.LogRecord]:
        return [
            r for r in caplog.records
            if r.levelno == logging.WARNING and r.exc_info and isinstance(r.exc_info[1], ConnectionError)
        ]

    @pytest.mark.asyncio
    async def test_builds_one_client_on_the_backends_url_and_read_budget(self, client_cls, mock_config):
        """The same url and timeout Mem0Backend._get_async_qdrant builds its client with."""
        from fused_memory.maintenance._utils import open_qdrant_client

        built = client_cls.return_value
        async with open_qdrant_client(mock_config) as client:
            assert client is built
            client_cls.assert_called_once_with(
                url=mock_config.mem0.qdrant_url,
                timeout=int(mock_config.queue.backend_read_timeout_seconds),
            )
            built.close.assert_not_awaited()

        built.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_body_error_still_closes_and_propagates_unchanged(self, client_cls, mock_config):
        from fused_memory.maintenance._utils import open_qdrant_client

        boom = RuntimeError('the write failed')
        with pytest.raises(RuntimeError) as raised:
            async with open_qdrant_client(mock_config):
                raise boom

        assert raised.value is boom
        client_cls.return_value.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_close_error_is_logged_not_raised(self, client_cls, mock_config, caplog):
        from fused_memory.maintenance._utils import open_qdrant_client

        client_cls.return_value.close = AsyncMock(side_effect=ConnectionError('already gone'))
        with caplog.at_level(logging.WARNING, logger=_UTILS):
            async with open_qdrant_client(mock_config):
                pass

        assert len(self._close_warnings(caplog)) == 1

    @pytest.mark.asyncio
    async def test_a_close_error_never_masks_the_body_error(self, client_cls, mock_config, caplog):
        from fused_memory.maintenance._utils import open_qdrant_client

        client_cls.return_value.close = AsyncMock(side_effect=ConnectionError('already gone'))
        boom = RuntimeError('the write failed')
        with caplog.at_level(logging.WARNING, logger=_UTILS), pytest.raises(RuntimeError) as raised:
            async with open_qdrant_client(mock_config):
                raise boom

        assert raised.value is boom
        assert len(self._close_warnings(caplog)) == 1
