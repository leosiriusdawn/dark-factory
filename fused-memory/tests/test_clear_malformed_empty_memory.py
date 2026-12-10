"""Tests for scripts/clear_malformed_empty_memory.py.

Loaded via importlib so the script (not on PYTHONPATH) can be tested without
sys.path pollution -- mirrors the pattern in test_consolidate_namespace_families.py.
"""
from __future__ import annotations

import sys
import types
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_helpers import load_script_module, pydantic_spec
from _maintenance_stores_over import StoresDoubles, stores_over_doubles
from _store_mutation_preflight_contract import (
    SENTINEL,
    deny,
    fail_closed_records,
    neutralise_fixture,
)

from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.models.scope import Scope
from fused_memory.utils.store_mutation_preflight import StoreMutationUnavailable

SCRIPT_PATH = Path(__file__).parent.parent / 'scripts' / 'clear_malformed_empty_memory.py'


_mod = load_script_module(SCRIPT_PATH, mod_name='clear_malformed_empty_memory')


# ===========================================================================
# Helpers
# ===========================================================================

_MALFORMED = {'data': '', 'category': None, 'agent_id': None}
_HEALTHY = {
    'data': 'Task 1470 wired /audit into /review Phase-2 Architectural Coherence.',
    'category': 'observations_and_summaries',
    'agent_id': 'claude-task-1470-implementer',
}
_COLLECTION = 'fused_dark_factory'
_POINT_DELETE_OPERATION = 'clear_malformed_empty_memory_point_delete'


def _make_qdrant_mock(*, delete_error: Exception | None = None) -> AsyncMock:
    """AsyncMock stand-in for the raw AsyncQdrantClient ``open_qdrant_client``
    yields: the transport of the point delete, and of nothing else."""
    client = AsyncMock()
    client.delete = AsyncMock(return_value=None, side_effect=delete_error)
    return client


class _RawClientOpener:
    """The ``open_qdrant`` run() is handed: each opening yields *client* and
    records the config it was opened over."""

    def __init__(self, client: AsyncMock) -> None:
        self.client = client
        self.opened: list[Any] = []

    @asynccontextmanager
    async def __call__(self, config: Any):
        self.opened.append(config)
        yield self.client


def _opener(*, delete_error: Exception | None = None) -> _RawClientOpener:
    return _RawClientOpener(_make_qdrant_mock(delete_error=delete_error))


def _malformed_doubles(payload: dict | None) -> StoresDoubles:
    """One run's stores. Its Mem0 double's ``get_point_by_id`` returns
    *payload* (None is an absent record); the service double has no backend
    attribute."""
    config = MagicMock(spec_set=pydantic_spec(FusedMemoryConfig))
    config.mem0.collection_prefix = 'fused'
    mem0 = MagicMock(spec=Mem0Backend)
    mem0.get_point_by_id = AsyncMock(return_value=payload)
    return stores_over_doubles(config=config, mem0=mem0)


def _args(memory_id: str = 'id1', *, apply: bool, project_id: str = 'dark_factory'):
    return types.SimpleNamespace(memory_id=memory_id, project_id=project_id, apply=apply)


def _journal_rows(write_journal) -> list[dict]:
    return [call.kwargs for call in write_journal.log_write_op.await_args_list]


_neutralise = neutralise_fixture(
    _mod,
    note="""``run(..., apply=True)`` runs the preflight before it reads (task
    4127). This suite is deliberately MOCK-unit (a Mem0 double, an AsyncMock
    Qdrant client, no live Qdrant). ``TestRunApplyStoreMutationPreflight``
    re-rigs this per test -- to refuse, to record, or to pass -- so the guard's
    own behaviour is still pinned explicitly rather than assumed away.""",
)


# ===========================================================================
# Tests: is_malformed_empty_payload
# ===========================================================================

class TestIsMalformedEmptyPayload:
    """Tests for the pure function is_malformed_empty_payload(payload) -> bool."""

    def test_true_when_content_category_and_agent_id_all_absent(self):
        """The exact malformed fingerprint: empty content, category=None,
        agent_id=None."""
        payload = {'data': '', 'category': None, 'agent_id': None}

        assert _mod.is_malformed_empty_payload(payload) is True

    def test_true_when_keys_entirely_missing(self):
        """Missing keys are treated the same as explicit None -- an empty
        dict is still malformed."""
        payload = {}

        assert _mod.is_malformed_empty_payload(payload) is True

    def test_false_when_content_present(self):
        """Non-empty content alone rules out malformed, even with
        category/agent_id both None."""
        payload = {'data': 'some real content', 'category': None, 'agent_id': None}

        assert _mod.is_malformed_empty_payload(payload) is False

    def test_false_when_category_present(self):
        """A set category alone rules out malformed, even with empty
        content and agent_id=None."""
        payload = {'data': '', 'category': 'observations_and_summaries', 'agent_id': None}

        assert _mod.is_malformed_empty_payload(payload) is False

    def test_false_when_agent_id_present(self):
        """A set agent_id alone rules out malformed, even with empty
        content and category=None."""
        payload = {'data': '', 'category': None, 'agent_id': 'claude-task-2691-implementer'}

        assert _mod.is_malformed_empty_payload(payload) is False

    def test_false_for_healthy_observations_and_summaries_payload(self):
        """A realistic healthy record -- non-empty content, category set,
        agent_id set -- must never be classified malformed."""
        payload = {
            'data': 'Task 1470 wired /audit into /review Phase-2 Architectural Coherence.',
            'category': 'observations_and_summaries',
            'agent_id': 'claude-task-1470-implementer',
        }

        assert _mod.is_malformed_empty_payload(payload) is False


# ===========================================================================
# Tests: classify_payload
# ===========================================================================

class TestClassifyPayload:
    """Tests for the pure function classify_payload(payload_or_none) -> str."""

    def test_none_classifies_absent(self):
        """A None payload (record not found) classifies as 'absent'."""
        assert _mod.classify_payload(None) == 'absent'

    def test_malformed_fingerprint_classifies_malformed(self):
        """A payload matching the malformed fingerprint classifies as
        'malformed'."""
        payload = {'data': '', 'category': None, 'agent_id': None}

        assert _mod.classify_payload(payload) == 'malformed'

    def test_healthy_payload_classifies_healthy(self):
        """A payload NOT matching the malformed fingerprint classifies as
        'healthy'."""
        payload = {
            'data': 'Task 1470 wired /audit into /review Phase-2 Architectural Coherence.',
            'category': 'observations_and_summaries',
            'agent_id': 'claude-task-1470-implementer',
        }

        assert _mod.classify_payload(payload) == 'healthy'

    def test_empty_dict_classifies_malformed_not_absent(self):
        """An empty (but present) payload dict is 'malformed', distinct
        from a None (absent) record."""
        assert _mod.classify_payload({}) == 'malformed'


# ===========================================================================
# Tests: delete_point
# ===========================================================================

class TestDeletePoint:
    """Tests for async delete_point(client, collection, memory_id)."""

    @pytest.mark.asyncio
    async def test_calls_delete_exactly_once_with_collection_and_points_selector(self):
        """delete is awaited exactly once, with collection_name=collection and
        a points_selector carrying memory_id."""
        from qdrant_client.http import models as qmodels

        client = _make_qdrant_mock()

        await _mod.delete_point(client, 'fused_dark_factory', '028edb1f-299c-4755-9432-f5a9fde97677')

        client.delete.assert_awaited_once()
        call_kwargs = client.delete.call_args.kwargs
        assert call_kwargs.get('collection_name') == 'fused_dark_factory'
        points_selector = call_kwargs.get('points_selector')
        assert isinstance(points_selector, qmodels.PointIdsList)
        assert points_selector.points == ['028edb1f-299c-4755-9432-f5a9fde97677']


# ===========================================================================
# Tests: build_report
# ===========================================================================

class TestBuildReport:
    """Tests for the pure function build_report(...) -> dict."""

    def test_report_shape(self):
        """Returned dict has exactly the six report keys."""
        report = _mod.build_report(
            memory_id='id1', collection='fused_dark_factory', classification='malformed',
            dry_run=True, deleted=False, payload={},
        )

        assert set(report.keys()) == {
            'memory_id', 'collection', 'classification', 'dry_run', 'deleted', 'payload',
        }

    def test_fields_passed_through_verbatim(self):
        """Every field is passed through verbatim, not recomputed."""
        payload = {'data': '', 'category': None, 'agent_id': None}

        report = _mod.build_report(
            memory_id='028edb1f-299c-4755-9432-f5a9fde97677', collection='fused_dark_factory',
            classification='malformed', dry_run=False, deleted=True, payload=payload,
        )

        assert report['memory_id'] == '028edb1f-299c-4755-9432-f5a9fde97677'
        assert report['collection'] == 'fused_dark_factory'
        assert report['classification'] == 'malformed'
        assert report['dry_run'] is False
        assert report['deleted'] is True
        assert report['payload'] == payload

    def test_payload_none_for_absent_record(self):
        """An absent record's payload (None) is preserved, not coerced to {}."""
        report = _mod.build_report(
            memory_id='absent-id', collection='fused_dark_factory', classification='absent',
            dry_run=True, deleted=False, payload=None,
        )

        assert report['payload'] is None


# ===========================================================================
# Tests: resolve_exit_code
# ===========================================================================

class TestResolveExitCode:
    """Tests for the pure function resolve_exit_code(report) -> int."""

    def test_healthy_and_applied_returns_1(self):
        """A healthy record with dry_run=False (an --apply run that refused
        to delete) is the loud-refusal case -> exit 1."""
        report = _mod.build_report(
            memory_id='id1', collection='c', classification='healthy',
            dry_run=False, deleted=False, payload={'data': 'real content'},
        )

        assert _mod.resolve_exit_code(report) == 1

    def test_healthy_and_dry_run_returns_0(self):
        """A healthy record under dry-run (no --apply) is just a report,
        never a failure -> exit 0."""
        report = _mod.build_report(
            memory_id='id1', collection='c', classification='healthy',
            dry_run=True, deleted=False, payload={'data': 'real content'},
        )

        assert _mod.resolve_exit_code(report) == 0

    def test_malformed_returns_0_regardless_of_dry_run(self):
        """A malformed record always exits 0, whether or not it was applied."""
        for dry_run, deleted in ((True, False), (False, True)):
            report = _mod.build_report(
                memory_id='id1', collection='c', classification='malformed',
                dry_run=dry_run, deleted=deleted, payload={},
            )

            assert _mod.resolve_exit_code(report) == 0

    def test_absent_returns_0_regardless_of_dry_run(self):
        """An absent record (idempotent success) always exits 0."""
        for dry_run in (True, False):
            report = _mod.build_report(
                memory_id='id1', collection='c', classification='absent',
                dry_run=dry_run, deleted=False, payload=None,
            )

            assert _mod.resolve_exit_code(report) == 0


# ===========================================================================
# Tests: run
# ===========================================================================

class TestRun:
    """Tests for async run(args, stores, *, open_qdrant) -> dict.

    The payload is read through the stores' Mem0 backend; the raw client is
    only the point delete's transport, opened for that delete alone."""

    @pytest.mark.asyncio
    async def test_the_payload_is_read_through_the_stores_mem0_backend(self):
        doubles = _malformed_doubles(_MALFORMED)
        opener = _opener()

        await _mod.run(
            _args('028edb1f', apply=False, project_id='reify'), doubles.stores, open_qdrant=opener,
        )

        doubles.mem0.get_point_by_id.assert_awaited_once_with(
            '028edb1f', Scope(project_id='reify'),
        )
        assert opener.opened == [], 'a read never opens the raw client'

    @pytest.mark.asyncio
    async def test_the_collection_is_the_scopes_under_the_configured_prefix(self):
        doubles = _malformed_doubles(_MALFORMED)
        doubles.config.mem0.collection_prefix = 'legacy'

        report = await _mod.run(
            _args(apply=False, project_id='reify'), doubles.stores, open_qdrant=_opener(),
        )

        assert report['collection'] == 'legacy_reify'

    @pytest.mark.asyncio
    async def test_dry_run_malformed_no_delete(self):
        """(a) apply=False + malformed: report reflects the classification,
        dry_run True, deleted False, and delete is never awaited."""
        doubles = _malformed_doubles(_MALFORMED)
        opener = _opener()

        report = await _mod.run(_args(apply=False), doubles.stores, open_qdrant=opener)

        assert report['classification'] == 'malformed'
        assert report['dry_run'] is True
        assert report['deleted'] is False
        assert report['payload'] == _MALFORMED
        assert opener.opened == []
        assert _mod.resolve_exit_code(report) == 0

    @pytest.mark.asyncio
    async def test_apply_malformed_deletes(self):
        """(b) apply=True + malformed: delete is awaited once on the scope's
        collection, report reflects deleted=True, exit code 0."""
        from qdrant_client.http import models as qmodels

        doubles = _malformed_doubles(_MALFORMED)
        opener = _opener()

        report = await _mod.run(_args(apply=True), doubles.stores, open_qdrant=opener)

        assert opener.opened == [doubles.config], 'the raw client is opened over the run config'
        opener.client.delete.assert_awaited_once_with(
            collection_name=_COLLECTION,
            points_selector=qmodels.PointIdsList(points=['id1']),
        )
        assert report['deleted'] is True
        assert report['classification'] == 'malformed'
        assert _mod.resolve_exit_code(report) == 0

    @pytest.mark.asyncio
    async def test_apply_healthy_refuses_loudly(self, caplog):
        """(c) apply=True + healthy: delete is NEVER awaited (fail-safe),
        classification 'healthy', exit code 1 (loud refusal), and a WARNING
        is logged."""
        doubles = _malformed_doubles(_HEALTHY)
        opener = _opener()

        with caplog.at_level('WARNING'):
            report = await _mod.run(_args(apply=True), doubles.stores, open_qdrant=opener)

        assert opener.opened == [], 'a refused delete never opens the raw client'
        assert report['classification'] == 'healthy'
        assert report['deleted'] is False
        assert _mod.resolve_exit_code(report) == 1
        assert any(rec.levelname == 'WARNING' for rec in caplog.records), (
            f'Expected a WARNING refusing the delete, got: {[r.message for r in caplog.records]}'
        )

    @pytest.mark.asyncio
    async def test_apply_absent_idempotent_success(self):
        """(d) apply=True + absent (get_point_by_id -> None): no delete
        attempted, classification 'absent', exit code 0 (idempotent success)."""
        doubles = _malformed_doubles(None)
        opener = _opener()

        report = await _mod.run(_args('already-gone', apply=True), doubles.stores, open_qdrant=opener)

        assert opener.opened == [], 'nothing to delete, so the raw client is never opened'
        assert report['classification'] == 'absent'
        assert report['deleted'] is False
        assert report['payload'] is None
        assert _mod.resolve_exit_code(report) == 0

    @pytest.mark.asyncio
    async def test_dry_run_healthy_no_delete(self):
        """(e) apply=False + healthy: no delete attempted, exit code 0."""
        doubles = _malformed_doubles(_HEALTHY)
        opener = _opener()

        report = await _mod.run(_args(apply=False), doubles.stores, open_qdrant=opener)

        assert opener.opened == []
        assert report['classification'] == 'healthy'
        assert report['deleted'] is False
        assert _mod.resolve_exit_code(report) == 0


# ===========================================================================
# Tests: the raw point delete is journaled (task 9208, S26-5: B)
# ===========================================================================

class TestRunJournalsThePointDelete:
    """The point delete is a raw Qdrant write with no MemoryService
    counterpart, so an applied delete leaves exactly one write_ops row."""

    @pytest.mark.asyncio
    async def test_an_applied_delete_journals_one_success_row(self):
        doubles = _malformed_doubles(_MALFORMED)

        await _mod.run(_args('028edb1f', apply=True), doubles.stores, open_qdrant=_opener())

        rows = _journal_rows(doubles.write_journal)
        assert [
            (row['operation'], row['params'], row['success'], row['source'], row['project_id'])
            for row in rows
        ] == [(
            _POINT_DELETE_OPERATION, {'memory_id': '028edb1f', 'collection': _COLLECTION},
            True, 'maintenance', 'dark_factory',
        )]

    @pytest.mark.asyncio
    async def test_a_raising_delete_journals_one_failure_row_and_propagates(self):
        doubles = _malformed_doubles(_MALFORMED)
        opener = _opener(delete_error=ConnectionError('qdrant unreachable'))

        with pytest.raises(ConnectionError, match='qdrant unreachable'):
            await _mod.run(_args(apply=True), doubles.stores, open_qdrant=opener)

        rows = _journal_rows(doubles.write_journal)
        assert [(row['operation'], row['success']) for row in rows] == [
            (_POINT_DELETE_OPERATION, False),
        ]
        assert 'qdrant unreachable' in rows[0]['error']

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'payload, apply',
        [(_HEALTHY, True), (None, True), (_MALFORMED, False), (_HEALTHY, False)],
        ids=['healthy-apply', 'absent-apply', 'malformed-dry-run', 'healthy-dry-run'],
    )
    async def test_a_run_that_deletes_nothing_journals_nothing(self, payload, apply):
        """Positive control: test_an_applied_delete_journals_one_success_row."""
        doubles = _malformed_doubles(payload)
        opener = _opener()

        await _mod.run(_args(apply=apply), doubles.stores, open_qdrant=opener)

        assert _journal_rows(doubles.write_journal) == []
        assert opener.opened == [], 'the raw client is never opened'


# ===========================================================================
# Tests: _build_parser
# ===========================================================================

class TestBuildParser:
    """Tests for the CLI parser factory _build_parser()."""

    def test_no_args_raises_system_exit(self):
        """--memory-id is required -- parsing with no args raises SystemExit."""
        parser = _mod._build_parser()

        with pytest.raises(SystemExit):
            parser.parse_args([])

    def test_defaults_project_id_and_apply(self):
        """Only --memory-id given: project_id defaults to 'dark_factory' and
        apply defaults to False."""
        parser = _mod._build_parser()

        args = parser.parse_args(['--memory-id', 'X'])

        assert args.memory_id == 'X'
        assert args.project_id == 'dark_factory'
        assert args.apply is False

    def test_project_id_and_apply_overridable(self):
        """--project-id and --apply both override their defaults."""
        parser = _mod._build_parser()

        args = parser.parse_args(['--memory-id', 'X', '--project-id', 'reify', '--apply'])

        assert args.memory_id == 'X'
        assert args.project_id == 'reify'
        assert args.apply is True


# ===========================================================================
# Tests: --apply store-mutation preflight
# ===========================================================================

class TestRunApplyStoreMutationPreflight:
    """``--apply`` refuses to START when this process cannot write mem0's store.

    Ported from ``test_sweep_toolcall_xml_leak.TestRunApplyStoreMutationPreflight``
    (task 3686), which is the in-repo precedent for this contract.

    This script is the odd one out among the six call sites and deliberately so:
    it bypasses mem0 entirely, issuing a raw ``AsyncQdrantClient.delete``
    (because mem0's ``AsyncMemory.delete()`` would ``KeyError`` on the
    null-payload records this tool targets). So mem0's SQLite history write --
    the half of the measured 7d073281 incident that landlock denied -- never
    happens here, and the split-mutation failure mode is not the direct hazard.

    The guard still belongs: a raw Qdrant delete is a NETWORK call to
    localhost:6333, and landlock governs the FILESYSTEM only, so no sandbox
    can stop it. An application-level refusal is the only available control,
    which makes this the purest instance of the module's stated policy rather
    than an exception to it.
    """

    @pytest.mark.asyncio
    async def test_apply_performs_zero_mutations_when_the_store_is_unwritable(
        self, monkeypatch
    ):
        """The whole point: refuse to start rather than half-complete."""
        deny(_mod, monkeypatch)
        doubles = _malformed_doubles(_MALFORMED)
        opener = _opener()

        with pytest.raises(
            StoreMutationUnavailable, match=SENTINEL
        ):
            await _mod.run(_args(apply=True), doubles.stores, open_qdrant=opener)

        assert opener.opened == [], 'a refused run never opens the raw client'
        assert _journal_rows(doubles.write_journal) == []

    @pytest.mark.asyncio
    async def test_the_guard_sits_before_the_read_not_before_the_delete(
        self, monkeypatch
    ):
        """It aborts without even reading -- one probe per run, and no
        round-trip to a store it was never going to be allowed to mutate."""
        deny(_mod, monkeypatch)
        doubles = _malformed_doubles(_MALFORMED)
        opener = _opener()

        with pytest.raises(StoreMutationUnavailable):
            await _mod.run(_args(apply=True), doubles.stores, open_qdrant=opener)

        doubles.mem0.get_point_by_id.assert_not_awaited()
        assert opener.opened == []

    @pytest.mark.asyncio
    async def test_a_dry_run_is_never_gated_on_write_capability(self, monkeypatch):
        """A read-only run mutates nothing, so it must not require the ability
        to mutate. Gating it would break this module's core promise -- that the
        payload + classification report can always be obtained safely, from
        anywhere. That report IS the investigation (module docstring).
        """
        deny(_mod, monkeypatch)
        doubles = _malformed_doubles(_MALFORMED)
        opener = _opener()

        report = await _mod.run(_args(apply=False), doubles.stores, open_qdrant=opener)

        assert report['classification'] == 'malformed'
        assert report['dry_run'] is True
        assert report['deleted'] is False
        doubles.mem0.get_point_by_id.assert_awaited_once()
        assert opener.opened == []
        assert _mod.resolve_exit_code(report) == 0

    @pytest.mark.asyncio
    async def test_apply_is_unchanged_when_the_preflight_passes(self):
        """Happy path: a writable environment deletes exactly as before."""
        doubles = _malformed_doubles(_MALFORMED)
        opener = _opener()

        report = await _mod.run(_args(apply=True), doubles.stores, open_qdrant=opener)

        opener.client.delete.assert_awaited_once()
        assert report['classification'] == 'malformed'
        assert report['dry_run'] is False
        assert report['deleted'] is True
        assert report['payload'] == _MALFORMED
        assert _mod.resolve_exit_code(report) == 0

    @pytest.mark.asyncio
    async def test_the_probe_names_the_operation_being_gated(self, monkeypatch):
        """The refusal has to be attributable in a log, so the operation string
        identifies this script and its mutating mode."""
        calls: list[dict] = []
        monkeypatch.setattr(
            _mod, 'assert_store_mutation_allowed', lambda **kw: calls.append(kw)
        )

        await _mod.run(
            _args(apply=True), _malformed_doubles(_MALFORMED).stores, open_qdrant=_opener(),
        )

        assert len(calls) == 1, 'probed ONCE per run, not once per record'
        assert 'clear_malformed_empty_memory' in calls[0]['operation']
        assert '--apply' in calls[0]['operation']

    def test_the_refusal_is_loud_and_reaches_mains_fatal_abort_path(
        self, monkeypatch, caplog, make_fake_maintenance_stores,
    ):
        """Pinned surfacing: the exception PROPAGATES out of ``run``, so
        ``main``'s blanket ``except Exception`` (the fatal arm) catches it and
        returns 2. A silent zero-exit refusal is the exact failure mode this
        task exists to prevent, so the non-zero outcome is asserted end-to-end
        -- together with the guard site's own fail-closed diagnosis, which is
        all that distinguishes this exit 2 from a crashed cleanup in a journal.

        Sync, not async: ``main`` calls ``asyncio.run`` itself. The store
        factory and the raw client's transport class are patched on their home
        module, so no live store or client is built.
        """
        deny(_mod, monkeypatch)
        doubles, client_cls = _patch_main_openers(
            monkeypatch, make_fake_maintenance_stores, _MALFORMED,
        )
        monkeypatch.setattr(
            sys, 'argv',
            ['clear_malformed_empty_memory.py', '--memory-id', 'id1', '--apply'],
        )

        with caplog.at_level('ERROR'):
            exit_code = _mod.main()

        assert exit_code == 2
        # ``main``'s own generic "fatal error during cleanup" ERROR shares this
        # logger AND this level, so only the markers can tell the two apart.
        (record,) = fail_closed_records(caplog, 'clear_malformed_empty_memory')
        assert SENTINEL in record.getMessage(), (
            "main's blanket handler only says 'fatal error during cleanup', so "
            'the guard site must log the fail-closed diagnosis itself; got: '
            f'{[rec.getMessage() for rec in caplog.records]}'
        )
        assert client_cls.call_count == 0, 'the raw client is never opened'
        doubles.mem0.get_point_by_id.assert_not_awaited()


# ===========================================================================
# Tests: main() opens the stores, and run() the raw client, over one config
# ===========================================================================

def _patch_main_openers(monkeypatch, make_fake_maintenance_stores, payload: dict | None):
    """Patch the store factory and the raw client's transport class on their
    home module, and the config main builds.

    ``run`` reaches the real ``open_qdrant_client`` through its default, so
    the client is replaced one layer down, where that opener builds it.
    Returns ``(doubles, client_cls)``: the doubles behind the stores the
    patched ``maintenance_stores`` yields, and the AsyncQdrantClient class
    double, whose instance is the raw client.
    """
    from fused_memory.config import schema as _schema

    doubles = _malformed_doubles(payload)
    fake_stores = make_fake_maintenance_stores(
        doubles.config, doubles.service, graphiti=doubles.graphiti, mem0=doubles.mem0,
        write_journal=doubles.write_journal,
    )
    client_cls = MagicMock(name='AsyncQdrantClient', return_value=_make_qdrant_mock())

    monkeypatch.setattr(_schema, 'FusedMemoryConfig', lambda: doubles.config)
    monkeypatch.setattr('fused_memory.maintenance._utils.maintenance_stores', fake_stores)
    monkeypatch.setattr('fused_memory.maintenance._utils.AsyncQdrantClient', client_cls)
    return doubles, client_cls


class TestMainWiring:
    def test_an_applied_run_deletes_through_the_opened_client_and_journals_it(
        self, monkeypatch, capsys, make_fake_maintenance_stores,
    ):
        doubles, client_cls = _patch_main_openers(
            monkeypatch, make_fake_maintenance_stores, _MALFORMED,
        )
        monkeypatch.setattr(
            sys, 'argv',
            ['clear_malformed_empty_memory.py', '--memory-id', 'id1', '--apply'],
        )

        exit_code = _mod.main()

        assert exit_code == 0
        client_cls.assert_called_once()
        assert client_cls.call_args.kwargs['url'] is doubles.config.mem0.qdrant_url, (
            'the raw client is opened over the run config'
        )
        doubles.mem0.get_point_by_id.assert_awaited_once_with(
            'id1', Scope(project_id='dark_factory'),
        )
        client = client_cls.return_value
        client.delete.assert_awaited_once()
        client.close.assert_awaited_once()
        assert [row['operation'] for row in _journal_rows(doubles.write_journal)] == [
            _POINT_DELETE_OPERATION,
        ]
        capsys.readouterr()


# ===========================================================================
# Tests: main() fatal-error exit-code path
# ===========================================================================

class TestMainFatalErrorHandling:
    """Tests for main()'s top-level try/except around asyncio.run -- the
    one previously-untested leg of the exit-code contract (0 dry-run /
    0 malformed / 1 healthy-apply / 2 fatal)."""

    def test_returns_2_and_logs_exception_on_fatal_error(self, monkeypatch, caplog):
        """If asyncio.run(...) raises, main() must catch it, log via
        logger.exception (sweep_orphan_flag_markers.main pattern), and
        return 2 -- without ever printing a report or calling
        resolve_exit_code."""
        monkeypatch.setattr(sys, 'argv', ['clear_malformed_empty_memory.py', '--memory-id', 'id1'])

        def _boom(coro, *args, **kwargs):
            coro.close()  # avoid a 'coroutine was never awaited' warning
            raise RuntimeError('simulated fatal error')

        monkeypatch.setattr(_mod.asyncio, 'run', _boom)

        with caplog.at_level('ERROR'):
            result = _mod.main()

        assert result == 2
        assert any(
            rec.levelname == 'ERROR' and 'fatal error during cleanup' in rec.message
            for rec in caplog.records
        ), f'Expected an ERROR log for the fatal error, got: {[r.message for r in caplog.records]}'
