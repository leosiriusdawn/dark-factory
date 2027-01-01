"""Tests for chronic_flake.py: reify's chronic-flaky WARNING lines as flake-ledger
occurrences (tasks 2358, 3794; plans/flake-ledger-prd.md §5.10).

Covers:
- OrchestratorConfig ChronicFlakeConfig submodel defaults + defaults.yaml
  round-trip
- reify chronic-flaky WARNING line, column-0 anchored parsing
- record_chronic_markers: each marker becomes one chronic_marker occurrence and
  one due item, gated on chronic_flake.enabled, never raising
- SchedulerChronicFlakeTaskClient, the flake ledger's task-store adapter
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from _orch_helpers import CannedMcpSession, mcp_tool_envelope
from _packaged_defaults import load_packaged_defaults
from _paging_statuses_session import PagingStatusesSession, numbered_statuses
from shared.mcp_envelope import EnvelopeParseError
from shared.status_paging import STATUSES_SAFE_PAGE_SIZE, StatusPagingError
from shared.task_submit import SubmitFailed, SubmitOutcome, SubmittedTask, SubmittedTicket

from orchestrator.config import OrchestratorConfig

# ── Step-1 / Step-2: Config default tests ─────────────────────────────────────


class TestChronicFlakeConfigDefaults:
    """OrchestratorConfig exposes a ``ChronicFlakeConfig`` submodel whose marker feed
    ships ON (``enabled: true``, the hot-reloadable kill switch).  The four retired
    leaves keep their defaults so existing configs still validate
    (plans/flake-ledger-prd.md §11 Q4)."""

    def test_pydantic_default_enabled_is_true(self):
        from orchestrator.config import ChronicFlakeConfig
        field_info = ChronicFlakeConfig.model_fields['enabled']
        assert field_info.default is True

    def test_pydantic_default_threshold(self):
        from orchestrator.config import ChronicFlakeConfig
        field_info = ChronicFlakeConfig.model_fields['threshold']
        assert field_info.default == 3

    def test_pydantic_default_window(self):
        from orchestrator.config import ChronicFlakeConfig
        field_info = ChronicFlakeConfig.model_fields['window']
        assert field_info.default == 20

    def test_pydantic_default_rate_limit_days(self):
        from orchestrator.config import ChronicFlakeConfig
        field_info = ChronicFlakeConfig.model_fields['rate_limit_days']
        assert field_info.default == 7

    def test_pydantic_default_ledger_relpath(self):
        from orchestrator.config import ChronicFlakeConfig
        field_info = ChronicFlakeConfig.model_fields['ledger_relpath']
        assert field_info.default == 'data/verify-logs/flaky-ledger.jsonl'

    @pytest.mark.usefixtures("code_default_config")
    def test_reachable_as_orchestrator_config_attribute(self):
        config = OrchestratorConfig()
        assert config.chronic_flake.enabled is True
        assert config.chronic_flake.threshold == 3
        assert config.chronic_flake.window == 20
        assert config.chronic_flake.rate_limit_days == 7
        assert config.chronic_flake.ledger_relpath == 'data/verify-logs/flaky-ledger.jsonl'

    @pytest.mark.usefixtures("code_default_config")
    def test_defaults_yaml_block_round_trips(self):
        """The shipped defaults.yaml declares the same chronic_flake: block
        explicitly (including enabled: true) so the kill switch is discoverable
        in orchestrator.yaml without guessing at Pydantic defaults, mirroring
        the git:/psi_admission: precedent."""
        config = OrchestratorConfig()
        defaults = load_packaged_defaults()
        assert 'chronic_flake' in defaults
        block = defaults['chronic_flake']
        assert block['enabled'] is True
        assert config.chronic_flake.enabled == block['enabled']
        assert config.chronic_flake.threshold == block['threshold']
        assert config.chronic_flake.window == block['window']
        assert config.chronic_flake.rate_limit_days == block['rate_limit_days']
        assert config.chronic_flake.ledger_relpath == block['ledger_relpath']


# ── Step-3 / Step-4: reify chronic-flaky WARNING line parsing ─────────────────


# Byte-for-byte reify tests/infra/run_all.sh::_ra_flaky_chronic_check echo (reify main 7e64c534ff).
def _reify_chronic_warning(
    name: str, *, count: int | str, window: int | str, threshold: int
) -> str:
    return (
        f'WARNING: chronic flaky member {name} (flaky in {count} of last {window} '
        f'recorded runs; N={threshold}) -- run_all.sh serial retry-once is masking it; '
        f'observability only, not hard-failing (policy deferred, task #5142)'
    )


_REIFY_WARNING = _reify_chronic_warning('test_pool_x.sh', count=3, window=20, threshold=3)
_REIFY_HEAD = _REIFY_WARNING.partition('; N=')[0]


class TestParseChronicFlakyMarkers:
    """``parse_chronic_flaky_markers`` reads reify's chronic-flaky WARNING
    line, anchored at column 0, mirroring ``verify._match_clock_marker``
    (reify esc-4791-52 / task 4998): a quoted, prefixed or indented copy
    must NOT match."""

    def test_reify_warning_line_parses(self):
        from orchestrator.chronic_flake import ChronicFlakeMarker, parse_chronic_flaky_markers
        line = _reify_chronic_warning('test_pool_x.sh', count=4, window=20, threshold=3)
        assert parse_chronic_flaky_markers(line) == [
            ChronicFlakeMarker(test='test_pool_x.sh', count=4, window=20),
        ]

    @pytest.mark.parametrize(
        'line',
        [
            pytest.param(f'{_REIFY_HEAD}; N=3)', id='head-alone'),
            pytest.param(f'{_REIFY_HEAD}; N=3) -- some other prose', id='other-trailer'),
        ],
    )
    def test_trailer_after_the_closing_paren_is_not_load_bearing(self, line):
        from orchestrator.chronic_flake import ChronicFlakeMarker, parse_chronic_flaky_markers
        assert parse_chronic_flaky_markers(line) == [
            ChronicFlakeMarker(test='test_pool_x.sh', count=3, window=20),
        ]

    def test_merged_verify_output_yields_every_warning_in_order(self):
        from orchestrator.chronic_flake import ChronicFlakeMarker, parse_chronic_flaky_markers
        blob = '\n'.join([
            'verify.sh: + if test -f tests/infra/run_all.sh; then ... 2>&1; fi',
            '=== FLAKY (passed on serial retry): test_a.sh test_b.sh ===',
            _reify_chronic_warning('test_a.sh', count=3, window=20, threshold=3),
            'running tests/infra/run_all.sh',
            _reify_chronic_warning('test_b.sh', count=5, window=20, threshold=3),
            'verify.sh: all checks passed',
        ])
        assert parse_chronic_flaky_markers(blob) == [
            ChronicFlakeMarker(test='test_a.sh', count=3, window=20),
            ChronicFlakeMarker(test='test_b.sh', count=5, window=20),
        ]

    @pytest.mark.parametrize(
        'output',
        [
            pytest.param('', id='empty'),
            pytest.param('all good\nnothing to see\n', id='plain-lines'),
            pytest.param(f'PASS: T23c: stderr contains {_REIFY_WARNING}', id='quoted-mid-line'),
            pytest.param(f'[harness] 2026-06-26T12:00:00 {_REIFY_WARNING}', id='harness-prefixed'),
            pytest.param(f'    {_REIFY_WARNING}', id='indented'),
            pytest.param(
                _reify_chronic_warning('test_pool_x.sh', count='abc', window=20, threshold=3),
                id='non-digit-count',
            ),
            pytest.param(
                _reify_chronic_warning('test_pool_x.sh', count=3, window='abc', threshold=3),
                id='non-digit-window',
            ),
            pytest.param(f'{_REIFY_HEAD})', id='threshold-missing'),
            pytest.param(f'{_REIFY_HEAD}; N=3)x', id='text-glued-to-paren'),
            pytest.param(
                '=== CHRONIC-FLAKY test=test_pool_x.sh count=3 window=20 ===',
                id='retired-df-invented-form',
            ),
        ],
    )
    def test_non_reify_lines_yield_nothing(self, output):
        from orchestrator.chronic_flake import parse_chronic_flaky_markers
        assert parse_chronic_flaky_markers(output) == []


# ── Task 3794: reify's WARNING lines become flake-ledger occurrences ──────────


_MARKER_HEAD = '3e2d1c0b9a8f7e6d5c4b3a2f1e0d9c8b7a6f5e4d'
_MARKER_TASK = '4242'
_MARKER_NOW = datetime(2026, 12, 6, 12, 30, tzinfo=UTC)
_RETIRED_JSONL = 'data/verify-logs/flaky-ledger.jsonl'


async def _record(output: str, project_root: Path, *, enabled: bool = True) -> object:
    from orchestrator.chronic_flake import record_chronic_markers

    return await record_chronic_markers(
        output,
        enabled=enabled,
        project_root=project_root,
        project_id='dark_factory',
        head_sha=_MARKER_HEAD,
        observing_task_id=_MARKER_TASK,
        now=_MARKER_NOW,
    )


class _UnsplittableOutput(str):
    """A verify output whose split into lines fails."""

    def splitlines(self, keepends: bool = False) -> list[str]:
        raise ValueError('test_output cannot be split into lines')


def _warned(caplog, logger_name: str, naming: str) -> bool:
    return any(
        r.name == logger_name and r.levelno == logging.WARNING and naming in r.getMessage()
        for r in caplog.records
    )


def _marker_rows(project_root):
    from orchestrator.flake_ledger import ledger_db_path, read_occurrences

    return read_occurrences(ledger_db_path(project_root))


def _marker_due(project_root):
    from orchestrator.flake_ledger import ledger_db_path, read_due_items

    items = read_due_items(
        ledger_db_path(project_root), now=datetime(2100, 1, 1, tzinfo=UTC), limit=10_000,
    )
    return [] if items is None else items


@pytest.mark.asyncio
class TestRecordChronicMarkers:
    """``record_chronic_markers`` turns each reify chronic-flaky WARNING line in a verify's
    output into one ``chronic_marker`` occurrence plus one due item, through the one
    recorder body (plans/flake-ledger-prd.md §5.10, B14).  There is no JSONL ledger."""

    async def test_one_warning_line_is_one_occurrence_and_one_due_item(self, tmp_path):
        from orchestrator.flake_ledger import (
            DebtTrigger,
            FlakeCallSite,
            due_item_context,
        )

        jsonl = tmp_path / _RETIRED_JSONL
        assert not jsonl.exists()
        output = _reify_chronic_warning('test_reify_member.sh', count=4, window=20, threshold=3)

        await _record(f'running run_all.sh\n{output}\nall checks passed\n', tmp_path)

        [row] = _marker_rows(tmp_path)
        assert row.test_id == 'test_reify_member.sh'
        assert (row.verdict, row.call_site) == ('passes_in_isolation', 'chronic_marker')
        assert (row.merge_sha, row.task_id) == (_MARKER_HEAD, _MARKER_TASK)
        assert row.psi_cpu_some10 is None
        assert row.observed_at == _MARKER_NOW.isoformat()
        first_line = json.loads(row.detail)['evidence']['first_line']
        assert 'flaky in 4 of last 20 recorded runs' in first_line

        [item] = _marker_due(tmp_path)
        assert (item.test_id, item.call_site) == ('test_reify_member.sh', 'chronic_marker')
        assert (item.head, item.observing_task_id) == (_MARKER_HEAD, _MARKER_TASK)
        ctx = due_item_context(item)
        assert ctx is not None
        assert ctx.call_site is FlakeCallSite.chronic_marker
        assert ctx.trigger is DebtTrigger.reported_chronic
        assert [e.first_line for e in ctx.evidence] == [first_line]
        assert not jsonl.exists()

    async def test_two_warning_lines_are_two_occurrences_and_two_due_items(self, tmp_path):
        output = '\n'.join([
            _reify_chronic_warning('test_a.sh', count=3, window=20, threshold=3),
            _reify_chronic_warning('test_b.sh', count=5, window=20, threshold=3),
        ])

        await _record(output, tmp_path)

        assert sorted(r.test_id for r in _marker_rows(tmp_path)) == ['test_a.sh', 'test_b.sh']
        assert sorted(i.test_id for i in _marker_due(tmp_path)) == ['test_a.sh', 'test_b.sh']

    @pytest.mark.parametrize(
        'output',
        [
            pytest.param('all good\nnothing to see\n', id='no-warning'),
            pytest.param(f'    {_REIFY_WARNING}', id='indented'),
        ],
    )
    async def test_output_with_no_marker_records_nothing(self, tmp_path, output):
        await _record(output, tmp_path)

        assert _marker_rows(tmp_path) == []
        assert _marker_due(tmp_path) == []

    async def test_a_disabled_feed_records_nothing(self, tmp_path):
        await _record(_REIFY_WARNING, tmp_path, enabled=False)

        assert _marker_rows(tmp_path) == []
        assert _marker_due(tmp_path) == []

    async def test_an_unopenable_ledger_is_logged_by_the_ledger_and_never_raised(
        self, tmp_path, caplog,
    ):
        not_a_dir = tmp_path / 'project-root-is-a-file'
        not_a_dir.write_text('')

        with caplog.at_level(logging.WARNING):
            assert await _record(_REIFY_WARNING, not_a_dir) is None

        assert _warned(caplog, 'orchestrator.flake_ledger', 'call_site=chronic_marker'), (
            caplog.records
        )

    async def test_output_that_cannot_be_read_is_logged_and_never_raised(self, tmp_path, caplog):
        with caplog.at_level(logging.WARNING):
            assert await _record(_UnsplittableOutput(_REIFY_WARNING), tmp_path) is None

        assert _warned(caplog, 'orchestrator.chronic_flake', _MARKER_HEAD), caplog.records
        assert _marker_rows(tmp_path) == []


# ── Step-15 / Step-16: SchedulerChronicFlakeTaskClient adapter ────────────────


_FILED = SubmittedTask('fix-7', 'deferred')


class _StubScheduler:
    """Stub scheduler exposing ``dispatch_tool`` and ``submit_task`` — the
    ``SchedulerTaskStore`` surface ``SchedulerChronicFlakeTaskClient`` depends on
    (no import of the real ``Scheduler``, mirroring the module's cross-project
    scope boundary).  ``submit_task`` answers with a canned outcome: parsing the response
    is ``Scheduler.submit_task``'s job, driven for real in
    :class:`TestSubmitTaskThroughTheRealScheduler`."""

    def __init__(
        self,
        return_value=None,
        raises: BaseException | None = None,
        *,
        submit_outcome: SubmitOutcome = _FILED,
    ):
        self.return_value = return_value
        self.raises = raises
        self.submit_outcome = submit_outcome
        self.calls: list[tuple[str, dict, float | None]] = []
        self.submit_calls: list[tuple[dict, float]] = []

    async def dispatch_tool(self, name: str, arguments: dict, *, timeout: float = 15) -> Any:
        self.calls.append((name, arguments, timeout))
        if self.raises is not None:
            raise self.raises
        return self.return_value

    async def submit_task(self, arguments: dict, *, timeout: float = 30) -> SubmitOutcome:
        self.submit_calls.append((arguments, timeout))
        return self.submit_outcome


def _jsonrpc_body(inner_result: dict | None) -> dict:
    return {'jsonrpc': '2.0', 'id': 1, 'result': inner_result}


def _mcp_is_error_body(tool: str) -> dict:
    """FastMCP's refusal of a tool call (e.g. argument validation): prose, not JSON,
    flagged by ``isError``."""
    return _jsonrpc_body({
        'content': [{'type': 'text', 'text': f'Error executing tool {tool}: boom'}],
        'isError': True,
    })


def _single_id_commit_reply(task_id: str) -> dict:
    """commit_planning's answer for ONE id: the status change itself, with no ``success``
    key (fused-memory ``task_interceptor.py::TaskInterceptor.set_task_status``)."""
    return {
        'message': 'Successfully updated 1 task(s) to "pending"',
        'tasks': [{'taskId': task_id, 'oldStatus': 'deferred', 'newStatus': 'pending'}],
        'deferral_cleared': None,
    }


def _several_id_commit_reply(*task_ids: str, success: bool = True) -> dict:
    """commit_planning's answer for SEVERAL ids."""
    return {
        'success': success,
        'results': [{'task_id': i, 'result': _single_id_commit_reply(i)} for i in task_ids],
    }


_JSONRPC_PROTOCOL_ERROR = {
    'jsonrpc': '2.0', 'id': 1, 'error': {'code': -32602, 'message': 'Invalid params'},
}

# fused-memory's structured tool error (server/tool_errors.py::mcp_tool_errors), plus a
# key that is not part of the server's text, so the key-name report stays observable.
_GET_STATUSES_REFUSAL = {
    'error': 'taskmaster unavailable', 'error_type': 'TaskmasterError', 'request_id': 'r-1',
}


class TestSchedulerChronicFlakeTaskClient:
    """``SchedulerChronicFlakeTaskClient``: the concrete adapter over a
    duck-typed scheduler exposing ``dispatch_tool`` — the machine filer the
    harness wires, with a "never talk to MCP directly" scope boundary,
    self-contained in ``chronic_flake.py`` to avoid a workflow<->harness
    import cycle."""

    async def _client(self, return_value):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        scheduler = _StubScheduler(return_value)
        return scheduler, SchedulerChronicFlakeTaskClient(scheduler, '/proj')

    @pytest.mark.asyncio
    async def test_submit_task_forwards_arguments_with_project_root_injected(self):
        scheduler, client = await self._client(None)
        await client.submit_task({'title': 't'})
        # `project_root` is injected when the block omits it (task ζ) — additive, so
        # the caller's own keys still reach the wire verbatim.
        assert [arguments for arguments, _ in scheduler.submit_calls] == [
            {'title': 't', 'project_root': '/proj'}
        ]
        assert scheduler.calls == []

    @pytest.mark.asyncio
    async def test_submit_task_uses_timeout_30(self):
        scheduler, client = await self._client(None)
        await client.submit_task({'title': 't'})
        assert [timeout for _, timeout in scheduler.submit_calls] == [30]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'outcome',
        [
            SubmittedTask('4242', 'deferred'),
            SubmittedTask('77', 'pending', combined=True),
            SubmittedTicket('tkt_abc123'),
            SubmitFailed('submit_task error=None'),
        ],
        ids=['task', 'combined_task', 'ticket', 'failed'],
    )
    async def test_submit_task_returns_the_schedulers_outcome_verbatim(self, outcome):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient

        client = SchedulerChronicFlakeTaskClient(
            _StubScheduler(submit_outcome=outcome), '/proj',
        )
        assert await client.submit_task({'title': 't'}) is outcome

    @pytest.mark.asyncio
    async def test_search_tasks_extracts_from_the_production_jsonrpc_body(self):
        """The third parser over the same seam, against the same real body."""
        rows = [{'title': 'De-flake test_a.sh', 'status': 'pending'}]
        _, client = await self._client(mcp_tool_envelope({'results': rows}))
        assert await client.search_tasks('test_a.sh') == rows

    @pytest.mark.asyncio
    async def test_search_tasks_dispatches_with_project_root_and_query(self):
        envelope = {'results': [{'title': 'De-flake test_a.sh', 'status': 'pending'}]}
        scheduler, client = await self._client(envelope)
        result = await client.search_tasks('test_a.sh')
        assert scheduler.calls[0][0] == 'search_tasks'
        assert scheduler.calls[0][1]['project_root'] == '/proj'
        assert scheduler.calls[0][1]['query'] == 'test_a.sh'
        assert result == [{'title': 'De-flake test_a.sh', 'status': 'pending'}]

    @pytest.mark.asyncio
    async def test_search_tasks_is_attributed_to_the_chronic_flake_caller(self):
        from orchestrator.chronic_flake import CHRONIC_FLAKE_CALLER_AGENT_ID
        scheduler, client = await self._client({'results': []})
        await client.search_tasks('test_a.sh')
        assert scheduler.calls[0][1] == {
            'project_root': '/proj', 'query': 'test_a.sh',
            'caller_agent_id': CHRONIC_FLAKE_CALLER_AGENT_ID,
        }

    @pytest.mark.asyncio
    async def test_search_tasks_carries_a_caller_task_id_when_given(self):
        from orchestrator.chronic_flake import CHRONIC_FLAKE_CALLER_AGENT_ID
        scheduler, client = await self._client({'results': []})
        await client.search_tasks('test_a.sh', caller_task_id='812')
        assert scheduler.calls[0][1] == {
            'project_root': '/proj', 'query': 'test_a.sh',
            'caller_agent_id': CHRONIC_FLAKE_CALLER_AGENT_ID, 'caller_task_id': '812',
        }

    @pytest.mark.asyncio
    async def test_search_tasks_extracts_from_structured_content(self):
        envelope = {
            'structuredContent': {'results': [{'title': 'De-flake test_b.sh', 'status': 'done'}]}
        }
        scheduler, client = await self._client(envelope)
        result = await client.search_tasks('test_b.sh')
        assert result == [{'title': 'De-flake test_b.sh', 'status': 'done'}]

    @pytest.mark.asyncio
    async def test_search_tasks_malformed_envelope_returns_empty_list(self):
        scheduler, client = await self._client({'unexpected': 'shape'})
        result = await client.search_tasks('test_a.sh')
        assert result == []

    @pytest.mark.asyncio
    async def test_search_tasks_non_dict_envelope_returns_empty_list_without_raising(self):
        scheduler, client = await self._client(['not', 'a', 'dict'])
        result = await client.search_tasks('test_a.sh')
        assert result == []


class TestSchedulerClientServesTheFlakeLedgerSeam:
    """The SAME adapter also satisfies ``flake_ledger.FlakeLedgerTaskClient`` (task ζ).

    Deliberately grown in place rather than replaced by a second client: two adapters
    over one ``dispatch_tool`` seam is exactly the drift this facility exists to avoid,
    and the ledger consumes it STRUCTURALLY (a locally-declared Protocol), so no import
    edge is created between the two modules.
    """

    async def _client(self, return_value, raises=None):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        scheduler = _StubScheduler(return_value, raises)
        return scheduler, SchedulerChronicFlakeTaskClient(scheduler, '/proj')

    @staticmethod
    def _client_answering(outcome: SubmitOutcome):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        return SchedulerChronicFlakeTaskClient(_StubScheduler(submit_outcome=outcome), '/proj')

    @pytest.mark.asyncio
    async def test_satisfies_the_protocol_statically(self):
        """Pyright checks the annotated assignment, so the adapter cannot drift from
        the seam the ledger consumes (the task-3533 pin,
        ``escalation/tests/test_pins.py::TestPinRecordProtocol``)."""
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        from orchestrator.flake_ledger import FlakeLedgerTaskClient

        client: FlakeLedgerTaskClient = SchedulerChronicFlakeTaskClient(
            _StubScheduler(mcp_tool_envelope({'statuses': {}})), '/proj',
        )
        assert await client.get_statuses(['x']) == ({}, None)

    # ── get_statuses ──────────────────────────────────────────────────────────
    #
    # The return shape is the ``(statuses, error)`` PAIR that
    # ``scheduler.py::SchedulerFacade.get_statuses`` already uses for exactly this
    # reason: ``({id: status}, None)`` on success, ``({}, exception)`` on any failure.
    # Before the pair, a FAILED read and a CORROBORATED ABSENCE both arrived at the
    # ledger as ``{}`` — byte-identical — and the ledger acted on the second reading,
    # filing a duplicate de-flake task per suppression through a transient MCP outage.
    # The three-way distinction below (known / corroborated-absent / unreadable) is the
    # whole point of the shape, so each case is pinned separately.

    @pytest.mark.asyncio
    async def test_get_statuses_dispatches_project_root_and_ids(self):
        scheduler, client = await self._client(
            mcp_tool_envelope({'statuses': {'42': 'pending', '43': 'done'}}),
        )
        statuses, error = await client.get_statuses(['42', '43'])
        assert scheduler.calls[0][0] == 'get_statuses'
        assert scheduler.calls[0][1] == {'project_root': '/proj', 'ids': ['42', '43']}
        assert statuses == {'42': 'pending', '43': 'done'}
        assert error is None

    @pytest.mark.asyncio
    async def test_get_statuses_coerces_ids_to_str(self):
        """The ledger stores ``owner_task_id`` as TEXT but a caller may hold ints; the
        wire argument must be strings or the tool silently matches nothing."""
        scheduler, client = await self._client(mcp_tool_envelope({'statuses': {}}))
        # DELIBERATE type violation: the point of the test is that a caller
        # holding ints is coerced at the wire, not rejected.
        await client.get_statuses([42, 43])  # type: ignore[arg-type]
        assert scheduler.calls[0][1]['ids'] == ['42', '43']

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [
            mcp_tool_envelope({'statuses': {'42': 'pending'}}),
            _jsonrpc_body({
                'content': [{'type': 'text', 'text': json.dumps({'statuses': {'42': 'pending'}})}],
            }),
        ],
        ids=['production_jsonrpc_body', 'content_only_eval_stub_body'],
    )
    async def test_get_statuses_reads_every_jsonrpc_body(self, envelope):
        """(a) SUCCESS, ids known.  Both JSON-RPC bodies that reach this seam report
        ``error is None``: the transport's, which carries ``structuredContent`` beside
        the text block, and the eval ``_StubMcpSession``'s, which carries the text
        block alone."""
        _, client = await self._client(envelope)
        assert await client.get_statuses(['42']) == ({'42': 'pending'}, None)

    @pytest.mark.asyncio
    async def test_get_statuses_coerces_returned_keys_to_str(self):
        """The tool returns JSON, whose keys are strings, but ``structuredContent`` is
        read first and keeps whatever key type it was handed; the ledger looks the id
        up as a ``str``."""
        _, client = await self._client(mcp_tool_envelope({'statuses': {42: 'pending'}}))
        assert await client.get_statuses(['42']) == ({'42': 'pending'}, None)

    @pytest.mark.asyncio
    async def test_get_statuses_well_formed_empty_mapping_is_a_corroborated_absence(self):
        """(b) SUCCESS, ids UNKNOWN.  ``get_statuses`` silently OMITS ids it does not
        know, so a well-formed ``{'statuses': {}}`` is REAL EVIDENCE that the task is
        gone — the one case where an empty mapping means something — and it must arrive
        with ``error is None`` so the ledger still files a replacement."""
        _, client = await self._client(mcp_tool_envelope({'statuses': {}}))
        assert await client.get_statuses(['42']) == ({}, None)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [
            mcp_tool_envelope({'unexpected': 'shape'}),
            mcp_tool_envelope({'statuses': ['not', 'a', 'dict']}),
            mcp_tool_envelope({'statuses': None}),
            None,
            ['not', 'a', 'dict'],
        ],
        ids=['missing_key', 'non_dict_statuses', 'null_statuses', 'none', 'list'],
    )
    async def test_get_statuses_unparseable_envelope_reports_an_error(self, envelope):
        """(c) FAILURE, envelope half.  A response that carries no readable ``statuses``
        dict is NOT a corroborated absence — nothing was read — so it must be reported
        in band rather than degrade to the same ``{}`` case (b) produces.  Still never
        raises, and the parser's own account of the failure is the error's cause."""
        _, client = await self._client(envelope)
        statuses, error = await client.get_statuses(['42'])
        assert statuses == {}
        assert isinstance(error, Exception)
        assert isinstance(error.__cause__, EnvelopeParseError), error.__cause__

    @pytest.mark.asyncio
    async def test_get_statuses_reports_the_raised_object_when_dispatch_raises(self):
        """(c) FAILURE, raise half.  Never raises — the adapter's siblings
        ``submit_task``/``commit_planning`` do not either, and consistency there is
        deliberate — but the CAUGHT OBJECT is handed back so the ledger can log the real
        cause with ``exc_info`` instead of a synthesised stand-in."""
        raised = RuntimeError('mcp down')
        _, client = await self._client(None, raises=raised)
        statuses, error = await client.get_statuses(['42'])
        assert statuses == {}
        assert error is raised

    @pytest.mark.asyncio
    async def test_get_statuses_refusal_carries_the_servers_text_and_the_key_names(self):
        """The server's own account of a refusal survives into the error, beside the
        envelope key names, which stay the diagnosis when the SHAPE is the problem."""
        _, client = await self._client(mcp_tool_envelope(_GET_STATUSES_REFUSAL))
        statuses, error = await client.get_statuses(['42'])
        assert statuses == {}
        assert 'taskmaster unavailable' in str(error)
        assert 'TaskmasterError' in str(error)
        assert 'request_id' in str(error)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('envelope', 'server_text'),
        [(_mcp_is_error_body('get_statuses'), 'boom'), (_JSONRPC_PROTOCOL_ERROR, 'Invalid params')],
        ids=['mcp_is_error', 'jsonrpc_protocol_error'],
    )
    async def test_get_statuses_failure_carries_the_servers_text(self, envelope, server_text):
        _, client = await self._client(envelope)
        statuses, error = await client.get_statuses(['42'])
        assert statuses == {}
        assert server_text in str(error)

    # ── commit_planning ───────────────────────────────────────────────────────

    @pytest.mark.asyncio
    async def test_commit_planning_dispatches_comma_joined_ids(self):
        """``commit_planning``'s ``task_ids`` is a COMMA-SEPARATED STRING, not a list
        (fused-memory server/tools.py::commit_planning) — a list would be rejected."""
        scheduler, client = await self._client(
            mcp_tool_envelope(_several_id_commit_reply('42', '43')),
        )
        await client.commit_planning(['42', '43'])
        assert scheduler.calls[0][0] == 'commit_planning'
        assert scheduler.calls[0][1] == {
            'project_root': '/proj',
            'task_ids': '42,43',
            'target_status': 'pending',
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [
            mcp_tool_envelope({'error': 'no such task'}),
            mcp_tool_envelope({'error_type': 'TimeoutError', 'error': ''}),
            mcp_tool_envelope({'success': False}),
            mcp_tool_envelope(_several_id_commit_reply('42', '43', success=False)),
            mcp_tool_envelope({}),
            _mcp_is_error_body('commit_planning'),
            _JSONRPC_PROTOCOL_ERROR,
            {},
            None,
        ],
        ids=[
            'error', 'error_type_only', 'not_successful', 'several_ids_not_successful',
            'empty_payload', 'mcp_is_error', 'jsonrpc_protocol_error', 'empty_dict', 'non_dict',
        ],
    )
    async def test_commit_planning_does_not_raise_on_a_failure_envelope(self, envelope, caplog):
        _, client = await self._client(envelope)
        with caplog.at_level(logging.WARNING, logger='orchestrator.chronic_flake'):
            assert await client.commit_planning(['42']) is None
        assert [r for r in caplog.records if r.name == 'orchestrator.chronic_flake']

    @pytest.mark.defect('review:15842:6237c9a4c254')
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [
            mcp_tool_envelope(None),
            _jsonrpc_body({'content': [{'type': 'text', 'text': 'null'}], 'isError': False}),
            mcp_tool_envelope([]),
            _jsonrpc_body({'content': [{'type': 'text', 'text': 'not json'}], 'isError': False}),
            _jsonrpc_body({'content': [], 'isError': False}),
            _jsonrpc_body(None),
        ],
        ids=[
            'null_payload', 'null_payload_text_only', 'list_payload',
            'non_json_text', 'no_content', 'null_result',
        ],
    )
    async def test_commit_planning_warns_when_the_reply_carries_no_dict_payload(
        self, envelope, caplog,
    ):
        """A reply nobody can decode confirms nothing."""
        _, client = await self._client(envelope)
        with caplog.at_level(logging.WARNING, logger='orchestrator.chronic_flake'):
            assert await client.commit_planning(['42']) is None
        assert [r for r in caplog.records if r.name == 'orchestrator.chronic_flake']

    @pytest.mark.asyncio
    async def test_commit_planning_does_not_raise_when_dispatch_raises(self):
        _, client = await self._client(None, raises=RuntimeError('mcp down'))
        assert await client.commit_planning(['42']) is None

    @pytest.mark.defect('explore:20270101T022320:2')
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('envelope', 'task_ids'),
        [
            (mcp_tool_envelope(_single_id_commit_reply('42')), ['42']),
            (mcp_tool_envelope(_several_id_commit_reply('42', '43')), ['42', '43']),
        ],
        ids=['one_id', 'several_ids'],
    )
    async def test_commit_planning_is_SILENT_on_success(self, envelope, task_ids, caplog):
        """THE NEGATIVE CONTROL, and the only assertion that can catch a warning which
        fires unconditionally.

        The failure-envelope test above asserts a warning is PRESENT; nothing asserted it
        is ABSENT on success, so an implementation that warned every time passed the whole
        suite.  That was not hypothetical: this confirmation once read ``envelope.get(
        'success')`` off the SHARED unwrapper, and while that unwrapper took one step it
        landed on the inner MCP result — whose keys are ``content``/``structuredContent``/
        ``isError`` — so ``get('success')`` was ``None`` and the "did not confirm success
        … they may still be deferred" WARNING fired on every SUCCESSFUL commit_planning.
        A permanent false alarm on a line an operator is meant to act on.

        The one-id reply carries no ``success`` key, so requiring one fired the same
        false alarm on every successful single-id release.
        """
        _, client = await self._client(envelope)
        with caplog.at_level(logging.WARNING, logger='orchestrator.chronic_flake'):
            assert await client.commit_planning(task_ids) is None
        assert [r for r in caplog.records if r.name == 'orchestrator.chronic_flake'] == [], (
            'a SUCCESSFUL commit_planning must log nothing: '
            f'{[r.getMessage() for r in caplog.records]}'
        )

    # ── submit_task's project_root injection ──────────────────────────────────

    @pytest.mark.asyncio
    async def test_submit_task_does_not_clobber_an_explicit_project_root(self):
        """``setdefault``, not assignment: a caller-supplied root is left untouched."""
        scheduler, client = await self._client(None)
        await client.submit_task({'title': 't', 'project_root': '/elsewhere'})
        assert scheduler.submit_calls[0][0]['project_root'] == '/elsewhere'

    @pytest.mark.asyncio
    async def test_submit_task_does_not_mutate_the_callers_dict(self):
        """The caller's argument block is COPIED before injection.  ``open_debt``
        compares the emitted block against ``build_deflake_task_arguments``' output, and
        a shared dict mutated here would make that comparison depend on call order."""
        scheduler, client = await self._client(None)
        arguments = {'title': 't'}
        await client.submit_task(arguments)
        assert arguments == {'title': 't'}

    @pytest.mark.asyncio
    async def test_a_failed_submit_task_logs_its_reason_once(self, caplog):
        """The refusal behind a ledger row with NO OWNER.  The outcome is returned
        unchanged, so control flow stays the caller's, but its reason — the server's
        own text when it gave one — is logged here rather than dropped."""
        failed = SubmitFailed("submit_task error='backlog full', error_type='BacklogFullError'")
        client = self._client_answering(failed)
        with caplog.at_level(logging.WARNING, logger='orchestrator.chronic_flake'):
            assert await client.submit_task({'title': 't'}) is failed
        records = [r for r in caplog.records if r.name == 'orchestrator.chronic_flake']
        assert [r.levelno for r in records] == [logging.WARNING], [
            r.getMessage() for r in records
        ]
        assert failed.reason in records[0].getMessage()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'outcome',
        [SubmittedTask('4242', 'deferred'), SubmittedTicket('tkt_abc')],
        ids=['planning_mode_task', 'two_phase_ticket'],
    )
    async def test_a_successful_submit_task_is_SILENT(self, outcome, caplog):
        """The negative control for the refusal warning above, as
        ``test_commit_planning_is_SILENT_on_success`` is for commit_planning's."""
        client = self._client_answering(outcome)
        with caplog.at_level(logging.WARNING, logger='orchestrator.chronic_flake'):
            assert await client.submit_task({'title': 't'}) is outcome
        assert [r for r in caplog.records if r.name == 'orchestrator.chronic_flake'] == [], (
            [r.getMessage() for r in caplog.records]
        )


class TestGetStatusesHasOneParser:
    """The adapter and ``scheduler.py::Scheduler.get_statuses`` read one tool's answer,
    so they must agree on every response ``dispatch_tool`` can hand back: the JSON-RPC
    bodies the transport and the eval stub emit, and also the already-unwrapped
    payloads that no transport emits, which both must refuse alike.  They must also
    agree on every PAGED sequence of responses: the same pages asked for, and the
    same map or the same failure at the end.

    Driven through BOTH public entry points over the SAME real ``Scheduler`` — the
    adapter's production composition (``harness.py``) —
    rather than by inspecting which parser runs.  The data-wrapped, the
    structuredContent-vs-text and the already-unwrapped cases are the ones where two
    independent parsers differ.
    """

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'body',
        [
            mcp_tool_envelope({'statuses': {'42': 'pending'}}),
            mcp_tool_envelope({'statuses': {}}),
            _jsonrpc_body({
                'content': [{'type': 'text', 'text': json.dumps({'statuses': {'42': 'pending'}})}],
            }),
            mcp_tool_envelope({'data': {'statuses': {'42': 'pending'}}}),
            _jsonrpc_body({
                'content': [{'type': 'text', 'text': json.dumps({'statuses': {'42': 'pending'}})}],
                'structuredContent': {'statuses': {'42': 'done'}},
                'isError': False,
            }),
            mcp_tool_envelope({'error': 'taskmaster unavailable', 'error_type': 'TaskmasterError'}),
            mcp_tool_envelope({'statuses': ['not', 'a', 'dict']}),
            _mcp_is_error_body('get_statuses'),
            _JSONRPC_PROTOCOL_ERROR,
            {'statuses': {'42': 'pending'}},
            {'structuredContent': {'statuses': {'42': 'pending'}}},
            {'result': {'statuses': {'42': 'pending'}}},
            {'content': [{'type': 'text', 'text': json.dumps({'statuses': {'42': 'pending'}})}]},
        ],
        ids=[
            'known_id',
            'corroborated_absence',
            'content_only_eval_stub_body',
            'data_wrapped',
            'structured_content_disagrees_with_text',
            'structured_refusal',
            'non_dict_statuses',
            'mcp_is_error',
            'jsonrpc_protocol_error',
            'bare_payload',
            'bare_structured_content',
            'result_without_jsonrpc',
            'bare_content_list',
        ],
    )
    async def test_adapter_and_scheduler_agree(self, body, tmp_path):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        from orchestrator.scheduler import Scheduler

        config = OrchestratorConfig(project_root=tmp_path)
        session = CannedMcpSession(body)
        scheduler = Scheduler(config, mcp_session=session)
        adapter = SchedulerChronicFlakeTaskClient(scheduler, config.project_root)

        scheduler_statuses, scheduler_error = await scheduler.get_statuses(['42'])
        adapter_statuses, adapter_error = await adapter.get_statuses(['42'])

        assert session.calls[0] == session.calls[1]
        assert adapter_statuses == scheduler_statuses
        assert (adapter_error is None) == (scheduler_error is None), (
            adapter_error, scheduler_error,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'paging',
        [
            pytest.param({}, id='walked_to_completion'),
            pytest.param({'fail_at_offset': 3}, id='transport_failure_mid_walk'),
            pytest.param({'first_page_claims_returned': 2}, id='miscounted_first_page'),
        ],
    )
    async def test_adapter_and_scheduler_agree_on_a_paged_answer(self, paging, tmp_path):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        from orchestrator.scheduler import Scheduler

        population = numbered_statuses(10)
        ids = list(population)
        config = OrchestratorConfig(project_root=tmp_path)
        session = PagingStatusesSession(population, cap=3, **paging)
        scheduler = Scheduler(config, mcp_session=session)
        adapter = SchedulerChronicFlakeTaskClient(scheduler, config.project_root)

        scheduler_statuses, scheduler_error = await scheduler.get_statuses(ids)
        scheduler_requests = list(session.requests)
        adapter_statuses, adapter_error = await adapter.get_statuses(ids)
        adapter_requests = session.requests[len(scheduler_requests):]

        assert adapter_statuses == scheduler_statuses
        assert (adapter_error is None) == (scheduler_error is None), (
            adapter_error, scheduler_error,
        )
        assert adapter_requests == scheduler_requests
        if not paging:
            assert adapter_statuses == population


class TestTheAdapterWalksAPagedAnswer:
    """``SchedulerChronicFlakeTaskClient.get_statuses`` over a paging server, through the
    real ``Scheduler`` it is composed with: a paged answer is the whole map, and a walk
    that fails is ``({}, err)`` with one warning of the adapter's own."""

    @staticmethod
    def _adapter(session: PagingStatusesSession, tmp_path):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        from orchestrator.scheduler import Scheduler

        config = OrchestratorConfig(project_root=tmp_path)
        return SchedulerChronicFlakeTaskClient(
            Scheduler(config, mcp_session=session), config.project_root,
        )

    @staticmethod
    def _adapter_warnings(caplog) -> list[logging.LogRecord]:
        return [
            record for record in caplog.records
            if record.name == 'orchestrator.chronic_flake' and record.levelno == logging.WARNING
        ]

    @pytest.mark.asyncio
    async def test_a_truncated_answer_is_walked_to_the_whole_map(self, tmp_path):
        population = numbered_statuses(10)
        session = PagingStatusesSession(population, cap=3)

        statuses, error = await self._adapter(session, tmp_path).get_statuses(list(population))

        assert (statuses, error) == (population, None)
        first, *continuations = session.requests
        assert 'page_size' not in first and 'offset' not in first, first
        for request in session.requests:
            assert request['ids'] == list(population), request
            assert request['project_root'] == str(tmp_path), request
        assert [request['page_size'] for request in continuations] == [STATUSES_SAFE_PAGE_SIZE] * 3
        assert [request['offset'] for request in continuations] == [3, 6, 9]

    @pytest.mark.asyncio
    async def test_a_miscounted_page_is_refused_with_one_warning(self, tmp_path, caplog):
        session = PagingStatusesSession(numbered_statuses(10), cap=3, first_page_claims_returned=2)

        with caplog.at_level(logging.WARNING):
            statuses, error = await self._adapter(session, tmp_path).get_statuses(
                list(numbered_statuses(10)),
            )

        assert statuses == {}
        assert isinstance(error, StatusPagingError), repr(error)
        assert len(self._adapter_warnings(caplog)) == 1, caplog.records

    @pytest.mark.asyncio
    async def test_a_transport_failure_mid_walk_is_an_error_with_one_warning(
        self, tmp_path, caplog,
    ):
        session = PagingStatusesSession(numbered_statuses(10), cap=3, fail_at_offset=3)

        with caplog.at_level(logging.WARNING):
            statuses, error = await self._adapter(session, tmp_path).get_statuses(
                list(numbered_statuses(10)),
            )

        assert statuses == {}
        assert isinstance(error, OSError), repr(error)
        assert len(self._adapter_warnings(caplog)) == 1, caplog.records


class TestSubmitTaskThroughTheRealScheduler:
    """The adapter over a real ``Scheduler`` answering the production JSON-RPC body —
    the composition ``orchestrator/src/orchestrator/merge_lane/worker.py`` and
    ``orchestrator/src/orchestrator/workflow.py`` run.  Every other
    submit test drives :class:`_StubScheduler`'s canned outcome; this one is where the
    response parse (``orchestrator/src/orchestrator/scheduler.py::Scheduler.submit_task``)
    meets the adapter."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('payload', 'expected'),
        [
            ({'task_id': '4242', 'status': 'deferred'}, SubmittedTask('4242', 'deferred')),
            ({'ticket': 'tkt_abc123'}, SubmittedTicket('tkt_abc123')),
        ],
        ids=['planning_mode_task', 'two_phase_ticket'],
    )
    async def test_the_outcome_is_read_from_the_production_body(
        self, payload, expected, tmp_path,
    ):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        from orchestrator.scheduler import Scheduler

        config = OrchestratorConfig(project_root=tmp_path)
        session = CannedMcpSession(mcp_tool_envelope(payload))
        adapter = SchedulerChronicFlakeTaskClient(
            Scheduler(config, mcp_session=session), config.project_root,
        )

        assert await adapter.submit_task({'title': 't'}) == expected
        assert session.calls == [
            ('submit_task', {'title': 't', 'project_root': str(config.project_root)}),
        ]

    @pytest.mark.asyncio
    async def test_a_structured_refusal_carries_the_servers_text(self, tmp_path, caplog):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        from orchestrator.scheduler import Scheduler

        config = OrchestratorConfig(project_root=tmp_path)
        session = CannedMcpSession(
            mcp_tool_envelope({'error': 'backlog full', 'error_type': 'BacklogFullError'}),
        )
        adapter = SchedulerChronicFlakeTaskClient(
            Scheduler(config, mcp_session=session), config.project_root,
        )

        with caplog.at_level(logging.WARNING, logger='orchestrator.chronic_flake'):
            outcome = await adapter.submit_task({'title': 't'})
        assert isinstance(outcome, SubmitFailed)
        assert 'backlog full' in outcome.reason
        assert any(
            'backlog full' in r.getMessage()
            for r in caplog.records
            if r.name == 'orchestrator.chronic_flake'
        )


_DONE_TASK = {
    'id': '7',
    'status': 'done',
    'metadata': {'done_provenance': {'kind': 'merged', 'commit': 'c0ffee' + '0' * 34}},
}

_NOT_FOUND = {'error': 'No tasks found for ID(s): 7', 'error_type': 'TaskNotFoundError'}


class TestSchedulerClientReadsOneTaskLive:
    """``get_task``: the live single-task read ``flake_ledger.resolve_debt`` stamps a
    resolution from (task η).

    The ``(task, error)`` pair carries THREE readings, and the ledger acts on each
    differently, so each is pinned on its own:

    - ``(task, None)``: a task was read, and only this may close a debt cycle;
    - ``(None, None)``: a CORROBORATED ABSENCE, the server's structured
      ``TaskNotFoundError``;
    - ``(None, exc)``: nothing was read.

    Same construct-don't-raise convention as ``get_statuses``, for the same reason: a
    failure swallowed into ``None`` would be byte-identical to an absence.
    """

    async def _client(self, return_value, raises=None):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        scheduler = _StubScheduler(return_value, raises)
        return scheduler, SchedulerChronicFlakeTaskClient(scheduler, '/proj')

    @pytest.mark.asyncio
    async def test_dispatches_the_id_and_project_root(self):
        scheduler, client = await self._client(mcp_tool_envelope(_DONE_TASK))
        await client.get_task('7')
        assert [call[:2] for call in scheduler.calls] == [
            ('get_task', {'id': '7', 'project_root': '/proj'}),
        ]

    @pytest.mark.asyncio
    async def test_an_int_id_is_coerced_to_str(self):
        """The ledger's ``owner_task_id`` column is TEXT, but a caller may hold an
        int — the same wire coercion ``get_statuses`` applies."""
        scheduler, client = await self._client(mcp_tool_envelope(_DONE_TASK))
        # DELIBERATE type violation: the point is coercion at the wire.
        await client.get_task(7)  # type: ignore[arg-type]
        assert scheduler.calls[0][1]['id'] == '7'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [
            mcp_tool_envelope(_DONE_TASK),
            _DONE_TASK,
            {'data': _DONE_TASK},
            mcp_tool_envelope({'data': _DONE_TASK}),
        ],
        ids=['production_jsonrpc_body', 'bare_task', 'data_wrapper', 'production_data_wrapper'],
    )
    async def test_a_read_task_is_returned_with_no_error(self, envelope):
        """(task, None) across every shape the sibling parsers tolerate, the production
        JSON-RPC body FIRST because it is the only one the transport emits.  The
        ``data`` wrapper is the layer ``scheduler.py::Scheduler.get_task`` unwraps."""
        _, client = await self._client(envelope)
        assert await client.get_task('7') == (_DONE_TASK, None)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [
            mcp_tool_envelope(_NOT_FOUND),
            _NOT_FOUND,
            {'error': 'any wording at all', 'error_type': 'TaskNotFoundError'},
        ],
        ids=['production_jsonrpc_body', 'bare', 'reworded_message'],
    )
    async def test_task_not_found_is_a_corroborated_absence(self, envelope):
        """(None, None).  The server raised its DEFINITIVE zero-row ``TaskNotFoundError``
        (fused-memory ``backends/task_backend_errors.py::TaskNotFoundError``), which
        ``mcp_tool_errors`` hands back as a structured ``error_type``.  The discriminator
        is that type, never the message: a reworded message is still an absence."""
        _, client = await self._client(envelope)
        assert await client.get_task('7') == (None, None)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [
            mcp_tool_envelope({'error': 'taskmaster unavailable', 'error_type': 'TaskmasterError'}),
            {'error': 'No tasks found for ID(s): 7', 'error_type': 'TaskmasterError'},
            {'error': 'No tasks found for ID(s): 7'},
            {'id': '7', 'title': 'a task shape with no status'},
            {'data': 'not a dict'},
            {'unexpected': 'shape'},
            None,
            ['not', 'a', 'dict'],
        ],
        ids=[
            'other_error_type',
            'not_found_wording_without_the_type',
            'untyped_error',
            'no_status',
            'non_dict_data',
            'unrecognised',
            'none',
            'list',
        ],
    )
    async def test_anything_else_is_a_failed_read(self, envelope):
        """(None, exc).  An error that is not the structured absence, or an answer with
        no task in it, is not evidence of anything — least of all that a de-flake task
        finished.  The not-found WORDING under another error type stays a failure, which
        is what "never on the message text" means."""
        _, client = await self._client(envelope)
        task, error = await client.get_task('7')
        assert task is None
        assert isinstance(error, Exception)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('envelope', 'server_text'),
        [
            (
                mcp_tool_envelope({'error': 'taskmaster unavailable', 'error_type': 'TaskmasterError'}),
                'taskmaster unavailable',
            ),
            (_mcp_is_error_body('get_task'), 'boom'),
        ],
        ids=['other_error_type', 'mcp_is_error'],
    )
    async def test_a_failed_read_carries_the_servers_text(self, envelope, server_text):
        _, client = await self._client(envelope)
        task, error = await client.get_task('7')
        assert task is None
        assert server_text in str(error)

    @pytest.mark.asyncio
    async def test_a_raising_dispatch_is_reported_not_raised(self):
        """The CAUGHT object comes back in the error half, so the ledger's warning can
        carry the real cause via ``exc_info``."""
        raised = RuntimeError('mcp down')
        _, client = await self._client(None, raises=raised)
        assert await client.get_task('7') == (None, raised)


_OPEN_STATUSES = ['blocked', 'in-progress', 'pending']
_LEGACY_ROW = {
    'task_id': 850, 'title': 'offline-lane red', 'status': 'pending', 'priority': 'high',
    'updated_at': '2026-10-19T09:00:00Z',
}
_ENGINE_ROW = {**_LEGACY_ROW, 'task_id': 869}


def _metadata_page(rows, *, has_more=False) -> dict:
    return {
        'results': rows,
        'pagination': {'offset': 0, 'returned': len(rows), 'total': len(rows), 'has_more': has_more},
    }


class _PagingScheduler(_StubScheduler):
    """Answers successive ``dispatch_tool`` calls from *pages*, in order."""

    def __init__(self, pages):
        super().__init__()
        self.pages = list(pages)

    async def dispatch_tool(self, name: str, arguments: dict, *, timeout: float = 15) -> Any:
        self.calls.append((name, arguments, timeout))
        return self.pages.pop(0)


class TestSchedulerClientFindsTasksByMetadata:
    """``find_tasks_by_metadata``: the exact metadata lookup the offline lane reads its
    open fix tasks through.  An empty list is an ANSWER ("no such open task"), so a
    failure must come back in band as the error half, never as ``[]`` alone."""

    def _client(self, scheduler):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        return SchedulerChronicFlakeTaskClient(scheduler, '/proj')

    async def _find(self, scheduler):
        return await self._client(scheduler).find_tasks_by_metadata(
            'spawn_context', 'offline_lane_red', tuple(_OPEN_STATUSES),
        )

    @pytest.mark.asyncio
    async def test_dispatches_key_value_statuses_and_the_first_page(self):
        scheduler = _StubScheduler(mcp_tool_envelope(_metadata_page([])))
        await self._find(scheduler)
        assert [call[:2] for call in scheduler.calls] == [
            (
                'find_tasks_by_metadata',
                {
                    'project_root': '/proj',
                    'key': 'spawn_context',
                    'value': 'offline_lane_red',
                    'statuses': _OPEN_STATUSES,
                    'limit': 100,
                    'offset': 0,
                },
            ),
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [mcp_tool_envelope(_metadata_page([_LEGACY_ROW])), _metadata_page([_LEGACY_ROW])],
        ids=['production_jsonrpc_body', 'bare_payload'],
    )
    async def test_the_rows_are_returned_verbatim_with_no_error(self, envelope):
        rows, error = await self._find(_StubScheduler(envelope))
        assert (rows, error) == ([_LEGACY_ROW], None)
        assert rows[0]['task_id'] == 850

    @pytest.mark.asyncio
    async def test_an_empty_page_is_an_answer(self):
        assert await self._find(_StubScheduler(mcp_tool_envelope(_metadata_page([])))) == ([], None)

    @pytest.mark.asyncio
    async def test_pages_are_followed_until_has_more_is_false(self):
        scheduler = _PagingScheduler([
            mcp_tool_envelope(_metadata_page([_LEGACY_ROW], has_more=True)),
            mcp_tool_envelope(_metadata_page([_ENGINE_ROW])),
        ])
        assert await self._find(scheduler) == ([_LEGACY_ROW, _ENGINE_ROW], None)
        assert [call[1]['offset'] for call in scheduler.calls] == [0, 1]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [
            mcp_tool_envelope({'error': 'statuses invalid', 'error_type': 'ValidationError'}),
            {'error': 'statuses invalid', 'error_type': 'ValidationError'},
            _mcp_is_error_body('find_tasks_by_metadata'),
            _JSONRPC_PROTOCOL_ERROR,
            mcp_tool_envelope({'pagination': {'has_more': False}}),
            mcp_tool_envelope({'results': 'not a list', 'pagination': {'has_more': False}}),
            mcp_tool_envelope({'results': ['not a dict'], 'pagination': {'has_more': False}}),
            mcp_tool_envelope({'results': [{'status': 'pending'}], 'pagination': {'has_more': False}}),
            mcp_tool_envelope({'results': [_LEGACY_ROW]}),
            mcp_tool_envelope({'results': [_LEGACY_ROW], 'pagination': 'not a dict'}),
            mcp_tool_envelope({'results': [_LEGACY_ROW], 'pagination': {'returned': 1}}),
            mcp_tool_envelope({'results': [_LEGACY_ROW], 'pagination': {'has_more': 'no'}}),
            None,
        ],
        ids=[
            'structured_tool_error',
            'bare_structured_tool_error',
            'mcp_is_error',
            'jsonrpc_protocol_error',
            'no_results',
            'results_not_a_list',
            'row_not_a_dict',
            'row_without_task_id',
            'no_pagination',
            'pagination_not_a_dict',
            'pagination_without_has_more',
            'has_more_not_a_bool',
            'none',
        ],
    )
    async def test_an_unreadable_answer_is_reported_in_band(self, envelope):
        rows, error = await self._find(_StubScheduler(envelope))
        assert rows == []
        assert isinstance(error, ValueError)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('envelope', 'server_text'),
        [
            (
                mcp_tool_envelope({'error': 'statuses invalid', 'error_type': 'ValidationError'}),
                'statuses invalid',
            ),
            (_mcp_is_error_body('find_tasks_by_metadata'), 'boom'),
        ],
        ids=['structured_tool_error', 'mcp_is_error'],
    )
    async def test_a_refusal_carries_the_servers_text(self, envelope, server_text):
        _, error = await self._find(_StubScheduler(envelope))
        assert server_text in str(error)

    @pytest.mark.asyncio
    async def test_a_failed_second_page_yields_no_partial_list(self):
        scheduler = _PagingScheduler([
            mcp_tool_envelope(_metadata_page([_LEGACY_ROW], has_more=True)),
            mcp_tool_envelope({'error': 'taskmaster unavailable', 'error_type': 'TaskmasterError'}),
        ])
        rows, error = await self._find(scheduler)
        assert rows == []
        assert 'taskmaster unavailable' in str(error)

    @pytest.mark.asyncio
    async def test_a_raising_dispatch_is_reported_not_raised(self):
        raised = RuntimeError('mcp down')
        assert await self._find(_StubScheduler(raises=raised)) == ([], raised)

    @pytest.mark.asyncio
    async def test_a_none_value_is_a_presence_lookup(self):
        scheduler = _StubScheduler(mcp_tool_envelope(_metadata_page([])))
        await self._client(scheduler).find_tasks_by_metadata('deploy_state', None, ('done',))
        assert [call[:2] for call in scheduler.calls] == [
            (
                'find_tasks_by_metadata',
                {
                    'project_root': '/proj',
                    'key': 'deploy_state',
                    'statuses': ['done'],
                    'limit': 100,
                    'offset': 0,
                },
            ),
        ]

    @pytest.mark.asyncio
    async def test_a_presence_lookup_reports_a_raising_dispatch(self):
        raised = RuntimeError('mcp down')
        client = self._client(_StubScheduler(raises=raised))
        assert await client.find_tasks_by_metadata('deploy_state', None, ('done',)) == ([], raised)

    @pytest.mark.asyncio
    async def test_include_value_is_forwarded_and_rows_keep_matched_value(self):
        row = {**_LEGACY_ROW, 'matched_value': {'phase': 'scheduled'}}
        scheduler = _StubScheduler(mcp_tool_envelope(_metadata_page([row])))
        rows, error = await self._client(scheduler).find_tasks_by_metadata(
            'deploy_state', None, ('done',), include_value=True,
        )
        assert (rows, error) == ([row], None)
        assert scheduler.calls[0][1]['include_value'] is True


class TestSchedulerClientMergesTaskMetadata:
    """``merge_task_metadata``: the failing-test owner index's one write, a metadata-only
    ``update_task``.  Never raises; a failure comes back as the returned exception."""

    def _client(self, scheduler):
        from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
        return SchedulerChronicFlakeTaskClient(scheduler, '/proj')

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('additive', 'mode'), [(True, 'additive'), (False, 'merge')])
    async def test_dispatches_update_task_with_the_metadata_mode(self, additive, mode):
        scheduler = _StubScheduler(mcp_tool_envelope({'success': True, 'task_id': '42'}))

        error = await self._client(scheduler).merge_task_metadata(
            '42', {'failing_test_keys': ['tests/x.py::t']}, additive=additive,
        )

        assert error is None
        assert [call[:2] for call in scheduler.calls] == [(
            'update_task',
            {
                'id': '42', 'project_root': '/proj',
                'metadata': {'failing_test_keys': ['tests/x.py::t']}, 'metadata_mode': mode,
            },
        )]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'envelope',
        [
            mcp_tool_envelope({'error': 'task 42 not found', 'error_type': 'TaskNotFoundError'}),
            {'error': 'task 42 not found', 'error_type': 'TaskNotFoundError'},
            _mcp_is_error_body('update_task'),
            _JSONRPC_PROTOCOL_ERROR,
            None,
        ],
        ids=['structured_tool_error', 'bare_structured_tool_error', 'mcp_is_error',
             'jsonrpc_protocol_error', 'none'],
    )
    async def test_an_error_envelope_is_returned(self, envelope):
        error = await self._client(_StubScheduler(envelope)).merge_task_metadata(
            '42', {'k': 'v'}, additive=True,
        )
        assert isinstance(error, Exception)

    @pytest.mark.asyncio
    async def test_a_raising_dispatch_is_returned_not_raised(self):
        raised = RuntimeError('mcp down')
        error = await self._client(_StubScheduler(raises=raised)).merge_task_metadata(
            '42', {'k': 'v'}, additive=True,
        )
        assert error is raised

    def test_satisfies_the_owner_index_protocol_statically(self):
        from orchestrator.failing_test_owner import OwnerIndexClient
        client: OwnerIndexClient = self._client(_StubScheduler())
        assert client is not None
