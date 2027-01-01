"""reify's chronic-flaky WARNING lines as flake-ledger occurrences (tasks 2358, 3794).

reify's ``tests/infra/run_all.sh`` writes ``WARNING: chronic flaky member <name>
(flaky in <count> of last <M> recorded runs; N=<n>) -- ...`` to STDERR for each
member that failed its pool run and passed the serial retry-once, which verify
merges into ``test_output`` (``orchestrator/src/orchestrator/verify.py::_run_cmd``).
reify runs it only for the merge/background verify roles: plans/flake-ledger-prd.md
§5.10.

:func:`parse_chronic_flaky_markers` reads those lines, and
:func:`record_chronic_markers` records each as one ``chronic_marker`` occurrence
through ``flake_recorder.record_call_site_observations``; the ledger's own debt
invariant then owns the de-flake task.

:class:`SchedulerChronicFlakeTaskClient` is the flake ledger's task-store adapter
over a :class:`SchedulerTaskStore`; its relocation out of this module is task 7209.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Final, Protocol, TypeGuard

from shared.mcp_envelope import (
    EnvelopeParseError,
    McpErrorType,
    parse_tool_result,
    tool_error_text,
    tool_write_failure,
)
from shared.status_paging import (
    StatusPage,
    StatusPagingError,
    read_status_page,
    status_page_arguments,
    walk_status_pages,
)
from shared.task_submit import SubmitFailed, SubmitOutcome

from orchestrator.flake_ledger import (
    DebtContext,
    DebtTrigger,
    EvidenceKind,
    FailureEvidence,
    FlakeCallSite,
    FlakeSuppression,
    FlakeVerdict,
    RecentOccurrence,
)
from orchestrator.flake_recorder import record_call_site_observations
from orchestrator.task_write import metadata_write_failure
from orchestrator.tool_rejection import parse_rejection

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Reify chronic-flaky WARNING line parsing (step-3/step-4)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ChronicFlakeMarker:
    """One parsed reify chronic-flaky WARNING line from ``tests/infra/run_all.sh``.

    ``window`` is reify's M ("of last <M> recorded runs"); reify's threshold N
    is deliberately not carried."""

    test: str
    count: int
    window: int


# Column 0 only: reify writes the line unindented to run_all.sh's fd 2 and
# nothing on the relay prefixes it, so indented or prefixed copies are quotes.
# The prose after ``)`` is not part of the contract. Why a stderr line seen
# only in merge/background-tier output: plans/flake-ledger-prd.md §5.10.
_REIFY_CHRONIC_WARNING_RE = re.compile(
    r'^WARNING: chronic flaky member (?P<test>\S+) \(flaky in (?P<count>\d+) of last '
    r'(?P<window>\d+) recorded runs; N=\d+\)(?:\s.*)?$'
)


def parse_chronic_flaky_markers(output: str) -> list[ChronicFlakeMarker]:
    """Return every reify chronic-flaky WARNING line in *output*, in order;
    ``[]`` for falsy *output*."""
    if not output:
        return []
    return [
        ChronicFlakeMarker(test=m['test'], count=int(m['count']), window=int(m['window']))
        for line in output.splitlines()
        if (m := _REIFY_CHRONIC_WARNING_RE.match(line))
    ]


# ---------------------------------------------------------------------------
# reify's WARNING lines as flake-ledger occurrences (plans/flake-ledger-prd.md §5.10)
# ---------------------------------------------------------------------------

# VerifyRunnerPool.dispatch re-stamps only a carried FlakeSuppression's runner, so the
# host that ran reify's retry is not known here.
CHRONIC_MARKER_RUNNER: Final = 'unattributed'


def chronic_marker_evidence_line(marker: ChronicFlakeMarker) -> str:
    """*marker* as display text, formatted from its fields and never parsed back."""
    return (
        f'reify run_all.sh: chronic flaky member {marker.test} '
        f'(flaky in {marker.count} of last {marker.window} recorded runs)'
    )


def chronic_marker_observation(
    marker: ChronicFlakeMarker, *, observed_at: str, head: str,
) -> tuple[FlakeSuppression, DebtContext]:
    """The occurrence *marker* records at *head*, and the debt context it hands the drain."""
    line = chronic_marker_evidence_line(marker)
    suppression = FlakeSuppression(
        verdict=FlakeVerdict.passes_in_isolation,
        test_ids=(marker.test,),
        observed_at=observed_at,
        call_site=FlakeCallSite.chronic_marker,
        runner=CHRONIC_MARKER_RUNNER,
        psi_cpu_some10=None,
        unconfirmable_reason=None,
        evidence={marker.test: FailureEvidence(EvidenceKind.failed, line)},
    )
    context = DebtContext(
        call_site=FlakeCallSite.chronic_marker,
        trigger=DebtTrigger.reported_chronic,
        heads=(head,) if head else (),
        evidence=(
            RecentOccurrence(pass_id=None, head=head or None, kind=EvidenceKind.failed, first_line=line),
        ),
    )
    return suppression, context


async def record_chronic_markers(
    verify_output: str,
    *,
    enabled: bool,
    project_root: Path,
    project_id: str,
    head_sha: str,
    observing_task_id: str | None,
    now: datetime | None = None,
) -> None:
    """Record each reify chronic-flaky WARNING line in *verify_output* as one
    ``chronic_marker`` occurrence of its test at *head_sha*, every one debt-eligible,
    through the one recorder body.  A no-op unless *enabled* (``chronic_flake.enabled``).
    Never raises: a lost observation must not fail a verify or stall the merge queue."""
    if not enabled:
        return
    try:
        markers = parse_chronic_flaky_markers(verify_output)
        if not markers:
            return
        observed_at = (now or datetime.now(UTC)).isoformat()
        observations = [
            chronic_marker_observation(m, observed_at=observed_at, head=head_sha) for m in markers
        ]
        await record_call_site_observations(
            [suppression for suppression, _ in observations],
            call_site=FlakeCallSite.chronic_marker,
            project_root=project_root,
            project_id=project_id,
            head_sha=head_sha,
            observing_task_id=observing_task_id,
            debt_eligible={
                m.test: context for m, (_, context) in zip(markers, observations, strict=True)
            },
        )
    except Exception:
        logger.warning(
            'chronic_flake: could not record the chronic-flaky markers at head %s '
            '(observing task %s)',
            head_sha,
            observing_task_id,
            exc_info=True,
        )


# ---------------------------------------------------------------------------
# SchedulerChronicFlakeTaskClient: concrete adapter over dispatch_tool
# (step-15/step-16)
# ---------------------------------------------------------------------------


def _envelope_descend_once(envelope: dict) -> dict | None:
    """ONE unwrap step, or ``None`` when *envelope* carries no transport layer.

    Split out of :func:`_unwrap_dispatch_envelope` so the LOOP and the STEP are
    separately readable: the step knows the three transport spellings, the loop
    knows how deep to go.
    """
    for key in ('structuredContent', 'result'):
        inner = envelope.get(key)
        if isinstance(inner, dict):
            return inner
    content = envelope.get('content')
    if isinstance(content, list):
        for chunk in content:
            if isinstance(chunk, dict) and chunk.get('type') == 'text':
                try:
                    parsed = json.loads(str(chunk.get('text') or ''))
                except (TypeError, ValueError):
                    continue
                if isinstance(parsed, dict):
                    return parsed
    return None


# An MCP tools/call response nests at most JSON-RPC-body -> result ->
# structuredContent/content-text.  Three steps is that depth with a step to
# spare; the cap exists only so a pathological self-referential shape cannot
# spin, never as a real limit.
_MAX_ENVELOPE_DEPTH = 3


def _unwrap_dispatch_envelope(result: object) -> dict:
    """Best-effort unwrap of a ``dispatch_tool`` response down to the
    underlying tool's own returned dict, tolerating whichever transport
    shape it happens to hand back.

    Tolerates a bare payload dict, ``{'structuredContent': {...}}`` /
    ``{'result': {...}}`` nested, or a ``content`` list of text blocks
    carrying JSON, so the parsers here — :func:`_extract_results_list` and
    :func:`_extract_task` — share one seam. Returns
    ``{}`` only for a non-dict *result* or an empty payload, and otherwise the
    layer it stopped at, so a truthy return does not mean a payload was decoded.

    UNWRAPS ITERATIVELY, and that is the whole correctness of it.  The
    production shape is TWO layers deep, not one: ``dispatch_tool`` hands back
    ``shared.mcp_session.McpSession.call``'s JSON-RPC BODY verbatim —
    ``{'jsonrpc': '2.0', 'id': N, 'result': {'content': [{'type': 'text',
    'text': '{"statuses": …}'}], 'structuredContent': {…}, 'isError': False}}``
    — so a single step lands on the INNER RESULT, whose keys are
    ``content``/``structuredContent``/``isError`` and never the payload's own.
    A one-step unwrapper therefore returns a dict in which every payload key is
    absent, which each parser over this seam reads as a well-formed envelope
    that simply does not carry its key: :func:`_extract_task` would report no
    task, and :func:`_extract_results_list` no results, for EVERY successful
    production call, as the adapter's ``get_statuses`` reader once did.  Corroborated by
    ``shared/src/shared/status_paging.py::read_status_page``, which
    parses the very same ``dispatch_tool`` result with
    ``shared.mcp_envelope.parse_tool_result(result, 'statuses', dict)`` — a
    parser that requires exactly ``result['result']['content'][i]['text']``.

    The loop STOPS at the first dict no transport key descends out of, so the
    already-unwrapped shapes test fakes hand back (a bare ``{'task_id': …}``)
    are returned untouched.  ``shared.mcp_envelope.parse_tool_result`` cannot
    stand in for this generic unwrap, because it accepts ONLY the strict
    ``result.content[].text`` spelling and rejects every bare shape; where one
    tool's reader must match the scheduler's, as ``get_statuses``' must,
    :func:`_ledger_status_page` reads the response through the shared page reader
    and this unwrap only describes a failed read.
    """
    if not isinstance(result, dict):
        return {}
    envelope = result
    for _ in range(_MAX_ENVELOPE_DEPTH):
        inner = _envelope_descend_once(envelope)
        if inner is None or inner is envelope:
            break
        envelope = inner
    return envelope


def _extract_results_list(result: object) -> list[dict]:
    """Best-effort extraction of a ``search_tasks`` response's ``results``
    list from a ``dispatch_tool`` envelope (see
    :func:`_unwrap_dispatch_envelope`). Non-dict results within the list,
    or the absence of a ``results`` list altogether, degrade to ``[]``
    rather than raising."""
    envelope = _unwrap_dispatch_envelope(result)
    results = envelope.get('results')
    if not isinstance(results, list):
        return []
    return [entry for entry in results if isinstance(entry, dict)]


def _server_error_text(envelope: dict) -> str | None:
    """The server's own account of a failure in an unwrapped *envelope*, or ``None``.

    Two spellings reach this seam: an ``error`` member (fused-memory's structured tool
    error, ``fused-memory/src/fused_memory/server/tool_errors.py::mcp_tool_errors``,
    or a JSON-RPC protocol error, where the unwrap stops at the top level) and FastMCP's
    ``isError`` prose, read by the repo's single reader of it.
    """
    if 'error' in envelope:
        return f'error={envelope.get("error")!r}, error_type={envelope.get("error_type")!r}'
    return tool_error_text(envelope)


def _response_error(
    summary: str, envelope: dict, *, cause: Exception | None = None,
) -> ValueError:
    """A failed read of one tool response, described by its envelope key names, which
    diagnose a SHAPE problem, and by the server's own text when it gave one.  *envelope*
    only describes the failure here; it never decides one."""
    description = f'{summary} (envelope keys={sorted(str(k) for k in envelope)!r})'
    server_text = _server_error_text(envelope)
    error = ValueError(f'{description}: {server_text}' if server_text else description)
    error.__cause__ = cause
    return error


def _is_jsonrpc_response(result: object) -> bool:
    """JSON-RPC 2.0 makes ``jsonrpc`` mandatory on every response, so it tells a real
    ``dispatch_tool`` body from an already-unwrapped payload, which never carries it."""
    return isinstance(result, dict) and 'jsonrpc' in result


def _ledger_status_page(result: object) -> StatusPage[str]:
    """Read one ``dispatch_tool`` result for ``get_statuses`` as a page of the flake ledger's walk.

    Every response, a non-JSON-RPC one included, is read by
    ``shared/src/shared/status_paging.py::read_status_page``, the reader
    ``scheduler.py::Scheduler.get_statuses`` uses, and the pages are assembled by the
    same ``::walk_status_pages``.  An unreadable reply raises a ``ValueError``
    describing it, with the reader's error as its ``__cause__``;
    :func:`_unwrap_dispatch_envelope` only describes it.

    Telling a failed read apart from an empty mapping is what matters here.  A
    PRESENT ``statuses`` dict, even an empty one, is a CORROBORATED ABSENCE: the tool
    answered and silently omits ids it does not know, so emptiness is real evidence
    that the task is gone.  An envelope carrying no ``statuses`` key, or a non-dict
    one, is not an answer at all.  Reading both as ``{}`` is what made them
    indistinguishable one seam away, in
    ``orchestrator/src/orchestrator/flake_ledger.py::_ensure_owner_task``, which reads a
    missing id as a deleted task and files a replacement de-flake task for it.

    Keys and values are coerced to ``str``: the tool returns JSON, but a caller may
    hand ints and the consumer (``flake_ledger``) looks the id up as a ``str``.
    ``delivered`` stays the server's own count, which the walk checks.
    """
    try:
        page = read_status_page(result)
    except EnvelopeParseError as e:
        raise _response_error(
            f'get_statuses response unreadable ({e})',
            _unwrap_dispatch_envelope(result),
            cause=e,
        ) from e
    return StatusPage(
        {str(key): str(value) for key, value in page.statuses.items()},
        page.delivered,
        page.pagination,
    )


def _extract_task(result: object) -> tuple[dict | None, Exception | None]:
    """Extract a ``get_task`` response's task from a ``dispatch_tool`` envelope (see
    :func:`_unwrap_dispatch_envelope`), as a ``(task, error)`` pair.

    Three readings, which
    ``orchestrator/src/orchestrator/flake_ledger.py::resolve_debt`` must tell apart:

    - ``(task, None)`` — a dict carrying ``status``, after descending one ``data``
      layer (the wrapper ``scheduler.py::Scheduler.get_task`` also unwraps);
    - ``(None, None)`` — :data:`McpErrorType.TASK_NOT_FOUND`, a CORROBORATED ABSENCE;
    - ``(None, exc)`` — any other ``error``, or an answer with no task in it.

    Construct-don't-raise.  ``metadata`` is deliberately left as the tool sent it: the
    ledger parses it with ``shared.task_metadata.parse_metadata``, which accepts a
    dict, a JSON string or ``None``.
    """
    envelope = _unwrap_dispatch_envelope(result)
    if envelope.get('error_type') == McpErrorType.TASK_NOT_FOUND:
        return None, None
    if 'error' in envelope:
        return None, _response_error('get_task answered with an error', envelope)
    data = envelope.get('data')
    if isinstance(data, dict):
        envelope = data
    if 'status' in envelope:
        return envelope, None
    return None, _response_error('get_task response carries no task', envelope)


def _is_task_row_list(rows: object) -> TypeGuard[list[dict]]:
    return isinstance(rows, list) and all(isinstance(row, dict) and 'task_id' in row for row in rows)


def _extract_metadata_matches(result: object) -> tuple[list[dict], bool, Exception | None]:
    """One ``find_tasks_by_metadata`` page from a ``dispatch_tool`` result, as ``(rows,
    has_more, error)``.

    Two branches: a JSON-RPC body is parsed whole by
    ``shared.mcp_envelope.parse_tool_result``, an already-unwrapped bare shape by
    :func:`_unwrap_dispatch_envelope`.  Rows are returned as the tool sent them, so an
    int ``task_id`` stays an int.  Construct-don't-raise.
    """
    if _is_jsonrpc_response(result):
        payload, parse_error = parse_tool_result(result, None, dict)
        if parse_error is not None:
            return [], False, _response_error(
                f'find_tasks_by_metadata response unreadable ({parse_error})',
                _unwrap_dispatch_envelope(result),
                cause=parse_error,
            )
        assert payload is not None
    else:
        payload = _unwrap_dispatch_envelope(result)
    rows = payload.get('results')
    pagination = payload.get('pagination')
    has_more = pagination.get('has_more') if isinstance(pagination, dict) else None
    if _server_error_text(payload) or not _is_task_row_list(rows) or not isinstance(has_more, bool):
        return [], False, _response_error(
            'find_tasks_by_metadata response carries no page of task rows', payload,
        )
    return rows, has_more, None


_SUBMIT_TASK_TIMEOUT_SECS = 30

CHRONIC_FLAKE_CALLER_AGENT_ID = 'orchestrator-chronic-flake'
# The server's cap on one lookup page (fused-memory server/tools.py::find_tasks_by_metadata).
_METADATA_LOOKUP_PAGE = 100


class SchedulerTaskStore(Protocol):
    """The scheduler surface :class:`SchedulerChronicFlakeTaskClient` reads and files through."""

    async def dispatch_tool(
        self, name: str, arguments: dict, *, timeout: float = ...,
    ) -> dict: ...

    async def submit_task(
        self, arguments: dict, *, timeout: float = ...,
    ) -> SubmitOutcome: ...


class SchedulerChronicFlakeTaskClient:
    """The flake ledger's ``FlakeLedgerTaskClient`` adapter over a
    :class:`SchedulerTaskStore`.

    Self-contained here (not in ``harness.py``) so the ledger never talks to
    the fused-memory MCP directly and avoids a workflow<->harness import cycle.
    """

    def __init__(self, scheduler: SchedulerTaskStore, project_root: str | Path) -> None:
        self._scheduler = scheduler
        self._project_root = str(project_root)

    async def submit_task(self, arguments: dict) -> SubmitOutcome:
        """Submit *arguments* (see
        ``flake_ledger.py::build_deflake_task_arguments``) through
        ``orchestrator/src/orchestrator/scheduler.py::Scheduler.submit_task``,
        which owns the response parse, and return its outcome verbatim.

        A ``SubmittedTask`` is the ``owner_task_id`` the flake ledger's §5.9
        invariant is stored against, which is why its argument block carries
        ``planning_mode: True``.

        ``project_root`` is INJECTED when absent, over a copy of *arguments*
        so a caller's dict is never mutated. ``flake_ledger.open_debt`` holds
        a ``db_path``, not a project root, and deriving one from it would be a
        silent, position-dependent inversion of ``ledger_db_path``; this
        adapter already holds the root, so the fact lives here. ``setdefault``
        rather than assignment leaves a caller-supplied root untouched.

        A ``shared/src/shared/task_submit.py::SubmitFailed`` is logged with its reason,
        which carries the server's own text when it gave one.
        """
        arguments = {**arguments}
        arguments.setdefault('project_root', self._project_root)
        outcome = await self._scheduler.submit_task(arguments, timeout=_SUBMIT_TASK_TIMEOUT_SECS)
        if isinstance(outcome, SubmitFailed):
            logger.warning(
                'chronic_flake: submit_task filed nothing a caller can own — %s', outcome.reason,
            )
        return outcome

    async def get_statuses(self, ids: list[str]) -> tuple[dict[str, str], Exception | None]:
        """Live ``{id: status}`` for *ids* via ``dispatch_tool('get_statuses', ...)``,
        as the ``(statuses, error)`` pair
        ``scheduler.py::SchedulerFacade.get_statuses`` already returns.

        Serves ``flake_ledger``'s INV-3 re-corroboration. Unknown ids are
        silently OMITTED by the tool, and that omission is MEANINGFUL to the
        consumer (a corroborated absence — the task was deleted), so a
        FAILURE must be distinguishable from it. It is reported IN BAND, as
        the error half: this method still never raises — its siblings
        ``submit_task``/``commit_planning`` do not either, and that
        consistency is deliberate — but a swallowed failure returned as a
        bare ``{}`` is byte-identical to a real absence, and the ledger acts
        on absences. The pair is the only thing that lets it tell them apart;
        it returns early on a non-``None`` error, keeping the stored owner
        and filing nothing (``flake_ledger::_ensure_owner_task``).

        The CAUGHT object is handed back rather than a synthesised
        stand-in, so the ledger's warning can carry the real cause via
        ``exc_info``.

        Ids are coerced to ``str`` — the ledger's ``owner_task_id`` column is
        TEXT, and an int on the wire would match nothing.

        The dispatch stays here so the seam remains ``dispatch_tool`` alone, but
        pages are read by ``shared/src/shared/status_paging.py::read_status_page``
        (see :func:`_ledger_status_page`) and assembled by ``::walk_status_pages``:
        the same reader and walk ``scheduler.py::Scheduler.get_statuses`` runs.
        ``orchestrator/tests/test_chronic_flake.py::TestGetStatusesHasOneParser``
        pins the two to one answer over the real composition, paged answers
        included.
        """
        arguments = {'project_root': self._project_root, 'ids': [str(i) for i in ids]}

        async def _page(offset: int) -> StatusPage[str]:
            try:
                result = await self._scheduler.dispatch_tool(
                    'get_statuses', status_page_arguments(arguments, offset),
                )
            except Exception:
                logger.warning(
                    'chronic_flake: get_statuses dispatch failed for ids=%s at offset %d',
                    list(ids), offset, exc_info=True,
                )
                raise
            return _ledger_status_page(result)

        try:
            return await walk_status_pages(_page, self._project_root), None
        except StatusPagingError as exc:
            logger.warning('chronic_flake: get_statuses for ids=%s refused: %s', list(ids), exc)
            return {}, exc
        except Exception as exc:
            return {}, exc

    async def get_task(self, task_id: str) -> tuple[dict | None, Exception | None]:
        """One task, read live via ``dispatch_tool('get_task', ...)``, as the ``(task,
        error)`` pair :func:`_extract_task` documents.

        Serves ``flake_ledger.resolve_debt``'s INV-3 corroboration: a debt cycle closes
        only on a task this call actually READ as done.  Never raises, like its
        siblings; a failed dispatch comes back in the error half as the CAUGHT object,
        so the ledger's warning carries the real cause.  The id is coerced to ``str``
        for the same reason ``get_statuses`` coerces its ids.

        ``scheduler.py::Scheduler.read_task`` types the same reply as TaskFound /
        TaskAbsent / TaskReadFailed, and :func:`_extract_task` still disagrees with it
        on an ``isError`` envelope, a row without ``status`` and an ``error_type``-only
        reply.  Projecting this pair from ``read_task`` and deleting
        :func:`_extract_task` is ticket tkt_0RWS67MFHYSKHF60BWRYE8F1VR.
        """
        try:
            result = await self._scheduler.dispatch_tool(
                'get_task', {'id': str(task_id), 'project_root': self._project_root},
            )
        except Exception as exc:
            logger.warning(
                'chronic_flake: get_task dispatch failed for task_id=%s', task_id, exc_info=True,
            )
            return None, exc
        return _extract_task(result)

    async def find_tasks_by_metadata(
        self, key: str, value: str | None, statuses: Sequence[str], *, include_value: bool = False,
    ) -> tuple[list[dict], Exception | None]:
        """Every task in one of *statuses* whose top-level metadata *key* holds *value*,
        read page by page via ``dispatch_tool('find_tasks_by_metadata', ...)``.

        A ``None`` *value* is a presence lookup, and *include_value* adds each row's
        ``matched_value``; neither alters the wire of a call that omits them.
        An empty list is an answer (no such task), so a failure is reported in band as
        ``([], error)``: never a partial list, and never a raise, like its siblings.
        """
        arguments: dict = {'project_root': self._project_root, 'key': key}
        if value is not None:
            arguments['value'] = value
        arguments['statuses'] = list(statuses)
        arguments['limit'] = _METADATA_LOOKUP_PAGE
        if include_value:
            arguments['include_value'] = True
        rows: list[dict] = []
        has_more = True
        while has_more:
            page, has_more, error = await self._metadata_page(arguments, offset=len(rows))
            if error is not None:
                return [], error
            rows.extend(page)
            has_more = has_more and bool(page)
        return rows, None

    async def _metadata_page(
        self, arguments: dict, *, offset: int,
    ) -> tuple[list[dict], bool, Exception | None]:
        try:
            result = await self._scheduler.dispatch_tool(
                'find_tasks_by_metadata', {**arguments, 'offset': offset},
            )
        except Exception as exc:
            logger.warning(
                'chronic_flake: find_tasks_by_metadata dispatch failed for %s=%s',
                arguments['key'], arguments.get('value'), exc_info=True,
            )
            return [], False, exc
        return _extract_metadata_matches(result)

    async def merge_task_metadata(
        self, task_id: str, metadata: dict, *, additive: bool,
    ) -> Exception | None:
        """Write *metadata* onto *task_id* via ``dispatch_tool('update_task', ...)``,
        ``additive`` (lists union, the stored scalar wins) or ``merge`` (shallow,
        last write wins).  Never raises: a failure is the returned exception, read by
        ``orchestrator/src/orchestrator/task_write.py::metadata_write_failure``."""
        arguments = {
            'id': str(task_id), 'project_root': self._project_root, 'metadata': metadata,
            'metadata_mode': 'additive' if additive else 'merge',
        }
        try:
            result = await self._scheduler.dispatch_tool('update_task', arguments)
        except Exception as exc:
            logger.warning(
                'chronic_flake: update_task dispatch failed for task_id=%s', task_id, exc_info=True,
            )
            return exc
        return metadata_write_failure(str(task_id), result)

    async def commit_planning(self, task_ids: list[str]) -> None:
        """Release planning-mode tasks from ``deferred`` to ``pending`` via
        ``dispatch_tool('commit_planning', ...)``.

        ``task_ids`` goes on the wire as a COMMA-SEPARATED STRING, not a
        list — that is the tool's declared parameter type
        (``fused-memory/src/fused_memory/server/tools.py::commit_planning``),
        and a list is rejected.

        Never raises: this is the second phase of an initial filing whose
        first phase already succeeded, so a failure here leaves a real task
        parked in ``deferred``, which the caller repairs on its next pass.
        """
        try:
            result = await self._scheduler.dispatch_tool(
                'commit_planning',
                {
                    'project_root': self._project_root,
                    'task_ids': ','.join(str(i) for i in task_ids),
                    'target_status': 'pending',
                },
                timeout=_SUBMIT_TASK_TIMEOUT_SECS,
            )
        except Exception:
            logger.warning(
                'chronic_flake: commit_planning dispatch failed for task_ids=%s — they stay '
                'deferred', list(task_ids), exc_info=True,
            )
            return
        # A one-id reply has no ``success`` key, so only a refusal or a reply with no
        # usable payload is a failure; parse_rejection covers one that sets only ``error_type``.
        if tool_write_failure(result) is not None or parse_rejection(result) is not None:
            logger.warning(
                'chronic_flake: commit_planning did not confirm success for task_ids=%s '
                '(response=%r) — they may still be deferred', list(task_ids), result,
            )

    async def search_tasks(self, query: str, *, caller_task_id: str | None = None) -> list[dict]:
        """Semantic search over already-filed tasks via
        ``dispatch_tool('search_tasks', ...)``; returns the parsed
        ``results`` list (each entry carrying at least ``title``/``status``),
        or ``[]`` for a malformed/unrecognised response envelope.

        The call is attributed in fused-memory's journal as
        CHRONIC_FLAKE_CALLER_AGENT_ID, plus *caller_task_id* when given
        (plans/fused-recall-relations-and-routes-prd.md C4)."""
        arguments = {
            'project_root': self._project_root, 'query': query,
            'caller_agent_id': CHRONIC_FLAKE_CALLER_AGENT_ID,
        }
        if caller_task_id is not None:
            arguments['caller_task_id'] = caller_task_id
        result = await self._scheduler.dispatch_tool('search_tasks', arguments)
        return _extract_results_list(result)
