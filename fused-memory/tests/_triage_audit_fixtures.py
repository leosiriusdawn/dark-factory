"""Shared builders for the write-triage audit suites (PRD plans/write-triage-shadow-prd.md leaf ε).

Used by the ``test_triage_sweep_evidence``, ``test_triage_readers``,
``test_triage_reader_proof``, ``test_triage_evaluation`` and
``test_triage_audit*`` suites. Everything is real on-disk state over a caller's
``tmp_path`` except the readers, which :class:`ReplayReaderCall` replays from
the synthetic recorded bodies in ``tests/fixtures/triage_audit/`` (see its
``PROVENANCE.md``). No test file imports another test file; they share this.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import sqlite3
import sys
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import anthropic
import httpx
import openai
from _triage_observer_fixtures import T0, SettableClock, shadow_store
from anthropic.types import Message
from openai.types.responses import Response

from fused_memory.llm.openai_responses import ResponsesReply, read_token_usage
from fused_memory.maintenance.link_heal import (
    VERDICTLESS_SOURCES,
    BasisSource,
    HealAction,
    LinkImage,
    PlannedAction,
    Report,
    Verdict,
)
from fused_memory.maintenance.link_heal_ledger import (
    AdjudicationRecord,
    Disposition,
    ExaminationRecord,
    LinkHealLedger,
    RunSource,
    SweptWindow,
)
from fused_memory.maintenance.link_heal_store import CreatedWindow, LiveRecord, text_sha256
from fused_memory.maintenance.triage_audit_render import RendererCommand
from fused_memory.maintenance.triage_readers import ReaderId, ReaderRoute
from fused_memory.services.triage_evidence import (
    SEPARATIONS,
    EpochState,
    Receipt,
    ReceiptState,
    TrialKey,
    TrialOffer,
    TrialPair,
    TrialRecord,
    WorkPriority,
)
from fused_memory.services.triage_observation import (
    NO_JUDGE_CALL,
    ObservedAction,
    ObservedCheck,
    ObservedKeepReason,
    ObservedOutcome,
    ShadowVerdict,
    TargetState,
    TrialMeasures,
)
from fused_memory.services.triage_store import TriageStore

__all__ = ['T0', 'SettableClock', 'shadow_store']

FIXTURES = Path(__file__).resolve().parent / 'fixtures' / 'triage_audit'
CALIBRATION = Path(__file__).resolve().parents[1] / 'calibration'

PROJECT = 'dark_factory'

#: The synthetic pair every recorded reply quotes. Builders append a tag, so a quote stays verbatim.
PARENT_TEXT = 'Rotate the signing key by draining the worker pool first, then running keyctl rotate --all.'
CHILD_TEXT = (
    'Rotating the signing key also needs keyctl rotate --all run with --grace 300, '
    'or in-flight jobs fail their signature check.'
)
#: The ``loss_spans`` quote in ``opus_harm.json``: verbatim in :data:`CHILD_TEXT`.
LOSS_SPAN = 'keyctl rotate --all run with --grace 300'

#: The sweep's adjudicator, as a test ledger records it.
SWEEP_MODEL = 'claude-sweep-test'
SWEEP_PROMPT_SHA256 = hashlib.sha256(b'link adjudicator prompt v1').hexdigest()
OTHER_PROMPT_SHA256 = hashlib.sha256(b'link adjudicator prompt v2').hexdigest()

#: The policy digest the trial builder's verdicts carry.
VERDICT_POLICY = hashlib.sha256(b'write-triage candidate policy').hexdigest()

assert LOSS_SPAN in CHILD_TEXT


def sha(text: str) -> str:
    return text_sha256(text)


def tagged(text: str, tag: str) -> str:
    """*text* made distinct by *tag*, with every fixture quote still verbatim in it."""
    return text if not tag else f'{text} [{tag}]'


# ---------------------------------------------------------------------------
# Recorded reader replies and a replay double at the ReaderCall seam.
# ---------------------------------------------------------------------------


def recorded(name: str) -> dict[str, Any]:
    """The recorded body (or HTTP error) *name* from ``fixtures/triage_audit``."""
    return json.loads((FIXTURES / name).read_text())


def calibration_text(name: str) -> str:
    return (CALIBRATION / name).read_text()


#: The three frozen question texts, by the question name the double reports.
QUESTION_FILES: Mapping[str, str] = {
    'membership': 'write_triage_rater_brief.md',
    'harm': 'write_triage_rater_brief_v2.md',
    'rendered': 'triage_preview_rubric.md',
}

_ITEM_LINE = re.compile(r'^ITEM (\S+)', re.MULTILINE)
_PREVIEW_LABEL = re.compile(r'Related note \(separate record\) · (\S+)')
_PREVIEWS_SLOT = re.compile(r'"\{\{PREVIEWS:([A-Z]+)\}\}"')


def question_of(system: str) -> str:
    """Which frozen question a system text asks: the calibration file it starts with."""
    for question, name in QUESTION_FILES.items():
        if system.startswith(calibration_text(name).rstrip()):
            return question
    raise AssertionError('the system text is none of the frozen questions')


def fill(text: str, user: str) -> str:
    """A recorded reply text with its placeholders filled from the request *user*."""
    match = _ITEM_LINE.search(user)
    if match is not None:
        text = text.replace('{{ITEM_ID}}', match.group(1))

    def previews(slot: re.Match[str]) -> str:
        word = slot.group(1)
        return json.dumps([
            {'source_id': source_id, 'clutter': word} for source_id in _PREVIEW_LABEL.findall(user)
        ])

    return _PREVIEWS_SLOT.sub(previews, text)


def http_error(reader: str, recorded_error: Mapping[str, Any]) -> Exception:
    """The SDK exception a recorded HTTP error raises for *reader* ('opus' or 'astra')."""
    status = recorded_error['status']
    headers = recorded_error.get('headers', {})
    body = recorded_error.get('body')
    if reader == 'opus':
        request = httpx.Request('POST', 'http://127.0.0.1:8787/v1/messages')
        response = httpx.Response(status, request=request, headers=headers, json=body)
        errors: Mapping[int, type[anthropic.APIStatusError]] = {
            429: anthropic.RateLimitError, 401: anthropic.AuthenticationError,
            403: anthropic.PermissionDeniedError,
        }
        return errors.get(status, anthropic.APIStatusError)('synthetic', response=response, body=body)
    request = httpx.Request('POST', 'https://api.openai.com/v1/responses')
    response = httpx.Response(status, request=request, headers=headers, json=body)
    openai_errors: Mapping[int, type[openai.APIStatusError]] = {
        429: openai.RateLimitError, 401: openai.AuthenticationError, 403: openai.PermissionDeniedError,
    }
    return openai_errors.get(status, openai.APIStatusError)('synthetic', response=response, body=body)


def responses_reply(response: Response) -> ResponsesReply:
    """A Responses SDK object read as ``llm/openai_responses.py::call_openai_responses`` reads it."""
    return ResponsesReply(
        text=response.output_text,
        incomplete=response.status == 'incomplete',
        incomplete_reason=getattr(response.incomplete_details, 'reason', None),
        resolved_model=response.model,
        usage=read_token_usage(
            response.usage, input_field='input_tokens', output_field='output_tokens',
            details_field='output_tokens_details',
        ),
    )


def _default_decode(reader: str, body: Mapping[str, Any], user: str) -> Any:
    """The production decoder of ``maintenance/triage_readers.py`` for a filled recorded body."""
    from fused_memory.maintenance import triage_readers

    if reader == 'opus':
        return triage_readers.opus_reply(Message.model_validate(body))
    return triage_readers.astra_reply(responses_reply(Response.model_validate(body)))


def _filled_body(reader: str, body: Mapping[str, Any], user: str) -> dict[str, Any]:
    filled = json.loads(json.dumps(body))
    if reader == 'opus':
        for block in filled['content']:
            if block.get('type') == 'text':
                block['text'] = fill(block['text'], user)
    else:
        for item in filled['output']:
            for part in item.get('content', []):
                if part.get('type') == 'output_text':
                    part['text'] = fill(part['text'], user)
    return filled


#: A scripted answer: a recorded file name, an exception to raise, or :data:`HANG`.
Answer = str | BaseException | object
HANG = object()


@dataclass
class ReplayReaderCall:
    """One reader's ``ReaderCall`` replayed from recorded bodies, keyed by question.

    *answers* maps a question name ('membership', 'harm', 'rendered') to the
    recorded file every such request gets; *queued* holds answers served first,
    in order, per question. Every request is recorded whole in ``requests``
    (for blinding assertions), and ``peak_in_flight`` is the most requests it
    ever held at once.
    """

    reader: str
    answers: dict[str, Answer] = field(default_factory=dict)
    queued: dict[str, list[Answer]] = field(default_factory=dict)
    decode: Callable[[str, Mapping[str, Any], str], Any] = _default_decode
    requests: list[dict[str, Any]] = field(default_factory=list)
    in_flight: int = 0
    peak_in_flight: int = 0

    def __post_init__(self) -> None:
        if self.reader not in ('opus', 'astra'):
            raise ValueError(f'unknown reader {self.reader!r}')
        for question, name in self.answers.items():
            if isinstance(name, str) and not name.startswith(self.reader):
                raise ValueError(f'{name} is not a recorded {self.reader} reply for {question}')

    @classmethod
    def answering(cls, reader: str, **overrides: Answer) -> ReplayReaderCall:
        """A reader answering each question with its recorded valid reply unless overridden."""
        answers: dict[str, Answer] = {q: f'{reader}_{q}.json' for q in QUESTION_FILES}
        answers.update(overrides)
        return cls(reader, answers)

    def queue(self, question: str, *answers: Answer) -> None:
        self.queued.setdefault(question, []).extend(answers)

    def questions(self) -> list[str]:
        return [request['question'] for request in self.requests]

    async def __call__(
        self, *, model: str, system: str, user: str, max_output_tokens: int, timeout: float,
    ) -> Any:
        question = question_of(system)
        self.requests.append({
            'model': model, 'system': system, 'user': user, 'question': question,
            'max_output_tokens': max_output_tokens, 'timeout': timeout,
        })
        self.in_flight += 1
        self.peak_in_flight = max(self.peak_in_flight, self.in_flight)
        try:
            await asyncio.sleep(0)
            answer = self._next(question)
            if answer is HANG:
                await asyncio.Event().wait()
            if isinstance(answer, BaseException):
                raise answer
            assert isinstance(answer, str), answer
            body = recorded(answer)
            if 'status' in body and 'body' in body:
                raise http_error(self.reader, body)
            return self.decode(self.reader, _filled_body(self.reader, body, user), user)
        finally:
            self.in_flight -= 1

    def _next(self, question: str) -> Answer:
        queued = self.queued.get(question)
        if queued:
            return queued.pop(0)
        if question not in self.answers:
            raise AssertionError(f'{self.reader} was asked {question} with no answer scripted')
        return self.answers[question]


def reader_route(reader: ReaderId, *, plan_billed: bool = False) -> ReaderRoute:
    return ReaderRoute(
        reader=reader, base_url=None, api_key='synthetic-key',
        call_timeout_seconds=30.0, throttle_floor_seconds=60.0, plan_billed=plan_billed,
    )


def answering_readers() -> dict[ReaderId, ReplayReaderCall]:
    """Both readers answering every question validly on the audit's synthetic pair, which holds no fixture text."""
    return {
        ReaderId.OPUS: ReplayReaderCall.answering('opus', harm='opus_harm_unclear.json'),
        ReaderId.ASTRA: ReplayReaderCall.answering('astra'),
    }


def throttled_reader(reader: ReaderId) -> ReplayReaderCall:
    """*reader* refusing every question with its recorded 429: a route fault."""
    body = f'{reader.value}_throttled.json'
    return ReplayReaderCall.answering(reader.value, membership=body, harm=body, rendered=body)


#: A fast stand-in for the δ2 command: the same reply shape, witness and preview label, every content shown.
FAKE_RENDERER_SOURCE = r"""
import json, sys
document = json.load(sys.stdin)
shown = []
for section in document['sections']:
    for entry in json.loads(section['reply'])['results']:
        shown.append(entry.get('content') or '')
        shown.extend(
            '- [Related note (separate record) · %s · %s] %s' % (
                note.get('id'), note.get('created_at') or 'undated', note.get('content') or '',
            )
            for note in entry.get('related_notes') or ()
        )
print(json.dumps({'renderer': {'related_notes': 1}, 'context': '\n'.join(shown)}))
"""
FAKE_RENDERER = RendererCommand(argv=(sys.executable, '-c', FAKE_RENDERER_SOURCE), timeout=30.0)


class NoSiblings:
    """A SiblingSource for earlier records with no existing children."""

    async def grouped_block(self, project_id: str, earlier_id: str):
        return None


# ---------------------------------------------------------------------------
# A real link_heal.db, written only through LinkHealLedger's writer API.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SweptLink:
    """One link a ledger run examines: its two texts and what decided it."""

    child_id: str
    parent_id: str
    child_text: str = CHILD_TEXT
    parent_text: str = PARENT_TEXT
    #: The adjudicator's verdict; ``None`` with a verdictless *basis*.
    verdict: Verdict | None = Verdict.UNRELATED
    basis: BasisSource = BasisSource.ADJUDICATOR
    model: str = SWEEP_MODEL
    prompt_sha256: str | None = SWEEP_PROMPT_SHA256
    project_id: str = PROJECT

    def __post_init__(self) -> None:
        if (self.verdict is None) == (self.basis is BasisSource.ADJUDICATOR):
            raise ValueError('an adjudicator basis carries a verdict, and only it does')


def _record(memory_id: str, text: str, parent_id: str | None = None) -> LiveRecord:
    metadata: dict[str, Any] = {'created_at': T0.isoformat()}
    if parent_id is not None:
        metadata['parent_id'] = parent_id
        metadata['kind'] = 'amendment'
    return LiveRecord(memory_id=memory_id, text=text, metadata=metadata)


def _detach(link: SweptLink, basis_key: str | None) -> PlannedAction:
    return PlannedAction.planned(
        project_id=link.project_id,
        child_id=link.child_id,
        action=HealAction.DETACH,
        pre_image=LinkImage(parent_id=link.parent_id, kind='amendment', contested=None),
        basis_source=link.basis,
        basis_key=basis_key,
        child_sha256=sha(link.child_text),
        parent_sha256=None if link.basis in VERDICTLESS_SOURCES else sha(link.parent_text),
    )


@dataclass
class LinkHealBuilder:
    """``link_heal.db`` at *path*, built run by run as the sweep and plan commands write it."""

    path: Path

    def run(
        self,
        links: Sequence[SweptLink],
        *,
        source: RunSource = RunSource.SWEEP,
        finished: bool = True,
        dry_run: bool = False,
        stage: bool = False,
    ) -> str:
        """One run of *source* examining *links* in order; returns its run id.

        Each adjudicator-based link gets its own adjudication row. *stage*
        stages a DETACH heal per link (left pending) instead of reporting it.
        """
        projects = sorted({link.project_id for link in links}) or [PROJECT]
        ledger = LinkHealLedger(self.path)
        try:
            run_id = ledger.start_run(source, writes=False, dry_run=dry_run, projects=projects)
            judged = [n for n, link in enumerate(links) if link.basis is BasisSource.ADJUDICATOR]
            ids = ledger.add_adjudications(run_id, [_adjudication(links[n]) for n in judged])
            keys = {n: str(key) for n, key in zip(judged, ids, strict=True)}
            examinations = [
                self._examination(link, keys.get(n), stage) for n, link in enumerate(links)
            ]
            with ledger.publishing_planned(run_id, examinations, source, projects):
                pass
            if source is RunSource.SWEEP:
                window = CreatedWindow(since=T0 - timedelta(days=1), until=T0)
                for project in projects:
                    ledger.record_sweep_window(run_id, SweptWindow(project, window, complete=True))
            if finished:
                ledger.finish_run(run_id, counts={'examined': len(links)})
            return run_id
        finally:
            ledger.close()

    @staticmethod
    def _examination(link: SweptLink, basis_key: str | None, stage: bool) -> ExaminationRecord:
        if link.basis is not BasisSource.ADJUDICATOR:
            basis_key = None
        staged = _detach(link, basis_key) if stage else None
        return ExaminationRecord(
            project_id=link.project_id,
            child=_record(link.child_id, link.child_text, link.parent_id),
            parent_id=link.parent_id,
            parent=_record(link.parent_id, link.parent_text),
            basis_source=link.basis,
            basis_key=basis_key,
            decision=HealAction.DETACH if stage else Report.NO_ACTION,
            disposition=Disposition.STAGED if stage else Disposition.REPORTED,
            staged=staged,
        )

    def backdate_pending(self, age: timedelta, *, now: datetime) -> None:
        """Move every heal's ``at`` to *now* - *age*.

        The ledger stamps ``at`` with the wall clock; only age matters to the
        backlog, so this is the one write the fixture makes outside the API.
        """
        self._set('UPDATE actions SET at = ?', (_iso(now - age),))

    def backdate_run_finish(self, run_id: str, finished_at: datetime) -> None:
        """Move *run_id*'s ``finished_at``; see :meth:`backdate_pending`."""
        self._set('UPDATE runs SET finished_at = ? WHERE run_id = ?', (_iso(finished_at), run_id))

    def _set(self, sql: str, params: tuple[Any, ...]) -> None:
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute(sql, params)
        checkpoint = LinkHealLedger(self.path)
        try:
            checkpoint.checkpoint()
        finally:
            checkpoint.close()


def _iso(at: datetime) -> str:
    return at.astimezone(UTC).isoformat()


def _adjudication(link: SweptLink) -> AdjudicationRecord:
    assert link.verdict is not None
    return AdjudicationRecord(
        project_id=link.project_id,
        child_id=link.child_id,
        parent_id=link.parent_id,
        child_sha256=sha(link.child_text),
        parent_sha256=sha(link.parent_text),
        verdict=link.verdict,
        reason='synthetic sweep reason',
        model=link.model,
        prompt_sha256=link.prompt_sha256,
    )


# ---------------------------------------------------------------------------
# Trials in a real TriageStore: enrolled, settled and finished with verdicts.
# ---------------------------------------------------------------------------


def shadow_verdict(action: ObservedAction, *, policy_digest: str = VERDICT_POLICY) -> ShadowVerdict:
    keep = action is ObservedAction.KEEP
    return ShadowVerdict(
        action=action,
        keep_reason=ObservedKeepReason.RESTATEMENT if keep else None,
        keep_check=ObservedCheck.SHARED_CLAIM if keep else None,
        critical_path_seconds=1.0,
        spend_usd=0.001,
        spend_is_bound=False,
        policy_digest=policy_digest,
    )


def trial_measures(**overrides: Any) -> TrialMeasures:
    """What an unsteered amendment of :data:`PARENT_TEXT`'s record measured at offer, with *overrides*."""
    values: dict[str, Any] = {
        'category': 'procedural_knowledge',
        'caller_controls': frozenset(),
        'outcome': ObservedOutcome.AMENDED,
        'canonical_id': 'mem-parent-1',
        'source_id': 'mem-parent-1',
        'hoisted': False,
        'similarity': 0.81,
        't_high': 0.92,
        't_low': 0.70,
        'fail_open_stage': None,
        'attach_refusals': frozenset(),
        'judge': NO_JUDGE_CALL,
        'target_state': TargetState.READ,
        'child_sha256': sha(CHILD_TEXT),
        'settings_digest': sha('write-triage settings'),
        'judge_model': 'gpt-judge-test',
        'agent_id': 'claude-test',
        **overrides,
    }
    return TrialMeasures(**values)


def trial_pair(parent_id: str, *, tag: str = '', child_text: str | None = None,
               parent_text: str | None = None) -> TrialPair:
    child = tagged(CHILD_TEXT, tag) if child_text is None else child_text
    parent = PARENT_TEXT if parent_text is None else parent_text
    return TrialPair(
        parent_id=parent_id, parent_sha256=sha(parent), child_sha256=sha(child),
        parent_text=parent, child_text=child,
    )


@dataclass
class TrialBuilder:
    """Trials of *epoch* in *store*, each enrolled, settled at a given minute and optionally finished."""

    store: TriageStore
    epoch: EpochState
    start: datetime = T0

    async def trial(
        self,
        write_key: str,
        *,
        minute: float,
        parent_id: str = 'mem-parent-1',
        stored_id: str | None = None,
        action: ObservedAction | None = ObservedAction.KEEP,
        tag: str | None = None,
        pair: TrialPair | None = None,
        linked: bool | None = None,
        project_id: str = PROJECT,
        policy_digest: str = VERDICT_POLICY,
        treated: bool = False,
        measures: TrialMeasures | None = None,
        failed: bool = False,
    ) -> TrialRecord:
        """One settled trial; *action* None leaves its evaluation pending (no verdict).

        The trial's pair is tagged with *write_key* unless *tag* says otherwise.
        *linked* says whether its durable write links to the pair's parent; None
        means the mode's own write: linked, or standalone when *treated*.
        *treated* makes it a separation the live writer applied: its verdict is
        recorded while the trial is still OFFERED, and its receipt stores a
        standalone that names the pair's parent exactly when it asks for a preview.
        *measures* is what was measured at offer; None records none. *failed*
        ends the trial FAILED: its write stored nothing.
        """
        if treated and action not in SEPARATIONS:
            raise ValueError(f'a treated trial is a separation, not {action}')
        if treated and linked:
            raise ValueError('a treated trial stores a standalone; it cannot be linked')
        links_parent = not treated if linked is None else linked
        at = self.start + timedelta(minutes=minute)
        frozen = pair if pair is not None else trial_pair(
            parent_id, tag=write_key if tag is None else tag,
        )
        offer = TrialOffer(
            epoch_id=self.epoch.epoch_id,
            phase_version=self.epoch.version,
            write_key=write_key,
            write_op_id=f'op-{write_key}',
            project_id=project_id,
            priority=WorkPriority.BACKGROUND,
            at=at,
            pair=frozen,
            measures=measures,
        )
        offered = await self.store.offer(offer)
        assert offered.trial is not None, offered.outcome
        key = TrialKey(write_key, offered.trial.key.lifetime)
        verdict = None if action is None else shadow_verdict(action, policy_digest=policy_digest)
        if treated:
            await self.store.finish_work(key, verdict=verdict)
        receipt = Receipt(
            write_op_id=offer.write_op_id,
            state=ReceiptState.FAILED if failed else ReceiptState.DURABLE,
            stored_ids=() if failed else (stored_id or f'mem-{write_key}',),
            at=at + timedelta(seconds=30),
            linked_parent_id=frozen.parent_id if links_parent else None,
            related_earlier_id=(
                frozen.parent_id if treated and action is ObservedAction.STANDALONE_WITH_PREVIEW else None
            ),
        )
        settled = await self.store.settle(receipt)
        assert settled.trial is not None, settled.outcome
        if verdict is not None and not treated and not failed:
            await self.store.finish_work(key, verdict=verdict)
        return settled.trial
