"""One overtaken-claim sweep run (task 12466).

Contract: ``plans/fused-recall-relations-and-routes-prd.md`` C7. A sweep:

1. lists each project's declaring notes;
2. reads the facts of every linked task, and records which are unfinished;
3. qualifies a standing ``overtaken`` amendment whose task has reopened;
4. picks the claims that are due to be judged, capped oldest first, and the
   earlier ``overtaken`` verdicts whose write did not land, uncapped;
5. reads each note's text and builds the judge's inputs;
6. judges them, and ledgers every judgment;
7. writes an amendment for each ``overtaken`` verdict whose kind may write, and
   writes again each earlier one whose write did not land, with no judge call;
8. finishes the run, files its alarms and replaces the one run report.

A run that raises after it began still replaces the report, marked
incomplete with the error, and stays unfinished in the ledger.

It files no run-report escalation: the alarms are this mechanism's only route
to a human. A read that gets no answer is listed in the report and leaves
the run incomplete; it is never taken for "nothing there".
"""

from __future__ import annotations

import json
import logging
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

from shared.safe_io import atomic_write_text
from shared.task_statuses import TERMINAL

from fused_memory.config.schema import OvertakenClaimsConfig
from fused_memory.maintenance.link_heal_store import StoreReadFailed
from fused_memory.maintenance.overtaken_claim_adjudicator import (
    AdjudicatorIdentity,
    ClaimAdjudicator,
    ClaimInput,
    ClaimJudgment,
    FileMarkerInput,
    TaskLinkInput,
)
from fused_memory.maintenance.overtaken_claim_alarms import (
    Alarm,
    AlarmThresholds,
    backlog_alarm,
    batch_failure_alarm,
    overtaken_band_alarm,
    unclear_share_alarm,
    writes_withheld_alarm,
)
from fused_memory.maintenance.overtaken_claim_calibration import (
    CalibrationRecord,
    KindStanding,
    WriteStanding,
    write_standing,
)
from fused_memory.maintenance.overtaken_claim_candidates import (
    CappedCandidates,
    Claim,
    ClaimKey,
    ClaimKind,
    ClaimVerdict,
    DeclaringNote,
    DeclaringNotesCensus,
    FileClaim,
    PriorJudgment,
    TaskClaim,
    WriteRetry,
    cap_oldest_first,
    file_claims,
    file_marker_due,
    file_marker_may_be_due,
    task_claims,
    task_link_due,
    write_retry,
)
from fused_memory.maintenance.overtaken_claim_file_history import (
    FileHistory,
    FileHistoryUnavailable,
)
from fused_memory.maintenance.overtaken_claim_ledger import (
    AmendmentClaim,
    JudgmentRecord,
    LedgeredVerdict,
    OvertakenClaimsLedger,
    WriteOutcome,
)
from fused_memory.maintenance.overtaken_claim_server import (
    ClaimsServer,
    TaskFactsView,
    TaskLookup,
)
from fused_memory.maintenance.overtaken_claim_writes import (
    JudgedCommit,
    JudgedInput,
    JudgedTaskFacts,
    WriteResult,
    write_overtaken,
    write_reopened,
)

logger = logging.getLogger(__name__)

REPORT_FILENAME = 'overtaken_claims_report.json'

AlarmSink = Callable[[Alarm], str | None]
NotesByProject = Mapping[str, Sequence[DeclaringNote]]


@dataclass(frozen=True)
class SweepSettings:
    """What one sweep covers, what each kind may write, and its limits.

    *project_roots* holds the checkout of each project whose file markers can
    be judged; a covered project without one has its file markers counted,
    never guessed at.
    """

    projects: tuple[str, ...]
    project_roots: Mapping[str, Path]
    writes: Mapping[ClaimKind, bool]
    dry_run: bool
    max_adjudications: int
    rejudge_after_days: int
    max_write_attempts: int
    field_chars: int
    thresholds: AlarmThresholds

    def __post_init__(self) -> None:
        object.__setattr__(self, 'projects', tuple(self.projects))
        roots = {project: Path(root) for project, root in self.project_roots.items()}
        object.__setattr__(self, 'project_roots', MappingProxyType(roots))
        object.__setattr__(self, 'writes', MappingProxyType(dict(self.writes)))
        if not self.projects:
            raise ValueError(
                'an overtaken-claims sweep covers at least one project: set '
                'overtaken_claims.projects or name one with --project',
            )
        if missing := sorted(kind.value for kind in set(ClaimKind) - set(self.writes)):
            raise ValueError(f'the sweep settings name no write switch for {missing}')

    @classmethod
    def from_config(
        cls,
        config: OvertakenClaimsConfig,
        *,
        project_roots: Mapping[str, Path],
        projects: Sequence[str] | None = None,
        dry_run: bool = False,
    ) -> SweepSettings:
        """The settings *config* gives, covering *projects* instead when they are named."""
        return cls(
            projects=tuple(config.projects if projects is None else projects),
            project_roots=project_roots,
            writes={
                ClaimKind.TASK_LINK: config.writes.task_link,
                ClaimKind.FILE_MARKER: config.writes.file_marker,
            },
            dry_run=dry_run,
            max_adjudications=config.max_adjudications_per_run,
            rejudge_after_days=config.rejudge_after_days,
            max_write_attempts=config.max_write_attempts,
            field_chars=config.field_chars,
            thresholds=AlarmThresholds.from_config(config),
        )


@dataclass(frozen=True)
class SweepReport:
    """One sweep run: its report document, and whether every read, judgment and write
    succeeded. *report_unwritten* is why the report file could not be written."""

    run_id: str
    document: Mapping[str, Any]
    report_path: Path
    complete: bool
    report_unwritten: str | None = None


@dataclass(frozen=True)
class _Run:
    """What every phase of one run reads and writes through."""

    server: ClaimsServer
    history: FileHistory
    ledger: OvertakenClaimsLedger
    settings: SweepSettings
    run_id: str
    now: datetime


@dataclass(frozen=True)
class _Unread:
    """Something the sweep needed to read and got no answer for."""

    project_id: str
    subject: str
    reason: str


@dataclass(frozen=True)
class _DueTask:
    claim: TaskClaim
    seen: JudgedTaskFacts
    task_title: str

    @property
    def seen_text(self) -> str:
        return self.seen.status

    @property
    def finished_how(self) -> str | None:
        return self.seen.finished_how

    async def judge_input(self, note_text: str, run: _Run) -> ClaimInput:
        return TaskLinkInput(
            key=self.claim.key,
            note_text=note_text,
            relation=self.claim.relation,
            task_title=self.task_title,
            task_status=self.seen.status,
            finished_how=self.seen.finished_how or 'not recorded',
        )


@dataclass(frozen=True)
class _DueFile:
    claim: FileClaim
    seen: JudgedCommit

    @property
    def seen_text(self) -> str:
        return self.seen.sha

    @property
    def finished_how(self) -> None:
        return None

    async def judge_input(self, note_text: str, run: _Run) -> ClaimInput:
        root, path, since = self.seen.project_root, self.claim.path, self.seen.after
        return FileMarkerInput(
            key=self.claim.key,
            note_text=note_text,
            path=path,
            landed_titles=await run.server.landed_task_titles(str(root), path, since=since),
            diff=await run.history.patch_since(root, path, since, run.settings.field_chars),
        )


_Due = _DueTask | _DueFile


@dataclass(frozen=True)
class _Retry:
    """An earlier ``overtaken`` verdict whose amendment did not land, as it was judged and by whom."""

    claim: Claim
    judged: JudgedInput
    judge: AdjudicatorIdentity

    @property
    def key(self) -> ClaimKey:
        return self.claim.key


@dataclass(frozen=True)
class _GivenUp:
    """An earlier ``overtaken`` verdict whose write failed as often as the sweep tries one."""

    key: ClaimKey


_Found = _Due | _Retry | _GivenUp


@dataclass(frozen=True)
class _Selection:
    due: tuple[_Due, ...]
    retries: tuple[_Retry, ...]
    writes_given_up: int
    unread: tuple[_Unread, ...]
    rootless: Mapping[str, int]


@dataclass(frozen=True)
class _Prepared:
    """A due claim taken this run, with the note hash and the inputs it is judged on."""

    due: _Due
    note_sha256: str
    judge_input: ClaimInput

    @property
    def key(self) -> ClaimKey:
        return self.due.claim.key


@dataclass(frozen=True)
class _Outcome:
    """Everything one run read, judged and wrote."""

    notes: int
    selection: _Selection
    capped: CappedCandidates
    prepared: tuple[_Prepared, ...]
    judgments: Mapping[ClaimKey, ClaimJudgment]
    writes: Mapping[ClaimKey, WriteResult]
    retried: Mapping[ClaimKey, WriteResult]
    reopened: Mapping[ClaimKey, WriteResult]
    unread: tuple[_Unread, ...]
    storm: Mapping[str, Any] | None

    @property
    def complete(self) -> bool:
        results = [*self.writes.values(), *self.retried.values(), *self.reopened.values()]
        return (
            not self.unread
            and all(judgment.failure is None for judgment in self.judgments.values())
            and all(result.outcome is not WriteOutcome.FAILED for result in results)
        )

    def verdicts(self, kind: ClaimKind) -> list[ClaimVerdict]:
        return [
            verdict for key, judgment in self.judgments.items()
            if key.kind is kind and (verdict := judgment.verdict) is not None
        ]

    def withheld(self, kind: ClaimKind) -> int:
        return sum(
            1 for key, result in self.writes.items()
            if key.kind is kind and result.outcome is WriteOutcome.WITHHELD
        )

    def counts(self) -> dict[str, Any]:
        judgments = self.judgments.values()
        return {
            'notes': self.notes,
            'due': len(self.selection.due),
            'judged': len(self.prepared),
            'verdicts': dict(Counter(j.verdict.value for j in judgments if j.verdict is not None)),
            'failed_judgments': sum(1 for judgment in judgments if judgment.failure is not None),
            'writes': _outcome_counts(self.writes),
            'retried': _outcome_counts(self.retried),
            'writes_given_up': self.selection.writes_given_up,
            'reopened': _outcome_counts(self.reopened),
            'unread': len(self.unread),
        }


def _outcome_counts(results: Mapping[ClaimKey, WriteResult]) -> dict[str, int]:
    return dict(Counter(result.outcome.value for result in results.values()))


async def run_sweep(
    *,
    adjudicate: ClaimAdjudicator,
    server: ClaimsServer,
    census: DeclaringNotesCensus,
    history: FileHistory,
    ledger: OvertakenClaimsLedger,
    calibration_records: Sequence[CalibrationRecord],
    settings: SweepSettings,
    filer: AlarmSink,
    report_path: Path,
    clock: Callable[[], datetime],
) -> SweepReport:
    """Judge the due claims of *settings*' projects, write what may be written, and report.

    *clock* is read once as the run starts, the instant its judgments and
    writes are stamped with, and once as it finishes. A census that cannot
    list a project raises ``CensusFailed`` before the run is begun in *ledger*.
    """
    now = clock()
    notes = {project: await census.declaring_notes(project) for project in settings.projects}
    run_id = ledger.begin_run(started_at=now, dry_run=settings.dry_run)
    run = _Run(server, history, ledger, settings, run_id, now)
    standings = {
        kind: write_standing(
            kind, adjudicate.identity, writes_on=settings.writes[kind], records=calibration_records,
        )
        for kind in ClaimKind
    }
    try:
        outcome = await _judge_and_write(run, adjudicate, notes, standings)
        finished_at = clock()
        ledger.finish_run(
            run.run_id, finished_at=finished_at, counts=outcome.counts(), backlog=outcome.capped.backlog,
        )
    except Exception as exc:
        _write_report(report_path, _aborted_document(run, adjudicate, exc))
        raise
    filed = [(alarm, filer(alarm)) for alarm in _alarms(run, outcome, standings, adjudicate.identity)]
    document = _document(run, adjudicate, standings, outcome, filed, finished_at)
    return SweepReport(
        run_id=run.run_id,
        document=MappingProxyType(document),
        report_path=report_path,
        complete=outcome.complete,
        report_unwritten=_write_report(report_path, document),
    )


async def _judge_and_write(
    run: _Run,
    adjudicate: ClaimAdjudicator,
    notes: NotesByProject,
    standings: Mapping[ClaimKind, KindStanding],
) -> _Outcome:
    facts, facts_unread = await _read_task_facts(run, notes)
    reopened = await _reopen(run, notes, facts)
    selection = await _select_due(run, notes, facts)
    capped = cap_oldest_first((due.claim for due in selection.due), run.settings.max_adjudications)
    prepared, prepare_unread = await _prepare(run, selection.due, capped)
    storms: list[Mapping[str, Any]] = []
    judged = await adjudicate([item.judge_input for item in prepared], on_failure_storm=storms.append)
    judgments = {judgment.key: judgment for judgment in judged}
    _ledger_judgments(run, adjudicate.identity, prepared, judgments)
    return _Outcome(
        notes=sum(len(project_notes) for project_notes in notes.values()),
        selection=selection,
        capped=capped,
        prepared=tuple(prepared),
        judgments=MappingProxyType(judgments),
        writes=MappingProxyType(await _write_verdicts(run, prepared, judgments, standings)),
        retried=MappingProxyType(
            await _write_again(run, selection.retries, standings, adjudicate.identity),
        ),
        reopened=MappingProxyType(reopened),
        unread=(*facts_unread, *selection.unread, *prepare_unread),
        storm=storms[0] if storms else None,
    )


def _all_task_claims(notes: NotesByProject) -> list[TaskClaim]:
    return [
        claim
        for project_notes in notes.values()
        for note in project_notes
        for claim in task_claims(note)
    ]


def _found(view: TaskFactsView | None) -> TaskFactsView | None:
    return view if view is not None and view.lookup is TaskLookup.FOUND else None


async def _read_task_facts(
    run: _Run, notes: NotesByProject,
) -> tuple[dict[str, TaskFactsView], list[_Unread]]:
    """The facts of every linked task, one read per project; each unfinished task's sighting."""
    facts: dict[str, TaskFactsView] = {}
    unread: list[_Unread] = []
    for project_id, project_notes in notes.items():
        refs = [claim.ref for note in project_notes for claim in task_claims(note)]
        if not refs:
            continue
        try:
            views = await run.server.task_facts(refs, project_id)
        except StoreReadFailed as exc:
            unread.append(_Unread(project_id, 'task facts', str(exc)))
            continue
        facts.update(views)
        unread += [
            _Unread(project_id, ref, 'the task could not be checked')
            for ref, view in views.items() if view.lookup is TaskLookup.COULD_NOT_CHECK
        ]
    for ref, view in facts.items():
        found = _found(view)
        if found is not None and found.status not in TERMINAL:
            run.ledger.record_unfinished(ref, run.now)
    return facts, unread


async def _reopen(
    run: _Run, notes: NotesByProject, facts: Mapping[str, TaskFactsView],
) -> dict[ClaimKey, WriteResult]:
    """A reopened amendment for each standing overtaken one whose task is unfinished again."""
    if run.settings.dry_run or not run.settings.writes[ClaimKind.TASK_LINK]:
        return {}
    results: dict[ClaimKey, WriteResult] = {}
    for claim in _all_task_claims(notes):
        view = _found(facts.get(claim.ref))
        if view is None or view.status in TERMINAL:
            continue
        result = await write_reopened(run.server, run.ledger, claim.key, run_id=run.run_id, now=run.now)
        if result is not None:
            results[claim.key] = result
    return results


_Seen = JudgedTaskFacts | JudgedCommit


def _prior(latest: LedgeredVerdict | None) -> PriorJudgment | None:
    return None if latest is None else latest.prior


def _unlanded(
    run: _Run, claim: Claim, latest: LedgeredVerdict | None, seen: Callable[[JudgmentRecord], _Seen],
) -> _Retry | _GivenUp | None:
    """The earlier overtaken verdict on *claim* to write again, or given up; *seen* rebuilds
    what its judge saw from its ledgered judgment."""
    if latest is None:
        return None
    retry = write_retry(prior=latest.prior, max_write_attempts=run.settings.max_write_attempts)
    if retry is None:
        return None
    if retry is WriteRetry.GIVEN_UP:
        return _GivenUp(claim.key)
    judgment = latest.judgment
    return _Retry(
        claim=claim,
        judged=JudgedInput(
            key=claim.key, note_sha256=judgment.note_sha256, seen=seen(judgment),
            sentence=judgment.sentence,
        ),
        judge=AdjudicatorIdentity(model=judgment.model, prompt_sha256=judgment.prompt_sha256),
    )


def _classify_task(
    run: _Run, claim: TaskClaim, view: TaskFactsView | None,
) -> _DueTask | _Retry | _GivenUp | None:
    """The claim, if due to be judged, written again or given up."""
    found = _found(view)
    if found is None or found.status is None or found.status not in TERMINAL:
        return None
    latest = run.ledger.latest_verdict(claim.key)
    due = task_link_due(
        status=found.status,
        prior=_prior(latest),
        last_unfinished_at=run.ledger.last_unfinished_at(claim.ref),
    )
    if due:
        return _DueTask(
            claim=claim,
            seen=JudgedTaskFacts(status=found.status, finished_how=found.finished_how),
            task_title=found.title or '',
        )
    return _unlanded(
        run, claim, latest,
        lambda judgment: JudgedTaskFacts(status=judgment.seen, finished_how=judgment.finished_how),
    )


async def _classify_file(run: _Run, claim: FileClaim, root: Path) -> _DueFile | _Retry | _GivenUp | None:
    """The claim, if due to be judged, written again or given up; git is asked only when
    some commit could make it due to be judged."""
    latest = run.ledger.latest_verdict(claim.key)
    after = claim.note.created_at
    unlanded = _unlanded(
        run, claim, latest, lambda judgment: JudgedCommit(project_root=root, after=after, sha=judgment.seen),
    )
    if unlanded is not None:
        return unlanded
    prior = _prior(latest)
    rejudge_after_days = run.settings.rejudge_after_days
    if not file_marker_may_be_due(prior=prior, now=run.now, rejudge_after_days=rejudge_after_days):
        return None
    newest = await run.history.newest_commit(root, claim.path, after)
    if newest is None or not file_marker_due(
        newest=newest, prior=prior, now=run.now, rejudge_after_days=rejudge_after_days,
    ):
        return None
    return _DueFile(claim=claim, seen=JudgedCommit(project_root=root, after=after, sha=newest.sha))


async def _select_due(
    run: _Run, notes: NotesByProject, facts: Mapping[str, TaskFactsView],
) -> _Selection:
    found: list[_Found] = [
        item for claim in _all_task_claims(notes)
        if (item := _classify_task(run, claim, facts.get(claim.ref))) is not None
    ]
    unread: list[_Unread] = []
    rootless: dict[str, int] = {}
    for project_id, project_notes in notes.items():
        claims = [claim for note in project_notes for claim in file_claims(note)]
        root = run.settings.project_roots.get(project_id)
        if not claims:
            continue
        if root is None:
            rootless[project_id] = len(claims)
            continue
        for claim in claims:
            try:
                found_file = await _classify_file(run, claim, root)
            except FileHistoryUnavailable as exc:
                unread.append(_Unread(project_id, claim.path, str(exc)))
                continue
            if found_file is not None:
                found.append(found_file)
    return _Selection(
        due=tuple(item for item in found if isinstance(item, _DueTask | _DueFile)),
        retries=tuple(item for item in found if isinstance(item, _Retry)),
        writes_given_up=sum(1 for item in found if isinstance(item, _GivenUp)),
        unread=tuple(unread),
        rootless=MappingProxyType(rootless),
    )


async def _prepare(
    run: _Run, due: Sequence[_Due], capped: CappedCandidates,
) -> tuple[list[_Prepared], list[_Unread]]:
    """The judge's inputs for the claims this run takes, from each note's text read now."""
    by_key = {item.claim.key: item for item in due}
    prepared: list[_Prepared] = []
    unread: list[_Unread] = []
    for claim in capped.taken:
        item, key = by_key[claim.key], claim.key
        try:
            note = await run.server.read_note(key.project_id, key.note_id)
            if note is None:
                logger.info('overtaken-claims: note %s is gone since the census; skipped', key.note_id)
                continue
            judge_input = await item.judge_input(note.text, run)
        except (StoreReadFailed, FileHistoryUnavailable) as exc:
            unread.append(_Unread(key.project_id, f'{key.note_id} {key.subject}', str(exc)))
            continue
        prepared.append(_Prepared(due=item, note_sha256=note.text_sha256, judge_input=judge_input))
    return prepared, unread


def _ledger_judgments(
    run: _Run,
    identity: AdjudicatorIdentity,
    prepared: Sequence[_Prepared],
    judgments: Mapping[ClaimKey, ClaimJudgment],
) -> None:
    for item in prepared:
        judgment = judgments[item.key]
        run.ledger.record_judgment(run.run_id, JudgmentRecord(
            key=item.key,
            seen=item.due.seen_text,
            note_sha256=item.note_sha256,
            model=identity.model,
            prompt_sha256=identity.prompt_sha256,
            judged_at=run.now,
            verdict=judgment.verdict,
            sentence=judgment.sentence,
            failure=judgment.failure,
            failure_detail=judgment.detail,
            finished_how=item.due.finished_how,
        ))


async def _write_verdicts(
    run: _Run,
    prepared: Sequence[_Prepared],
    judgments: Mapping[ClaimKey, ClaimJudgment],
    standings: Mapping[ClaimKind, KindStanding],
) -> dict[ClaimKey, WriteResult]:
    """Write each overtaken verdict whose kind may write; ledger the withheld ones. Never on a dry run."""
    if run.settings.dry_run:
        return {}
    results: dict[ClaimKey, WriteResult] = {}
    for item in prepared:
        judgment, standing = judgments[item.key], standings[item.key.kind]
        if judgment.verdict is not ClaimVerdict.OVERTAKEN:
            continue
        if standing.standing is WriteStanding.ALLOWED:
            judged = JudgedInput(
                key=item.key, note_sha256=item.note_sha256, seen=item.due.seen,
                sentence=judgment.sentence,
            )
            results[item.key] = await write_overtaken(
                run.server, run.ledger, run.history, judged, run_id=run.run_id, now=run.now,
            )
        elif standing.withholds:
            results[item.key] = _withhold(run, item, standing)
    return results


def _withhold(run: _Run, item: _Prepared, standing: KindStanding) -> WriteResult:
    return _ledger_unattempted(
        run, item.due.claim,
        WriteResult(WriteOutcome.WITHHELD, detail=f'standing: {standing.standing.value}'),
    )


async def _write_again(
    run: _Run,
    retries: Sequence[_Retry],
    standings: Mapping[ClaimKind, KindStanding],
    identity: AdjudicatorIdentity,
) -> dict[ClaimKey, WriteResult]:
    """Write each earlier overtaken verdict again where its kind may write. Never on a dry run.

    Where the kind may not write, the verdict stays pending with no row. A
    verdict another judge gave is stale input, so the next run judges it again.
    """
    if run.settings.dry_run:
        return {}
    results: dict[ClaimKey, WriteResult] = {}
    for retry in retries:
        if standings[retry.key.kind].standing is not WriteStanding.ALLOWED:
            continue
        if retry.judge != identity:
            results[retry.key] = _ledger_unattempted(run, retry.claim, WriteResult(
                WriteOutcome.STALE_INPUT,
                detail=f'identity: judged by {_named(retry.judge)}, now {_named(identity)}',
            ))
            continue
        results[retry.key] = await write_overtaken(
            run.server, run.ledger, run.history, retry.judged, run_id=run.run_id, now=run.now,
        )
    return results


def _named(identity: AdjudicatorIdentity) -> str:
    return f'{identity.model} {identity.prompt_sha256}'


def _ledger_unattempted(run: _Run, claim: Claim, result: WriteResult) -> WriteResult:
    """Ledger *result*, an overtaken write the sweep did not attempt."""
    run.ledger.record_write(
        run.run_id, claim.key, AmendmentClaim.OVERTAKEN, result.outcome,
        parent_id=claim.note.amended_note_id, amendment_id=None, at=run.now, detail=result.detail,
    )
    return result


def _alarms(
    run: _Run,
    outcome: _Outcome,
    standings: Mapping[ClaimKind, KindStanding],
    identity: AdjudicatorIdentity,
) -> list[Alarm]:
    """The alarms this run raises; the backlog window includes this run, which is finished."""
    thresholds = run.settings.thresholds
    raised: list[Alarm | None] = [batch_failure_alarm(outcome.storm)]
    for kind in ClaimKind:
        verdicts = outcome.verdicts(kind)
        backlogs = run.ledger.recent_backlogs(kind, thresholds.backlog_alarm_runs)
        raised += [
            unclear_share_alarm(kind, verdicts, thresholds),
            overtaken_band_alarm(kind, verdicts, standings[kind], thresholds),
            backlog_alarm(kind, backlogs, thresholds),
            writes_withheld_alarm(kind, standings[kind], identity, outcome.withheld(kind)),
        ]
    return [alarm for alarm in raised if alarm is not None]


def _write_entry(result: WriteResult | None) -> dict[str, Any] | None:
    if result is None:
        return None
    return {'outcome': result.outcome.value, 'amendment_id': result.amendment_id, 'detail': result.detail}


def _key_entry(key: ClaimKey) -> dict[str, Any]:
    return {
        'project_id': key.project_id, 'note_id': key.note_id, 'kind': key.kind.value,
        'subject': key.subject,
    }


def _write_list(results: Mapping[ClaimKey, WriteResult]) -> list[dict[str, Any]]:
    return [{**_key_entry(key), 'write': _write_entry(result)} for key, result in results.items()]


def _judgment_entry(item: _Prepared, judgment: ClaimJudgment, write: WriteResult | None) -> dict[str, Any]:
    return {
        **_key_entry(item.key),
        'seen': item.due.seen_text,
        'verdict': None if judgment.verdict is None else judgment.verdict.value,
        'sentence': judgment.sentence,
        'failure': None if judgment.failure is None else judgment.failure.value,
        'detail': judgment.detail,
        'write': _write_entry(write),
    }


def _run_header(run: _Run, adjudicate: ClaimAdjudicator) -> dict[str, Any]:
    identity = adjudicate.identity
    return {
        'run_id': run.run_id,
        'started_at': run.now.isoformat(),
        'dry_run': run.settings.dry_run,
        'projects': list(run.settings.projects),
        'identity': {'model': identity.model, 'prompt_sha256': identity.prompt_sha256},
        'invocation_run_id': adjudicate.invocation_run_id,
        'ledger': str(run.ledger.db_path),
    }


def _aborted_document(run: _Run, adjudicate: ClaimAdjudicator, error: Exception) -> dict[str, Any]:
    return {
        **_run_header(run, adjudicate),
        'aborted': f'{type(error).__name__}: {error}',
        'complete': False,
    }


def _document(
    run: _Run,
    adjudicate: ClaimAdjudicator,
    standings: Mapping[ClaimKind, KindStanding],
    outcome: _Outcome,
    filed: Sequence[tuple[Alarm, str | None]],
    finished_at: datetime,
) -> dict[str, Any]:
    return {
        **_run_header(run, adjudicate),
        'finished_at': finished_at.isoformat(),
        'aborted': None,
        'standing': {kind.value: standings[kind].standing.value for kind in ClaimKind},
        'counts': outcome.counts(),
        'backlog': {kind.value: outcome.capped.backlog[kind] for kind in ClaimKind},
        'judgments': [
            _judgment_entry(item, outcome.judgments[item.key], outcome.writes.get(item.key))
            for item in outcome.prepared
        ],
        'retried': _write_list(outcome.retried),
        'reopened': _write_list(outcome.reopened),
        'unread': [asdict(entry) for entry in outcome.unread],
        'file_markers_without_root': dict(outcome.selection.rootless),
        'alarms': [
            {'anchor': alarm.anchor, 'summary': alarm.summary, 'escalation_id': escalation_id}
            for alarm, escalation_id in filed
        ],
        'complete': outcome.complete,
    }


def _write_report(path: Path, document: Mapping[str, Any]) -> str | None:
    """Replace the report at *path*; why it could not be written, else ``None``."""
    try:
        atomic_write_text(path, json.dumps(document, indent=2, sort_keys=True) + '\n', mkdir=True)
    except OSError as exc:
        logger.error('overtaken-claims: cannot write the run report %s: %s', path, exc)
        return f'{type(exc).__name__}: {exc}'
    return None
